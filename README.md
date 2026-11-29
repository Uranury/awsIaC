# SIS 3: Orders API on ECS Fargate with event-driven processing (CloudFormation)

`POST /orders` on the HTTP API (ECS Fargate behind an ALB) publishes an
`OrderPlaced` event to SNS. SNS delivers it to an SQS queue. A Lambda consumer
records the order exactly once, using a DynamoDB table of deduplication keys.
Messages that keep failing go to a dead-letter queue.

Everything is in one CloudFormation template (`template.yaml`). No resource
names are hardcoded, so you can deploy the stack several times under different
stack names in the same account.

```
client ──HTTP:80──► ALB ──► target group (ip, GET /health) ──► ECS Fargate service (2 tasks, cmd/service)
                                                                   │ sns:Publish (task role)
                                                                   ▼
                     SNS topic ──subscription (raw, filter type=OrderPlaced)──► SQS queue ──5 failed receives──► DLQ
                                                                                   │ event source mapping
                                                                                   ▼
                                                                  Lambda consumer (cmd/consumer) ──► DynamoDB dedupe table
```

## Prerequisites

- An AWS account, and the AWS CLI v2 logged in (`aws login` or `aws configure`)
  with permission to create the resources below (IAM roles included).
- A default region (`aws configure set region eu-north-1`), or set `AWS_REGION`.
- Docker running locally, with `buildx` (Docker Desktop includes it).
- A default VPC in that region. Otherwise set `VPC_ID` and `SUBNET_IDS`
  (comma-separated public subnets in at least two AZs).
- `bash` and `curl`. Go is **not** needed locally because the build runs inside Docker.

## Deploy (one command)

```bash
./deploy.sh <stack-name>        # e.g. ./deploy.sh sis3-a
```

The script:
1. deploys `template.yaml`. On a new stack this creates the ECR repository and all the infrastructure, with 0 tasks and no Lambda yet.
2. builds the `service` and `consumer` images (one Dockerfile, two targets) and pushes them as `service-<tag>` / `consumer-<tag>`. The tag is a UTC timestamp, because tags are immutable.
3. deploys the template again with `ImageTag=<tag>`. This creates or updates the Lambda and rolls the ECS service out to `DESIRED_COUNT` tasks (default 2).

It finishes by printing the stack outputs (ALB URL, ECR repository URI,
queue URL, …). Running it again deploys a new version.

Optional variables: `AWS_REGION`, `DESIRED_COUNT`, `ENVIRONMENT`, `VPC_ID`, `SUBNET_IDS`,
`ALARM_EMAIL` (subscribes that address to the alarm topic; see [Observability](#observability-practice-8)).

## Try it

```bash
URL=$(aws cloudformation describe-stacks --stack-name <stack-name> \
  --query "Stacks[0].Outputs[?OutputKey=='AlbUrl'].OutputValue" --output text)

curl $URL/                       # which task answered, which version
curl -X POST $URL/orders -H 'Content-Type: application/json' \
     -H 'Idempotency-Key: evt-1' -d '{"orderId":"o-1","amount":42.5}'
curl -X POST $URL/orders -H 'Content-Type: application/json' \
     -H 'Idempotency-Key: evt-1' -d '{"orderId":"o-1","amount":42.5}'   # duplicate, processed once
curl $URL/orders/evt-1           # what the consumer recorded (status COMPLETED)

# a poison message: fails 5 times, then lands in the DLQ (about 15 min, visibility timeout 185 s)
curl -X POST $URL/orders -H 'Content-Type: application/json' \
     -d '{"orderId":"o-bad","simulateFailure":true}'
```

## Observability (Practice 8)

Everything below is in `template.yaml` (except the budget, `infra/budget.yaml`),
so it is created and deleted with the stack.

| Step | What | Where |
|---|---|---|
| Custom metric | The consumer writes one **EMF** line per batch: `OrdersProcessed`, `DuplicatesSkipped`, `OrdersFailed` (Count) in namespace **`CourseProject/Orders`**, one dimension **`Stack`** = stack name. No `PutMetricData` call or permission. IDs (`eventId`, `orderId`, `correlationId`) stay in the log lines, never in dimensions. | `cmd/consumer/main.go` (`emitMetrics`) |
| Structured logs | JSON (`log/slog`) everywhere. The API writes one `"msg":"request"` line per call with `route` (the matched pattern, e.g. `GET /orders/{eventId}`), `status`, `durationMs`, `correlationId`; health checks are not logged. Failures carry `errorType`. | `cmd/service/main.go` (`observe`) |
| Correlation ID | `X-Correlation-Id` from the client, or a new one. Returned in the response header, on every API log line, sent as the SNS message attribute `correlationId`, which raw delivery passes on to SQS, and logged by the consumer. | both |
| Saved queries | `<stack>/errors-by-type`, `<stack>/p95-latency-per-route`, `<stack>/one-request-by-correlation-id` (`AWS::Logs::QueryDefinition`) | Logs Insights → Saved queries |
| Alarms → SNS | `DlqDepthAlarm`: DLQ `ApproximateNumberOfMessagesVisible` (Maximum) > 0 for 1 minute. `Alb5xxRateAlarm`: (ELB 5xx + target 5xx) / requests > 1 % in 3 of 5 minutes. Missing data = not breaching. Both notify `AlarmTopic` on ALARM and on OK. | CloudWatch → Alarms |
| Dashboard | `<stack>-orders`: alarm status on top, then traffic, errors (5xx rate with the 1 % line, failed orders, DLQ depth), latency (API p50/p95/p99, consumer p50/p99), saturation (ECS CPU/memory, Lambda concurrency/throttles, oldest message age, healthy tasks). Exported JSON: `observability/dashboard.json`. | CloudWatch → Dashboards |
| Tracing | Lambda **Active** tracing, plus the X-Ray SDK for Go on the DynamoDB client, so a trace shows the client, the Lambda service, the function and DynamoDB. | X-Ray → Trace map |
| Budget | Monthly cost budget, email at 50 % and 100 % actual and 100 % forecast. | `infra/budget.yaml` |
| Retention | Both log groups: 7 days (they are the only log groups the stack writes to). | `template.yaml` |

### Run it

```bash
export AWS_REGION=eu-north-1
ALARM_EMAIL=you@example.com ./deploy.sh practice8   # then click the confirmation link in the email
aws sns list-subscriptions-by-topic --topic-arn "$(aws cloudformation describe-stacks --stack-name practice8 \
  --query "Stacks[0].Outputs[?OutputKey=='AlarmTopicArn'].OutputValue" --output text)" \
  --query 'Subscriptions[].[Endpoint,SubscriptionArn]' --output text      # an ARN, not PendingConfirmation

scripts/traffic.sh practice8 60          # traffic for the dashboard, metrics and traces

# DLQ alarm: a poison message fails 5 times (~15 min with the 185 s visibility timeout), then lands in the DLQ
URL=$(aws cloudformation describe-stacks --stack-name practice8 --query "Stacks[0].Outputs[?OutputKey=='AlbUrl'].OutputValue" --output text)
curl -X POST $URL/orders -H 'Content-Type: application/json' -H 'X-Correlation-Id: poison-1' \
     -d '{"orderId":"o-bad","simulateFailure":true}'

scripts/export-dashboard.sh practice8    # writes observability/dashboard.json

# budget (account-wide, its own stack, free). AWS::Budgets::Budget is only offered
# in us-east-1 (validate-template in eu-north-1 rejects the type).
aws cloudformation deploy --region us-east-1 --stack-name cost-budget --template-file infra/budget.yaml \
  --parameter-overrides AlertEmail=you@example.com MonthlyLimitUsd=10
```

### The queries

Errors by type (service and consumer log groups):

```
fields @timestamp, @log, errorType, msg, route
| filter level = "ERROR"
| stats count(*) as errors by errorType, msg
| sort errors desc
| limit 20
```

p95 latency per route (service log group):

```
filter msg = "request" and ispresent(durationMs)
| stats pct(durationMs, 95) as p95, pct(durationMs, 50) as p50, count(*) as calls by route, bin(5m)
| sort p95 desc
```

One request across both log groups:

```
fields @timestamp, @log, level, msg, route, status, eventId, errorType
| filter correlationId = "PUT-THE-ID-HERE"
| sort @timestamp asc
```

### Notes

- **Why EMF only in the Lambda.** CloudWatch Logs extracts EMF from Lambda
  output on its own. The ECS tasks log through the `awslogs` driver, which
  doesn't send the EMF header, so EMF from the API would stay a plain log line.
  The API's numbers come from the ALB metrics (requests, 5xx, latency).
- **Why the X-Ray SDK.** The X-Ray SDKs have been in maintenance mode since
  25 Feb 2026 (end of support 25 Feb 2027). The course accepts either path. In a
  container-image Lambda, OpenTelemetry would need the ADOT collector built into
  the image. The SDK only needs the daemon that Lambda already runs for Active
  tracing. Moving to OpenTelemetry is the follow-up for SIS 4.
- **Not traced: the API on ECS.** It would need a collector or daemon sidecar
  in the task, so each consumer trace starts at the Lambda. The correlation ID
  links the API's and the consumer's log lines instead.
- **Sampling.** Default rule (1 request/s + 5 %). No custom rule is created, so there is none to delete.
- **Cost.** Three custom metrics × 1 dimension value ≈ $0.90/month while
  data arrives (prorated by hour), 2 standard alarms ≈ $0.20/month, the
  dashboard is free (first three), traces are free (first 100,000/month), the
  budget is free.

## Teardown

```bash
./teardown.sh <stack-name>
```

This deletes the stack. The ECR repository is emptied automatically
(`EmptyOnDelete`), and both log groups belong to the stack, so nothing is left behind.

## Repository layout

| Path | What it is |
|---|---|
| `template.yaml` | The CloudFormation template (parameters, messaging, container, outputs). |
| `cmd/service/` | HTTP API: `/health`, `/`, `POST /orders`, `GET /orders/{eventId}`. |
| `cmd/consumer/` | Idempotent SQS consumer (Lambda, partial batch failures). |
| `Dockerfile` | Multi-stage build with two targets, `service` (distroless) and `consumer` (Lambda `provided:al2023`). |
| `deploy.sh` / `teardown.sh` | Deploy and delete a stack by name. |
| `scripts/traffic.sh` / `scripts/export-dashboard.sh` | Generate test traffic; export the deployed dashboard to `observability/dashboard.json`. |
| `infra/budget.yaml` | Monthly cost budget with email alerts (separate, account-wide stack). |
| `.github/workflows/` | `deploy.yml` (test → build → deploy on push to `master`) and `ci.yml` (tests on pull requests). |
| `infra/github-oidc.yaml` | One-time bootstrap: GitHub OIDC provider, deploy role, CloudFormation service role. |

## Design notes

- **Idempotency.** The API uses the `Idempotency-Key` header as the event ID
  (otherwise it generates a random one). The consumer claims the ID with a
  conditional `PutItem` (`IN_PROGRESS` with a 30 s lease), records the order,
  then marks the row `COMPLETED`. A redelivered or duplicate event finds
  `COMPLETED` and is skipped. Rows expire after 7 days (TTL), which is longer
  than the queue's 4-day retention.
- **Retries.** The Lambda reports only the failed messages
  (`ReportBatchItemFailures`). The visibility timeout is 185 s, which is
  6 × the 30 s function timeout plus the 5 s batching window.
  After `maxReceiveCount = 5`, SQS moves the message to the DLQ (14-day retention).
- **Two IAM roles for ECS.** The *execution role* is used by ECS to pull the
  image and write logs. The *task role* is used by the app, and allows only
  `sns:Publish` on the topic and `dynamodb:GetItem` on the table.
- **Security groups.** The ALB accepts port 80 from anywhere. The tasks accept
  port 8080 only from the ALB's security group.
- **Two-pass deploy.** The ECS service and the Lambda need an image, and the
  repository that holds the image is created by the same stack. So the first
  pass runs with an empty `ImageTag`: the service is created with 0 tasks and
  the Lambda isn't created (a condition).
- **No secrets.** Nothing secret is stored in the template or the repository.
  The tasks and the Lambda get temporary credentials from their roles.

## CI/CD

`.github/workflows/deploy.yml` tests, builds and deploys the stack `sis3-prod`
on every push to `master` (or by hand: *Actions → deploy → Run workflow*).
`.github/workflows/ci.yml` runs only the tests on pull requests, with no AWS access at all.

### How OIDC works here

When the deploy job starts, GitHub issues it a short-lived, signed OIDC token
(a JWT) that says which repository, environment and run it comes from.
`aws-actions/configure-aws-credentials` sends that token to AWS STS
(`AssumeRoleWithWebIdentity`) together with the deploy role's ARN.
STS checks the signature against the GitHub identity provider registered in
the account and checks the token's `aud` and `sub` claims against the role's
trust policy. If they match, it returns credentials that expire after at most
an hour, so there is no AWS key stored anywhere to leak or rotate.

### The trust policy, line by line (`infra/github-oidc.yaml`, `DeployRole`)

```yaml
Effect: Allow
Action: sts:AssumeRoleWithWebIdentity            # only via a web identity token, never with keys
Principal:
  Federated: arn:aws:iam::667291758695:oidc-provider/token.actions.githubusercontent.com
                                                 # the token must be signed by GitHub Actions' issuer
Condition:
  StringEquals:
    token.actions.githubusercontent.com:aud: sts.amazonaws.com
                                                 # the token was minted for AWS STS, not another audience
  StringLike:
    token.actions.githubusercontent.com:sub: repo:Uranury@156892404/awsIaC@1460415923:environment:production
                                                 # only this repository (pinned by owner ID and repo ID),
                                                 # and only jobs that run in the "production" environment
```

The repository was created after 15 July 2026, so GitHub uses the immutable
subject format with numeric IDs (`gh api repos/Uranury/awsIaC/actions/oidc/customization/sub`
returns `"use_immutable_subject": true`). A repository deleted and re-created
under the same name gets a new ID and can't assume the role. Because the
environment only accepts deployments from `master`, a workflow on another
branch can't get a `production` token either.

### Permissions: two roles

| Role | Assumed by | Can do |
|---|---|---|
| `DeployRole` | GitHub Actions (OIDC) | create/execute change sets on `sis3-prod` **only with** the service role, push and describe images in the stack's ECR repository, read the ECS service and its task definition |
| `CloudFormationExecutionRole` | CloudFormation (`--role-arn`) | create, update and delete the resources in `template.yaml`, scoped to names starting with `sis3-prod-` (roles, queues, topic, table, log groups, function, repository, cluster, service), security groups in the app's VPC, and load balancers in this account and region |

Trade-off: the pipeline can't touch anything outside its own stack, but
whoever can push to `master` can change `template.yaml`, and the service role
can create IAM roles named `sis3-prod-*` with any inline policy. Branch
protection on `master` is what guards that. The ALB and target group are
scoped to the account and region only, because CloudFormation truncates their
generated names (for example `sis3-a-LoadB-1h287baxwVLv`), so a name prefix
can't match them reliably.

CloudFormation keeps using the service role for every later operation on the
stack, including `./teardown.sh sis3-prod`. So delete `sis3-prod` **before** the
bootstrap stack.

### One-time bootstrap (admin credentials, run locally)

```bash
export AWS_REGION=eu-north-1 AWS_PAGER=""

# 1. Is there already a GitHub OIDC provider? (one per account)
aws iam list-open-id-connect-providers \
  --query "OpenIDConnectProviderList[?ends_with(Arn, 'token.actions.githubusercontent.com')]"
# empty list -> CreateOidcProvider=true, otherwise false

# 2. Deploy the bootstrap stack (never from the pipeline)
VPC_ID=$(aws ec2 describe-vpcs --filters Name=is-default,Values=true --query 'Vpcs[0].VpcId' --output text)
aws cloudformation deploy \
  --stack-name github-oidc-sis3 \
  --template-file infra/github-oidc.yaml \
  --capabilities CAPABILITY_IAM \
  --parameter-overrides CreateOidcProvider=true VpcId="$VPC_ID"

aws cloudformation describe-stacks --stack-name github-oidc-sis3 \
  --query 'Stacks[0].Outputs[].[OutputKey,OutputValue]' --output table
```

### GitHub settings

```bash
REPO=Uranury/awsIaC
out() { aws cloudformation describe-stacks --stack-name github-oidc-sis3 \
  --query "Stacks[0].Outputs[?OutputKey=='$1'].OutputValue" --output text; }

# Environment "production": no reviewers, deployments only from master
gh api -X PUT "repos/$REPO/environments/production" --input - <<'JSON'
{"deployment_branch_policy": {"protected_branches": false, "custom_branch_policies": true}}
JSON
gh api -X POST "repos/$REPO/environments/production/deployment-branch-policies" \
  -f name=master -f type=branch

# Environment variables (none of these is a secret)
gh variable set DEPLOY_ROLE_ARN --env production --repo "$REPO" --body "$(out DeployRoleArn)"
gh variable set CFN_ROLE_ARN    --env production --repo "$REPO" --body "$(out CloudFormationExecutionRoleArn)"
gh variable set AWS_REGION      --env production --repo "$REPO" --body eu-north-1
gh variable set STACK_NAME      --env production --repo "$REPO" --body sis3-prod
gh variable set VPC_ID          --env production --repo "$REPO" --body vpc-068ea30a35f8def3b
gh variable set SUBNET_IDS      --env production --repo "$REPO" \
  --body subnet-0d39664bbb3ef6f82,subnet-0f66983209ff26a31,subnet-0ba695f70732878ca

gh variable list --env production --repo "$REPO"
```

### Verify

1. *Actions → deploy*: the run triggered by the push is green. The job summary
   and the last step print the task definition ARN and the image tag `service-<commit SHA>`.
2. The same from the CLI:
   ```bash
   SHA=$(git rev-parse HEAD)
   CLUSTER=$(aws cloudformation describe-stacks --stack-name sis3-prod --query "Stacks[0].Outputs[?OutputKey=='ClusterName'].OutputValue" --output text)
   SERVICE=$(aws cloudformation describe-stacks --stack-name sis3-prod --query "Stacks[0].Outputs[?OutputKey=='ServiceName'].OutputValue" --output text)
   TD=$(aws ecs describe-services --cluster "$CLUSTER" --services "$SERVICE" --query 'services[0].taskDefinition' --output text)
   aws ecs describe-task-definition --task-definition "$TD" --query 'taskDefinition.[taskDefinitionArn,containerDefinitions[0].image]' --output text
   # ...:task-definition/sis3-prod-TaskDefinition-...:N   ...:service-<SHA>
   ```
3. The role was assumed through OIDC, not with keys (CloudTrail, may take a few minutes):
   ```bash
   aws cloudtrail lookup-events --lookup-attributes AttributeKey=EventName,AttributeValue=AssumeRoleWithWebIdentity \
     --max-results 5 --query 'Events[].[EventTime,Username]' --output text
   ```
4. `gh secret list --repo Uranury/awsIaC` shows no AWS keys.
