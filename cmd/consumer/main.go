// Command consumer is the Lambda function behind the SQS event source mapping.
//
// SQS delivers at least once, so the same OrderPlaced event can arrive more
// than once. The consumer makes processing idempotent with the dedupe table:
//
//  1. Claim the eventId with a conditional PutItem (status IN_PROGRESS + lease).
//     If the row is already COMPLETED the message is a duplicate: skip it.
//     If another worker holds a live lease: report failure, SQS retries later.
//  2. Do the work (here: record the order on the same row).
//  3. Mark the row COMPLETED.
//
// On failure the claim is released and only that message is reported back
// (ReportBatchItemFailures). After maxReceiveCount failed receives SQS moves
// it to the dead-letter queue.
//
// Observability (Practice 8):
//   - Every log line is JSON (slog) and carries the correlationId that the API
//     put in the SNS message attributes, plus eventId/orderId; failures carry
//     an errorType, so Logs Insights can count errors by type.
//   - Once per batch the function writes one CloudWatch Embedded Metric Format
//     (EMF) line: OrdersProcessed, DuplicatesSkipped and OrdersFailed in the
//     CourseProject/Orders namespace, dimension Stack. CloudWatch Logs turns it
//     into metrics; no PutMetricData call or permission is needed.
//   - The DynamoDB client is instrumented with the X-Ray SDK, so each call is a
//     subsegment of the Lambda's trace (Active tracing is set in the template).
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-lambda-go/lambda"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-xray-sdk-go/v2/instrumentation/awsv2"
)

const (
	inProgress = "IN_PROGRESS"
	completed  = "COMPLETED"

	// Longer than the queue's retention, so a late duplicate always finds its row.
	dedupeTTL = 7 * 24 * time.Hour
	// Equal to the function timeout: a crashed worker's claim frees itself after this.
	claimLease = 30 * time.Second

	// One namespace per application; the only dimension is the stack name,
	// so each deployed stack is one small set of series.
	metricNamespace = "CourseProject/Orders"
)

type orderPlaced struct {
	EventID         string  `json:"eventId"`
	OrderID         string  `json:"orderId"`
	Amount          float64 `json:"amount"`
	Customer        string  `json:"customer"`
	SimulateFailure bool    `json:"simulateFailure"`
}

// Each failure has a type, logged as errorType (Logs Insights groups by it).
var (
	errInFlight  = errors.New("event is being processed by another worker")
	errBadInput  = errors.New("bad message")
	errSimulated = errors.New("simulated failure")
	errStore     = errors.New("dedupe table")
)

func errorType(err error) string {
	switch {
	case errors.Is(err, errInFlight):
		return "InFlight"
	case errors.Is(err, errBadInput):
		return "BadMessage"
	case errors.Is(err, errSimulated):
		return "SimulatedFailure"
	case errors.Is(err, errStore):
		return "DynamoDBError"
	default:
		return "Unknown"
	}
}

// outcome of one message, counted into the batch's EMF metrics.
type outcome int

const (
	outProcessed outcome = iota
	outDuplicate
	outFailed
)

// dedupeStore is the part of the DynamoDB client the consumer uses; tests replace it with a fake.
type dedupeStore interface {
	PutItem(ctx context.Context, in *dynamodb.PutItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error)
	UpdateItem(ctx context.Context, in *dynamodb.UpdateItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error)
	DeleteItem(ctx context.Context, in *dynamodb.DeleteItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.DeleteItemOutput, error)
}

type consumer struct {
	db      dedupeStore
	table   string
	log     *slog.Logger
	metrics io.Writer // EMF lines (stdout in Lambda)
	stack   string    // value of the Stack dimension
}

func main() {
	cfg, err := config.LoadDefaultConfig(context.Background())
	if err != nil {
		panic(err)
	}
	table := os.Getenv("DEDUPE_TABLE")
	if table == "" {
		panic("DEDUPE_TABLE is not set")
	}
	// Each DynamoDB call becomes an X-Ray subsegment of the invocation.
	awsv2.AWSV2Instrumentor(&cfg.APIOptions)
	c := &consumer{
		db:      dynamodb.NewFromConfig(cfg),
		table:   table,
		log:     slog.New(slog.NewJSONHandler(os.Stdout, nil)),
		metrics: os.Stdout,
		stack:   os.Getenv("STACK_NAME"),
	}
	lambda.Start(c.handle)
}

func (c *consumer) handle(ctx context.Context, batch events.SQSEvent) (events.SQSEventResponse, error) {
	start := time.Now()
	var resp events.SQSEventResponse
	counts := map[outcome]int{}
	for _, msg := range batch.Records {
		log := c.log.With("messageId", msg.MessageId, "correlationId", correlationID(msg))
		out, err := c.process(ctx, log, msg)
		counts[out]++
		if err != nil {
			log.Error("message failed", "errorType", errorType(err),
				"receiveCount", msg.Attributes["ApproximateReceiveCount"], "error", err.Error())
			resp.BatchItemFailures = append(resp.BatchItemFailures,
				events.SQSBatchItemFailure{ItemIdentifier: msg.MessageId})
		}
	}
	durationMs := time.Since(start).Milliseconds()
	c.log.Info("batch done", "size", len(batch.Records), "failed", len(resp.BatchItemFailures), "durationMs", durationMs)
	c.emitMetrics(counts, len(batch.Records), durationMs)
	return resp, nil
}

// correlationID is the ID the API put in the SNS message attributes; with raw
// delivery SNS passes it on as an SQS message attribute.
func correlationID(msg events.SQSMessage) string {
	if a, ok := msg.MessageAttributes["correlationId"]; ok && a.StringValue != nil {
		return *a.StringValue
	}
	return ""
}

func (c *consumer) process(ctx context.Context, log *slog.Logger, msg events.SQSMessage) (outcome, error) {
	var ev orderPlaced
	if err := json.Unmarshal([]byte(msg.Body), &ev); err != nil {
		return outFailed, fmt.Errorf("%w: invalid json: %v", errBadInput, err)
	}
	if ev.EventID == "" || ev.OrderID == "" {
		return outFailed, fmt.Errorf("%w: eventId and orderId are required", errBadInput)
	}
	log = log.With("eventId", ev.EventID, "orderId", ev.OrderID)

	claimed, err := c.claim(ctx, ev.EventID)
	if err != nil {
		return outFailed, err
	}
	if !claimed {
		log.Info("duplicate skipped")
		return outDuplicate, nil
	}

	if ev.SimulateFailure {
		if err := c.release(ctx, ev.EventID); err != nil {
			log.Error("release failed", "errorType", "DynamoDBError", "error", err.Error())
		}
		return outFailed, errSimulated
	}

	if err := c.complete(ctx, ev); err != nil {
		return outFailed, fmt.Errorf("%w: complete: %v", errStore, err)
	}
	log.Info("processed", "amount", ev.Amount)
	return outProcessed, nil
}

// emitMetrics writes one EMF line for the batch. The three counts are always
// present (zeros included), so a Sum over a period is the real number.
func (c *consumer) emitMetrics(counts map[outcome]int, size int, durationMs int64) {
	if c.metrics == nil {
		return
	}
	line := map[string]any{
		"_aws": map[string]any{
			"Timestamp": time.Now().UnixMilli(),
			"CloudWatchMetrics": []map[string]any{{
				"Namespace":  metricNamespace,
				"Dimensions": [][]string{{"Stack"}},
				"Metrics": []map[string]string{
					{"Name": "OrdersProcessed", "Unit": "Count"},
					{"Name": "DuplicatesSkipped", "Unit": "Count"},
					{"Name": "OrdersFailed", "Unit": "Count"},
				},
			}},
		},
		"Stack":             c.stack,
		"msg":               "batch metrics",
		"OrdersProcessed":   counts[outProcessed],
		"DuplicatesSkipped": counts[outDuplicate],
		"OrdersFailed":      counts[outFailed],
		"batchSize":         size,
		"durationMs":        durationMs,
	}
	b, _ := json.Marshal(line)
	c.metrics.Write(append(b, '\n'))
}

// claim returns true if this worker now owns the event, false if the event was
// already completed, and errInFlight if another worker holds a live lease.
func (c *consumer) claim(ctx context.Context, eventID string) (bool, error) {
	now := time.Now()
	_, err := c.db.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(c.table),
		Item: map[string]types.AttributeValue{
			"eventId":     s(eventID),
			"status":      s(inProgress),
			"lockedUntil": n(now.Add(claimLease).Unix()),
			"expiresAt":   n(now.Add(dedupeTTL).Unix()),
		},
		ConditionExpression:      aws.String("attribute_not_exists(eventId) OR (#st = :inprog AND lockedUntil < :now)"),
		ExpressionAttributeNames: map[string]string{"#st": "status"},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":inprog": s(inProgress),
			":now":    n(now.Unix()),
		},
		ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
	})
	if err == nil {
		return true, nil
	}
	var ccf *types.ConditionalCheckFailedException
	if !errors.As(err, &ccf) {
		return false, fmt.Errorf("%w: claim: %v", errStore, err)
	}
	if st, ok := ccf.Item["status"].(*types.AttributeValueMemberS); ok && st.Value == completed {
		return false, nil
	}
	return false, errInFlight
}

// complete records the order on the dedupe row and marks it COMPLETED.
func (c *consumer) complete(ctx context.Context, ev orderPlaced) error {
	_, err := c.db.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:                aws.String(c.table),
		Key:                      map[string]types.AttributeValue{"eventId": s(ev.EventID)},
		UpdateExpression:         aws.String("SET #st = :done, orderId = :oid, amount = :amt, customer = :cus, processedAt = :at REMOVE lockedUntil"),
		ExpressionAttributeNames: map[string]string{"#st": "status"},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":done": s(completed),
			":oid":  s(ev.OrderID),
			":amt":  &types.AttributeValueMemberN{Value: strconv.FormatFloat(ev.Amount, 'f', -1, 64)},
			":cus":  s(ev.Customer),
			":at":   s(time.Now().UTC().Format(time.RFC3339)),
		},
	})
	return err
}

func (c *consumer) release(ctx context.Context, eventID string) error {
	_, err := c.db.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName:                 aws.String(c.table),
		Key:                       map[string]types.AttributeValue{"eventId": s(eventID)},
		ConditionExpression:       aws.String("#st = :inprog"),
		ExpressionAttributeNames:  map[string]string{"#st": "status"},
		ExpressionAttributeValues: map[string]types.AttributeValue{":inprog": s(inProgress)},
	})
	return err
}

func s(v string) types.AttributeValue { return &types.AttributeValueMemberS{Value: v} }
func n(v int64) types.AttributeValue {
	return &types.AttributeValueMemberN{Value: strconv.FormatInt(v, 10)}
}
