package app

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/arn"
	"github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	lambdaservice "github.com/lyeith/eventbus/internal/lambda"
	"github.com/lyeith/eventbus/internal/messaging"
)

type lambdaDestinations struct {
	broker         *messaging.Broker
	functions      *lambdaservice.Service // Set at startup before the HTTP listener starts.
	storage        *lambdaDestinationS3
	eventsEndpoint *url.URL
	client         *http.Client
	region         string
}

var _ lambdaservice.AsyncDestinationSink = (*lambdaDestinations)(nil)
var bucketDestinationName = regexp.MustCompile("^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")
var eventBusDestinationName = regexp.MustCompile("^[A-Za-z0-9_.-]{1,256}$")
var unavailableAsyncDestination = errors.New("local asynchronous destination is unavailable")

// Resolve once per operation. Configuration remembers only the ARN. A delivery
// keeps the exact queue it found so deletion cannot redirect it to a new queue.
type asyncDestination struct {
	arn.ARN
	queue *messaging.Queue
}

func (d *lambdaDestinations) ValidateAsyncDestination(ref string, onFailure bool) error {
	target, err := d.resolve(ref, onFailure)
	if err != nil {
		return err
	}
	// Configuration has no publish or admission step to check the resource.
	switch target.Service {
	case "sns":
		if d.broker.GetTopic(ref) == nil {
			return unavailableAsyncDestination
		}
	case "lambda":
		return d.functions.ValidateTarget(ref, "")
	}
	return nil
}

func (d *lambdaDestinations) resolve(ref string, onFailure bool) (asyncDestination, error) {
	parsed, err := arn.Parse(ref)
	if err != nil {
		return asyncDestination{}, unavailableAsyncDestination
	}
	target := asyncDestination{ARN: parsed}
	switch target.Service {
	case "sqs":
		if !strings.HasSuffix(target.Resource, ".fifo") {
			target.queue = d.broker.GetQueueByARN(ref)
			if target.queue == nil {
				return asyncDestination{}, messaging.ErrQueueUnavailable
			}
			return target, nil
		}
	case "sns":
		if !strings.HasSuffix(target.Resource, ".fifo") {
			return target, nil
		}
	case "lambda":
		if d.functions != nil {
			return target, nil
		}
	case "s3":
		if onFailure && d.storage != nil && bucketDestinationName.MatchString(target.Resource) {
			return target, nil
		}
	case "events":
		name, ok := strings.CutPrefix(target.Resource, "event-bus/")
		if d.eventsEndpoint != nil && ok && eventBusDestinationName.MatchString(name) {
			return target, nil
		}
	}
	return asyncDestination{}, unavailableAsyncDestination
}

func (d *lambdaDestinations) DeliverAsyncDestination(ctx context.Context, ref string, record lambdaservice.AsyncInvocationRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	target, err := d.resolve(ref, record.RequestContext.Condition != "Success")
	if err != nil {
		return err
	}
	return d.deliverResolved(ctx, target, record)
}

func (d *lambdaDestinations) deliverResolved(ctx context.Context, target asyncDestination, record lambdaservice.AsyncInvocationRecord) error {
	payload, err := json.Marshal(record)
	if err != nil {
		return err
	}
	switch target.Service {
	case "sqs":
		_, err = d.broker.SendQueueMessage(target.queue, messaging.QueueMessageInput{Body: string(payload)})
	case "sns":
		_, err = d.broker.PublishSNS(messaging.SNSPublishInput{Operation: "Publish", TopicARN: target.String(),
			RequestID: record.RequestContext.RequestID, Message: string(payload)})
	case "lambda":
		_, err = admitLambdaTarget(ctx, d.functions, target.String(), payload)
	case "s3":
		err = d.storage.Put(ctx, target.Resource, record, payload)
	case "events":
		err = d.putEvents(ctx, target.String(), record, payload)
	default:
		err = unavailableAsyncDestination
	}
	return err
}

func (d *lambdaDestinations) putEvents(ctx context.Context, bus string, record lambdaservice.AsyncInvocationRecord, detail []byte) error {
	kind := "Lambda Function Invocation Result - Failure"
	if record.RequestContext.Condition == "Success" {
		kind = "Lambda Function Invocation Result - Success"
	}
	input, err := json.Marshal(map[string]any{"Entries": []any{map[string]any{
		"EventBusName": bus, "Time": float64(record.Timestamp.UnixMilli()) / 1000, "Source": "lambda",
		"DetailType": kind, "Resources": []string{record.RequestContext.FunctionARN, bus}, "Detail": string(detail),
	}}})
	if err != nil {
		return err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, d.eventsEndpoint.String(), bytes.NewReader(input))
	if err != nil {
		return unavailableAsyncDestination
	}
	request.Header.Set("Content-Type", "application/x-amz-json-1.1")
	request.Header.Set("X-Amz-Target", "AWSEvents.PutEvents")
	hash := sha256.Sum256(input)
	// The explicitly selected loopback peer receives fixed fixture credentials.
	if err := v4.NewSigner().SignHTTP(ctx, aws.Credentials{AccessKeyID: "eventbus-local", SecretAccessKey: "eventbus-local"}, request,
		hex.EncodeToString(hash[:]), "events", d.region, time.Now()); err != nil {
		return unavailableAsyncDestination
	}
	response, err := d.client.Do(request)
	if err != nil {
		return unavailableAsyncDestination
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return unavailableAsyncDestination
	}
	const maxReply = 64 << 10
	reply, err := io.ReadAll(io.LimitReader(response.Body, maxReply+1))
	if err != nil || len(reply) > maxReply {
		return unavailableAsyncDestination
	}
	var result struct {
		FailedEntryCount *int `json:"FailedEntryCount"`
		Entries          []struct {
			EventID                 string `json:"EventId"`
			ErrorCode, ErrorMessage string
		} `json:"Entries"`
	}
	if json.Unmarshal(reply, &result) != nil || result.FailedEntryCount == nil || *result.FailedEntryCount != 0 || len(result.Entries) != 1 {
		return unavailableAsyncDestination
	}
	if entry := result.Entries[0]; entry.EventID == "" || entry.ErrorCode != "" || entry.ErrorMessage != "" {
		return unavailableAsyncDestination
	}
	return nil
}
