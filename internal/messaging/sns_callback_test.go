package messaging

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A reentrant operation must finish before its caller returns. On a
// regression let publication release its lock, then join the blocked call.
func checkSNSCallback(t *testing.T, operation func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		operation()
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Cleanup(func() { <-done })
		t.Error("SNS integration waited on its own topic lock")
	}
}

type inspectingFirehose struct {
	t     *testing.T
	b     *Broker
	topic string
	calls int
}

func (f *inspectingFirehose) PutFirehoseRecord(_ context.Context, arn string, _ []byte) (string, error) {
	f.calls++
	checkSNSCallback(f.t, func() {
		subs, err := f.b.ListSubscriptionsByTopic(f.topic)
		if assert.NoError(f.t, err) && assert.Len(f.t, subs, 1) {
			assert.Equal(f.t, arn, subs[0].Endpoint)
		}
	})
	return "accepted", nil
}

func TestSNSFirehoseCanReadTopicDuringDelivery(t *testing.T) {
	for _, action := range []string{"Publish", "PublishBatch"} {
		t.Run(action, func(t *testing.T) {
			b := newTestBroker()
			topic := b.CreateTopic("inspect")
			delivery := &inspectingFirehose{t: t, b: b, topic: topic.ARN()}
			b.SetFirehoseDelivery(delivery)
			_, err := b.subscribeSNS(topic.ARN(), "firehose", "arn:aws:firehose:us-east-1:000000000000:deliverystream/inspect",
				map[string]string{"SubscriptionRoleArn": "arn:aws:iam::000000000000:role/sns-firehose"}, "")
			require.NoError(t, err)
			r := httptest.NewRequest(http.MethodPost, "/", nil)
			r.Form = url.Values{"TopicArn": {topic.ARN()}}
			if action == "Publish" {
				r.Form.Set("Message", "one")
			} else {
				r.Form.Set("PublishBatchRequestEntries.member.1.Id", "first")
				r.Form.Set("PublishBatchRequestEntries.member.1.Message", "one")
			}
			w := httptest.NewRecorder()
			NewHandler(b).ServeQuery(w, r, action)
			require.NoError(t, b.CloseSNSDeliveries(t.Context()))
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			require.Equal(t, 1, delivery.calls)
		})
	}
}

func TestSNSSubscriptionSnapshotCannotChangeLiveFilter(t *testing.T) {
	for _, source := range []string{"Subscribe", "ListSubscriptionsByTopic"} {
		t.Run(source, func(t *testing.T) {
			b := newTestBroker()
			topic := b.CreateTopic("filtered")
			q := b.CreateQueue("filtered", 0, 0)
			filter := &FilterPolicy{Attributes: map[string][]string{"kind": {"allowed"}}}
			sub, err := b.Subscribe(topic.ARN(), "sqs", q.ARN(), filter)
			require.NoError(t, err)
			if source == "ListSubscriptionsByTopic" {
				list, err := b.ListSubscriptionsByTopic(topic.ARN())
				require.NoError(t, err)
				require.Len(t, list, 1)
				sub = list[0]
			}
			require.NotNil(t, sub.FilterPolicy)
			require.Equal(t, filter.Attributes, sub.FilterPolicy.Attributes)
			sub.FilterPolicy.Attributes["kind"][0] = "changed"
			sub.FilterPolicy.Attributes["extra"] = []string{"changed"}
			live, err := b.ListSubscriptionsByTopic(topic.ARN())
			require.NoError(t, err)
			require.Len(t, live, 1)
			assert.Equal(t, filter.Attributes, live[0].FilterPolicy.Attributes)

			*sub.FilterPolicy = FilterPolicy{}
			for _, kind := range []string{"blocked", "allowed"} {
				_, err := b.Publish(topic.ARN(), kind, map[string]MessageAttribute{"kind": {DataType: "String", StringValue: kind}})
				require.NoError(t, err)
			}
			require.NoError(t, b.CloseSNSDeliveries(t.Context()))
			got := b.ReceiveMessages(q, 2, 0)
			require.Len(t, got, 1)
			require.Contains(t, got[0].Body, "allowed")
		})
	}
}

type planningLambda struct {
	snsTestLambdaDelivery
	onValidate func()
}

func (f *planningLambda) ValidateLambdaTarget(context.Context, string) error {
	if f.onValidate != nil {
		f.onValidate()
		f.onValidate = nil
	}
	return nil
}

func TestSNSRegistrationChecksOriginalTopicAtIntent(t *testing.T) {
	b := newTestBroker()
	var capture bytes.Buffer
	b.SetSNSCapture(NewSNSCapture(&capture))
	original := b.CreateTopic("during-planning")
	q := b.CreateQueue("during-planning", 0, 0)
	delivery := &planningLambda{onValidate: func() {
		checkSNSCallback(t, func() {
			assert.Nil(t, b.deleteTopic(original))
			replacement := b.CreateTopic(original.Name())
			_, err := b.Subscribe(replacement.ARN(), "sqs", q.ARN(), nil)
			assert.NoError(t, err)
		})
	}}
	b.SetLambdaDelivery(delivery)
	_, err := b.Subscribe(original.ARN(), "lambda", snsTestLambdaARN, nil)
	require.NoError(t, err)
	_, err = b.Publish(original.ARN(), "refuse", nil)
	mobileTestErrorCode(t, err, "NotFound")
	require.Empty(t, capture.String())
	require.Empty(t, delivery.admitted)
	require.True(t, b.SNSDeliveriesIdle(), "refusal must release reserved delivery capacity")
	_, err = b.Publish(original.ARN(), "fresh", nil)
	require.NoError(t, err)
	require.NoError(t, b.CloseSNSDeliveries(t.Context()))
	messages := b.ReceiveMessages(q, 2, 0)
	require.Len(t, messages, 1)
	require.Contains(t, messages[0].Body, "fresh")
}

func TestSNSRegistrationBatchKeepsSelectedRoutes(t *testing.T) {
	b := newTestBroker()
	topic := b.CreateTopic("batch-routes")
	q := b.CreateQueue("batch-routes", 0, 0)
	delivery := &planningLambda{}
	b.SetLambdaDelivery(delivery)
	_, err := b.Subscribe(topic.ARN(), "lambda", snsTestLambdaARN, nil)
	require.NoError(t, err)
	sub, err := b.Subscribe(topic.ARN(), "sqs", q.ARN(), nil)
	require.NoError(t, err)
	// Lambda validation occurs after route selection but before SQS
	// filtering. The change applies to the next request, even for a batch.
	delivery.onValidate = func() {
		checkSNSCallback(t, func() {
			r := httptest.NewRequest(http.MethodPost, "/", nil)
			r.Form = url.Values{"SubscriptionArn": {sub.ARN}, "AttributeName": {"FilterPolicy"}, "AttributeValue": {`{"kind":["accepted"]}`}}
			_, err := NewHandler(b).subscriptionControl(r, "SetSubscriptionAttributes", "change-filter")
			assert.NoError(t, err)
		})
	}
	entries := []snsPublishEntry{
		{batchID: "a", input: SNSPublishInput{Operation: "PublishBatch", Message: "first"}},
		{batchID: "b", input: SNSPublishInput{Operation: "PublishBatch", Message: "second"}},
	}
	require.NoError(t, b.publishTopic(topic, entries))
	require.NoError(t, entries[0].err)
	require.NoError(t, entries[1].err)
	_, err = b.Publish(topic.ARN(), "filtered", nil)
	require.NoError(t, err)
	require.NoError(t, b.CloseSNSDeliveries(t.Context()))
	messages := b.ReceiveMessages(q, 3, 0)
	require.Len(t, messages, 2)
	for i := range entries {
		assert.Contains(t, messages[i].Body, entries[i].result.MessageID)
	}
}
