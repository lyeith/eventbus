package messaging

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSNSRegistrationSubscribeDuringEndpointValidation(t *testing.T) {
	b := newTestBroker()
	old := b.CreateTopic("registration")
	app := mobileTestApplication(t, b, "registration", nil)
	endpoint := mobileTestEndpoint(t, b, app, "device")

	// GetTopic takes a read lock. The first writer is application endpoint
	// validation entering snsState, so it has already selected the old topic.
	state := b.snsState()
	state.mu.Lock()
	b.mu.RLock()
	var sub *Subscription
	var err error
	var wg sync.WaitGroup
	wg.Go(func() { sub, err = b.Subscribe(old.arn, "application", endpoint, nil) })
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for ctx.Err() == nil && b.mu.TryRLock() {
		b.mu.RUnlock()
		runtime.Gosched()
	}
	b.mu.RUnlock()

	// Keep validation blocked on the mobile state until the ARN is reused.
	deletion := b.deleteTopic(old)
	replacement := b.CreateTopic(old.name)
	state.mu.Unlock()
	wg.Wait()
	require.NoError(t, ctx.Err())
	require.Nil(t, deletion)
	require.NotSame(t, old, replacement)
	live, listErr := b.ListSubscriptionsByTopic(replacement.arn)
	require.NoError(t, listErr)
	assert.Empty(t, live)
	assert.Nil(t, sub)
	mobileTestErrorCode(t, err, "NotFound")
}

type snsBatchRegistrationWriter struct {
	*httptest.ResponseRecorder
	onRequestID func()
}

func (w *snsBatchRegistrationWriter) Header() http.Header {
	w.onRequestID()
	return w.ResponseRecorder.Header()
}

func TestSNSRegistrationPublishBatchUsesOneTopic(t *testing.T) {
	b := newTestBroker()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, b.CloseSNSDeliveries(ctx))
	})
	old := b.CreateTopic("registration")
	q := b.CreateQueue("replaced", 0, 0)
	// The request ID is read while parsing entries. Each message fits the
	// replacement's limit, but the aggregate only fits the original topic.
	w := &snsBatchRegistrationWriter{httptest.NewRecorder(), sync.OnceFunc(func() {
		require.Nil(t, b.deleteTopic(old))
		replacement, err := b.CreateTopicWithAttributes(old.name, map[string]string{"MaximumMessageSize": "1024"}, nil, "")
		require.NoError(t, err)
		_, err = b.Subscribe(replacement.arn, "sqs", q.arn, nil)
		require.NoError(t, err)
	})}
	r := httptest.NewRequest(http.MethodPost, "/", nil)
	r.Form = url.Values{
		"TopicArn":                                    {old.arn},
		"PublishBatchRequestEntries.member.1.Id":      {"one"},
		"PublishBatchRequestEntries.member.1.Message": {strings.Repeat("a", 600)},
		"PublishBatchRequestEntries.member.2.Id":      {"two"},
		"PublishBatchRequestEntries.member.2.Message": {strings.Repeat("b", 600)},
	}
	NewHandler(b).handleSNSPublishBatch(w, r)
	require.NotSame(t, old, b.GetTopic(old.arn))
	waiting, active := b.QueueDepth(q)
	assert.Zero(t, waiting+active)
	assert.Equal(t, http.StatusNotFound, w.Code)
	assert.Contains(t, w.Body.String(), "<Code>NotFound</Code>")
	assert.NotContains(t, w.Body.String(), "<MessageId>")
}

func TestSNSRegistrationPublishAndControlRejectRetiredTopics(t *testing.T) {
	b := newTestBroker()
	old := b.CreateTopic("registration")
	selected := *b.GetTopic(old.arn)
	q := b.CreateQueue("destination", 0, 0)
	_, err := b.Subscribe(old.ARN(), "sqs", q.ARN(), nil)
	require.NoError(t, err)
	subs, err := b.listSubscriptions(&selected)
	require.NoError(t, err)
	require.Len(t, subs, 1)

	reject := func(broker *Broker) {
		t.Helper()
		entries := []snsPublishEntry{{input: SNSPublishInput{Message: "stale"}}}
		mobileTestErrorCode(t, broker.publishTopic(&selected, entries), "NotFound")
		subs, err := broker.listSubscriptions(&selected)
		mobileTestErrorCode(t, err, "NotFound")
		require.Empty(t, subs)
		require.Nil(t, broker.deleteTopic(&selected)) // Idempotent.
	}
	other := newTestBroker()
	foreign := other.CreateTopic(old.Name())
	reject(other)
	require.Same(t, foreign, other.GetTopic(old.ARN()))
	require.Same(t, old, b.GetTopic(old.ARN()))
	require.Nil(t, b.deleteTopic(old))

	// Publication and control can both resume after selection, either
	// before or after another topic has claimed the same ARN.
	reject(b)
	replacement := b.CreateTopic(old.name)
	require.NotSame(t, old, replacement)
	_, err = b.Subscribe(replacement.ARN(), "sqs", q.ARN(), nil)
	require.NoError(t, err)
	reject(b)
	require.Same(t, replacement, b.GetTopic(old.ARN()))
	require.Empty(t, b.ReceiveMessages(q, 1, 0))
}
