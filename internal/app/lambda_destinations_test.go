package app

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	lambdaservice "github.com/lyeith/eventbus/internal/lambda"
	"github.com/lyeith/eventbus/internal/messaging"
	"github.com/stretchr/testify/require"
)

func TestLambdaDestinationRequiresWholePutEventsReply(t *testing.T) {
	const bus = "arn:aws:events:us-east-1:000000000000:event-bus/default"
	const success = `{"FailedEntryCount":0,"Entries":[{"EventId":"ok"}]}`
	atLimit := success + strings.Repeat(" ", (64<<10)-len(success))
	for _, tc := range []struct {
		name, reply string
		accepted    bool
	}{
		{"single reply", success, true},
		{"64 KiB", atLimit, true},
		{"one extra byte", atLimit + " ", false},
		{"trailing garbage", success + "!", false},
		{"second reply", success + success, false},
		{"conflicting error", `{"FailedEntryCount":0,"Entries":[{"EventId":"ok","ErrorCode":"InternalFailure"}]}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = io.WriteString(w, tc.reply)
			}))
			defer peer.Close()
			endpoint, err := fixtureHTTPURL(peer.URL)
			require.NoError(t, err)
			sink := lambdaDestinations{eventsEndpoint: endpoint, client: peer.Client(), region: "us-east-1"}
			err = sink.DeliverAsyncDestination(t.Context(), bus, lambdaservice.AsyncInvocationRecord{})
			if tc.accepted {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, unavailableAsyncDestination)
			}
		})
	}
}

func TestLambdaDestinationResolvesQueueAtDelivery(t *testing.T) {
	broker := messaging.NewBroker("us-east-1", "000000000000", 0)
	destinations := lambdaDestinations{broker: broker}
	queue := broker.CreateQueue("results", 0, 0)
	record := lambdaservice.AsyncInvocationRecord{
		Version:        "1.0",
		RequestContext: lambdaservice.AsyncRequestContext{Condition: "Success", RequestID: "completed"},
		RequestPayload: json.RawMessage(`{"job":42}`),
	}
	require.NoError(t, destinations.ValidateAsyncDestination(queue.ARN(), false))
	// Delete after this delivery resolves, before it dispatches the record.
	target, err := destinations.resolve(queue.ARN(), false)
	require.NoError(t, err)
	require.True(t, broker.DeleteQueue(queue))
	require.ErrorIs(t, destinations.DeliverAsyncDestination(t.Context(), queue.ARN(), record), messaging.ErrQueueUnavailable)

	replacement := broker.CreateQueue(queue.Name(), 0, 0)
	require.Equal(t, queue.ARN(), replacement.ARN())
	require.Error(t, destinations.deliverResolved(t.Context(), target, record))
	require.Empty(t, broker.ReceiveMessages(replacement, 1, 0))

	// The next delivery resolves independently and can use the new queue.
	require.NoError(t, destinations.DeliverAsyncDestination(t.Context(), queue.ARN(), record))
	messages := broker.ReceiveMessages(replacement, 2, 0)
	require.Len(t, messages, 1)
	want, err := json.Marshal(record)
	require.NoError(t, err)
	require.JSONEq(t, string(want), messages[0].Body)

	fifo := broker.CreateQueue("results.fifo", 0, 0)
	require.ErrorIs(t, destinations.ValidateAsyncDestination(fifo.ARN(), false), unavailableAsyncDestination)
	require.ErrorIs(t, destinations.DeliverAsyncDestination(t.Context(), fifo.ARN(), record), unavailableAsyncDestination)
}
