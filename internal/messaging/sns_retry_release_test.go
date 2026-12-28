package messaging

import (
	"context"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lyeith/eventbus/internal/devactivity"
	"github.com/stretchr/testify/require"
)

type interruptedSNSActivity struct{ releases atomic.Int32 }

func (a *interruptedSNSActivity) BeginActivity(string, string) (*devactivity.Lease, error) {
	return devactivity.NewLease(func(error) {
		if a.releases.Add(1) == 1 {
			runtime.Goexit()
		}
	}), nil
}

func TestSNSInterruptedReleaseStillDeliversReservedSiblings(t *testing.T) {
	b := newTestBroker()
	activity := &interruptedSNSActivity{}
	require.NoError(t, b.SetSNSRetryOptions(SNSRetryOptions{Activity: activity}))
	topic := b.CreateTopic("release-siblings")
	queues := []*Queue{b.CreateQueue("first", 0, 0), b.CreateQueue("second", 0, 0)}
	for _, q := range queues {
		_, err := b.Subscribe(topic.ARN(), "sqs", q.ARN(), nil)
		require.NoError(t, err)
	}
	// An exiting observer must not abort the publisher or the next delivery.
	published := make(chan error, 1)
	go func() {
		defer close(published)
		_, err := b.Publish(topic.ARN(), "accepted", nil)
		published <- err
	}()
	err, returned := <-published
	require.True(t, returned, "observer terminated publisher")
	require.NoError(t, err)
	require.EqualValues(t, 2, activity.releases.Load())
	for _, q := range queues {
		require.Len(t, b.ReceiveMessages(q, 2, 0), 1)
	}
	require.True(t, b.SNSDeliveriesIdle())
	require.ErrorContains(t, b.CloseSNSDeliveries(t.Context()), "interrupted")
}

func TestSNSInterruptedRetryReleaseRetainsCaptureFailure(t *testing.T) {
	b := newTestBroker()
	activity := &interruptedSNSActivity{}
	require.NoError(t, b.SetSNSRetryOptions(SNSRetryOptions{Activity: activity}))
	b.SetSNSCapture(NewSNSCapture(&snsAcceptedThenFailWriter{}))
	var calls atomic.Int32
	b.SetLambdaDelivery(snsRetryLambda{invoke: func(context.Context, []byte) (string, error) {
		if calls.Add(1) == 1 {
			return "", retryableSNSFixtureError{}
		}
		return "accepted", nil
	}})
	topic := b.CreateTopic("release-retry")
	_, err := b.Subscribe(topic.ARN(), "lambda", snsTestLambdaARN, nil)
	require.NoError(t, err)
	_, err = b.Publish(topic.ARN(), "accepted", nil)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	err = b.DrainSNSDeliveries(ctx)
	require.ErrorContains(t, err, "outcome disk failure")
	require.ErrorContains(t, err, "interrupted")
	require.True(t, b.SNSDeliveriesIdle())
	require.EqualValues(t, 1, activity.releases.Load())
	require.EqualValues(t, 2, calls.Load())
	require.ErrorContains(t, b.CloseSNSDeliveries(t.Context()), "outcome disk failure")
}
