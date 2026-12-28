package messaging

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSQSReceiveAttemptRejectsModifiedBatchAtomically(t *testing.T) {
	for _, change := range []string{"same deadline", "release", "delete", "move"} {
		t.Run(change, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				broker := newTestBroker()
				queue := receiptQueue(t, broker, "modified.fifo")
				queuePerformanceRegressionSend(t, broker, queue, "first", "a", 0)
				queuePerformanceRegressionSend(t, broker, queue, "second", "b", 0)
				original, failure := broker.receiveSQS(t.Context(), queue, 2, 0, nil, "original")
				require.Nil(t, failure)
				require.Len(t, original, 2)
				second := original[1]
				wantWaiting := 2
				switch change {
				case "same deadline":
					require.True(t, broker.ExtendMessageVisibility(queue, second.ReceiptHandle, time.Until(second.VisibleAt)))
				case "release":
					require.True(t, broker.ExtendMessageVisibility(queue, second.ReceiptHandle, 0))
				case "delete":
					require.True(t, broker.DeleteMessage(queue, second.ReceiptHandle))
					wantWaiting = 1
				case "move":
					require.True(t, broker.MoveMessage(queue, receiptQueue(t, broker, "target.fifo"), second.ReceiptHandle))
					wantWaiting = 1
				}

				// A failure on the second record must neither extend the first
				// lease nor restore it from the queue after natural expiry.
				retry := func() {
					t.Helper()
					longer := 3 * time.Minute
					batch, failure := broker.receiveSQS(t.Context(), queue, 2, 0, &longer, "original")
					require.NotNil(t, failure)
					require.Equal(t, "InvalidParameterValue", failure.Code)
					require.Empty(t, batch)
				}
				retry()
				time.Sleep(time.Until(original[0].VisibleAt))
				retry()
				waiting, active := broker.QueueDepth(queue)
				require.Equal(t, wantWaiting, waiting)
				require.Zero(t, active)
				next := broker.ReceiveMessages(queue, 2, 0)
				require.Len(t, next, wantWaiting)
				for i, message := range next {
					require.Equal(t, original[i].ID, message.ID)
					require.NotEqual(t, original[i].ReceiptHandle, message.ReceiptHandle)
					require.Equal(t, 2, message.ReceiveCount)
				}
			})
		})
	}
}

func TestSQSReceiveAttemptExpiresFiveMinutesAfterFirstReceive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		broker := newTestBroker()
		queue := receiptQueue(t, broker, "window.fifo")
		queuePerformanceRegressionSend(t, broker, queue, "first", "a", 0)
		second := queuePerformanceRegressionSend(t, broker, queue, "second", "b", 0)
		receive := func() *Message {
			t.Helper()
			batch, failure := broker.receiveSQS(t.Context(), queue, 1, 0, nil, "same-key")
			require.Nil(t, failure)
			require.Len(t, batch, 1)
			return batch[0]
		}
		first := receive()
		expires := time.Now().Add(5 * time.Minute)
		require.False(t, broker.ExtendMessageVisibility(queue, first.ReceiptHandle, 13*time.Hour), "a rejected change must leave the attempt reusable")
		time.Sleep(time.Until(first.VisibleAt))
		require.Equal(t, first.ReceiptHandle, receive().ReceiptHandle)
		time.Sleep(time.Until(expires) - time.Nanosecond)
		retry := receive()
		require.Equal(t, first.ReceiptHandle, retry.ReceiptHandle)
		require.Equal(t, 1, retry.ReceiveCount)

		// The prior retry renews visibility, but never the attempt window.
		time.Sleep(time.Nanosecond)
		fresh := receive()
		require.Equal(t, second.MessageID, fresh.ID)
		require.NotEqual(t, first.ReceiptHandle, fresh.ReceiptHandle)
		require.True(t, broker.DeleteMessage(queue, first.ReceiptHandle))
		require.Equal(t, fresh.ReceiptHandle, receive().ReceiptHandle)
	})
}

func TestSQSReceiveAttemptShorterVisibilityWakesLongPoll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		broker := newTestBroker()
		queue := receiptQueue(t, broker, "retry-wake.fifo")
		sent := queuePerformanceRegressionSend(t, broker, queue, "work", "a", 0)
		original, failure := broker.receiveSQS(t.Context(), queue, 1, 0, nil, "original")
		require.Nil(t, failure)
		require.Len(t, original, 1)

		// The peer is already waiting behind the original 60-second lease.
		peer := make(chan []*Message, 1)
		go func() { peer <- broker.ReceiveMessages(queue, 1, 20*time.Second) }()
		synctest.Wait()
		start := time.Now()
		shorter := time.Second
		replay, failure := broker.receiveSQS(t.Context(), queue, 1, 0, &shorter, "original")
		require.Nil(t, failure)
		require.Len(t, replay, 1)
		require.Equal(t, original[0].ReceiptHandle, replay[0].ReceiptHandle)

		next := <-peer
		require.Equal(t, shorter, time.Since(start), "the peer must reschedule its wakeup at the new visibility deadline")
		require.Len(t, next, 1)
		require.Equal(t, sent.MessageID, next[0].ID)
		require.NotEqual(t, original[0].ReceiptHandle, next[0].ReceiptHandle)
		require.Equal(t, 2, next[0].ReceiveCount)
	})
}
