package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/lyeith/eventbus/internal/devactivity"
	"github.com/stretchr/testify/require"
)

func TestSQSLambdaProjectionWireAndOwnedSnapshot(t *testing.T) {
	message := &Message{ID: "message", Body: "hello", ReceiptHandle: "lease", SentTimestamp: time.UnixMilli(1700000000123), FirstReceivedAt: time.UnixMilli(1700000000456), ReceiveCount: 3, SenderID: "sender", GroupID: "tenant", DeduplicationID: "dedup", SequenceNumber: "42", OriginalSourceARN: "arn:aws:sqs:eu-west-1:123456789012:source", Attributes: map[string]MessageAttribute{"text": {DataType: "String", StringValue: ""}, "binary": {DataType: "Binary.custom", BinaryValue: []byte{0, 1, 255}}}, SystemAttributes: map[string]MessageAttribute{"AWSTraceHeader": {DataType: "String", StringValue: "trace"}}}
	event := BuildSQSLambdaEvent([]*Message{message}, "arn:aws:sqs:eu-west-1:123456789012:queue.fifo")
	binary := message.Attributes["binary"]
	binary.BinaryValue[0] = 99
	message.Attributes["text"] = MessageAttribute{StringValue: "changed"}
	message.SystemAttributes["AWSTraceHeader"] = MessageAttribute{StringValue: "changed"}
	message.Body = "changed"
	payload, err := json.Marshal(event)
	require.NoError(t, err)
	require.JSONEq(t, `{"Records":[{"messageId":"message","receiptHandle":"lease","body":"hello","attributes":{"ApproximateReceiveCount":"3","SenderId":"sender","SentTimestamp":"1700000000123","ApproximateFirstReceiveTimestamp":"1700000000456","MessageGroupId":"tenant","MessageDeduplicationId":"dedup","SequenceNumber":"42","DeadLetterQueueSourceArn":"arn:aws:sqs:eu-west-1:123456789012:source","AWSTraceHeader":"trace"},"messageAttributes":{"text":{"dataType":"String","stringValue":"","stringListValues":[],"binaryListValues":[]},"binary":{"dataType":"Binary.custom","binaryValue":"AAH/","stringListValues":[],"binaryListValues":[]}},"md5OfBody":"5d41402abc4b2a76b9719d911017c592","eventSource":"aws:sqs","eventSourceARN":"arn:aws:sqs:eu-west-1:123456789012:queue.fifo","awsRegion":"eu-west-1"}]}`, string(payload))
	empty, err := json.Marshal(BuildSQSLambdaEvent(nil, ""))
	require.NoError(t, err)
	require.JSONEq(t, `{"Records":[]}`, string(empty))
}

func TestSQSBoundConsumptionCancellationOwnershipAndSettlement(t *testing.T) {
	broker := NewBroker("eu-west-1", "123456789012", 0)
	queue := broker.CreateQueue("bound", 30*time.Second, 4*24*time.Hour)
	other := NewBroker("eu-west-1", "123456789012", 0)
	_, err := other.QueueInfo(queue)
	require.ErrorIs(t, err, ErrQueueUnavailable)
	ctx, cancel := context.WithCancel(t.Context())
	result := make(chan error, 1)
	go func() { _, err := broker.ReceiveMessagesContext(ctx, queue, 1, 20*time.Second); result <- err }()
	cancel()
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("long poll was not canceled")
	}
	_, err = broker.ReceiveMessagesContext(t.Context(), queue, 11, 0)
	require.Error(t, err)
	_, err = broker.SendQueueMessage(queue, QueueMessageInput{Body: "message"})
	require.NoError(t, err)
	records, err := broker.ReceiveMessagesContext(t.Context(), queue, 1, 0)
	require.NoError(t, err)
	require.Len(t, records, 1)
	old := records[0].ReceiptHandle
	// No periodic prune has run: current settlement must itself reject expiration.
	state := lockTestQueue(t, broker, queue)
	state.inFlight[old].VisibleAt = time.Now().Add(-time.Second)
	state.unlock()
	require.False(t, broker.DeleteMessage(queue, old))
	records, err = broker.ReceiveMessagesContext(t.Context(), queue, 1, 0)
	require.NoError(t, err)
	require.Len(t, records, 1)
	require.NotEqual(t, old, records[0].ReceiptHandle)
	require.Equal(t, 2, records[0].ReceiveCount)
	require.False(t, broker.DeleteMessage(queue, old))
	require.True(t, broker.DeleteMessage(queue, records[0].ReceiptHandle))
	require.True(t, broker.DeleteQueue(queue))
	replacement := broker.CreateQueue("bound", 30*time.Second, 4*24*time.Hour)
	require.NotSame(t, queue, replacement)
	require.Equal(t, queue.arn, replacement.arn)
	_, err = broker.ReceiveMessagesContext(t.Context(), queue, 1, 0)
	require.True(t, errors.Is(err, ErrQueueUnavailable))
	_, err = broker.SendQueueMessage(replacement, QueueMessageInput{Body: "replacement"})
	require.NoError(t, err)
	waiting, flight := broker.QueueDepth(replacement)
	require.Equal(t, 1, waiting)
	require.Zero(t, flight)
}

type slowSQSCustody struct{ custodyActivity }

func (a *slowSQSCustody) BeginActivity(kind, id string) (*devactivity.Lease, error) {
	time.Sleep(2 * time.Second)
	return a.custodyActivity.BeginActivity(kind, id)
}

func TestSQSReceiveAccountsForMaintenanceTime(t *testing.T) {
	for _, ready := range []bool{false, true} {
		t.Run(map[bool]string{true: "lease", false: "poll"}[ready], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTestBroker()
				require.NoError(t, b.SetDevActivity(&slowSQSCustody{}))
				q := managementQueue(t, b, "poll")
				if ready {
					queuePerformanceRegressionSend(t, b, q, "ready", "", 0)
				}
				// An unrelated redrive runs on the same service turn. Only the
				// destination has a registered observer, so only that move waits.
				dest := managementQueue(t, b, "destination")
				dlq := managementQueue(t, b, "dlq")
				managementDLQ(t, b, dest, dlq)
				custodyRegister(t, b, dest)
				queuePerformanceRegressionSend(t, b, dlq, "redrive", "", 0)
				task := managementTask(t, NewHandler(b), dlq, dest, nil)
				time.Sleep(time.Second)
				start := time.Now()
				messages, err := b.ReceiveConsumerBatchContext(t.Context(), q, 1, time.Second, time.Second)
				require.NoError(t, err)
				require.EqualValues(t, 1, task.Moved)
				if ready {
					require.Len(t, messages, 1)
					require.Equal(t, time.Second, time.Until(messages[0].VisibleAt))
					require.True(t, b.DeleteMessage(q, messages[0].ReceiptHandle))
				} else {
					require.Empty(t, messages)
					require.Equal(t, 2*time.Second, time.Since(start), "an expired poll must not start another timer")
				}
			})
		})
	}
}

func TestSQSReceiveDropsMessagesExpiringDuringRedrive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBroker()
		require.NoError(t, b.SetDevActivity(&slowSQSCustody{}))
		dead := receiptQueue(t, b, "slow-dead-letter")
		custodyRegister(t, b, dead)
		source, failure := b.createSQSQueue("redrive-source", map[string]string{
			"VisibilityTimeout":      "59",
			"MessageRetentionPeriod": "60",
			"RedrivePolicy":          `{"deadLetterTargetArn":"` + dead.arn + `","maxReceiveCount":1}`,
		}, nil)
		require.Nil(t, failure)
		first := queuePerformanceRegressionSend(t, b, source, "redrive", "", 0)
		queuePerformanceRegressionSend(t, b, source, "expires while waiting", "", 0)
		original := b.ReceiveMessages(source, 1, 0)
		require.Len(t, original, 1)
		require.Equal(t, first.MessageID, original[0].ID)
		time.Sleep(time.Until(original[0].VisibleAt))
		fresh := queuePerformanceRegressionSend(t, b, source, "still retained", "", 0)

		// The first lease expires at 59s. DLQ admission takes two seconds,
		// crossing the waiting message's 60s retention deadline.
		got := b.ReceiveMessages(source, 10, 0)
		moved := b.ReceiveMessages(dead, 1, 0)
		require.Len(t, moved, 1)
		require.Equal(t, first.MessageID, moved[0].ID)
		require.Len(t, got, 1, "expired work must not receive a lease")
		require.Equal(t, fresh.MessageID, got[0].ID)
		require.True(t, b.DeleteMessage(source, got[0].ReceiptHandle))
	})
}
