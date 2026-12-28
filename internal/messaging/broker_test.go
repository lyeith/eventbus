package messaging

import (
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newTestBroker() *Broker {
	return NewBroker("us-east-1", "000000000000", 4100)
}

func lockTestQueue(t testing.TB, b *Broker, q *Queue) *queueState {
	t.Helper()
	state := b.lockQueue(q)
	require.NotNil(t, state)
	return state
}

func lockTestTopic(t testing.TB, b *Broker, topic *Topic) *topicState {
	t.Helper()
	state := b.lockTopic(topic)
	require.NotNil(t, state)
	return state
}

func withTestQueue(t testing.TB, b *Broker, q *Queue, assertions func(*queueState)) {
	t.Helper()
	state := lockTestQueue(t, b, q)
	defer state.unlock()
	assertions(state)
}

func moveOneForTest(b *Broker, task *sqsMoveTask) (bool, bool, string) {
	b.moves.mu.Lock()
	defer b.moves.mu.Unlock()
	return b.sqsMoveOneLocked(task, time.Now())
}

func TestCreateTopic(t *testing.T) {
	b := newTestBroker()
	topic := b.CreateTopic("test-topic")

	assert.NotNil(t, topic)
	assert.Equal(t, "arn:aws:sns:us-east-1:000000000000:test-topic", topic.arn)
	assert.Equal(t, "test-topic", topic.name)
}

func TestCreateTopicIdempotent(t *testing.T) {
	b := newTestBroker()
	t1 := b.CreateTopic("my-topic")
	t2 := b.CreateTopic("my-topic")

	assert.Same(t, t1, t2, "creating the same topic twice should return the same pointer")
	assert.Equal(t, t1.arn, t2.arn)
}

func TestListTopics(t *testing.T) {
	b := newTestBroker()
	b.CreateTopic("topic-a")
	b.CreateTopic("topic-b")
	b.CreateTopic("topic-c")

	topics := b.ListTopics()
	assert.Len(t, topics, 3)

	names := make(map[string]bool)
	for _, topic := range topics {
		names[topic.name] = true
	}
	assert.True(t, names["topic-a"])
	assert.True(t, names["topic-b"])
	assert.True(t, names["topic-c"])
}

func TestDeleteTopic(t *testing.T) {
	b := newTestBroker()
	topic := b.CreateTopic("doomed-topic")

	require.Nil(t, b.deleteTopic(topic))
	assert.Nil(t, b.GetTopic(topic.arn))
	assert.Nil(t, b.deleteTopic(topic))
	assert.Nil(t, b.deleteTopic(nil))
}

func TestQueueCooldownExpiresOnRegistryUse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBroker()
		q, err := b.createSQSQueue("short-lived", nil, nil)
		require.Nil(t, err)
		require.True(t, b.DeleteQueue(q))
		time.Sleep(time.Minute - time.Nanosecond)
		_, err = b.createSQSQueue(q.name, nil, nil)
		require.NotNil(t, err)
		require.Equal(t, "QueueDeletedRecently", err.Code)
		time.Sleep(time.Nanosecond)
		replacement, err := b.createSQSQueue(q.name, nil, nil)
		require.Nil(t, err)
		require.NotSame(t, q, replacement)
		require.Empty(t, b.queueCooldowns.entries)
	})
}

func TestStaleDeletePreservesReplacement(t *testing.T) {
	b := newTestBroker()
	queue := b.CreateQueue("reused", 0, 0)
	require.True(t, b.DeleteQueue(queue))
	replacement := b.CreateQueue(queue.name, 0, 0)
	deletedAt := b.queueCooldowns.entries[queue.name]
	assert.False(t, b.DeleteQueue(queue))
	assert.Same(t, replacement, b.GetQueue(queue.name))
	assert.Same(t, replacement, b.GetQueueByARN(queue.arn))
	assert.Equal(t, deletedAt, b.queueCooldowns.entries[queue.name])

	topic := b.CreateTopic("reused.fifo")
	require.Nil(t, b.deleteTopic(topic))
	archived, err := b.CreateTopicWithAttributes(topic.name, map[string]string{
		"FifoTopic": "true", "ArchivePolicy": `{"MessageRetentionPeriod":"1"}`,
	}, nil, "")
	require.NoError(t, err)
	require.Nil(t, b.deleteTopic(topic))
	failure := b.deleteTopic(archived)
	require.NotNil(t, failure)
	require.Equal(t, "InvalidState", failure.Code)
	assert.Same(t, archived, b.GetTopic(topic.arn))
}

func TestGetQueueAttributesCannotReadRetiredQueue(t *testing.T) {
	b := newTestBroker()
	handler := NewHandler(b)
	original := b.CreateQueue("metadata", 0, 0)
	queuePerformanceRegressionSend(t, b, original, "pending", "", 0)
	selected, err := handler.queueForURL(original.url)
	require.Nil(t, err)
	require.True(t, b.DeleteQueue(original))
	b.CreateQueue(original.name, time.Minute, 0)
	values, err := handler.queueAttributes(selected)
	require.Nil(t, values)
	require.NotNil(t, err)
	require.Equal(t, "QueueDoesNotExist", err.Code)
}

func TestSubscribe(t *testing.T) {
	b := newTestBroker()
	topic := b.CreateTopic("events")
	queueARN := "arn:aws:sqs:us-east-1:000000000000:my-queue"

	sub, err := b.Subscribe(topic.arn, "sqs", queueARN, nil)

	assert.NoError(t, err)
	assert.NotNil(t, sub)
	assert.Equal(t, topic.arn, sub.TopicARN)
	assert.Equal(t, "sqs", sub.Protocol)
	assert.Equal(t, queueARN, sub.Endpoint)
	assert.Nil(t, sub.FilterPolicy)
	assert.NotEmpty(t, sub.ARN, "subscription ARN should be set")
}

// Provisioning subscribes every queue again on each reseed. A second
// subscription would deliver each message to the queue once more per reseed,
// so a consumer's backlog would grow with the EventBus's age.
func TestSubscribeAgainReturnsTheSubscriptionAndDeliversOnce(t *testing.T) {
	b := newTestBroker()
	topic := b.CreateTopic("notifications")
	q := b.CreateQueue("worker-queue", 0, 0)
	policy := func(values ...string) *FilterPolicy {
		return &FilterPolicy{Attributes: map[string][]string{"event_type": values}}
	}

	first, err := b.Subscribe(topic.arn, "sqs", q.arn, policy("import.created", "data-hub.changed"))
	require.NoError(t, err)
	again, err := b.Subscribe(topic.arn, "sqs", q.arn, policy("data-hub.changed", "import.created"))
	require.NoError(t, err)

	assert.Equal(t, first.ARN, again.ARN)
	subs, err := b.ListSubscriptionsByTopic(topic.arn)
	require.NoError(t, err)
	assert.Len(t, subs, 1)

	_, err = b.Publish(topic.arn, `{"event":"data-hub.changed"}`, map[string]MessageAttribute{
		"event_type": {DataType: "String", StringValue: "data-hub.changed"},
	})
	require.NoError(t, err)
	waiting, inFlight := b.QueueDepth(q)
	assert.Equal(t, 1, waiting)
	assert.Equal(t, 0, inFlight)
}

// SNS refuses to subscribe an endpoint again under a different filter policy
// rather than silently keeping either one.
func TestSubscribeAgainWithAnotherFilterPolicyIsRefused(t *testing.T) {
	b := newTestBroker()
	topic := b.CreateTopic("notifications")
	q := b.CreateQueue("worker-queue", 0, 0)

	_, err := b.Subscribe(topic.arn, "sqs", q.arn, &FilterPolicy{
		Attributes: map[string][]string{"event_type": {"import.created"}},
	})
	require.NoError(t, err)
	_, err = b.Subscribe(topic.arn, "sqs", q.arn, nil)

	assert.ErrorIs(t, err, errSubscriptionAttributesDiffer)
	subs, err := b.ListSubscriptionsByTopic(topic.arn)
	require.NoError(t, err)
	assert.Len(t, subs, 1)
}

func TestSubscribeToNonexistentTopic(t *testing.T) {
	b := newTestBroker()

	sub, err := b.Subscribe("arn:aws:sns:us-east-1:000000000000:ghost", "sqs", "some-endpoint", nil)

	assert.Error(t, err)
	assert.Nil(t, sub)
	var failure *snsError
	require.ErrorAs(t, err, &failure)
	assert.Equal(t, "NotFound", failure.Code)
}

func TestCreateQueue(t *testing.T) {
	b := newTestBroker()
	q := b.CreateQueue("test-queue", 0, 0)

	assert.NotNil(t, q)
	assert.Equal(t, "test-queue", q.name)
	assert.Equal(t, "arn:aws:sqs:us-east-1:000000000000:test-queue", q.arn)
	assert.Contains(t, q.url, "test-queue")
	withTestQueue(t, b, q, func(q *queueState) {
		assert.Equal(t, 30*time.Second, q.visibilityTimeout)
		assert.Equal(t, 4*24*time.Hour, q.retentionPeriod)
		assert.NotNil(t, q.messages)
		assert.NotNil(t, q.inFlight)
	})
}

func TestQueueTypeAgreesAtCreationAndDelivery(t *testing.T) {
	b := newTestBroker()
	const name = "direct.fifo"
	direct := b.CreateQueue(name, 0, 0)
	fromAPI, failure := b.createSQSQueue(name, map[string]string{"FifoQueue": "true"}, nil)
	require.Nil(t, failure)
	require.Same(t, direct, fromAPI)
	_, err := b.SendQueueMessage(direct, QueueMessageInput{Body: "missing FIFO fields"})
	require.Error(t, err)
	input := QueueMessageInput{Body: "same", MessageGroupID: "A", MessageDeduplicationID: "id"}
	first, err := b.SendQueueMessage(direct, input)
	require.NoError(t, err)
	second, err := b.SendQueueMessage(direct, input)
	require.NoError(t, err)
	require.NotEmpty(t, first.SequenceNumber)
	require.Equal(t, first, second)
	require.Len(t, b.ReceiveMessages(direct, 10, 0), 1)
}

func TestNativeQueueNameHasAtMostOneFIFOSuffix(t *testing.T) {
	b := newTestBroker()
	_, err := b.createSQSQueue("duplicate.fifo.fifo", map[string]string{"FifoQueue": "true"}, nil)
	require.NotNil(t, err)
	require.Equal(t, "InvalidParameterValue", err.Code)
	_, err = b.createSQSQueue("missing.fifo", nil, nil)
	require.NotNil(t, err, "native requests must still opt in explicitly")
}

func TestCreateQueueIdempotent(t *testing.T) {
	b := newTestBroker()
	q1 := b.CreateQueue("same-queue", 0, 0)
	q2 := b.CreateQueue("same-queue", 0, 0)

	assert.Same(t, q1, q2, "creating the same queue twice should return the same pointer")
}

func TestCreateQueueCustomAttributes(t *testing.T) {
	b := newTestBroker()
	q := b.CreateQueue("custom-queue", 60*time.Second, 7*24*time.Hour)

	withTestQueue(t, b, q, func(q *queueState) {
		assert.Equal(t, 60*time.Second, q.visibilityTimeout)
		assert.Equal(t, 7*24*time.Hour, q.retentionPeriod)
	})
}

func TestDeleteQueue(t *testing.T) {
	b := newTestBroker()
	q := b.CreateQueue("temp-queue", 0, 0)

	require.True(t, b.DeleteQueue(q))
	assert.Nil(t, b.GetQueue(q.name))
	assert.Nil(t, b.GetQueueByARN(q.arn))
	assert.False(t, b.DeleteQueue(q))
	assert.False(t, b.DeleteQueue(nil))
}

func TestPublishFanout(t *testing.T) {
	b := newTestBroker()
	topic := b.CreateTopic("notifications")
	q := b.CreateQueue("worker-queue", 0, 0)

	// Subscribe queue to topic
	_, err := b.Subscribe(topic.arn, "sqs", q.arn, nil)
	assert.NoError(t, err)

	// Publish a message
	msgID, err := b.Publish(topic.arn, `{"event":"test"}`, map[string]MessageAttribute{
		"event_type": {DataType: "String", StringValue: "test.created"},
	})

	assert.NoError(t, err)
	assert.NotEmpty(t, msgID)

	// Verify message landed in the queue
	state := lockTestQueue(t, b, q)
	defer state.unlock()
	require.Len(t, state.messages, 1)
	// Message body is an SNS envelope; the inner message is JSON-escaped
	assert.Contains(t, state.messages[0].Body, `{\"event\":\"test\"}`)
}

func TestPublishNoSubscribers(t *testing.T) {
	b := newTestBroker()
	topic := b.CreateTopic("lonely-topic")

	msgID, err := b.Publish(topic.arn, "hello", nil)

	assert.NoError(t, err)
	assert.NotEmpty(t, msgID)
}

func TestPublishNonexistentTopic(t *testing.T) {
	b := newTestBroker()

	msgID, err := b.Publish("arn:aws:sns:us-east-1:000000000000:ghost", "msg", nil)

	assert.Error(t, err)
	assert.Empty(t, msgID)
	var failure *snsError
	require.ErrorAs(t, err, &failure)
	assert.Equal(t, "NotFound", failure.Code)
}

func TestSendWakesLongPoll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBroker()
		q := b.CreateQueue("signal-queue", 0, 0)
		result := make(chan []*Message, 1)
		go func() { result <- b.ReceiveMessages(q, 1, maxWaitTime) }()
		synctest.Wait()
		start := time.Now()
		sent := queuePerformanceRegressionSend(t, b, q, "signal", "", 0)
		got := <-result
		require.Len(t, got, 1)
		require.Equal(t, sent.MessageID, got[0].ID)
		require.Equal(t, time.Duration(0), time.Since(start), "the poll must wake before its timeout")
	})
}

func TestPublishFanoutMultipleQueues(t *testing.T) {
	b := newTestBroker()
	topic := b.CreateTopic("multi-fan")
	q1 := b.CreateQueue("fan-q1", 0, 0)
	q2 := b.CreateQueue("fan-q2", 0, 0)

	_, _ = b.Subscribe(topic.arn, "sqs", q1.arn, nil)
	_, _ = b.Subscribe(topic.arn, "sqs", q2.arn, nil)

	_, err := b.Publish(topic.arn, "broadcast", nil)
	assert.NoError(t, err)

	withTestQueue(t, b, q1, func(q1 *queueState) {
		assert.Len(t, q1.messages, 1)
	})

	withTestQueue(t, b, q2, func(q2 *queueState) {
		assert.Len(t, q2.messages, 1)
	})
}

func TestDeleteMessage(t *testing.T) {
	b := newTestBroker()
	q := b.CreateQueue("delete-msg-q", 0, 0)
	queuePerformanceRegressionSend(t, b, q, `{"delete":"test"}`, "", 0)

	// Receive moves message to in-flight
	msgs := b.ReceiveMessages(q, 1, 0)
	assert.Len(t, msgs, 1)
	receiptHandle := msgs[0].ReceiptHandle

	withTestQueue(t, b, q, func(q *queueState) {
		assert.Len(t, q.inFlight, 1, "message should be in-flight after receive")
	})

	// Delete removes from in-flight
	ok := b.DeleteMessage(q, receiptHandle)
	assert.True(t, ok)

	withTestQueue(t, b, q, func(q *queueState) {
		assert.Empty(t, q.inFlight, "in-flight should be empty after delete")
		assert.Empty(t, q.messages, "messages should be empty after delete")
	})
}

func TestPurgeQueue(t *testing.T) {
	b := newTestBroker()
	q := b.CreateQueue("purge-q", 0, 0)

	// Enqueue some messages
	for i := 0; i < 5; i++ {
		queuePerformanceRegressionSend(t, b, q, `{"msg":"purge"}`, "", 0)
	}

	// Receive one to move it to in-flight
	msgs := b.ReceiveMessages(q, 1, 0)
	assert.Len(t, msgs, 1)

	withTestQueue(t, b, q, func(q *queueState) {
		assert.Len(t, q.messages, 4, "4 messages should remain in queue")
		assert.Len(t, q.inFlight, 1, "1 message should be in-flight")
	})

	// Purge clears both messages and inFlight
	b.PurgeQueue(q)

	withTestQueue(t, b, q, func(q *queueState) {
		assert.Empty(t, q.messages, "messages should be empty after purge")
		assert.Empty(t, q.inFlight, "in-flight should be empty after purge")
	})
}

func TestRequeueExpired(t *testing.T) {
	b := newTestBroker()
	q := b.CreateQueue("requeue-q", 50*time.Millisecond, 0)
	queuePerformanceRegressionSend(t, b, q, `{"requeue":"test"}`, "", 0)

	// Receive moves to in-flight with short visibility timeout
	msgs := b.ReceiveMessages(q, 1, 0)
	assert.Len(t, msgs, 1)

	withTestQueue(t, b, q, func(q *queueState) {
		assert.Len(t, q.inFlight, 1)
		assert.Empty(t, q.messages)
	})

	// Wait for visibility timeout to expire
	time.Sleep(100 * time.Millisecond)

	// RequeueExpired should move the message back
	count := b.RequeueExpired(q)
	assert.Equal(t, 1, count)

	withTestQueue(t, b, q, func(q *queueState) {
		assert.Len(t, q.messages, 1, "message should be back in queue")
		assert.Empty(t, q.inFlight, "in-flight should be empty after requeue")
	})

	// Should be receivable again
	msgs2 := b.ReceiveMessages(q, 1, 0)
	assert.Len(t, msgs2, 1)
}

func TestReceiveMessagesCap(t *testing.T) {
	b := newTestBroker()
	q := b.CreateQueue("cap-q", 0, 0)

	// Enqueue 15 messages
	for i := 0; i < 15; i++ {
		queuePerformanceRegressionSend(t, b, q, `{"msg":"cap"}`, "", 0)
	}

	// Request 15 but should be capped at 10
	msgs := b.ReceiveMessages(q, 15, 0)
	assert.Len(t, msgs, 10, "maxMessages should be capped at 10")

	// Remaining 5 should still be available
	msgs2 := b.ReceiveMessages(q, 10, 0)
	assert.Len(t, msgs2, 5)
}

func TestConcurrentPublish(t *testing.T) {
	b := newTestBroker()
	topic := b.CreateTopic("concurrent")
	q := b.CreateQueue("concurrent-q", 0, 0)
	_, _ = b.Subscribe(topic.arn, "sqs", q.arn, nil)

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = b.Publish(topic.arn, "msg", nil)
		}()
	}
	wg.Wait()

	withTestQueue(t, b, q, func(q *queueState) {
		assert.Len(t, q.messages, 50)
	})
}

func TestQueueOperationsRequireOwningBroker(t *testing.T) {
	owner, other := newTestBroker(), newTestBroker()
	q := owner.CreateQueue("source", time.Minute, 0)
	other.CreateQueue(q.Name(), time.Minute, 0)
	dlq := owner.CreateQueue("dead", 0, 0)
	foreignDLQ := other.CreateQueue(dlq.Name(), 0, 0)
	input := QueueMessageInput{Body: "work"}
	_, err := other.SendQueueMessage(q, input)
	assert.Error(t, err)
	sent, err := owner.SendQueueMessage(q, input)
	require.NoError(t, err)
	waiting, active := other.QueueDepth(q)
	assert.Zero(t, waiting)
	assert.Zero(t, active)
	assert.Empty(t, other.ReceiveMessages(q, 1, 0))
	batch := owner.ReceiveMessages(q, 1, 0)
	require.Len(t, batch, 1)
	require.Equal(t, sent.MessageID, batch[0].ID)
	handle := batch[0].ReceiptHandle
	assert.False(t, other.ExtendMessageVisibility(q, handle, time.Hour))
	assert.False(t, other.MoveMessage(q, dlq, handle))
	assert.False(t, owner.MoveMessage(q, foreignDLQ, handle))
	assert.False(t, other.MoveMessage(q, foreignDLQ, handle))
	assert.False(t, other.DeleteMessage(q, handle))
	other.PurgeQueue(q)
	require.True(t, owner.DeleteMessage(q, handle))
	assert.Empty(t, other.ReceiveMessages(foreignDLQ, 1, 0))
	assert.Empty(t, owner.ReceiveMessages(dlq, 1, 0))
}

func TestQueueMaintenanceCannotRedriveToAnotherBroker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		owner, other := newTestBroker(), newTestBroker()
		dead := owner.CreateQueue("dead", 0, 0)
		foreign := other.CreateQueue(dead.Name(), 0, 0)
		source, failure := owner.createSQSQueue("source", map[string]string{
			"VisibilityTimeout": "1",
			"RedrivePolicy":     `{"deadLetterTargetArn":"` + dead.arn + `","maxReceiveCount":1}`,
		}, nil)
		require.Nil(t, failure)
		sent, err := owner.SendQueueMessage(source, QueueMessageInput{Body: "work"})
		require.NoError(t, err)
		require.Len(t, owner.ReceiveMessages(source, 1, 0), 1)
		time.Sleep(time.Second)
		other.RequeueExpired(source)
		require.Empty(t, other.ReceiveMessages(foreign, 1, 0))
		owner.RequeueExpired(source)
		batch := owner.ReceiveMessages(dead, 1, 0)
		require.Len(t, batch, 1)
		require.Equal(t, sent.MessageID, batch[0].ID)
	})
}

func TestQueueTransferRejectsSameNameBeforeLocking(t *testing.T) {
	b := newTestBroker()
	old := b.CreateQueue("same-name", 0, 0)
	require.True(t, b.DeleteQueue(old))
	replacement := b.CreateQueue(old.Name(), 0, 0)
	// Equal names give no lock order. A transfer must fail without waiting
	// for either queue, even when the two handles have different addresses.
	live := lockTestQueue(t, b, replacement)
	moved := make(chan bool, 1)
	go func() { moved <- b.MoveMessage(replacement, old, "stale") }()
	select {
	case result := <-moved:
		live.unlock()
		require.False(t, result)
	case <-time.After(2 * time.Second):
		live.unlock()
		<-moved
		t.Fatal("transfer tried to lock queues with the same name")
	}
}

func TestQueueHandleCopiesShareStateAndRetirement(t *testing.T) {
	b := newTestBroker()
	original := b.CreateQueue("copies", 0, 0)
	alias := *original
	sent, err := b.SendQueueMessage(&alias, QueueMessageInput{Body: "one"})
	require.NoError(t, err)
	batch, err := b.ReceiveMessagesContext(t.Context(), original, 1, 0)
	require.NoError(t, err)
	require.Len(t, batch, 1)
	require.Equal(t, sent.MessageID, batch[0].ID)
	require.True(t, b.DeleteMessage(&alias, batch[0].ReceiptHandle))
	require.True(t, b.DeleteQueue(&alias))
	replacement := b.CreateQueue(original.Name(), 0, 0)
	for _, handle := range []*Queue{original, &alias, {}, nil} {
		_, err := b.SendQueueMessage(handle, QueueMessageInput{Body: "retired"})
		require.Error(t, err)
		_, err = b.QueueInfo(handle)
		require.ErrorIs(t, err, ErrQueueUnavailable)
		require.False(t, b.DeleteQueue(handle))
	}
	require.Empty(t, b.ReceiveMessages(replacement, 1, 0))
}
