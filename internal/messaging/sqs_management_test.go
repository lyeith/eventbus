package messaging

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func managementQueue(t *testing.T, b *Broker, name string) *Queue {
	t.Helper()
	return b.CreateQueue(name, time.Second, time.Hour)
}

func managementCall(t *testing.T, h *Handler, action string, input sqsRequest) map[string]any {
	t.Helper()
	out, err := h.executeSQSManagement(action, input)
	if err != nil {
		t.Fatalf("%s: %s: %s", action, err.Code, err.Message)
	}
	return out
}

func managementExpectError(t *testing.T, h *Handler, action string, input sqsRequest, code string) {
	t.Helper()
	_, err := h.executeSQSManagement(action, input)
	if err == nil || err.Code != code {
		t.Fatalf("%s error = %+v, want %s", action, err, code)
	}
}

func managementDLQ(t *testing.T, b *Broker, source, dlq *Queue) {
	t.Helper()
	raw, err := json.Marshal(map[string]any{"deadLetterTargetArn": dlq.arn, "maxReceiveCount": "2"})
	if err != nil {
		t.Fatal(err)
	}
	if failure := NewHandler(b).setQueueAttributes(source, map[string]string{"RedrivePolicy": string(raw)}); failure != nil {
		t.Fatal(failure)
	}
}

func managementPut(t *testing.T, b *Broker, handle *Queue, body, originalARN string) *Message {
	t.Helper()
	q := lockTestQueue(t, b, handle)
	defer q.unlock()
	msg := &Message{ID: fmt.Sprintf("old-%d", q.messageCountLocked()), Body: body, OriginalSourceARN: originalARN, SentTimestamp: time.Now().Add(-time.Minute), ReceiveCount: 4, FirstReceivedAt: time.Now().Add(-time.Minute), Attributes: map[string]MessageAttribute{"binary": {DataType: "Binary", BinaryValue: []byte{0, 255}}}}
	q.messages = append(q.messages, msg)
	notifyQueueLocked(q)
	return msg
}

func managementTask(t *testing.T, h *Handler, source, dest *Queue, rate *int) *sqsMoveTask {
	t.Helper()
	input := sqsRequest{SourceARN: source.arn, MaxNumberOfMessagesPerSecond: rate}
	if dest != nil {
		input.DestinationARN = dest.arn
	}
	result := managementCall(t, h, "StartMessageMoveTask", input)
	state := &h.broker.moves
	state.mu.Lock()
	defer state.mu.Unlock()
	return state.tasks[result["TaskHandle"].(string)]
}

func TestSQSManagementTagsCopyOverwriteValidation(t *testing.T) {
	b := NewBroker("", "", 4100)
	q := managementQueue(t, b, "tagged")
	h := NewHandler(b)
	managementCall(t, h, "TagQueue", sqsRequest{QueueURL: q.url, Tags: map[string]string{"team": "one", "项目": "本地"}})
	managementCall(t, h, "TagQueue", sqsRequest{QueueURL: q.url, Tags: map[string]string{"team": "two"}})
	result := managementCall(t, h, "ListQueueTags", sqsRequest{QueueURL: q.url})
	tags := result["Tags"].(map[string]string)
	if !reflect.DeepEqual(tags, map[string]string{"team": "two", "项目": "本地"}) {
		t.Fatal(tags)
	}
	tags["team"] = "changed"
	result = managementCall(t, h, "ListQueueTags", sqsRequest{QueueURL: q.url})
	if result["Tags"].(map[string]string)["team"] != "two" {
		t.Fatal("returned tag map aliases queue state")
	}
	managementCall(t, h, "UntagQueue", sqsRequest{QueueURL: q.url, TagKeys: []string{"team", "absent"}})
	for _, invalid := range []map[string]string{{"": "v"}, {"aws:reserved": "v"}, {"good": "aws:reserved"}, {strings.Repeat("界", 129): "v"}, {"good": strings.Repeat("界", 257)}, {"bad!": "v"}} {
		managementExpectError(t, h, "TagQueue", sqsRequest{QueueURL: q.url, Tags: invalid}, "InvalidParameterValue")
	}
	many := make(map[string]string)
	for i := 0; i < 51; i++ {
		many[fmt.Sprintf("key%d", i)] = "value"
	}
	// AWS recommends <=50; its published SQS tag contract does not set a hard 50 limit.
	managementCall(t, h, "TagQueue", sqsRequest{QueueURL: q.url, Tags: many})
	managementExpectError(t, h, "TagQueue", sqsRequest{QueueURL: q.url}, "MissingParameter")
	managementExpectError(t, h, "UntagQueue", sqsRequest{QueueURL: q.url}, "MissingParameter")
}

func TestSQSManagementPermissionPreservesCustomPolicy(t *testing.T) {
	b := NewBroker("", "", 4100)
	q := managementQueue(t, b, "policy")
	h := NewHandler(b)
	custom := `{"Version":"2012-10-17","Id":"custom","Statement":{"Sid":"Keep","Effect":"Deny","Principal":"*","Action":"sqs:SendMessage","Resource":"*","Condition":{"StringNotEquals":{"aws:SourceVpc":"vpc-1"}}}}`
	if failure := h.setQueueAttributes(q, map[string]string{"Policy": custom}); failure != nil {
		t.Fatal(failure)
	}
	input := sqsRequest{QueueURL: q.url, Label: "Agent_Send", Actions: []string{"SendMessage", "ReceiveMessage"}, AWSAccountIDs: []string{"123456789012"}}
	managementCall(t, h, "AddPermission", input)
	state := lockTestQueue(t, b, q)
	raw := state.attributes["Policy"]
	state.unlock()
	var policy struct {
		Id        string
		Statement []map[string]any
	}
	if err := json.Unmarshal([]byte(raw), &policy); err != nil {
		t.Fatal(err)
	}
	if policy.Id != "custom" || len(policy.Statement) != 2 || policy.Statement[0]["Condition"] == nil {
		t.Fatalf("custom policy lost: %s", raw)
	}
	added := policy.Statement[1]
	if added["Resource"] != q.arn || added["Sid"] != "Agent_Send" || added["Effect"] != "Allow" {
		t.Fatal(added)
	}
	principal := added["Principal"].(map[string]any)["AWS"].([]any)
	if principal[0] != "arn:aws:iam::123456789012:root" {
		t.Fatal(principal)
	}
	managementExpectError(t, h, "AddPermission", input, "InvalidParameterValue")
	managementCall(t, h, "RemovePermission", sqsRequest{QueueURL: q.url, Label: "Agent_Send"})
	managementCall(t, h, "RemovePermission", sqsRequest{QueueURL: q.url, Label: "absent"})
	state = lockTestQueue(t, b, q)
	raw = state.attributes["Policy"]
	state.unlock()
	if err := json.Unmarshal([]byte(raw), &policy); err != nil || len(policy.Statement) != 1 || policy.Statement[0]["Condition"] == nil {
		t.Fatalf("remove changed unrelated statement: %s", raw)
	}
	for _, bad := range []sqsRequest{{QueueURL: q.url, Label: "bad label", Actions: input.Actions, AWSAccountIDs: input.AWSAccountIDs}, {QueueURL: q.url, Label: "InvalidAccount", Actions: input.Actions, AWSAccountIDs: []string{"arn:aws:iam::123456789012:root"}}, {QueueURL: q.url, Label: "InvalidAction", Actions: []string{"MadeUp"}, AWSAccountIDs: input.AWSAccountIDs}} {
		managementExpectError(t, h, "AddPermission", bad, "InvalidParameterValue")
	}
	input.Label = "TooManyActions"
	input.Actions = []string{"SendMessage", "ReceiveMessage", "DeleteMessage", "GetQueueUrl", "GetQueueAttributes", "PurgeQueue", "SetQueueAttributes", "ListQueueTags"}
	managementExpectError(t, h, "AddPermission", input, "OverLimit")
}

func TestSQSManagementDeadLetterSourcesPagination(t *testing.T) {
	b := NewBroker("", "", 4100)
	dlq := managementQueue(t, b, "dead")
	h := NewHandler(b)
	sources := make([]*Queue, 3)
	for i := range sources {
		sources[i] = managementQueue(t, b, fmt.Sprintf("source-%d", i))
		managementDLQ(t, b, sources[i], dlq)
	}
	one := 1
	result := managementCall(t, h, "ListDeadLetterSourceQueues", sqsRequest{QueueURL: dlq.url, MaxResults: &one})
	if _, wrong := result["QueueUrls"]; wrong {
		t.Fatal("SQS requires lowercase queueUrls for this operation")
	}
	if !reflect.DeepEqual(result["queueUrls"], []string{sources[0].url}) {
		t.Fatal(result)
	}
	next := result["NextToken"].(string)
	result = managementCall(t, h, "ListDeadLetterSourceQueues", sqsRequest{QueueURL: dlq.url, MaxResults: &one, NextToken: next})
	if !reflect.DeepEqual(result["queueUrls"], []string{sources[1].url}) {
		t.Fatal(result)
	}
	result = managementCall(t, h, "ListDeadLetterSourceQueues", sqsRequest{QueueURL: dlq.url})
	if len(result["queueUrls"].([]string)) != 3 || result["NextToken"] != nil {
		t.Fatal(result)
	}
}

func TestSQSMessageMoveRateOriginalSourcesAndNewIdentities(t *testing.T) {
	b := NewBroker("", "", 4100)
	dlq := managementQueue(t, b, "dead")
	first := managementQueue(t, b, "first")
	second := managementQueue(t, b, "second")
	managementDLQ(t, b, first, dlq)
	managementDLQ(t, b, second, dlq)
	old := managementPut(t, b, dlq, "one", first.arn)
	managementPut(t, b, dlq, "two", second.arn)
	managementPut(t, b, dlq, "three", first.arn)
	h := NewHandler(b)
	rate := 4
	task := managementTask(t, h, dlq, nil, &rate)
	start := task.Started
	b.advanceSQSMessageMoveTasks(start.Add(500 * time.Millisecond))
	if waiting, _ := b.QueueDepth(dlq); waiting != 1 {
		t.Fatalf("DLQ depth=%d; rate should move exactly two messages", waiting)
	}
	if waiting, _ := managementDepthAt(t, b, first, start.Add(500*time.Millisecond)); waiting != 1 {
		t.Fatal(waiting)
	}
	if waiting, _ := managementDepthAt(t, b, second, start.Add(500*time.Millisecond)); waiting != 1 {
		t.Fatal(waiting)
	}
	state := lockTestQueue(t, b, first)
	msg := cloneMessage(state.messages[0])
	state.unlock()
	if msg.ID == old.ID || msg.ReceiveCount != 0 || !msg.FirstReceivedAt.IsZero() || msg.SentTimestamp != start.Add(500*time.Millisecond) || msg.OriginalSourceARN != "" || msg.ReceiptHandle != "" {
		t.Fatalf("redrive failed to assign fresh identity: %+v", msg)
	}
	if !reflect.DeepEqual(msg.Attributes["binary"].BinaryValue, []byte{0, 255}) {
		t.Fatal(msg.Attributes)
	}
	old.Attributes["binary"].BinaryValue[0] = 7
	if msg.Attributes["binary"].BinaryValue[0] != 0 {
		t.Fatal("transfer aliases mutable message attributes")
	}
	running := managementCall(t, h, "ListMessageMoveTasks", sqsRequest{SourceARN: dlq.arn})["Results"].([]map[string]any)[0]
	if running["TaskHandle"] == nil || running["Status"] != "RUNNING" || running["ApproximateNumberOfMessagesMoved"] != int64(2) || running["ApproximateNumberOfMessagesToMove"] != int64(3) || running["StartedTimestamp"] != start.UnixMilli() || running["DestinationArn"] != nil {
		t.Fatal(running)
	}
	b.advanceSQSMessageMoveTasks(start.Add(time.Second))
	completed := managementCall(t, h, "ListMessageMoveTasks", sqsRequest{SourceARN: dlq.arn})["Results"].([]map[string]any)[0]
	if completed["Status"] != "COMPLETED" || completed["TaskHandle"] != nil || completed["ApproximateNumberOfMessagesMoved"] != int64(3) {
		t.Fatal(completed)
	}
}

func TestSQSMessageMoveCancelLeavesMovedMessagesAndHistoryBound(t *testing.T) {
	b := NewBroker("", "", 4100)
	dlq := managementQueue(t, b, "dead")
	source := managementQueue(t, b, "source")
	dest := managementQueue(t, b, "dest")
	managementDLQ(t, b, source, dlq)
	for i := 0; i < 3; i++ {
		managementPut(t, b, dlq, fmt.Sprint(i), source.arn)
	}
	h := NewHandler(b)
	rate := 1
	task := managementTask(t, h, dlq, dest, &rate)
	start := task.Started
	managementExpectError(t, h, "StartMessageMoveTask", sqsRequest{SourceARN: dlq.arn, DestinationARN: dest.arn}, "UnsupportedOperation")
	b.advanceSQSMessageMoveTasks(start.Add(time.Second))
	result := managementCall(t, h, "CancelMessageMoveTask", sqsRequest{TaskHandle: task.Handle})
	if result["ApproximateNumberOfMessagesMoved"] != int64(1) {
		t.Fatal(result)
	}
	b.advanceSQSMessageMoveTasks(start.Add(5 * time.Second))
	if waiting, _ := managementDepthAt(t, b, dest, start.Add(5*time.Second)); waiting != 1 {
		t.Fatal("cancel reverted or continued transfers", waiting)
	}
	if waiting, _ := b.QueueDepth(dlq); waiting != 2 {
		t.Fatal(waiting)
	}
	cancelled := managementCall(t, h, "ListMessageMoveTasks", sqsRequest{SourceARN: dlq.arn})["Results"].([]map[string]any)[0]
	if cancelled["Status"] != "CANCELLED" || cancelled["TaskHandle"] != nil {
		t.Fatal(cancelled)
	}
	managementExpectError(t, h, "CancelMessageMoveTask", sqsRequest{TaskHandle: task.Handle}, "UnsupportedOperation")
	managementExpectError(t, h, "CancelMessageMoveTask", sqsRequest{TaskHandle: "unknown"}, "ResourceNotFoundException")
	b.PurgeQueue(dlq)
	for i := 0; i < 12; i++ {
		task = managementTask(t, h, dlq, dest, nil)
		b.advanceSQSMessageMoveTasks(task.Started.Add(time.Millisecond))
	}
	ten := 10
	results := managementCall(t, h, "ListMessageMoveTasks", sqsRequest{SourceARN: dlq.arn, MaxResults: &ten})["Results"].([]map[string]any)
	if len(results) != 10 {
		t.Fatal(len(results))
	}
	state := &b.moves
	state.mu.Lock()
	histories := len(state.tasks)
	state.mu.Unlock()
	if histories != 10 {
		t.Fatalf("unbounded retained task history: %d", histories)
	}
}

func TestSQSMessageMoveFailuresValidationAndDelayedMessages(t *testing.T) {
	b := NewBroker("", "", 4100)
	dlq := managementQueue(t, b, "dead")
	source := managementQueue(t, b, "source")
	dest := managementQueue(t, b, "dest")
	fifo := managementQueue(t, b, "dest.fifo")
	h := NewHandler(b)
	managementExpectError(t, h, "StartMessageMoveTask", sqsRequest{SourceARN: source.arn}, "UnsupportedOperation")
	managementDLQ(t, b, source, dlq)
	for _, rate := range []int{0, -1, 501} {
		managementExpectError(t, h, "StartMessageMoveTask", sqsRequest{SourceARN: dlq.arn, MaxNumberOfMessagesPerSecond: &rate}, "InvalidParameterValue")
	}
	managementExpectError(t, h, "StartMessageMoveTask", sqsRequest{SourceARN: "not-an-arn"}, "InvalidAddress")
	managementExpectError(t, h, "StartMessageMoveTask", sqsRequest{SourceARN: dlq.arn, DestinationARN: fifo.arn}, "UnsupportedOperation")
	managementExpectError(t, h, "StartMessageMoveTask", sqsRequest{SourceARN: dlq.arn, DestinationARN: dlq.arn}, "UnsupportedOperation")
	managementPut(t, b, dlq, "foreign", "")
	task := managementTask(t, h, dlq, nil, nil)
	b.advanceSQSMessageMoveTasks(task.Started.Add(time.Second))
	failure := managementCall(t, h, "ListMessageMoveTasks", sqsRequest{SourceARN: dlq.arn})["Results"].([]map[string]any)[0]
	if failure["Status"] != "FAILED" || failure["FailureReason"] == nil || failure["TaskHandle"] != nil {
		t.Fatal(failure)
	}
	if waiting, _ := b.QueueDepth(dlq); waiting != 1 {
		t.Fatal("failed task lost message", waiting)
	}
	task = managementTask(t, h, dlq, dest, nil)
	b.advanceSQSMessageMoveTasks(task.Started.Add(time.Second))
	if waiting, _ := managementDepthAt(t, b, dest, task.Started.Add(time.Second)); waiting != 1 {
		t.Fatal("custom destination did not move foreign message", waiting)
	}
	delayed := managementPut(t, b, dlq, "delayed", source.arn)
	task = managementTask(t, h, dlq, dest, nil)
	state := lockTestQueue(t, b, dlq)
	delayed.VisibleAt = task.Started.Add(2 * time.Second)
	state.unlock()
	b.advanceSQSMessageMoveTasks(task.Started.Add(time.Second))
	state = lockTestQueue(t, b, dlq)
	delayedWaiting := len(state.messages)
	state.unlock()
	if delayedWaiting != 1 {
		t.Fatal("redrive moved an invisible message", delayedWaiting)
	}
	b.advanceSQSMessageMoveTasks(task.Started.Add(3 * time.Second))
	if waiting, _ := b.QueueDepth(dlq); waiting != 0 {
		t.Fatal(waiting)
	}
}

func TestSQSMessageMoveRejectsDeletedSourceAndOversizedDestination(t *testing.T) {
	b := NewBroker("", "", 4100)
	dlq := managementQueue(t, b, "dead")
	source := managementQueue(t, b, "source")
	dest := managementQueue(t, b, "small")
	managementDLQ(t, b, source, dlq)
	managementPut(t, b, dlq, strings.Repeat("x", 1025), source.arn)
	h := NewHandler(b)
	if failure := h.setQueueAttributes(dest, map[string]string{"MaximumMessageSize": "1024"}); failure != nil {
		t.Fatal(failure)
	}
	task := managementTask(t, h, dlq, dest, nil)
	b.advanceSQSMessageMoveTasks(task.Started.Add(time.Second))
	if task.Status != "FAILED" || !strings.Contains(task.FailureReason, "MaximumMessageSize") {
		t.Fatal(task)
	}
	if waiting, _ := b.QueueDepth(dlq); waiting != 1 {
		t.Fatal("failed destination removed source message", waiting)
	}
	if failure := h.setQueueAttributes(dest, map[string]string{"MaximumMessageSize": "1048576"}); failure != nil {
		t.Fatal(failure)
	}
	task = managementTask(t, h, dlq, dest, nil)
	if !b.DeleteQueue(dlq) {
		t.Fatal("delete failed")
	}
	replacement := managementQueue(t, b, dlq.name)
	managementPut(t, b, replacement, "new queue message", source.arn)
	b.advanceSQSMessageMoveTasks(task.Started.Add(time.Second))
	if task.Status != "FAILED" {
		t.Fatal("old task followed a recreated source queue", task)
	}
	if waiting, _ := b.QueueDepth(replacement); waiting != 1 {
		t.Fatal(waiting)
	}
}

func TestSQSMessageMoveFIFORefreshesDeduplicationAndSequence(t *testing.T) {
	b := NewBroker("", "", 4100)
	dlq := managementQueue(t, b, "dead.fifo")
	source := managementQueue(t, b, "source.fifo")
	managementDLQ(t, b, source, dlq)
	old := managementPut(t, b, dlq, "redrive", source.arn)
	state := lockTestQueue(t, b, dlq)
	old.GroupID = "group"
	old.DeduplicationID = "producer-dedup"
	old.SequenceNumber = state.nextSequenceLocked()
	state.unlock()
	h := NewHandler(b)
	task := managementTask(t, h, dlq, nil, nil)
	b.advanceSQSMessageMoveTasks(task.Started.Add(time.Second))
	state = lockTestQueue(t, b, source)
	if len(state.messages) != 1 {
		state.unlock()
		t.Fatal("missing FIFO transfer")
	}
	moved := cloneMessage(state.messages[0])
	state.unlock()
	if moved.GroupID != "group" || moved.DeduplicationID != old.ID || moved.SequenceNumber == "" {
		t.Fatal(moved)
	}
	duplicate, err := b.SendQueueMessage(source, QueueMessageInput{Body: "retry", MessageGroupID: "group", MessageDeduplicationID: old.ID})
	if err != nil {
		t.Fatal(err)
	}
	if duplicate.MessageID != moved.ID || duplicate.SequenceNumber != moved.SequenceNumber {
		t.Fatalf("redrive deduplication not registered: %+v", duplicate)
	}
	if waiting, _ := managementDepthAt(t, b, source, task.Started.Add(time.Second)); waiting != 1 {
		t.Fatal("duplicate accepted after FIFO redrive", waiting)
	}
}

// Task progress tests use an explicit simulated time. Inspecting visibility
// using wall time would classify their freshly moved messages as still delayed.
func managementDepthAt(t *testing.T, b *Broker, handle *Queue, now time.Time) (waiting, inFlight int) {
	t.Helper()
	q := lockTestQueue(t, b, handle)
	defer q.unlock()
	for _, message := range q.messages {
		if !now.Before(message.VisibleAt) {
			waiting++
		}
	}
	return waiting, len(q.inFlight)
}

func TestSQSMessageMoveStepRejectsRetiredSource(t *testing.T) {
	b := newTestBroker()
	source := managementQueue(t, b, "source")
	dlq := managementQueue(t, b, "dead")
	managementDLQ(t, b, source, dlq)
	managementPut(t, b, dlq, "old", source.arn)
	task := managementTask(t, NewHandler(b), dlq, source, nil)

	// Deletion after the service turn's initial registry lookup must fail
	// this step. A cleared queue is not evidence of a successful drain.
	if !b.DeleteQueue(dlq) {
		t.Fatal("delete failed")
	}
	replacement := managementQueue(t, b, dlq.name)
	managementPut(t, b, replacement, "new", source.arn)
	moved, _, reason := moveOneForTest(b, task)
	if moved || reason != "Source queue does not exist." {
		t.Fatalf("move on retired source returned moved=%v failure=%q", moved, reason)
	}
	if waiting, _ := b.QueueDepth(replacement); waiting != 1 {
		t.Fatal("replacement was consumed")
	}
}

func TestSQSMessageMoveRechecksSelection(t *testing.T) {
	for _, change := range []string{"fifo-delay", "retention", "received"} {
		t.Run(change, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTestBroker()
				source := b.CreateQueue("dead.fifo", time.Minute, time.Minute)
				dest := managementQueue(t, b, "dest.fifo")
				task := &sqsMoveTask{SourceQueue: source, DestinationARN: dest.arn}
				_, err := b.SendQueueMessage(source, QueueMessageInput{Body: "work", MessageGroupID: "g", MessageDeduplicationID: "id"})
				if err != nil {
					t.Fatal(err)
				}
				now := time.Now()
				state := lockTestQueue(t, b, source)
				selected := state.firstMovableLocked(now)
				state.unlock()
				if selected == nil {
					t.Fatal("expected a visible record before the move")
				}

				// These changes happen after source selection and before the
				// ordered lock acquisition. The task still has its original time.
				switch change {
				case "fifo-delay":
					if failure := NewHandler(b).setQueueAttributes(source, map[string]string{"DelaySeconds": "10"}); failure != nil {
						t.Fatal(failure)
					}
				case "retention":
					time.Sleep(time.Minute)
				case "received":
					if got := b.ReceiveMessages(source, 1, 0); len(got) != 1 {
						t.Fatalf("competing receive got %d messages", len(got))
					}
				}
				pair, reason := b.lockQueueTransfer(source, dest)
				if reason != "" {
					t.Fatal(reason)
				}
				moved, remaining, failure := pair.moveSelectedLocked(task, selected, now)
				pair.unlock()
				if moved || !remaining || failure != "" {
					t.Fatalf("changed selection returned moved=%v remaining=%v failure=%q", moved, remaining, failure)
				}
				withTestQueue(t, b, dest, func(q *queueState) {
					if q.messageCountLocked() != 0 || q.sequence != 0 {
						t.Fatal("rejected transfer changed the destination")
					}
				})
				if change == "fifo-delay" {
					time.Sleep(10 * time.Second)
					moved, remaining, failure = moveOneForTest(b, task)
					if !moved || remaining || failure != "" {
						t.Fatalf("transfer after delay returned moved=%v remaining=%v failure=%q", moved, remaining, failure)
					}
				}
			})
		})
	}
}

func TestSQSMessageMoveRechecksOriginalSource(t *testing.T) {
	b := newTestBroker()
	dead := managementQueue(t, b, "dead")
	old := managementQueue(t, b, "original")
	current := managementQueue(t, b, "current")
	selected := managementPut(t, b, dead, "work", old.arn)
	task := &sqsMoveTask{SourceQueue: dead}
	now := time.Now()

	// A consumer round trip changes the original source on the same object.
	for _, step := range [][2]*Queue{{dead, current}, {current, dead}} {
		batch := b.ReceiveMessages(step[0], 1, 0)
		if len(batch) != 1 || !b.MoveMessage(step[0], step[1], batch[0].ReceiptHandle) {
			t.Fatal("consumer move failed")
		}
	}
	pair, reason := b.lockQueueTransfer(dead, old)
	if reason != "" {
		t.Fatal(reason)
	}
	moved, remaining, failure := pair.moveSelectedLocked(task, selected, now)
	pair.unlock()
	if moved || !remaining || failure != "" {
		t.Fatalf("obsolete return route yielded moved=%v remaining=%v failure=%q", moved, remaining, failure)
	}
	moved, remaining, failure = moveOneForTest(b, task)
	if !moved || remaining || failure != "" {
		t.Fatalf("retry yielded moved=%v remaining=%v failure=%q", moved, remaining, failure)
	}
	if got := b.ReceiveMessages(current, 1, 0); len(got) != 1 || got[0].Body != "work" {
		t.Fatal("retry did not use the current original source")
	}
	if got := b.ReceiveMessages(old, 1, 0); len(got) != 0 {
		t.Fatal("message reached the old return queue")
	}
}

func TestSQSMessageMoveFinalCreditCountsInflight(t *testing.T) {
	b := newTestBroker()
	source := managementQueue(t, b, "source")
	dlq := managementQueue(t, b, "dead")
	managementDLQ(t, b, source, dlq)
	managementPut(t, b, dlq, "held", source.arn)
	held := b.ReceiveMessages(dlq, 1, 0)
	if len(held) != 1 {
		t.Fatal("expected one in-flight record")
	}
	managementPut(t, b, dlq, "ready", source.arn)
	rate := 10
	task := managementTask(t, NewHandler(b), dlq, nil, &rate)
	b.advanceSQSMessageMoveTasks(task.Started.Add(100 * time.Millisecond))
	if task.Status != "RUNNING" || task.Moved != 1 {
		t.Fatalf("after final credit with an in-flight record: %+v", task)
	}
	if !b.DeleteMessage(dlq, held[0].ReceiptHandle) {
		t.Fatal("failed to settle held record")
	}
	b.advanceSQSMessageMoveTasks(task.Started.Add(101 * time.Millisecond))
	if task.Status != "COMPLETED" || task.Moved != 1 {
		t.Fatalf("empty source without more credit: %+v", task)
	}
}
