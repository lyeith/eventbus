package messaging

import (
	"slices"
	"time"
)

// A FIFO retry identifies one delivery of each message. Never retain its
// payload or grant a new five-minute window when extending a retried lease.
type sqsAttemptDelivery struct {
	receipt, id string
	count       int
}

func rememberSQSAttemptLocked(q *queueState, key string, messages []*Message, now time.Time) {
	deliveries := make([]sqsAttemptDelivery, len(messages))
	for i, message := range messages {
		deliveries[i] = sqsAttemptDelivery{message.ReceiptHandle, message.ID, message.ReceiveCount}
	}
	q.attempts.put(key, deliveries, now.Add(5*time.Minute))
}

// Validate the entire original batch before changing any lease. Natural
// visibility expiry leaves the same message ID and receive count waiting.
// A fresh delivery increments the count, and a move task assigns a new ID.
// An explicit visibility change can keep both, so the receipt records it.
func replaySQSAttemptLocked(q *queueState, deliveries []sqsAttemptDelivery, now time.Time, timeout time.Duration) (sqsReceiveResult, *sqsError) {
	invalid := func() (sqsReceiveResult, *sqsError) {
		return sqsReceiveResult{}, newSQSError("InvalidParameterValue", "ReceiveRequestAttemptId has been modified")
	}
	selected := make([]*Message, len(deliveries))
	waiting := make(map[string]int)
	for i, original := range deliveries {
		receipt, known := q.receipts.get(original.receipt, now)
		if !known || receipt.VisibilityChanged || receipt.Settlement != sqsReceiptUnsettled {
			return invalid()
		}
		selected[i] = q.inFlight[original.receipt]
		if selected[i] == nil {
			waiting[original.id] = i
		}
	}
	if len(waiting) > 0 {
		for _, message := range q.messages {
			if i, ok := waiting[message.ID]; ok && message.ReceiveCount == deliveries[i].count {
				selected[i] = message
			}
		}
		if slices.Contains(selected, nil) {
			return invalid()
		}
		q.messages = slices.DeleteFunc(q.messages, func(message *Message) bool {
			_, found := waiting[message.ID]
			return found
		})
	}
	for i, message := range selected {
		message.ReceiptHandle = deliveries[i].receipt
		q.rescheduleLeaseLocked(message, now.Add(timeout))
		q.inFlight[message.ReceiptHandle] = message
		selected[i] = cloneMessage(message)
	}
	return sqsReceiveResult{messages: selected, count: len(selected)}, nil
}
