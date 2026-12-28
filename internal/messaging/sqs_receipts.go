package messaging

import (
	"context"
	"time"
)

// SQSLambdaReceiptOutcome is queue-owned evidence about one original delivery.
// It contains no receipt handle or message payload. NativeSettled proves a native
// caller deleted the current receipt; it does not identify that caller.
type SQSLambdaReceiptOutcome string

const (
	SQSLambdaReceiptMappingSettled   SQSLambdaReceiptOutcome = "mapping_settled"
	SQSLambdaReceiptNativeSettled    SQSLambdaReceiptOutcome = "native_settled"
	SQSLambdaReceiptUnacknowledged   SQSLambdaReceiptOutcome = "unacknowledged"
	SQSLambdaReceiptStaleOrExpired   SQSLambdaReceiptOutcome = "stale_or_expired"
	SQSLambdaReceiptUnknown          SQSLambdaReceiptOutcome = "unknown"
	SQSLambdaReceiptQueueUnavailable SQSLambdaReceiptOutcome = "queue_unavailable"
)

func (outcome SQSLambdaReceiptOutcome) Settled() bool {
	return outcome == SQSLambdaReceiptMappingSettled || outcome == SQSLambdaReceiptNativeSettled
}

type sqsReceiptSettlement uint8

const (
	sqsReceiptUnsettled sqsReceiptSettlement = iota
	sqsReceiptNativeSettlement
	sqsReceiptMappingSettlement
)

// sqsReceipt retains native issuance until the existing grace deadline. Only an
// actual current/unexpired deletion records its settlement origin. Issuance
// still permits the AWS stale-delete no-op; expiry, redrive and purge never
// produce settlement proof or extend this history's lifetime.
type sqsReceipt struct {
	Settlement        sqsReceiptSettlement
	VisibilityChanged bool
}

func issueSQSReceiptLocked(q *queueState, message *Message) {
	q.receipts.put(message.ReceiptHandle, sqsReceipt{}, message.SentTimestamp.Add(q.retentionPeriod+12*time.Hour))
}

// DeleteMessage settles only a current, unexpired receipt. Native HTTP and local
// consumers share the same locked settlement; previously issued stale handles
// may be accepted as HTTP no-ops, but cannot delete a later lease.
func (b *Broker) DeleteMessage(q *Queue, receipt string) bool {
	settled, _ := b.deleteSQSReceipt(q, receipt)
	return settled
}

// deleteSQSReceipt owns native deletion mechanics for typed and HTTP callers.
// Exact current settlement needs no unrelated queue-wide scans. Noncurrent
// receipts retain the existing redrive/expiry transitions before deciding the
// AWS issued-stale no-op. The adapter chooses whether that no-op is success.
func (b *Broker) deleteSQSReceipt(q *Queue, receipt string) (bool, *sqsError) {
	state := b.lockQueue(q)
	if state == nil {
		return false, newSQSError("QueueDoesNotExist", "The specified queue does not exist")
	}
	cutoff := time.Now()
	if settleCurrentSQSReceiptLocked(state, receipt, sqsReceiptNativeSettlement, cutoff) {
		state.unlock()
		return true, nil
	}
	state, _ = b.maintainQueue(state, cutoff)
	if state == nil {
		return false, newSQSError("QueueDoesNotExist", "The specified queue does not exist")
	}
	defer state.unlock()
	now := time.Now()
	if settleCurrentSQSReceiptLocked(state, receipt, sqsReceiptNativeSettlement, now) {
		return true, nil
	}
	if _, known := state.receipts.get(receipt, now); known {
		return false, nil
	}
	return false, newSQSError("ReceiptHandleIsInvalid", "The receipt handle is invalid")
}

func currentSQSReceiptLocked(q *queueState, receipt string, now time.Time) (*Message, bool) {
	message := q.inFlight[receipt]
	return message, message != nil && now.Before(message.VisibleAt) && q.retainedLocked(message, now)
}

func (b *Broker) ExtendMessageVisibility(q *Queue, receipt string, timeout time.Duration) bool {
	return b.changeVisibility(q, receipt, timeout) == nil
}

func (b *Broker) changeVisibility(q *Queue, handle string, timeout time.Duration) *sqsError {
	state := b.lockQueue(q)
	if state == nil {
		return newSQSError("QueueDoesNotExist", "The specified queue does not exist")
	}
	defer state.unlock()
	now := time.Now()
	message, current := currentSQSReceiptLocked(state, handle, now)
	if !current {
		return newSQSError("ReceiptHandleIsInvalid", "The receipt handle is invalid or expired")
	}
	deadline := now.Add(timeout)
	if deadline.After(message.ReceivedAt.Add(12 * time.Hour)) {
		return newSQSError("InvalidParameterValue", "VisibilityTimeout exceeds the maximum time left")
	}
	state.receipts.update(handle, func(issued *sqsReceipt) { issued.VisibilityChanged = true })
	state.rescheduleLeaseLocked(message, deadline)
	return nil
}

// Both explicit visibility changes and FIFO replays can shorten a lease
// behind an existing long poll. Publish the new deadline under the same lock.
func (q *queueState) rescheduleLeaseLocked(message *Message, deadline time.Time) {
	message.VisibleAt = deadline
	notifyQueueLocked(q)
}

func settleCurrentSQSReceiptLocked(q *queueState, receipt string, origin sqsReceiptSettlement, now time.Time) bool {
	message, current := currentSQSReceiptLocked(q, receipt, now)
	if !current {
		return false
	}
	endSQSLeaseLocked(q, receipt, message, now)
	q.receipts.update(receipt, func(issued *sqsReceipt) { issued.Settlement = origin })
	releaseDevSQSMessageLocked(q, message.ID)
	notifyQueueLocked(q)
	return true
}

func inspectSQSLambdaReceiptLocked(q *queueState, receipt string, now time.Time) SQSLambdaReceiptOutcome {
	if message, current := currentSQSReceiptLocked(q, receipt, now); message != nil {
		if current {
			return SQSLambdaReceiptUnacknowledged
		}
		return SQSLambdaReceiptStaleOrExpired
	}
	issued, known := q.receipts.get(receipt, now)
	if !known {
		return SQSLambdaReceiptUnknown
	}
	switch issued.Settlement {
	case sqsReceiptNativeSettlement:
		return SQSLambdaReceiptNativeSettled
	case sqsReceiptMappingSettlement:
		return SQSLambdaReceiptMappingSettled
	default:
		// The issued original is no longer current. Its expiry, supersession,
		// purge or redrive cannot be mistaken for successful deletion.
		return SQSLambdaReceiptStaleOrExpired
	}
}

// EvaluateSQSLambdaReceiptContext inspects an original bound delivery without
// mutation when acknowledge is false. On true, only its exact current receipt
// is settled; native prior settlement stays distinguishable from mapping ACK.
// An inspection after failed/canceled execution can use a fresh bounded context
// only after the invocation has joined. Cancellation/error is never success.
// Neither mode runs housekeeping or changes another receipt's ownership.
func (b *Broker) EvaluateSQSLambdaReceiptContext(ctx context.Context, q *Queue, receipt string, acknowledge bool) (SQSLambdaReceiptOutcome, error) {
	if err := ctx.Err(); err != nil {
		return SQSLambdaReceiptUnknown, err
	}
	state := b.lockQueue(q)
	if state == nil {
		return SQSLambdaReceiptQueueUnavailable, ErrQueueUnavailable
	}
	defer state.unlock()
	if err := ctx.Err(); err != nil {
		return SQSLambdaReceiptUnknown, err
	}
	now := time.Now()
	outcome := inspectSQSLambdaReceiptLocked(state, receipt, now)
	if acknowledge && outcome == SQSLambdaReceiptUnacknowledged {
		if settleCurrentSQSReceiptLocked(state, receipt, sqsReceiptMappingSettlement, now) {
			return SQSLambdaReceiptMappingSettled, nil
		}
	}
	return outcome, nil
}

// AcknowledgeSQSLambdaReceiptContext preserves the original bool mapping port.
// Native current settlement and proven prior settlement are both success; merely
// issued stale/expired/unknown receipts cannot acknowledge any later lease.
func (b *Broker) AcknowledgeSQSLambdaReceiptContext(ctx context.Context, q *Queue, receipt string) (bool, error) {
	outcome, err := b.EvaluateSQSLambdaReceiptContext(ctx, q, receipt, true)
	return err == nil && outcome.Settled(), err
}
