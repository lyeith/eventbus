package messaging

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/lyeith/eventbus/internal/registration"
)

// Queue identifies one registration. Only the owning broker can acquire
// the messages, settings and leases. Handle copies share that registration.
type Queue struct {
	name, arn, url string
	entry          registration.Entry[Broker, queueState]
}

type queueState struct {
	*Queue
	messages                           []*Message
	inFlight                           map[string]*Message
	visibilityTimeout, retentionPeriod time.Duration
	attributes, tags                   map[string]string
	createdAt, modifiedAt, purgedAt    time.Time
	receipts                           expiryMap[sqsReceipt]
	dedup                              expiryMap[sqsDedupEntry]
	attempts                           expiryMap[[]sqsAttemptDelivery]
	sequence                           uint64
	fairQueue                          sqsFairQueue
	notify                             chan struct{}
	devCustody                         *devQueueCustody
}

func (q *Queue) Name() string { return q.name }
func (q *Queue) ARN() string  { return q.arn }
func (q *Queue) URL() string  { return q.url }

type Message struct {
	ID, Body, ReceiptHandle                                               string
	SentTimestamp, VisibleAt, ReceivedAt, FirstReceivedAt                 time.Time
	ReceiveCount                                                          int
	Attributes, SystemAttributes                                          map[string]MessageAttribute
	GroupID, DeduplicationID, SequenceNumber, SenderID, OriginalSourceARN string
}
type sqsDedupEntry struct {
	ID, Sequence string
}

// QueueMessageInput is the SNS/consumer-independent enqueue contract.
type QueueMessageInput struct {
	Body                                             string
	Attributes, SystemAttributes                     map[string]MessageAttribute
	DelaySeconds                                     *int
	MessageGroupID, MessageDeduplicationID, SenderID string
}
type QueueSendResult struct{ MessageID, MD5OfMessageBody, MD5OfMessageAttributes, MD5OfMessageSystemAttributes, SequenceNumber string }

func defaultQueueAttributes(name string) map[string]string {
	attrs := map[string]string{
		"VisibilityTimeout": "30", "MessageRetentionPeriod": "345600",
		"DelaySeconds": "0", "MaximumMessageSize": "1048576",
		"ReceiveMessageWaitTimeSeconds": "0", "SqsManagedSseEnabled": "true",
	}
	if strings.HasSuffix(name, fifoSuffix) {
		attrs["FifoQueue"] = "true"
		attrs["ContentBasedDeduplication"] = "false"
		attrs["DeduplicationScope"] = "queue"
		attrs["FifoThroughputLimit"] = "perQueue"
	}
	return attrs
}

// Publish both indexes together. The typed fixture API may choose
// sub-second durations that the wire attributes cannot represent.
func (b *Broker) registerQueueLocked(name string, attrs, tags map[string]string, visibility, retention time.Duration) *Queue {
	now := time.Now()
	q := &Queue{name: name, arn: fmt.Sprintf("arn:aws:sqs:%s:%s:%s", b.region, b.accountID, name), url: b.origin + "/queue/" + name}
	state := &queueState{
		Queue: q, attributes: attrs, tags: tags, createdAt: now, modifiedAt: now,
		messages: make([]*Message, 0), inFlight: make(map[string]*Message),
		devCustody: newDevQueueCustodyLocked(b),
	}
	applyQueueDurationsLocked(state)
	if visibility != 0 {
		state.visibilityTimeout = visibility
	}
	if retention != 0 {
		state.retentionPeriod = retention
	}
	q.entry = registration.New(b, state)
	b.queues[name] = q
	b.arnIndex[q.arn] = q
	return q
}

func applyQueueDurationsLocked(q *queueState) {
	visibility, _ := strconv.Atoi(q.attributes["VisibilityTimeout"])
	retention, _ := strconv.Atoi(q.attributes["MessageRetentionPeriod"])
	q.visibilityTimeout = time.Duration(visibility) * time.Second
	q.retentionPeriod = time.Duration(retention) * time.Second
}

// Long polls and retained mappings subscribe under the same lock as their
// state check. A queue with no subscribers needs no channel per mutation.
func (q *queueState) wakeLocked() <-chan struct{} {
	if q.notify == nil {
		q.notify = make(chan struct{})
	}
	return q.notify
}

func notifyQueueLocked(q *queueState) {
	if q.notify != nil {
		close(q.notify)
		q.notify = nil
	}
}

func (q *queueState) nextSequenceLocked() string {
	q.sequence++
	return strconv.FormatUint(q.sequence, 10)
}
func (q *Queue) fifo() bool { return strings.HasSuffix(q.name, fifoSuffix) }
func cloneMessageAttributes(attributes map[string]MessageAttribute) map[string]MessageAttribute {
	if attributes == nil {
		return nil
	}
	copy := make(map[string]MessageAttribute, len(attributes))
	for name, value := range attributes {
		value.BinaryValue = append([]byte(nil), value.BinaryValue...)
		copy[name] = value
	}
	return copy
}
func cloneMessage(msg *Message) *Message {
	copy := *msg
	copy.Attributes = cloneMessageAttributes(msg.Attributes)
	copy.SystemAttributes = cloneMessageAttributes(msg.SystemAttributes)
	return &copy
}

// CreateQueue preserves the harness's direct broker constructor. API creation
// uses createSQSQueue so explicitly supplied zero attributes remain zero.
func (b *Broker) CreateQueue(name string, visibility, retention time.Duration) *Queue {
	b.mu.Lock()
	defer b.mu.Unlock()
	if existing := b.queues[name]; existing != nil {
		return existing
	}
	attrs := defaultQueueAttributes(name)
	if visibility != 0 {
		attrs["VisibilityTimeout"] = strconv.Itoa(int(visibility.Seconds()))
	}
	if retention != 0 {
		attrs["MessageRetentionPeriod"] = strconv.Itoa(int(retention.Seconds()))
	}
	return b.registerQueueLocked(name, attrs, make(map[string]string), visibility, retention)
}

func (b *Broker) GetQueue(name string) *Queue {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.queues[name]
}
func (b *Broker) ListQueues() []*Queue {
	b.mu.RLock()
	defer b.mu.RUnlock()
	queues := make([]*Queue, 0, len(b.queues))
	for _, q := range b.queues {
		queues = append(queues, q)
	}
	sort.Slice(queues, func(i, j int) bool { return queues[i].name < queues[j].name })
	return queues
}
func (b *Broker) GetQueueByARN(arn string) *Queue {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.arnIndex[arn]
}

// Wait for the selected queue without blocking unrelated registry lookups.
// Its name becomes reusable only when this registration is retired.
func (b *Broker) DeleteQueue(handle *Queue) bool {
	q := b.lockQueue(handle)
	if q == nil {
		return false
	}
	defer q.unlock()
	q.entry.Retire(&b.mu, func() {
		delete(b.arnIndex, q.arn)
		delete(b.queues, q.name)
		now := time.Now()
		b.queueCooldowns.prune(now)
		b.queueCooldowns.put(q.name, struct{}{}, now.Add(time.Minute))
	})
	releaseAllDevSQSCustodyLocked(q)
	notifyQueueLocked(q)
	return true
}

func (b *Broker) lockQueue(q *Queue) *queueState {
	if q == nil {
		return nil
	}
	return q.entry.Lock(b)
}

func (q *queueState) unlock() { q.entry.Unlock() }

func (b *Broker) SendQueueMessage(handle *Queue, input QueueMessageInput) (QueueSendResult, error) {
	if handle == nil {
		return QueueSendResult{}, newSQSError("QueueDoesNotExist", "Queue does not exist")
	}
	if err := prepareMessageInput(&input); err != nil {
		return QueueSendResult{}, err
	}
	q := b.lockQueue(handle)
	if q == nil {
		return QueueSendResult{}, newSQSError("QueueDoesNotExist", "Queue does not exist")
	}
	defer q.unlock()
	maximum, _ := strconv.Atoi(q.attributes["MaximumMessageSize"])
	if messageSize(input.Body, input.Attributes) > maximum {
		return QueueSendResult{}, newSQSError("InvalidParameterValue", "Message exceeds MaximumMessageSize")
	}
	delay, _ := strconv.Atoi(q.attributes["DelaySeconds"])
	if input.DelaySeconds != nil {
		delay = *input.DelaySeconds
	}
	if q.fifo() {
		if input.DelaySeconds != nil {
			return QueueSendResult{}, newSQSError("InvalidParameterValue", "DelaySeconds is not supported per message on FIFO queues")
		}
		if input.MessageGroupID == "" {
			return QueueSendResult{}, newSQSError("MissingParameter", "MessageGroupId is required for FIFO queues")
		}
		if input.MessageDeduplicationID == "" {
			if q.attributes["ContentBasedDeduplication"] != "true" {
				return QueueSendResult{}, newSQSError("InvalidParameterValue", "MessageDeduplicationId is required when content-based deduplication is disabled")
			}
			sum := sha256.Sum256([]byte(input.Body))
			input.MessageDeduplicationID = hex.EncodeToString(sum[:])
		}
	} else if input.MessageDeduplicationID != "" {
		return QueueSendResult{}, newSQSError("InvalidParameterValue", "MessageDeduplicationId is only supported on FIFO queues")
	}
	result := QueueSendResult{MD5OfMessageBody: md5Body(input.Body), MD5OfMessageAttributes: md5Attributes(input.Attributes), MD5OfMessageSystemAttributes: md5Attributes(input.SystemAttributes)}
	now := time.Now()
	dedupKey := sqsDedupKeyLocked(q, input.MessageGroupID, input.MessageDeduplicationID)
	if q.fifo() {
		if existing, ok := q.dedup.get(dedupKey, now); ok {
			result.MessageID = existing.ID
			result.SequenceNumber = existing.Sequence
			return result, nil
		}
	}
	result.MessageID = uuid.NewString()
	if err := admitDevSQSMessageLocked(q, result.MessageID); err != nil {
		return QueueSendResult{}, err
	}
	if q.fifo() {
		result.SequenceNumber = q.nextSequenceLocked()
		rememberSQSDedupLocked(q, dedupKey, result.MessageID, result.SequenceNumber, now)
	}
	sender := input.SenderID
	if sender == "" {
		sender = b.accountID
	}
	message := &Message{ID: result.MessageID, Body: input.Body, SentTimestamp: now, VisibleAt: now.Add(time.Duration(delay) * time.Second), Attributes: input.Attributes, SystemAttributes: cloneMessageAttributes(input.SystemAttributes), GroupID: input.MessageGroupID, DeduplicationID: input.MessageDeduplicationID, SequenceNumber: result.SequenceNumber, SenderID: sender}
	q.messages = append(q.messages, message)
	notifyQueueLocked(q)
	return result, nil
}

func sqsDedupKeyLocked(q *queueState, group, id string) string {
	if q.attributes["DeduplicationScope"] == "messageGroup" {
		return group + "\x00" + id
	}
	return id
}

func rememberSQSDedupLocked(q *queueState, key, id, sequence string, now time.Time) {
	q.dedup.prune(now)
	q.dedup.put(key, sqsDedupEntry{ID: id, Sequence: sequence}, now.Add(5*time.Minute))
}

// endSQSLeaseLocked removes one current lease and records its occupied time.
func endSQSLeaseLocked(q *queueState, receipt string, message *Message, end time.Time) {
	if !q.fifo() {
		q.fairQueue.finish(message, end)
	}
	delete(q.inFlight, receipt)
}

func (q *queueState) retainedLocked(message *Message, now time.Time) bool {
	return q.retentionPeriod <= 0 || now.Before(message.SentTimestamp.Add(q.retentionPeriod))
}

// Maintenance can release the source for registry lookup and ordered
// transfer. Only return state reacquired from the same registration.
func (b *Broker) lockMaintainedQueue(handle *Queue, cutoff time.Time) (*queueState, int) {
	return b.maintainQueue(b.lockQueue(handle), cutoff)
}

func (b *Broker) maintainQueue(q *queueState, cutoff time.Time) (*queueState, int) {
	if q == nil {
		return nil, 0
	}
	if raw := q.attributes["RedrivePolicy"]; raw != "" && len(q.inFlight) > 0 {
		handle := q.Queue
		q.unlock()
		b.redriveExpiredSQS(handle, raw, cutoff)
		q = b.lockQueue(handle)
		if q == nil {
			return nil, 0
		}
	}
	now := time.Now()
	if cutoff.After(now) {
		now = cutoff
	}
	return q, q.pruneLocked(cutoff, now)
}

// Visibility returns and redrive share one cutoff. Retention keeps advancing
// while waiting for either the initial lock or a transfer to finish.
func (q *queueState) pruneLocked(cutoff, now time.Time) int {
	changed := false
	waiting := q.messages[:0]
	for _, message := range q.messages {
		if q.retainedLocked(message, now) {
			waiting = append(waiting, message)
		} else {
			releaseDevSQSMessageLocked(q, message.ID)
			changed = true
		}
	}
	clear(q.messages[len(waiting):])
	q.messages = waiting
	count := 0
	fifo := q.fifo()
	for handle, message := range q.inFlight {
		if !q.retainedLocked(message, now) {
			endSQSLeaseLocked(q, handle, message, message.SentTimestamp.Add(q.retentionPeriod))
			releaseDevSQSMessageLocked(q, message.ID)
			changed = true
			continue
		}
		if !cutoff.Before(message.VisibleAt) {
			endSQSLeaseLocked(q, handle, message, cutoff)
			message.ReceiptHandle = ""
			q.messages = append(q.messages, message)
			count++
		}
	}
	if !fifo {
		q.fairQueue.expire(now)
	}
	// New sends and transfers append destination-owned increasing sequences;
	// pruning/receiving only removes entries. Visibility returns are the only
	// insertion which can place an older FIFO sequence behind a waiting tail.
	if count > 0 && fifo {
		sort.SliceStable(q.messages, func(i, j int) bool {
			left, _ := strconv.ParseUint(q.messages[i].SequenceNumber, 10, 64)
			right, _ := strconv.ParseUint(q.messages[j].SequenceNumber, 10, 64)
			return left < right
		})
	}
	q.receipts.prune(now)
	q.attempts.prune(now)
	if count > 0 || changed {
		notifyQueueLocked(q)
	}
	return count
}
func (b *Broker) RequeueExpired(handle *Queue) int {
	q, count := b.lockMaintainedQueue(handle, time.Now())
	if q != nil {
		q.unlock()
	}
	return count
}

type sqsReceiveOptions struct {
	ownedOnly       bool
	nativeSnapshots bool
}

type sqsReceiveDisposition uint8

const (
	sqsReceiveLease sqsReceiveDisposition = iota
	sqsReceiveSkip
	sqsReceiveDiscard
)

type sqsReceiveResult struct {
	custodyEmpty bool
	discarded    int        // Source-filtered messages removed without a handler lease.
	messages     []*Message // Detached native snapshots, only when requested.
	count        int        // Actual leases, independent of their wire projection.
}

// admission observes a prospective native receive snapshot before its receipt,
// count or visibility is committed. Lambda batch byte admission uses this same
// FIFO/fairness owner; ordinary SQS receives pass nil and keep their wire flow.
func collectVisibleForReceiveLocked(q *queueState, limit int, visibility time.Duration, now time.Time, admission func(*Message) sqsReceiveDisposition, snapshots bool) sqsReceiveResult {
	fifo := q.fifo()
	blocked := make(map[string]bool)
	if fifo {
		for _, message := range q.inFlight {
			blocked[message.GroupID] = true
		}
	}
	var groupCount map[string]int
	if fifo && limit > maxSQSReceiveCount {
		groupCount = make(map[string]int)
	}
	var order []int
	if !fifo {
		order = standardReceiveOrderLocked(q, now)
	}
	var result sqsReceiveResult
	changed := 0
	for position := range q.messages {
		if result.count >= limit || result.discarded >= maxFilteredSQSPerReceive {
			break
		}
		index := position
		if order != nil {
			index = order[position]
		}
		message := q.messages[index]
		if now.Before(message.VisibleAt) || fifo && (blocked[message.GroupID] || groupCount[message.GroupID] >= maxSQSReceiveCount) {
			if fifo && now.Before(message.VisibleAt) {
				blocked[message.GroupID] = true
			}
			continue
		}
		prepared := *message
		prepared.ReceiptHandle = uuid.NewString()
		prepared.VisibleAt = now.Add(visibility)
		prepared.ReceivedAt = now
		if prepared.FirstReceivedAt.IsZero() {
			prepared.FirstReceivedAt = now
		}
		prepared.ReceiveCount++
		disposition := sqsReceiveLease
		if admission != nil {
			disposition = admission(&prepared)
		}
		if disposition == sqsReceiveSkip {
			if fifo {
				// A deferred record still owns its group's head.
				blocked[message.GroupID] = true
			}
			continue
		}

		q.messages[index] = nil
		changed = max(changed, index+1)
		if disposition == sqsReceiveDiscard {
			// Filtering removes the record without issuing or settling a receipt.
			releaseDevSQSMessageLocked(q, message.ID)
			result.discarded++
			continue
		}
		*message = prepared
		q.inFlight[message.ReceiptHandle] = message
		issueSQSReceiptLocked(q, message)
		result.count++
		if groupCount != nil {
			groupCount[message.GroupID]++
		}
		if snapshots {
			result.messages = append(result.messages, cloneMessage(message))
		}
	}
	// Compact only the visited prefix in queue order. The untouched tail
	// moves once and the vacated slots release their payload references.
	if changed != 0 {
		kept := slices.DeleteFunc(q.messages[:changed], func(m *Message) bool { return m == nil })
		q.messages = slices.Delete(q.messages, len(kept), changed)
	}
	if result.discarded != 0 {
		notifyQueueLocked(q)
	}
	return result
}
func (b *Broker) ReceiveMessages(q *Queue, max int, wait time.Duration) []*Message {
	if max <= 0 {
		max = 1
	}
	if max > 10 {
		max = 10
	}
	if wait > maxWaitTime {
		wait = maxWaitTime
	}
	messages, _ := b.receiveSQS(context.Background(), q, max, wait, nil, "")
	return messages
}
func (b *Broker) receiveSQS(ctx context.Context, q *Queue, max int, wait time.Duration, visibility *time.Duration, attempt string) ([]*Message, *sqsError) {
	result, failure := b.receiveSQSWithOwnership(ctx, q, max, wait, visibility, attempt, nil, sqsReceiveOptions{nativeSnapshots: true})
	return result.messages, failure
}

func (b *Broker) receiveSQSWithOwnership(ctx context.Context, handle *Queue, max int, wait time.Duration, visibility *time.Duration, attempt string, admission func(*Message) sqsReceiveDisposition, options sqsReceiveOptions) (sqsReceiveResult, *sqsError) {
	deadline := time.Now().Add(wait)
	for {
		if admission != nil && ctx.Err() != nil {
			return sqsReceiveResult{}, nil
		}
		if !options.ownedOnly {
			b.advanceSQSMessageMoveTasks(time.Now())
		}
		q := b.lockQueue(handle)
		if q == nil {
			return sqsReceiveResult{}, newSQSError("QueueDoesNotExist", "Queue does not exist")
		}
		if options.ownedOnly && !hasDevSQSCustodyLocked(q) {
			q.unlock()
			return sqsReceiveResult{custodyEmpty: true}, nil
		}
		cutoff := time.Now()
		q, _ = b.maintainQueue(q, cutoff)
		if q == nil {
			return sqsReceiveResult{}, newSQSError("QueueDoesNotExist", "Queue does not exist")
		}
		if options.ownedOnly && !hasDevSQSCustodyLocked(q) {
			q.unlock()
			return sqsReceiveResult{custodyEmpty: true}, nil
		}
		// Maintenance can block on unrelated work. Grant visibility from
		// selection, while the poll deadline still runs from the first call.
		now := time.Now()
		timeout := q.visibilityTimeout
		if visibility != nil {
			timeout = *visibility
		}
		if attempt != "" {
			if deliveries, ok := q.attempts.get(attempt, now); ok {
				result, err := replaySQSAttemptLocked(q, deliveries, now, timeout)
				q.unlock()
				return result, err
			}
		}
		candidateSeen := false
		choose := admission
		if admission != nil || options.ownedOnly {
			choose = func(candidate *Message) sqsReceiveDisposition {
				if options.ownedOnly && !ownsDevSQSMessageLocked(q, candidate.ID) {
					return sqsReceiveSkip
				}
				if admission == nil {
					return sqsReceiveLease
				}
				disposition := admission(candidate)
				candidateSeen = candidateSeen || disposition == sqsReceiveSkip
				return disposition
			}
		}
		result := collectVisibleForReceiveLocked(q, max, timeout, now, choose, options.nativeSnapshots || attempt != "")
		if result.count > 0 {
			if attempt != "" {
				rememberSQSAttemptLocked(q, attempt, result.messages, now)
			}
			q.unlock()
			return result, nil
		}
		// A consumer byte budget that rejects every eligible candidate is a
		// completed bounded receive, not an empty queue to repeatedly long poll.
		if options.ownedOnly && !hasDevSQSCustodyLocked(q) {
			q.unlock()
			return sqsReceiveResult{custodyEmpty: true}, nil
		}
		if candidateSeen || wait <= 0 || !time.Now().Before(deadline) {
			q.unlock()
			return sqsReceiveResult{}, nil
		}
		if result.discarded >= maxFilteredSQSPerReceive {
			q.unlock()
			continue // Bound filter work per lock acquisition.
		}
		wake := q.wakeLocked()
		next := deadline
		considerWake := func(message *Message) {
			if options.ownedOnly && q.retentionPeriod > 0 {
				expires := message.SentTimestamp.Add(q.retentionPeriod)
				if expires.Before(next) {
					next = expires
				}
			}
			if message.VisibleAt.After(cutoff) && message.VisibleAt.Before(next) {
				next = message.VisibleAt
			}
		}
		for _, message := range q.messages {
			considerWake(message)
		}
		for _, message := range q.inFlight {
			considerWake(message)
		}
		q.unlock()
		timer := time.NewTimer(time.Until(next))
		select {
		case <-ctx.Done():
			timer.Stop()
			return sqsReceiveResult{}, nil
		case <-wake:
			timer.Stop()
		case <-timer.C:
		}
	}
}

func (b *Broker) QueueDepth(handle *Queue) (waiting, inFlight int) {
	q, _ := b.lockMaintainedQueue(handle, time.Now())
	if q == nil {
		return 0, 0
	}
	defer q.unlock()
	now := time.Now()
	for _, message := range q.messages {
		if !now.Before(message.VisibleAt) {
			waiting++
		}
	}
	return waiting, len(q.inFlight)
}
func (b *Broker) PurgeQueue(handle *Queue) {
	q := b.lockQueue(handle)
	if q == nil {
		return
	}
	defer q.unlock()
	purgeSQSQueueLocked(q, time.Now())
}

func purgeSQSQueueLocked(q *queueState, now time.Time) {
	releaseAllDevSQSCustodyLocked(q)
	q.fairQueue = sqsFairQueue{}
	q.messages = nil
	q.inFlight = make(map[string]*Message)
	q.attempts = expiryMap[[]sqsAttemptDelivery]{}
	q.purgedAt = now
	notifyQueueLocked(q)
}

type queueTransfer struct {
	source, destination *queueState
}

func (p queueTransfer) unlock() {
	p.destination.unlock()
	p.source.unlock()
}

// All transfers take both locks in name order. Reject equal names first:
// a retired handle and its replacement have different addresses but no order.
func (b *Broker) lockQueueTransfer(source, destination *Queue) (queueTransfer, string) {
	const missingSource = "Source queue does not exist."
	const missingDestination = "Destination queue does not exist."
	if source == nil {
		return queueTransfer{}, missingSource
	}
	if destination == nil {
		return queueTransfer{}, missingDestination
	}
	if source.name == destination.name || source.fifo() != destination.fifo() {
		return queueTransfer{}, "Destination queue must be a different queue of the same type."
	}
	first, second := source, destination
	firstError, secondError := missingSource, missingDestination
	if first.name > second.name {
		first, second = second, first
		firstError, secondError = secondError, firstError
	}
	left := b.lockQueue(first)
	if left == nil {
		return queueTransfer{}, firstError
	}
	right := b.lockQueue(second)
	if right == nil {
		left.unlock()
		return queueTransfer{}, secondError
	}
	if first == destination {
		return queueTransfer{source: right, destination: left}, ""
	}
	return queueTransfer{source: left, destination: right}, ""
}

func (b *Broker) MoveMessage(source, destination *Queue, receipt string) bool {
	pair, failure := b.lockQueueTransfer(source, destination)
	if failure != "" {
		return false
	}
	defer pair.unlock()
	now := time.Now()
	message, current := currentSQSReceiptLocked(pair.source, receipt, now)
	return current && pair.move(message, now)
}

func (p queueTransfer) move(message *Message, now time.Time) bool {
	source, destination := p.source, p.destination
	if err := admitDevSQSMessageLocked(destination, message.ID); err != nil {
		return false
	}
	receipt := message.ReceiptHandle
	endSQSLeaseLocked(source, receipt, message, now)
	message.ReceiptHandle = ""
	message.VisibleAt = now
	message.OriginalSourceARN = source.arn
	if destination.fifo() {
		message.SequenceNumber = destination.nextSequenceLocked()
		message.DeduplicationID = message.ID
		message.SentTimestamp = now
	}
	destination.messages = append(destination.messages, message)
	releaseDevSQSMessageLocked(source, message.ID)
	notifyQueueLocked(source)
	notifyQueueLocked(destination)
	return true
}

func eligibleForRedrive(q *queueState, message *Message, now time.Time, maxCount int) bool {
	return message != nil && !now.Before(message.VisibleAt) && message.ReceiveCount >= maxCount && q.retainedLocked(message, now)
}

func (b *Broker) redriveExpiredSQS(handle *Queue, raw string, now time.Time) {
	policy, err := parseRedrivePolicy(raw)
	if err != nil {
		return
	}
	destination := b.GetQueueByARN(policy.DeadLetterTargetARN)
	if destination == nil {
		return
	}
	source := b.lockQueue(handle)
	if source == nil {
		return
	}
	var receipts []string
	for receipt, message := range source.inFlight {
		if eligibleForRedrive(source, message, now, policy.MaxReceiveCount) {
			receipts = append(receipts, receipt)
		}
	}
	source.unlock()
	for _, receipt := range receipts {
		// The policy and lease may have changed while acquiring the pair.
		pair, failure := b.lockQueueTransfer(handle, destination)
		if failure != "" {
			return
		}
		if pair.source.attributes["RedrivePolicy"] != raw {
			pair.unlock()
			return
		}
		message := pair.source.inFlight[receipt]
		start := time.Now()
		if eligibleForRedrive(pair.source, message, now, policy.MaxReceiveCount) && pair.source.retainedLocked(message, start) {
			pair.move(message, start)
		}
		pair.unlock()
	}
}
