package messaging

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lyeith/eventbus/internal/devactivity"
	"github.com/lyeith/eventbus/internal/sqsevent"
)

// Development custody accounts for accepted native messages while an enabled
// Lambda mapping can execute them. It owns no receive, retry or redrive policy.
// Broker.mu protects construction. The queue lock protects registrations and leases.
type devBrokerCustody struct {
	activity    devactivity.Activity
	created     bool
	interrupted atomic.Bool
}

type devQueueCustody struct {
	*devBrokerCustody
	registrations int
	messages      map[string]*devactivity.Lease
}

// SetDevActivity configures an optional observer before any queue exists. The
// observer must not call back into the broker, including from completion.
func (b *Broker) SetDevActivity(activity devactivity.Activity) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.devCustody != nil && (b.devCustody.created || b.devCustody.activity != nil) {
		return errors.New("SQS development activity must be configured before queue creation")
	}
	b.devCustody = &devBrokerCustody{activity: activity}
	return nil
}

func newDevQueueCustodyLocked(b *Broker) *devQueueCustody {
	if b.devCustody == nil {
		b.devCustody = &devBrokerCustody{}
	}
	b.devCustody.created = true
	if b.devCustody.activity == nil {
		return nil
	}
	return &devQueueCustody{devBrokerCustody: b.devCustody, messages: make(map[string]*devactivity.Lease)}
}

// An interrupted observer must not stop native settlement or prevent release
// of sibling messages. Keep the failure even after the queue is deleted.
func (owner *devBrokerCustody) release(lease *devactivity.Lease) {
	if lease.Join(nil) != nil {
		owner.interrupted.Store(true)
	}
}

// DevEvidence exposes ownership failures without waiting for pending work
// or creating a delivery owner during inspection.
func (b *Broker) DevEvidence() error {
	b.mu.RLock()
	custody, deliveries := b.devCustody, b.snsRetry
	b.mu.RUnlock()
	var result error
	if custody != nil && custody.interrupted.Load() {
		result = errors.New("SQS message custody release was interrupted")
	}
	if deliveries != nil {
		deliveries.mu.Lock()
		result = errors.Join(result, deliveries.evidenceErr)
		deliveries.mu.Unlock()
	}
	return result
}

// RegisterSQSLambdaCustody binds a mapping to this exact queue instance. The
// first mapping adopts queued and in-flight messages before publishing its
// registration. A partial observer failure leaves native queue state untouched.
// Release only after every mapping worker joins; the final release leaves all
// remaining native messages paused, with no autonomous mapping able to run them.
func (b *Broker) RegisterSQSLambdaCustody(queue *Queue) (func(), error) {
	q := b.lockQueue(queue)
	if q == nil {
		return nil, ErrQueueUnavailable
	}
	defer q.unlock()
	owner := q.devCustody
	if owner == nil {
		return func() {}, nil
	}
	if owner.registrations == 0 {
		leases := make(map[string]*devactivity.Lease, len(q.messages)+len(q.inFlight))
		adopt := func(message *Message) error {
			if _, exists := leases[message.ID]; exists {
				return nil
			}
			lease, err := beginDevSQSMessage(owner, message.ID)
			if err != nil {
				return err
			}
			leases[message.ID] = lease
			return nil
		}
		var err error
		for _, message := range q.messages {
			if err = adopt(message); err != nil {
				break
			}
		}
		if err == nil {
			for _, message := range q.inFlight {
				if err = adopt(message); err != nil {
					break
				}
			}
		}
		if err != nil {
			for _, lease := range leases {
				owner.release(lease)
			}
			return nil, err
		}
		owner.messages = leases
	}
	owner.registrations++
	notifyQueueLocked(q)
	return sync.OnceFunc(func() {
		q := b.lockQueue(queue)
		if q == nil {
			return // Deletion already released custody for this instance.
		}
		defer q.unlock()
		q.devCustody.registrations--
		if q.devCustody.registrations == 0 {
			releaseAllDevSQSCustodyLocked(q)
		}
		notifyQueueLocked(q)
	}), nil
}

// SQSLambdaCustodyState captures custody and its wake signal under the native
// queue lock. Delays and invisible leases remain pending until native settlement
// or removal; a queue with the same ARN after recreation is a different owner.
func (b *Broker) SQSLambdaCustodyState(queue *Queue) (bool, <-chan struct{}, error) {
	q := b.lockQueue(queue)
	if q == nil {
		return false, nil, ErrQueueUnavailable
	}
	defer q.unlock()
	return q.devCustody != nil && len(q.devCustody.messages) != 0, q.wakeLocked(), nil
}

// ReceiveOwnedSQSLambdaEventContext uses the canonical native receive and JSON
// byte admission. Only retained message IDs can gain a new receipt. Empty
// custody ends a continuation long poll immediately, including after peer ack.
func (b *Broker) ReceiveOwnedSQSLambdaEventContext(ctx context.Context, q *Queue, max int, wait time.Duration, budget int) (sqsevent.Event, error) {
	batch, err := b.ReceiveOwnedSQSLambdaBatchContext(ctx, q, max, wait, budget)
	return sqsevent.Event{Records: batch.Records}, err
}

// ReceiveOwnedSQSLambdaBatchContext carries the same admitted wire payload for
// retained continuations. Custody changes neither native selection nor leases.
func (b *Broker) ReceiveOwnedSQSLambdaBatchContext(ctx context.Context, q *Queue, max int, wait time.Duration, budget int) (sqsevent.Batch, error) {
	return b.ReceiveSQSLambdaMappingBatchContext(ctx, q, SQSLambdaBatchOptions{MaxRecords: max, Wait: wait, MaxPayloadBytes: budget, OwnedOnly: true})
}

func beginDevSQSMessage(owner *devQueueCustody, id string) (*devactivity.Lease, error) {
	lease, err := owner.activity.BeginActivity("sqs_message", id)
	if err != nil {
		return nil, err
	}
	if lease == nil {
		return nil, errors.New("development SQS activity returned no completion")
	}
	return lease, nil
}

// The native caller must invoke this after validation and before mutating queue
// data. A mapped destination acquires ownership before the source releases it.
func admitDevSQSMessageLocked(q *queueState, id string) error {
	owner := q.devCustody
	if owner == nil || owner.registrations == 0 {
		return nil
	}
	if _, exists := owner.messages[id]; exists {
		return nil
	}
	lease, err := beginDevSQSMessage(owner, id)
	if err != nil {
		return newSQSError("ServiceUnavailable", "Development SQS ownership admission is unavailable")
	}
	owner.messages[id] = lease
	return nil
}

func releaseDevSQSMessageLocked(q *queueState, id string) {
	if q.devCustody == nil {
		return
	}
	if lease, exists := q.devCustody.messages[id]; exists {
		delete(q.devCustody.messages, id)
		q.devCustody.release(lease)
	}
}

func releaseAllDevSQSCustodyLocked(q *queueState) {
	if q.devCustody == nil {
		return
	}
	for id := range q.devCustody.messages {
		releaseDevSQSMessageLocked(q, id)
	}
}

func hasDevSQSCustodyLocked(q *queueState) bool {
	return q.devCustody == nil || len(q.devCustody.messages) != 0
}

func ownsDevSQSMessageLocked(q *queueState, id string) bool {
	if q.devCustody == nil {
		return true // Ordinary mode retains its existing native receive behavior.
	}
	_, owned := q.devCustody.messages[id]
	return owned
}
