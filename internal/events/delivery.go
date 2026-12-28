package events

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/lyeith/eventbus/internal/devactivity"
)

type scheduledEvent struct {
	Version    string         `json:"version"`
	ID         string         `json:"id"`
	DetailType string         `json:"detail-type"`
	Source     string         `json:"source"`
	Account    string         `json:"account"`
	Time       string         `json:"time"`
	Region     string         `json:"region"`
	Resources  []string       `json:"resources"`
	Detail     map[string]any `json:"detail"`
}

func (s *Service) wait(ctx context.Context, duration time.Duration, changed <-chan struct{}) bool {
	timer := s.dev.Clock.NewTimer(max(0, duration))
	defer timer.Stop()
	select {
	case <-timer.C():
		return ctx.Err() == nil
	case <-changed:
		return false
	case <-ctx.Done():
		return false
	}
}
func (s *Service) run(name string, item *entry) {
	defer s.wg.Done()
	returned := false
	defer func() {
		if recover() != nil || !returned {
			s.recordEvidence(errors.New("EventBridge recurring intake ownership interrupted"))
		}
	}()
	s.runLoop(name, item)
	returned = true
}
func (s *Service) runLoop(name string, item *entry) {
	for s.ctx.Err() == nil {
		s.mu.Lock()
		if s.entries[name] != item || s.closing {
			s.mu.Unlock()
			return
		}
		enabled := item.rule.State == "ENABLED"
		due, signal := item.next, item.changed
		s.mu.Unlock()
		if !enabled {
			select {
			case <-signal:
				continue
			case <-s.ctx.Done():
				return
			}
		}
		if !s.wait(s.ctx, due.Sub(s.dev.Clock.Now()), signal) {
			continue
		}
		source, allowed := s.beginSource(s.ctx, signal, name)
		if !allowed {
			continue
		}
		// Publish one owned occurrence. The entry gate will re-check current native
		// state before first delivery, so a mutation can fence an occurrence selected
		// just before its barrier. Missed dormant ticks coalesce rather than burst.
		s.mu.Lock()
		if s.entries[name] != item || s.closing || item.rule.State != "ENABLED" || !item.next.Equal(due) {
			s.mu.Unlock()
			s.releaseSource(source, nil)
			continue
		}
		if s.pending >= s.dev.MaxPending {
			capacityChanged := s.capacityChanged
			s.mu.Unlock()
			s.releaseSource(source, nil)
			// Capacity delays an occurrence instead of silently discarding it.
			// No source lifetime is retained while dormant behind this bound.
			select {
			case <-capacityChanged:
			case <-signal:
			case <-s.ctx.Done():
				return
			}
			continue
		}
		s.advanceLocked(item, due)
		s.pending++
		s.wg.Add(1)
		s.mu.Unlock()
		go s.deliver(name, item, source)
	}
}
func (s *Service) advanceLocked(item *entry, due time.Time) {
	now := s.dev.Clock.Now()
	elapsed := now.Sub(due)
	periods := int64(1)
	if elapsed >= 0 {
		periods += int64(elapsed / item.interval)
	}
	item.next = due.Add(time.Duration(periods) * item.interval)
}

type targetFailure interface{ Retryable() bool }
type targetDelivery struct {
	arn         string
	payload     []byte
	maxAttempts int
	deadline    time.Time
	outcome     Outcome
	failure     error
}

func newTargetDelivery(target Target, ruleARN, eventID string, received time.Time) targetDelivery {
	retries, age := 185, 86400
	if policy := target.RetryPolicy; policy != nil {
		if policy.MaximumRetryAttempts != nil {
			retries = *policy.MaximumRetryAttempts
		}
		if policy.MaximumEventAgeInSeconds != nil {
			age = *policy.MaximumEventAgeInSeconds
		}
	}
	return targetDelivery{
		arn: target.Arn, maxAttempts: 1 + retries, deadline: received.Add(time.Duration(age) * time.Second),
		outcome: Outcome{RuleARN: ruleARN, EventID: eventID, TargetID: target.Id, Status: "failed"},
	}
}

// Each attempt owns its bytes. Keep the original transformation private
// while another attempt is possible, then transfer it on the final call.
func (delivery *targetDelivery) admit(ctx context.Context, invoker TargetInvoker) {
	delivery.outcome.Attempts++
	payload := delivery.payload
	if delivery.outcome.Attempts < delivery.maxAttempts {
		payload = bytes.Clone(payload)
	} else {
		delivery.payload = nil
	}
	delivery.failure = invoker.AdmitTarget(ctx, delivery.arn, payload)
	if delivery.failure == nil {
		delivery.payload = nil
		delivery.outcome.Status, delivery.outcome.Code = "accepted", ""
	} else {
		delivery.outcome.Code = "TargetAdmissionFailed"
	}
}

func (s *Service) deliver(name string, item *entry, source *devactivity.Lease) {
	defer s.wg.Done()
	finished := false
	var ownershipErr error
	defer func() {
		if recover() != nil || !finished {
			ownershipErr = errors.New("EventBridge delivery ownership interrupted")
		}
		if ownershipErr != nil {
			s.recordEvidence(ownershipErr)
		}
		s.mu.Lock()
		s.pending--
		close(s.capacityChanged)
		s.capacityChanged = make(chan struct{})
		s.mu.Unlock()
		// All native publication is complete before the source lease is released.
		// Keep the waitgroup until release returns, so Close joins this finalizer.
		s.releaseSource(source, ownershipErr)
	}()
	// Accepted EventBridge occurrences and retries are not canceled by later rule
	// mutations or service intake shutdown. Lambda owns accepted handler lifetime.
	ctx := s.deliveryCtx
	item.gate.Lock()
	locked := true
	defer func() {
		if locked {
			item.gate.Unlock()
		}
	}()
	s.mu.Lock()
	if s.closing || s.entries[name] != item || item.rule.State != "ENABLED" {
		s.mu.Unlock()
		finished = true
		return
	}
	rule := item.rule
	// PutTargets publishes detached values and replaces whole targets.
	// The gate covers transformation and first admission. Retries keep
	// only the resolved policy, destination and transformed bytes.
	targets := make([]Target, 0, len(item.targets))
	for _, target := range item.targets {
		targets = append(targets, target)
	}
	s.mu.Unlock()
	sort.Slice(targets, func(i, j int) bool { return targets[i].Id < targets[j].Id })
	now := s.dev.Clock.Now().UTC()
	eventID := uuid.NewString()
	event, _ := json.Marshal(scheduledEvent{"0", eventID, "Scheduled Event", "aws.events", s.account, now.Format(time.RFC3339), s.region, []string{rule.Arn}, map[string]any{}})
	deliveries := make([]targetDelivery, 0, len(targets))
	for _, target := range targets {
		delivery := newTargetDelivery(target, rule.Arn, eventID, now)
		payload, err := transformTarget(target, event, rule.Arn, rule.Name, now)
		if err != nil {
			delivery.outcome.Code = "InvalidTargetInput"
		} else {
			delivery.payload = payload
			delivery.admit(ctx, s.invoker)
		}
		deliveries = append(deliveries, delivery)
	}
	// Every first call has passed the mutation barrier. Retried occurrences retain
	// their original target and payload snapshot even after target removal.
	item.gate.Unlock()
	locked = false
	var targetsJoined sync.WaitGroup
	interrupted := make(chan error, len(deliveries))
	for index := range deliveries {
		targetsJoined.Add(1)
		go func(delivery *targetDelivery) {
			defer targetsJoined.Done()
			returned := false
			defer func() {
				if recover() != nil || !returned {
					interrupted <- errors.New("EventBridge target delivery ownership interrupted")
				}
			}()
			s.retry(ctx, delivery)
			if s.dev.Observe != nil {
				s.dev.Observe(delivery.outcome)
			}
			returned = true
		}(&deliveries[index])
	}
	targetsJoined.Wait()
	close(interrupted)
	for err := range interrupted {
		ownershipErr = errors.Join(ownershipErr, err)
	}
	finished = true
}
func (s *Service) retry(ctx context.Context, delivery *targetDelivery) {
	for delivery.failure != nil && delivery.outcome.Attempts < delivery.maxAttempts {
		if ctx.Err() != nil {
			delivery.outcome.Status, delivery.outcome.Code = "canceled", "TargetAdmissionCanceled"
			return
		}
		var failure targetFailure
		if errors.As(delivery.failure, &failure) && !failure.Retryable() {
			return
		}
		retry := delivery.outcome.Attempts - 1
		delay := min(time.Second*time.Duration(1<<min(retry, 8)), 5*time.Minute)
		// EventBridge uses exponential backoff and jitter for retryable API delivery.
		delay = time.Duration(rand.Int64N(int64(delay/2)+1)) + delay/2
		remaining := delivery.deadline.Sub(s.dev.Clock.Now())
		if remaining <= 0 {
			delivery.outcome.Code = "EventAgeExceeded"
			return
		}
		if !s.wait(ctx, min(delay, remaining), nil) {
			delivery.outcome.Status, delivery.outcome.Code = "canceled", "TargetAdmissionCanceled"
			return
		}
		if !s.dev.Clock.Now().Before(delivery.deadline) {
			delivery.outcome.Code = "EventAgeExceeded"
			return
		}
		delivery.admit(ctx, s.invoker)
	}
}
func (s *Service) recordEvidence(err error) {
	s.mu.Lock()
	if !errors.Is(s.evidenceErr, err) {
		s.evidenceErr = errors.Join(s.evidenceErr, err)
	}
	s.mu.Unlock()
}

// The first caller stops intake and owns the retry drain budget. A follower
// must never abort a delivery. Lambda drains accepted work after this join.
func (s *Service) Close(ctx context.Context) error {
	return s.closeOnce.Do(func() error {
		s.mu.Lock()
		s.closing = true
		s.cancel()
		s.mu.Unlock()

		// Existing retries drain until the governing budget expires. Make
		// expiry observable even while a real callback is still returning.
		joined := make(chan struct{})
		go func() { s.wg.Wait(); close(joined) }()
		select {
		case <-joined:
		case <-ctx.Done():
		}
		if err := ctx.Err(); err != nil {
			s.recordEvidence(fmt.Errorf("join EventBridge target admissions: %w", err))
		}
		s.deliveryCancel()
		<-joined
		return s.DevEvidence()
	})
}

// Releases also run in the recurring intake loop when an occurrence loses
// admission. An interrupted release must not terminate that loop.
func (s *Service) releaseSource(source *devactivity.Lease, ownershipErr error) {
	if err := source.Join(ownershipErr); err != nil {
		s.recordEvidence(err)
	}
}
