// Optional source admission is a development fence, not a native Schedule.State
// change. Accepted retries keep their original source lifetime until joined.
package scheduler

import (
	"context"
	"errors"

	"github.com/lyeith/eventbus/internal/devactivity"
)

func (s *Service) beginSource(ctx context.Context, name string) (*devactivity.Lease, bool) {
	if s.dev.Source == nil {
		return nil, ctx.Err() == nil
	}
	for {
		if ctx.Err() != nil {
			return nil, false
		}
		lease, changed, err := s.dev.Source.BeginSource("scheduler.dispatch", name)
		if err == nil {
			if lease == nil {
				s.recordEvidence(errors.New("Scheduler source admission returned no completion"))
				return nil, false
			}
			return lease, true
		}
		// Refusal and its notification were captured atomically by the source
		// owner. Resume between this call and the select cannot lose the wakeup.
		// Permanent refusal may return nil changed; native Close/Delete still
		// cancel the worker and join it without recreating any schedule state.
		select {
		case <-changed:
		case <-ctx.Done():
			return nil, false
		}
	}
}

func (s *Service) recordEvidence(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.evidenceErr == nil {
		s.evidenceErr = err
	}
}

// DevEvidence preserves the first uncertain lifetime independently of
// ordinary target rejection, including when the schedule is auto-deleted.
func (s *Service) DevEvidence() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.evidenceErr
}
