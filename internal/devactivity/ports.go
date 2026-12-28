// Package devactivity defines optional development ownership seams. It owns no
// service, fence state or policy; normal service construction leaves ports nil.
package devactivity

import (
	"errors"
	"sync"

	"github.com/lyeith/eventbus/internal/lifecycle"
)

// Activity joins an accepted descendant/task lifetime. The completion error
// denotes uncertain ownership/evidence, never an ordinary business failure.
// Implementations must not call back into the observed service.
type Activity interface {
	BeginActivity(kind, requestID string) (lease *Lease, err error)
}

// Lease owns a single release across all holders. Services can propagate a
// synchronous interruption or join in isolation. They cannot invoke the
// underlying callback directly. A nil lease means nothing was acquired.
type Lease struct {
	once     lifecycle.Once
	complete func(error)
}

func NewLease(complete func(error)) *Lease {
	if complete == nil {
		return nil
	}
	return &Lease{complete: complete}
}

var errWorkInterrupted = errors.New("activity ended without returning")
var errReleaseInterrupted = errors.New("activity release was interrupted")

// Release runs inline. The caller owns its evidence slot. If the first release
// was interrupted, retain that failure without replacing an earlier one.
// The first caller still receives its original panic or Goexit.
func (l *Lease) Release(cause error, retained *error) {
	if l == nil {
		return
	}
	returned := false
	defer func() {
		if !returned && *retained == nil {
			*retained = errReleaseInterrupted
		}
	}()
	returned = l.once.Do(func() error {
		complete := l.complete
		l.complete = nil
		complete(cause)
		return nil
	}) == nil
}

// Run holds an HTTP envelope until the handler and its evidence checks return.
// An interrupted handler reports uncertainty and preserves the original exit.
func (l *Lease) Run(work func() error) {
	cause := errWorkInterrupted
	defer func() { l.Release(cause, &cause) }()
	cause = work()
}

// Join isolates release when the caller must keep running to settle other
// work. A deferred recover alone cannot survive runtime.Goexit. The owner
// must retain the returned error separately from business results.
func (l *Lease) Join(cause error) error {
	if l == nil {
		return nil
	}
	var call struct {
		joined sync.WaitGroup
		err    error
	}
	call.joined.Go(func() {
		defer func() { _ = recover() }()
		l.Release(cause, &call.err)
	})
	call.joined.Wait()
	return call.err
}

// Source atomically admits autonomous roots only in an open source epoch.
// Success returns a completion and an intake-fence signal. Refusal returns the
// current change signal; callers park on it or their own cancellation and retry.
// Fencing intake must not cancel already accepted business execution or retries.
type Source interface {
	BeginSource(kind, requestID string) (lease *Lease, changed <-chan struct{}, err error)
}
