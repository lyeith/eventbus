// Package lifecycle separates owning an irreversible operation from waiting
// for one that already has an independent owner.
package lifecycle

import (
	"context"
	"errors"
	"sync"
)

// Once publishes the first caller's result only after its work has joined.
// Later callers cannot substitute a different deadline or retry the work.
type Once struct {
	once sync.Once
	err  error
}

var errInterrupted = errors.New("cleanup interrupted before returning a result")

func (o *Once) Do(join func() error) error {
	return o.do(join, nil)
}

func (o *Once) do(join func() error, done chan struct{}) error {
	o.once.Do(func() {
		if done != nil {
			defer close(done)
		}
		// Once also completes on panic or Goexit. The first caller keeps
		// that exit and no follower can mistake it for a successful return.
		o.err = errInterrupted
		o.err = join()
	})
	return o.err
}

// Completion lets callers stop waiting for a single independently owned
// operation. Create it before exposing the owner. Use Run or Start at the
// transition that stops admission, then Wait on subsequent calls.
type Completion struct {
	owner Once
	done  chan struct{}
}

func NewCompletion() *Completion { return &Completion{done: make(chan struct{})} }

// Run preserves the initiating caller's panic or Goexit.
func (c *Completion) Run(join func() error) error {
	return c.owner.do(join, c.done)
}

// Start owns a background goroutine. Run has already published the failure
// before a panic reaches this boundary. No caller can recover it here.
func (c *Completion) Start(join func() error) {
	go func() {
		defer func() { _ = recover() }()
		_ = c.Run(join)
	}()
}

func (c *Completion) Done() <-chan struct{} { return c.done }

func (c *Completion) Wait(ctx context.Context) error {
	if err := Wait(ctx, c.done); err != nil {
		return err
	}
	return c.owner.err
}

// Wait only bounds this caller. If cancellation and completion are both
// observable, the caller can read the result published before done closed.
func Wait(ctx context.Context, done <-chan struct{}) error {
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		select {
		case <-done:
			return nil
		default:
			return ctx.Err()
		}
	}
}
