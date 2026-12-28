package lifecycle

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"time"
)

func TestOncePublishesOnlyJoinedResult(t *testing.T) {
	var owner Once
	failure := errors.New("cleanup incomplete")
	started, release := make(chan struct{}), make(chan struct{})
	const followers = 16
	results := make(chan error, 1+followers)
	go func() {
		results <- owner.Do(func() error { close(started); <-release; return failure })
	}()
	<-started
	entered := make(chan struct{})
	for range followers {
		go func() {
			entered <- struct{}{}
			results <- owner.Do(func() error { return nil })
		}()
	}
	for range followers {
		<-entered
	}
	if len(results) != 0 {
		t.Error("premature result")
	}
	close(release)
	for range followers + 1 {
		if err := <-results; err != failure {
			t.Fatalf("lost owner result: %v", err)
		}
	}
}

func TestInterruptedOwnerCannotPublishSuccess(t *testing.T) {
	for _, tc := range []struct {
		name   string
		stop   func()
		panics bool
	}{
		{"panic", func() { panic("cleanup interrupted") }, true},
		{"goexit", runtime.Goexit, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var owner Once
			panicked := make(chan bool, 1)
			go func() {
				defer func() { panicked <- recover() != nil }()
				_ = owner.Do(func() error { tc.stop(); return nil })
			}()
			if <-panicked != tc.panics {
				t.Fatal("the original caller's panic changed")
			}
			if err := owner.Do(func() error { t.Fatal("interrupted cleanup ran again"); return nil }); err == nil {
				t.Fatal("interrupted cleanup was reported as successful")
			}
		})
	}
}

func TestWaitCanRejoinAndCompletionWins(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	done := make(chan struct{})
	if err := Wait(ctx, done); err != context.Canceled {
		t.Fatalf("wait for pending work: %v", err)
	}
	close(done)
	for range 32 {
		if err := Wait(ctx, done); err != nil {
			t.Fatalf("wait for completed work: %v", err)
		}
	}
}

func TestCompletionSeparatesWorkFromWaiting(t *testing.T) {
	c := NewCompletion()
	started, release := make(chan struct{}), make(chan struct{})
	failure := errors.New("final failure")
	c.Start(func() error {
		close(started)
		<-release
		return failure
	})
	<-started
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := c.Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("pending wait returned %v", err)
	}
	close(release)
	<-c.Done()
	if err := c.Wait(ctx); err != failure {
		t.Fatalf("lost terminal result: %v", err)
	}
	if err := c.Run(func() error { t.Fatal("repeated operation"); return nil }); err != failure {
		t.Fatalf("rejoin returned %v", err)
	}
}

func TestCompletionPublishesInterruption(t *testing.T) {
	for _, stop := range []func(){func() { panic("interrupted") }, runtime.Goexit} {
		for _, detached := range []bool{false, true} {
			c := NewCompletion()
			join := func() error { stop(); return nil }
			if detached {
				c.Start(join)
			} else {
				go func() {
					defer func() { _ = recover() }()
					_ = c.Run(join)
					t.Error("interruption did not propagate to owner")
				}()
			}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			err := c.Wait(ctx)
			cancel()
			if err != errInterrupted {
				t.Fatalf("detached=%v: got %v", detached, err)
			}
		}
	}
}
