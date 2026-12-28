package devactivity_test

import (
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/lyeith/eventbus/internal/devactivity"
	"github.com/lyeith/eventbus/internal/devquiescence"
)

func TestReleaseAndJoinPreserveCallerAndWorkerOwnership(t *testing.T) {
	cause := errors.New("existing evidence")
	for _, exit := range []func(){func() { panic("private") }, runtime.Goexit} {
		stop := func(got error) {
			if got != cause {
				t.Error("release lost the original cause")
			}
			exit()
		}
		for _, prior := range []error{nil, cause} {
			retained := prior
			done := make(chan struct{})
			go func() {
				defer close(done)
				defer func() { _ = recover() }()
				devactivity.NewLease(stop).Release(cause, &retained)
				t.Error("interruption did not propagate")
			}()
			<-done
			if retained == nil || prior != nil && retained != prior {
				t.Fatalf("interruption with prior %v retained %v", prior, retained)
			}
		}
		lease := devactivity.NewLease(stop)
		failure := lease.Join(cause)
		if failure == nil || lease.Join(nil) != failure {
			t.Error("interrupted release did not publish a stable failure")
		}
	}
}

func TestLeaseHasOneReleaseAcrossInlineAndJoinedCallers(t *testing.T) {
	if devactivity.NewLease(nil) != nil {
		t.Fatal("missing callback acquired a lease")
	}
	var calls atomic.Int32
	cause := errors.New("first cause")
	entered, proceed := make(chan struct{}), make(chan struct{})
	lease := devactivity.NewLease(func(err error) {
		calls.Add(1)
		if err != cause {
			t.Error("wrong owner supplied release evidence")
		}
		close(entered)
		<-proceed
	})
	var group sync.WaitGroup
	group.Go(func() {
		if err := lease.Join(cause); err != nil {
			t.Error(err)
		}
	})
	<-entered
	for i := range 12 {
		group.Go(func() {
			var err error
			if i%2 == 0 {
				lease.Release(nil, &err)
			} else {
				err = lease.Join(nil)
			}
			if err != nil {
				t.Error(err)
			}
		})
	}
	close(proceed)
	group.Wait()
	if calls.Load() != 1 {
		t.Fatalf("completion count = %d", calls.Load())
	}
}

func BenchmarkActivityRelease(b *testing.B) {
	b.Run("absent", func(b *testing.B) {
		for b.Loop() {
			if err := (*devactivity.Lease)(nil).Join(nil); err != nil {
				b.Fatal(err)
			}
		}
	})
	for _, mode := range []string{"inline", "joined"} {
		b.Run(mode, func(b *testing.B) {
			owner := devquiescence.New()
			for b.Loop() {
				complete, err := owner.BeginActivity("fixture", "one")
				if err != nil {
					b.Fatal(err)
				}
				if mode == "inline" {
					complete.Release(nil, &err)
					if err != nil {
						b.Fatal(err)
					}
				} else if err := complete.Join(nil); err != nil {
					b.Fatal(err)
				}
			}
			if owner.Snapshot().WorkCount != 0 {
				b.Fatal("unreleased activity")
			}
		})
	}
}
