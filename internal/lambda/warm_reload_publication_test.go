package lambda

import (
	"context"
	"errors"
	"io"
	"os/exec"
	"runtime"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/lyeith/eventbus/internal/devactivity"
	"github.com/lyeith/eventbus/internal/localexec"
)

func warmIdlePair(t *testing.T, pool *warmWorkers) (*warmWorker, *warmWorker) {
	t.Helper()
	var workers []*warmWorker
	for index := 0; index < 2; index++ {
		worker, err := pool.acquire(context.Background(), executableFunction{generation: &functionGeneration{}}, true)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pool.release(worker, true); err != nil {
			t.Fatal(err)
		}
		workers = append(workers, worker)
	}
	return workers[0], workers[1]
}

// Freeze the real close-before-pool-publication state without scheduling a
// background remover. close() has joined its owned lifetime and signaled
// retired, while the sole pool owner still holds the retirement reservation.
func warmJoinedBeforePoolPublication(t *testing.T, pool *warmWorkers, cleanupErr error) (*warmWorker, *warmWorker) {
	t.Helper()
	retiring, peer := warmIdlePair(t, pool)
	pool.mu.Lock()
	pool.workers[retiring] = warmWorkerState{phase: warmRetiringIdle}
	pool.mu.Unlock()
	// Inject only the process cleanup result. The copy and process joins
	// have finished, so they cannot obscure the source of the failure.
	retiring.command = &exec.Cmd{}
	retiring.processDone = make(chan struct{})
	close(retiring.processDone)
	output := localexec.NewTrackedOutput(io.Discard)
	if _, err := output.ReadFrom(strings.NewReader("")); err != nil {
		t.Fatal(err)
	}
	retiring.stdoutCopy, retiring.stderrCopy = output, output
	retiring.cleanup = func(*exec.Cmd) error { return cleanupErr }
	if err := retiring.close(); !errors.Is(err, cleanupErr) {
		t.Fatalf("joined close: %v, expected %v", err, cleanupErr)
	}
	<-retiring.retired
	warmAssertCounts(t, pool, 0, 2)
	return retiring, peer
}

func TestWarmLimitUpdateJoinsWithoutTakingOverRetirement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool := newWarmWorkers(2, 2)
		victim, peer := warmIdlePair(t, pool)
		// Freeze the gap between selecting an LRU victim under the pool
		// lock and that invocation starting its own synchronous cleanup.
		pool.mu.Lock()
		pool.workers[victim] = warmWorkerState{phase: warmRetiringIdle}
		pool.mu.Unlock()
		for range 2 {
			waiting, err := pool.updateLimits(t.Context(), DevWarmConfig{1, 1})
			if err != nil || len(waiting) != 1 || waiting[0] != victim {
				t.Fatalf("update omitted existing retirement: %v, %v", waiting, err)
			}
			synctest.Wait()
			select {
			case <-victim.retired:
				t.Fatal("limit update launched a second owner for the selected victim")
			default:
			}
		}
		if err := errors.Join(pool.retire(victim), pool.retire(peer)); err != nil {
			t.Fatal(err)
		}
		warmAssertCounts(t, pool, 0, 0)
	})
}

func TestWarmDetachedRetirementRetainsInterruptedRelease(t *testing.T) {
	for _, trigger := range []string{"generation", "drain", "limits"} {
		for _, stop := range []string{"goexit", "panic"} {
			t.Run(trigger+"/"+stop, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					pool := newWarmWorkers(2, 2)
					worker, peer := warmIdlePair(t, pool)
					worker.lease = devactivity.NewLease(func(error) {
						if stop == "panic" {
							panic("private release failure")
						}
						runtime.Goexit()
					})
					switch trigger {
					case "generation":
						pool.retireGeneration(worker.entry.generation)
					case "drain":
						pool.beginDrain()
					case "limits":
						if _, err := pool.updateLimits(t.Context(), DevWarmConfig{1, 1}); err != nil {
							t.Fatal(err)
						}
					}
					synctest.Wait()
					// No synchronous waiter has helped publish the result.
					if _, present := pool.workers[worker]; present || pool.closeErr == nil {
						t.Fatal("detached retirement did not publish its failure")
					}
					if err := pool.retire(worker); err == nil || !errors.Is(pool.closeErr, err) {
						t.Fatalf("interrupted result was lost on rejoin: %v", err)
					}
					if err := pool.retire(peer); err != nil {
						t.Fatal(err)
					}
					warmAssertCounts(t, pool, 0, 0)
				})
			})
		}
	}
}

func TestWarmCanceledReloadCollectsCompletedPeer(t *testing.T) {
	pool := newWarmWorkers(2, 2)
	failure := errors.New("retirement failed")
	joined, pending := warmJoinedBeforePoolPublication(t, pool, failure)
	pool.mu.Lock()
	pool.workers[pending] = warmWorkerState{phase: warmRetiringIdle}
	pool.mu.Unlock()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	cleanupErr, waitErr := pool.joinRetiredWorkers(ctx, []*warmWorker{pending, joined})
	if !errors.Is(cleanupErr, failure) || !errors.Is(waitErr, context.Canceled) || errors.Is(cleanupErr, context.Canceled) {
		t.Errorf("canceled reload mixed or lost completed cleanup: %v, %v", cleanupErr, waitErr)
	}
	warmAssertCounts(t, pool, 0, 1)
	if err := pool.retire(pending); err != nil {
		t.Fatal(err)
	}
}

// Cancel at the retirement wait, after DevUpdateWarm publishes its limits.
type cancelWarmWait struct {
	context.Context
	cancel context.CancelFunc
}

func (ctx cancelWarmWait) Done() <-chan struct{} {
	ctx.cancel()
	return ctx.Context.Done()
}

func TestWarmUpdateCompletedRetirementWinsOverCancellation(t *testing.T) {
	failure := errors.New("private worker cleanup failure")
	for _, cleanupErr := range []error{nil, failure} {
		for range 32 {
			pool := newWarmWorkers(2, 2)
			_, peer := warmJoinedBeforePoolPublication(t, pool, cleanupErr)
			activity := &warmTestActivity{counts: make(map[string]int)}
			service := &Service{warm: pool, devActivity: activity}
			ctx, cancel := context.WithCancel(t.Context())
			limits := DevWarmConfig{1, 1}
			got, err := service.DevUpdateWarm(cancelWarmWait{ctx, cancel}, limits)
			cancel()
			if got != limits || !errors.Is(service.invocationEvidenceErr, cleanupErr) || len(activity.errors) != 1 || !errors.Is(activity.errors[0], cleanupErr) {
				t.Fatalf("published limits or private evidence lost: %+v, %v, %v", got, service.invocationEvidenceErr, activity.errors)
			}
			var control *DevWarmControlError
			if cleanupErr == nil && err != nil || cleanupErr != nil && (!errors.As(err, &control) || control.Code != "warm_update_failed") {
				t.Fatalf("completed retirement %v returned %v", cleanupErr, err)
			}
			warmAssertCounts(t, pool, 0, 1)
			if err := pool.retire(peer); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestWarmInterruptedCloseStillSignalsFailedRetirement(t *testing.T) {
	for _, tc := range []struct {
		interrupt func()
		wantPanic any
	}{
		{func() { panic("release interrupted") }, "release interrupted"},
		{runtime.Goexit, nil},
	} {
		pool := newWarmWorkers(1, 2)
		entry := executableFunction{generation: &functionGeneration{}}
		worker, err := pool.acquire(t.Context(), entry, true)
		if err != nil {
			t.Fatal(err)
		}
		worker.lease = devactivity.NewLease(func(error) { tc.interrupt() })
		exited := make(chan any, 1)
		go func() {
			defer func() { exited <- recover() }()
			_ = pool.retire(worker)
			t.Error("interrupted release returned")
		}()
		if got := <-exited; got != tc.wantPanic {
			t.Fatalf("synchronous retirement changed panic: %v", got)
		}
		select {
		case <-worker.retired:
		default:
			t.Error("interrupted retirement left waiters blocked")
		}
		if next, err := pool.acquire(t.Context(), entry, true); err == nil {
			t.Error("pool admitted work after interrupted cleanup")
			_ = pool.retire(next)
		}
		if err := pool.retire(worker); err == nil || !errors.Is(pool.closeErr, err) {
			t.Errorf("interrupted retirement lost uncertainty: %v", err)
		}
		warmAssertCounts(t, pool, 0, 0)
	}
}

func TestWarmReloadJoinPublishesRetirementRemoval(t *testing.T) {
	for _, cleanupErr := range []error{nil, errors.New("owned retirement uncertainty")} {
		name := "healthy"
		if cleanupErr != nil {
			name = "uncertain"
		}
		t.Run(name, func(t *testing.T) {
			pool := newWarmWorkers(2, 2)
			retiring, peer := warmJoinedBeforePoolPublication(t, pool, cleanupErr)
			err := errors.Join(pool.joinRetiredWorkers(context.Background(), []*warmWorker{retiring}))
			if !errors.Is(err, cleanupErr) {
				t.Fatalf("reload join: %v, expected %v", err, cleanupErr)
			}
			warmAssertCounts(t, pool, 0, 1)
			pool.mu.Lock()
			_, present := pool.workers[peer]
			retainedErr := pool.closeErr
			pool.mu.Unlock()
			if !present || !errors.Is(retainedErr, cleanupErr) {
				t.Fatalf("peer/error ownership changed: peer=%v err=%v", present, retainedErr)
			}
			if err := pool.retire(peer); err != nil {
				t.Fatal(err)
			}
			warmAssertCounts(t, pool, 0, 0)
		})
	}
}
