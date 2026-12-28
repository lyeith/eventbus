package messaging

import (
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSQSMaintenanceHonorsRetentionAtAcquisition(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBroker()
		queue := b.CreateQueue("retention", 0, time.Minute)
		queuePerformanceRegressionSend(t, b, queue, "expired", "", 0)
		cutoff := time.Now()

		// Model a maintenance pass waiting for the queue lock. The visibility
		// cutoff belongs to the pass, but retention still advances during it.
		time.Sleep(time.Minute)
		fresh := queuePerformanceRegressionSend(t, b, queue, "retained", "", 0)
		state, _ := b.lockMaintainedQueue(queue, cutoff)
		require.NotNil(t, state)
		defer state.unlock()
		require.Len(t, state.messages, 1)
		require.Equal(t, fresh.MessageID, state.messages[0].ID)
	})
}

func TestSQSDeleteKeepsNameUntilRetirement(t *testing.T) {
	b := newTestBroker()
	original := b.CreateQueue("reused", 0, 0)
	state := lockTestQueue(t, b, original)
	started := make(chan struct{})
	deleted := make(chan bool, 1)
	go func() {
		close(started)
		deleted <- b.DeleteQueue(original)
	}()
	<-started

	// While an admitted operation owns the old registration, neither
	// index may expose its name for reuse. The invariant holds regardless
	// of which goroutine runs first. A mutex wait cannot use synctest.Wait.
	var byName, byARN *Queue
	for range 16 {
		runtime.Gosched()
		byName = b.CreateQueue(original.Name(), 0, 0)
		byARN = b.GetQueueByARN(original.ARN())
		if byName != original || byARN != original {
			break
		}
	}
	state.unlock()
	require.True(t, <-deleted)
	require.Same(t, original, byName)
	require.Same(t, original, byARN)
	replacement := b.CreateQueue(original.Name(), 0, 0)
	require.NotSame(t, original, replacement)
	require.Same(t, replacement, b.GetQueueByARN(original.ARN()))
}
