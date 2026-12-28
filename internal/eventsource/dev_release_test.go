package eventsource

import (
	"context"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type exitingRegistrationQueue struct{ *retainedMappingQueue }

func (q exitingRegistrationQueue) RegisterRetained() (func(), error) {
	release, err := q.retainedMappingQueue.RegisterRetained()
	if err != nil {
		return nil, err
	}
	return func() { release(); runtime.Goexit() }, nil
}

func TestMappingInterruptedReleaseCannotAttestSuccessfulClose(t *testing.T) {
	for _, path := range []string{"source", "continuation", "registration"} {
		t.Run(path, func(t *testing.T) {
			q := newRetainedMappingQueue()
			gate := newMappingDevGate(path != "continuation")
			var queue Queue = q
			dev := DevOptions{Source: gate, Activity: gate}
			if path == "registration" {
				queue = exitingRegistrationQueue{q}
			} else {
				gate.onRelease = func(error) { runtime.Goexit() }
			}
			if path == "continuation" {
				q.enqueueOwned(leasedBatch("continuation", 1, 1))
			}
			s, err := New(Options{Region: "us-east-1", AccountID: "000000000000", Dev: dev}, fakeSource{queue: queue}, fakeInvoker{})
			require.NoError(t, err)
			t.Cleanup(func() { _ = s.Close(context.Background()) })
			mapping, err := s.Create(t.Context(), createInput())
			require.NoError(t, err)
			if path == "continuation" {
				require.Eventually(t, func() bool {
					got, err := s.Get(mapping.UUID)
					return err == nil && got.State == "Disabled"
				}, time.Second, time.Millisecond, "lost custody must stop the mapping")
				require.Len(t, q.deleted, 1)
				require.Equal(t, "continuation-0-receipt-1", <-q.deleted)
			} else {
				deliverySignal(t, q.entered, "source poll never started")
			}
			err = s.Close(t.Context())
			require.ErrorContains(t, err, "interrupted")
			require.ErrorContains(t, s.DevEvidence(), "interrupted")
			require.ErrorIs(t, s.Close(t.Context()), err)
			active, _, _ := gate.counts()
			require.Zero(t, active)
			registered, unregistered := q.registrations()
			require.Equal(t, 1, registered)
			require.Equal(t, 1, unregistered)
		})
	}
}
