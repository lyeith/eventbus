package firehose

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestFirehoseShutdownJoinsDeliveryAndRetainsFailedBuffer(t *testing.T) {
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		entered <- struct{}{}
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer func() { close(release); sink.Close() }()
	fm := NewFirehoseManager("us-east-1", "000000000000", sink.URL, "test", "test")
	stream, err := fm.CreateStream("blocked", "bucket", "", "", 1, 3600)
	require.NoError(t, err)
	_, err = fm.PutRecordBatch(stream, [][]byte{make([]byte, 600000), make([]byte, 600000)})
	require.NoError(t, err)
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("size-triggered delivery did not begin")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, fm.ShutdownContext(ctx), context.DeadlineExceeded)
	select {
	case <-stream.done:
	case <-time.After(time.Second):
		t.Fatal("stream delivery owner not joined")
	}
	snapshot, _ := fm.Snapshot(stream.Name)
	require.Equal(t, 2, snapshot.BufferedRecords, "undelivered data must not vanish from a failed final flush")
	_, err = fm.PutRecord(stream, []byte("late"))
	require.Error(t, err)
	_, err = fm.CreateStream("late", "bucket", "", "", 1, 1)
	require.Error(t, err)
	require.ErrorIs(t, fm.ShutdownContext(context.Background()), context.DeadlineExceeded)
}

func TestFirehoseSuccessfulShutdownWaitsForFinalRecordAndIsIdempotent(t *testing.T) {
	var mu sync.Mutex
	var objects [][]byte
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		mu.Lock()
		objects = append(objects, body)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer sink.Close()
	fm := NewFirehoseManager("us-east-1", "000000000000", sink.URL, "test", "test")
	stream, err := fm.CreateStream("complete", "bucket", "", "", 100, 3600)
	require.NoError(t, err)
	payload := []byte("original\n")
	_, err = fm.PutRecord(stream, payload)
	require.NoError(t, err)
	payload[0] = 'X'
	results := make(chan error, 8)
	for range 8 {
		go func() { results <- fm.Shutdown() }()
	}
	for range 8 {
		require.NoError(t, <-results)
	}
	late, cancel := context.WithCancel(t.Context())
	cancel()
	for range 32 {
		require.NoError(t, fm.ShutdownContext(late), "a completed shutdown has one result")
	}
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, [][]byte{[]byte("original\n")}, objects)
}

func TestFirehoseDeleteDoesNotAcknowledgeFailedFinalDelivery(t *testing.T) {
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) }))
	defer sink.Close()
	fm := NewFirehoseManager("us-east-1", "000000000000", sink.URL, "test", "test")
	stream, err := fm.CreateStream("retain", "bucket", "", "", 100, 3600)
	require.NoError(t, err)
	_, err = fm.PutRecord(stream, []byte("unacknowledged"))
	require.NoError(t, err)
	require.Error(t, fm.DeleteStream(context.Background(), stream.Name))
	require.Same(t, stream, fm.GetStream(stream.Name))
	snapshot, _ := fm.Snapshot(stream.Name)
	require.Equal(t, 1, snapshot.BufferedRecords)
	require.Error(t, fm.Shutdown())
}

// The stream worker has already stopped. Expire the budget on the first
// cancellation check between that join and the final flush.
type cancelBeforeFinalFlush struct {
	context.Context
	cancel context.CancelFunc
}

func (c cancelBeforeFinalFlush) Err() error {
	c.cancel()
	return c.Context.Err()
}

func TestFirehoseShutdownCannotSkipFinalFlushAndReportSuccess(t *testing.T) {
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer sink.Close()
	fm := NewFirehoseManager("us-east-1", "000000000000", sink.URL, "test", "test")
	stream, err := fm.CreateStream("retry", "bucket", "", "", 100, 3600)
	require.NoError(t, err)
	t.Cleanup(func() { _ = fm.Shutdown() })
	_, err = fm.PutRecord(stream, []byte("retained"))
	require.NoError(t, err)
	require.Error(t, fm.DeleteStream(t.Context(), stream.Name))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	require.ErrorIs(t, fm.ShutdownContext(cancelBeforeFinalFlush{ctx, cancel}), context.Canceled)
	require.ErrorIs(t, fm.Shutdown(), context.Canceled, "repeated shutdown must retain the failed flush")
	snapshot, _ := fm.Snapshot(stream.Name)
	require.Equal(t, 1, snapshot.BufferedRecords)
}
