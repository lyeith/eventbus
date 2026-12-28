package gateway

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type gatewayCloseProbe struct {
	net.Conn
	entered chan struct{}
	resume  chan struct{}
	err     error
	calls   atomic.Int32
}

func (p *gatewayCloseProbe) Close() error {
	if p.calls.Add(1) == 1 {
		close(p.entered)
		<-p.resume
		return p.err
	}
	return net.ErrClosed
}

func TestGatewayCloseJoinsOneTransportResult(t *testing.T) {
	gateway, err := New(publicFixture("http://127.0.0.1"), Options{})
	require.NoError(t, err)
	probe := &gatewayCloseProbe{entered: make(chan struct{}), resume: make(chan struct{}), err: errors.New("outbound close failed")}
	conn := &trackedConnection{Conn: probe, owner: gateway.connections}
	gateway.connections.connections[conn] = struct{}{}
	results := make(chan error, 2)
	go func() { results <- gateway.Close() }()
	<-probe.entered
	go func() { results <- gateway.Close() }()
	// One result is required even if both calls overlap or the second
	// caller is scheduled only after teardown.
	close(probe.resume)
	for range 2 {
		if result := <-results; !errors.Is(result, probe.err) {
			t.Errorf("Close lost transport result: %v", result)
		}
	}
	if result := gateway.Close(); !errors.Is(result, probe.err) {
		t.Errorf("later Close lost transport result: %v", result)
	}
	// The HTTP transport can also release its side of the same connection.
	if result := conn.Close(); !errors.Is(result, probe.err) {
		t.Errorf("connection close lost initial result: %v", result)
	}
	require.EqualValues(t, 1, probe.calls.Load())
}

func TestGatewayTrackerClosesPendingDialAndRejectsLateDial(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	tracker := newConnectionTracker()
	started, canceled := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	tracker.dialer.ControlContext = func(ctx context.Context, _, _ string, _ syscall.RawConn) error {
		if calls.Add(1) != 1 {
			return errors.New("unexpected second dial")
		}
		close(started)
		<-ctx.Done()
		close(canceled)
		return ctx.Err()
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var dialing sync.WaitGroup
	dialing.Go(func() {
		_, err := tracker.DialContext(ctx, "tcp", listener.Addr().String())
		if err == nil {
			t.Error("closed tracker returned a live connection")
		}
	})
	<-started
	require.NoError(t, tracker.Close())
	select {
	case <-canceled:
		require.NoError(t, ctx.Err(), "shutdown must cancel the dial itself")
	default:
		t.Error("tracker returned while dial was still running")
	}
	cancel()
	dialing.Wait()
	_, err = tracker.DialContext(t.Context(), "tcp", listener.Addr().String())
	require.ErrorIs(t, err, net.ErrClosed)
	require.EqualValues(t, 1, calls.Load())
}

type applicationRoundTripper struct{}

func (applicationRoundTripper) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("host transport is not owned by the gateway")
}

func TestGatewayOwnsTransportWithWrappedProcessDefault(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) }))
	defer backend.Close()
	previous := http.DefaultTransport
	http.DefaultTransport = applicationRoundTripper{}
	defer func() { http.DefaultTransport = previous }()
	gateway := newTestGateway(t, publicFixture(backend.URL), Options{})
	response := httptest.NewRecorder()
	gateway.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/item", nil))
	require.Equal(t, http.StatusNoContent, response.Code)
	fixture := newRetainedGatewayFixtureVersion(t, "public")
	require.NotSame(t, fixture.gateway.transport, fixture.gateway.retained.transport)
	require.Nil(t, fixture.gateway.retained.transport.Proxy)
}

func TestGatewayOwnsEveryDialRegardlessOfHostHooks(t *testing.T) {
	previous := http.DefaultTransport
	host := &http.Transport{
		DialTLSContext: func(context.Context, string, string) (net.Conn, error) { return nil, errors.New("host TLS dial") },
		DialTLS:        func(string, string) (net.Conn, error) { return nil, errors.New("legacy host TLS dial") },
	}
	http.DefaultTransport = host
	defer func() { http.DefaultTransport = previous }()
	fixture := newRetainedGatewayFixtureVersion(t, "public")
	for _, pool := range []*http.Transport{fixture.gateway.transport, fixture.gateway.retained.transport} {
		require.NotNil(t, pool.DialContext)
		require.Nil(t, pool.DialTLSContext)
		require.Nil(t, pool.DialTLS)
	}
	require.Nil(t, host.DialContext)
	require.NotNil(t, host.DialTLSContext)
	require.NotNil(t, host.DialTLS)
}
