package app

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/lyeith/eventbus/internal/lifecycle"
	"github.com/lyeith/eventbus/internal/listen"
	"github.com/rs/zerolog/log"
)

// HTTP draining is the barrier before releasing stores. Background SDK callers
// quiesce first, while this listener remains available.
var errHTTPNotDrained = errors.New("HTTP listener did not drain; resource cleanup withheld")

// eventBusListener owns the AWS listener, optional dev callback listener and
// their existing resource owner.
// Concurrent shutdown callers share one result; a canceled waiter cannot stop it.
type eventBusListener struct {
	server         *http.Server
	sockets        eventBusSockets
	devRetained    *devRetainedHTTP
	owned          *eventBusLifecycle
	timeout        time.Duration
	shutdownPolicy devShutdownPolicy
	mu             sync.Mutex
	begun          bool
	running        bool
	shutdown       *lifecycle.Completion
}

func newEventBusListener(server *http.Server, owned *eventBusLifecycle, timeout time.Duration) *eventBusListener {
	return &eventBusListener{server: server, owned: owned, timeout: timeout, shutdown: lifecycle.NewCompletion()}
}

func (listener *eventBusListener) Shutdown(ctx context.Context) error {
	if ctx == nil {
		return errors.New("nil shutdown context")
	}
	listener.mu.Lock()
	if listener.begun {
		listener.mu.Unlock()
		return listener.shutdown.Wait(ctx)
	}
	listener.begun = true
	listener.mu.Unlock()
	return listener.shutdown.Run(func() error { return listener.close(ctx) })
}

func (listener *eventBusListener) close(ctx context.Context) (resultErr error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			resultErr = fmt.Errorf("eventbus cleanup panicked: %v", recovered)
		}
		listener.reportShutdownTimeout(resultErr)
	}()
	if listener.server == nil || listener.timeout <= 0 {
		return errors.Join(errHTTPNotDrained, errors.New("HTTP server and positive shutdown timeout required"))
	}
	deadline, cancel := context.WithTimeout(ctx, listener.timeout)
	defer cancel()
	defer listener.reportShutdownPolicy()
	quiesceErr := listener.stopServing(deadline)
	if errors.Is(quiesceErr, errHTTPNotDrained) {
		return quiesceErr
	}
	if err := deadline.Err(); err != nil {
		return errors.Join(quiesceErr, fmt.Errorf("cleanup budget expired: %w", err))
	}
	if quiesceErr != nil {
		return quiesceErr
	}
	return errors.Join(listener.owned.Close(deadline), deadline.Err())
}

// Keep HTTP available through background callbacks. Even an interrupted
// quiescence must stop intake so Run can join the serving goroutines.
func (listener *eventBusListener) stopServing(ctx context.Context) (result error) {
	defer func() {
		var failures []error
		for _, owned := range listener.ingress() {
			if err := owned.server.Shutdown(ctx); err != nil {
				failures = append(failures, fmt.Errorf("drain HTTP listener: %w", err))
			}
		}
		if len(failures) != 0 {
			result = errors.Join(result, errHTTPNotDrained, errors.Join(failures...))
		}
	}()
	if listener.devRetained != nil {
		listener.devRetained.owner.Shutdown()
	}
	policyErr := listener.beginShutdownPolicy()
	retainedErr := listener.joinRetained(ctx)
	return errors.Join(policyErr, retainedErr, listener.owned.Quiesce(ctx))
}

// Run joins serving and shutdown even when serving fails. Signal/cancellation is
// a trigger; draining gets a fresh bounded context. Signal handling stays owned
// through cleanup so a second SIGTERM cannot terminate active resource users.
func (listener *eventBusListener) Run(ctx context.Context) error {
	if ctx == nil {
		return errors.New("nil listener context")
	}
	servers := listener.ingress()
	unbound := func(owned eventBusIngress) bool { return owned.server == nil || owned.socket == nil }
	if listener.timeout <= 0 || slices.ContainsFunc(servers, unbound) {
		return errors.Join(errHTTPNotDrained, errors.New("bound HTTP servers and positive shutdown timeout required"))
	}
	listener.mu.Lock()
	if listener.running {
		listener.mu.Unlock()
		return errors.New("HTTP listener is already running")
	}
	listener.running = true
	begun := listener.begun
	listener.mu.Unlock()
	if begun || ctx.Err() != nil {
		// Nothing is served after cancellation; the bound sockets close unused.
		return errors.Join(listener.sockets.Close(), listener.Shutdown(context.WithoutCancel(ctx)))
	}

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM, syscall.SIGINT)
	defer signal.Stop(signals)
	served := make(chan error, len(servers))
	for _, owned := range servers {
		go func() { served <- owned.server.Serve(owned.socket) }()
	}
	listener.reportReady()
	var serveErr error
	finished := 0
	select {
	case serveErr = <-served:
		finished++
	case <-ctx.Done():
	case <-signals:
	case <-listener.shutdown.Done():
	}
	shutdownErr := listener.Shutdown(context.WithoutCancel(ctx))
	if errors.Is(serveErr, http.ErrServerClosed) {
		serveErr = nil
	}
	for finished < len(servers) {
		err := <-served
		finished++
		if !errors.Is(err, http.ErrServerClosed) {
			serveErr = errors.Join(serveErr, err)
		}
	}
	return errors.Join(serveErr, shutdownErr)
}

// eventBusIngress pairs an HTTP server with the socket it serves.
type eventBusIngress struct {
	server *http.Server
	socket net.Listener
}

// eventBusSockets are bound before any service is built, so a --port 0 request
// resolves once and queue URLs, SNS links and the default issuer use the bound
// port. A port conflict fails before stores or captures open.
type eventBusSockets struct {
	aws       net.Listener
	callbacks net.Listener // Retained-owner callbacks; nil when the profile is off.
}

func listenEventBus(cfg config) (eventBusSockets, error) {
	host := cfg.host
	if cfg.retainedCallbackPort != 0 {
		host = listen.Loopback
	}
	aws, err := host.Listen(cfg.port)
	if err != nil {
		return eventBusSockets{}, err
	}
	sockets := eventBusSockets{aws: aws}
	if cfg.retainedCallbackPort != 0 {
		if sockets.callbacks, err = listen.Loopback.Listen(cfg.retainedCallbackPort); err != nil {
			return eventBusSockets{}, errors.Join(err, aws.Close())
		}
	}
	return sockets, nil
}

func (sockets eventBusSockets) Close() error {
	var errs []error
	for _, socket := range []net.Listener{sockets.aws, sockets.callbacks} {
		if socket != nil {
			errs = append(errs, socket.Close())
		}
	}
	return errors.Join(errs...)
}

// boundPort is a socket's actual port, or 0 for a listener that is off.
func boundPort(socket net.Listener) int {
	if socket == nil {
		return 0
	}
	if address, ok := socket.Addr().(*net.TCPAddr); ok {
		return address.Port
	}
	return 0
}

// reportReady writes the documented harness contract once every socket is
// served: "EventBus ready port=<port> retained_owner_callback_port=<port>".
// Fields are named after their flags and carry bound ports; 0 means off.
func (listener *eventBusListener) reportReady() {
	log.Info().Int("port", boundPort(listener.sockets.aws)).
		Int("retained_owner_callback_port", boundPort(listener.sockets.callbacks)).
		Msg("EventBus ready")
}
