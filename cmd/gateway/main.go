// eventbus-gateway serves application-owned API Gateway request fixtures.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/lyeith/eventbus/internal/gateway"
	"github.com/lyeith/eventbus/internal/listen"
	"github.com/rs/zerolog"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run() error {
	options, err := readCLIConfig(flag.NewFlagSet(os.Args[0], flag.ExitOnError), os.Args[1:])
	if err != nil {
		return err
	}
	cfg, err := gateway.LoadConfig(options.configuration)
	if err != nil {
		return err
	}
	if options.port != 0 {
		cfg.Port = options.port
	}
	if options.retainedControl != "" {
		cfg.RetainedOwnerControlURL = options.retainedControl
	}
	if options.continuationPortSet {
		cfg.RetainedOwnerContinuationPort = options.continuationPort
	}
	level := zerolog.InfoLevel
	if options.debug {
		level = zerolog.DebugLevel
	}
	logger := zerolog.New(os.Stderr).Level(level).With().Timestamp().Logger()
	application, err := gateway.New(*cfg, gateway.Options{NoAuth: options.noAuth, FrontendDir: options.frontendDir, FrontendProxy: options.frontendProxy, Logger: logger})
	if err != nil {
		return err
	}
	port := cfg.Port
	if options.portSet {
		port = options.port // An explicit -port 0 asks the system for a free port.
	}
	listeners, err := listenGateway(options.host, port, cfg.RetainedOwnerContinuationPort, application, application.RetainedContinuationHandler())
	if err != nil {
		return errors.Join(err, application.Close())
	}
	reload, stopReload := watchIAMFixtureReload()
	defer stopReload()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	failure := make(chan error, len(listeners))
	servers := make([]*http.Server, 0, len(listeners))
	for _, owned := range listeners {
		servers = append(servers, owned.server)
		go func(owned gatewayListener) { failure <- owned.server.Serve(owned.listener) }(owned)
	}
	// The documented harness contract reports bound ports, so -port 0 reports
	// the chosen one; the continuation port stays 0 when that listener is off.
	var bound [2]int
	for i, owned := range listeners {
		bound[i] = owned.listener.Addr().(*net.TCPAddr).Port
	}
	logger.Info().Int("port", bound[0]).Int("retained_owner_continuation_port", bound[1]).Bool("no_auth", options.noAuth).Msg("EventBus gateway ready")
	remaining := len(servers)
	var serveErr error
serving:
	for {
		select {
		case serveErr = <-failure:
			remaining--
			break serving
		case <-ctx.Done():
			break serving
		case <-application.RetainedShutdownSignal():
			break serving
		case <-reload:
			if err := reloadIAMFixture(options.configuration, application); err != nil {
				logger.Warn().Msg("IAM credential fixture reload rejected; active generation retained")
			} else {
				logger.Info().Msg("IAM credential fixtures reloaded")
			}
		}
	}
	drain, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return errors.Join(normalServeError(serveErr), shutdownGateways(drain, servers, application.Close, failure, remaining))
}

type gatewayListener struct {
	server   *http.Server
	listener net.Listener
}

// Bind all ingress before serving. A failed private bind cannot leave a public
// gateway running without its configured continuation peer.
func listenGateway(host listen.Host, port, continuationPort int, public, continuation http.Handler) ([]gatewayListener, error) {
	endpoints := []struct {
		host    listen.Host
		port    int
		handler http.Handler
	}{{host, port, public}}
	if continuationPort != 0 {
		if continuation == nil {
			return nil, errors.New("retained gateway continuation handler is unavailable")
		}
		endpoints = append(endpoints, struct {
			host    listen.Host
			port    int
			handler http.Handler
		}{listen.Loopback, continuationPort, continuation})
	}
	var listeners []gatewayListener
	for _, endpoint := range endpoints {
		listener, err := endpoint.host.Listen(endpoint.port)
		if err != nil {
			for _, owned := range listeners {
				err = errors.Join(err, owned.listener.Close())
			}
			return nil, err
		}
		server := &http.Server{Handler: endpoint.handler, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 60 * time.Second}
		listeners = append(listeners, gatewayListener{server: server, listener: listener})
	}
	return listeners, nil
}

func normalServeError(err error) error {
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func shutdownGateways(ctx context.Context, servers []*http.Server, closeApplication func() error, failure <-chan error, remaining int) error {
	drained := make(chan error, len(servers))
	for _, server := range servers {
		go func(server *http.Server) {
			err := server.Shutdown(ctx)
			if err != nil {
				err = errors.Join(err, server.Close())
			}
			drained <- err
		}(server)
	}
	var result error
	for range servers {
		result = errors.Join(result, <-drained)
	}
	// Both listeners stop intake and join ordinary requests before closing the
	// shared gateway's outbound connections and reconciling retained leases.
	result = errors.Join(result, closeApplication())
	for range remaining {
		result = errors.Join(result, normalServeError(<-failure))
	}
	return result
}
