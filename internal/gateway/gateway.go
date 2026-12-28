package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/lyeith/eventbus/internal/lifecycle"
	"github.com/rs/zerolog"
)

type Options struct {
	NoAuth        bool
	FrontendDir   string
	FrontendProxy string
	Logger        zerolog.Logger
}

type compiledRoute struct {
	config      RouteConfig
	template    pathTemplate
	integration *compiledIntegration
}

type routePlan struct {
	base       []string
	health     []string
	routes     []compiledRoute
	redactions []pathTemplate
}

type Gateway struct {
	routePlan
	config       Config
	options      Options
	proxy        *httputil.ReverseProxy
	buffers      proxyBuffers
	authorizers  map[string]*lambdaAuthorizer
	iam          *iamVerifier
	frontend     http.Handler
	invokeClient *http.Client
	transport    *http.Transport
	connections  *connectionTracker
	retained     *retainedGateway
	closed       atomic.Bool
	closeOnce    lifecycle.Once
}
type integrationRequest struct {
	target  *url.URL
	headers http.Header
}
type integrationRequestKey struct{}

func New(cfg Config, options Options) (*Gateway, error) {
	// Copy caller maps/slices so validation defaults and per-request state cannot
	// mutate fixtures owned by the application.
	cfg = cfg.clone()
	plan, err := cfg.compile()
	if err != nil {
		return nil, err
	}
	var retained *retainedGateway
	if cfg.RetainedOwnerControlURL != "" {
		retained, err = newRetainedGateway(cfg, options)
		if err != nil {
			return nil, err
		}
	}
	connections := newConnectionTracker()
	invokeClient, transport := newGatewayClient(connections.DialContext)
	transport.ResponseHeaderTimeout = 30 * time.Second
	transport.MaxIdleConns = 100
	transport.MaxIdleConnsPerHost = 20
	result := &Gateway{routePlan: plan.routePlan, config: cfg, options: options, transport: transport, connections: connections, authorizers: make(map[string]*lambdaAuthorizer), retained: retained}
	result.invokeClient = invokeClient
	result.iam = newIAMVerifier(cfg.Region, plan.credentials)
	for name, configuration := range cfg.Authorizers {
		result.authorizers[name] = &lambdaAuthorizer{config: configuration, client: invokeClient, cache: make(map[string]cachedAuthorization), now: time.Now}
	}
	result.buffers = make(proxyBuffers, 1)
	result.proxy = result.newProxy(rewriteIntegration)
	frontend, err := result.newFrontend()
	if err != nil {
		_ = result.Close()
		return nil, err
	}
	result.frontend = frontend
	if retained != nil {
		retained.start()
	}
	return result, nil
}

func (gateway *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	gateway.serveRetainedHTTP(w, r, retainedGatewayRootKind)
}

// RetainedContinuationHandler exposes an explicit private listener surface for
// trusted accepted-work callers. Ordinary ingress cannot select this lease kind
// through a route, header or body. The listener owner must bind it to loopback.
func (gateway *Gateway) RetainedContinuationHandler() http.Handler {
	if gateway == nil || gateway.retained == nil || gateway.config.RetainedOwnerContinuationPort == 0 {
		return nil
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gateway.serveRetainedHTTP(w, r, retainedGatewayContinuationKind)
	})
}

func (gateway *Gateway) serveRetainedHTTP(w http.ResponseWriter, r *http.Request, kind string) {
	if gateway.closed.Load() {
		writeGatewayError(w, http.StatusServiceUnavailable)
		return
	}
	listenerPath, valid := parseRequestPath(r.URL)
	readiness := valid && gateway.isDevHealthRequest(r.Method, listenerPath)
	if gateway.retained == nil || readiness {
		gateway.serveHTTP(w, r, listenerPath, readiness)
		return
	}
	gateway.retained.serve(w, r, kind, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gateway.serveHTTP(w, r, listenerPath, false)
	}))
}

func (gateway *Gateway) serveHTTP(w http.ResponseWriter, r *http.Request, listenerPath requestPath, readiness bool) {
	if gateway.closed.Load() {
		writeGatewayError(w, http.StatusServiceUnavailable)
		return
	}
	started := time.Now()
	requestID := uuid.NewString()
	// Verification consumes the actual wire request before gateway-owned header
	// removal/metadata edits. Routing and integrations use the detached clone.
	originalRequest := r
	r = r.Clone(r.Context())
	for _, name := range gateway.config.RemoveHeaders {
		r.Header.Del(name)
	}
	r.Header.Set("X-Request-Id", requestID)
	correlation := r.Header.Get("X-Correlation-Id")
	if _, err := uuid.Parse(correlation); err != nil {
		correlation = requestID
	}
	r.Header.Set("X-Correlation-Id", correlation)
	w.Header().Set("X-Request-Id", requestID)
	routeLabel := "{unmatched}"
	defer func() {
		gateway.options.Logger.Info().Str("request_id", requestID).Str("method", r.Method).Str("route", routeLabel).Dur("duration", time.Since(started)).Msg("Gateway request")
	}()
	if listenerPath.raw == "" {
		writeGatewayError(w, http.StatusBadRequest)
		return
	}
	if readiness {
		serveDevHealth(w)
		routeLabel = "{readiness}"
		return
	}
	routed, mapped := listenerPath.under(gateway.base)
	var route *compiledRoute
	if mapped {
		route = gateway.matchRoute(r.Method, routed.parts)
	}
	if route == nil {
		if gateway.frontend != nil {
			routeLabel = "{frontend}"
			// SetURL joins escaped paths. Keep the original wire boundaries
			// on the detached request, including literal Unicode beside %2F.
			r.URL.RawPath = listenerPath.raw
			gateway.frontend.ServeHTTP(w, r)
			return
		}
		writeGatewayError(w, http.StatusForbidden)
		return
	}
	routeLabel = route.config.Path
	for _, template := range gateway.redactions {
		if template.matches(listenerPath.parts) {
			routeLabel = template.original
			break
		}
	}
	parameters := route.template.captures(routed.parts)
	invokeLambda := route.config.Integration.Type == "AWS_PROXY"
	verifyIAM := routeAuthorizationType(route.config) == "AWS_IAM" && !gateway.options.NoAuth
	runAuthorizer := route.config.Authorizer != "" && !gateway.options.NoAuth
	var event requestEvent
	if invokeLambda || verifyIAM || runAuthorizer {
		event = newRequestEvent(gateway.config, route.config, r, routed, parameters, requestID)
	}
	response := authorizerResponse{Context: make(map[string]string)}
	if verifyIAM {
		authentication, status := gateway.iam.authenticate(originalRequest)
		if status != 0 {
			writeGatewayError(w, status)
			return
		}
		credential := authentication.credential
		now := gateway.iam.now()
		if !credential.policy.permits(event.MethodARN, iamRequestFacts(originalRequest, credential, gateway.config.Region, now)) ||
			!gateway.iam.credentials.current(credential, gateway.iam.now()) {
			writeGatewayError(w, http.StatusForbidden)
			return
		}
		event.iam, event.verifiedBody = &authentication.identity, authentication.body
		if !invokeLambda {
			// The original reader remains owned by the incoming HTTP server. The
			// proxy consumes these exact already-verified bytes through its clone.
			r.Body = io.NopCloser(bytes.NewReader(authentication.body))
			r.ContentLength = int64(len(authentication.body))
		}
	}
	if runAuthorizer {
		var status int
		response, status = gateway.authorizers[route.config.Authorizer].authorize(r.Context(), event)
		if status != 0 {
			writeGatewayError(w, status)
			return
		}
	}
	if invokeLambda {
		gateway.serveLambda(w, r, route.config, event, response)
		return
	}
	escaped := parameters
	if len(route.integration.bindings) != 0 && strings.Contains(routed.raw, "%") {
		escaped = route.template.captures(routed.escaped)
	}
	target, headers, err := route.integration.mapRequest(mappingInput{
		request: r, parameters: parameters, escapedParameters: escaped,
		authorizer: response, config: gateway.config, requestID: requestID,
	})
	if err != nil {
		writeGatewayError(w, http.StatusInternalServerError)
		return
	}
	gateway.proxy.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), integrationRequestKey{}, integrationRequest{target: target, headers: headers})))
}

// RetainedShutdownSignal is nil in ordinary mode. The broker's irreversible
// shutdown fences local roots and asks the standalone listener owner to drain.
func (gateway *Gateway) RetainedShutdownSignal() <-chan struct{} {
	if gateway == nil || gateway.retained == nil {
		return nil
	}
	return gateway.retained.shutdownSignal
}

func (gateway *Gateway) Close() error {
	if gateway == nil {
		return nil
	}
	// Fence ingress first. Every closer joins the same irreversible cleanup
	// and sees its result. Outstanding retained receipts can still be retried.
	err := gateway.closeOnce.Do(func() error {
		gateway.closed.Store(true)
		for _, authorizer := range gateway.authorizers {
			authorizer.close()
		}
		err := gateway.connections.Close()
		gateway.transport.CloseIdleConnections()
		return err
	})
	if gateway.retained == nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), gateway.retained.controlBudget())
	defer cancel()
	return errors.Join(err, gateway.retained.close(ctx))
}

// One idle copy buffer per gateway. Overlapping streams never wait on a
// buffer or share active storage. Match httputil's default copy size.
type proxyBuffers chan []byte

func (buffers proxyBuffers) Get() []byte {
	select {
	case b := <-buffers:
		return b
	default:
		return make([]byte, 32<<10)
	}
}

func (buffers proxyBuffers) Put(b []byte) {
	clear(b)
	select {
	case buffers <- b:
	default:
	}
}

func (gateway *Gateway) newProxy(rewrite func(*httputil.ProxyRequest)) *httputil.ReverseProxy {
	return &httputil.ReverseProxy{
		Transport:  gateway.transport,
		BufferPool: gateway.buffers,
		Rewrite:    rewrite,
		ErrorLog:   log.New(io.Discard, "", 0),
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, _ error) {
			if !errors.Is(r.Context().Err(), context.Canceled) {
				writeGatewayError(w, http.StatusBadGateway)
			}
		},
		ModifyResponse: removeBackendRequestID,
		FlushInterval:  -1,
	}
}

func rewriteIntegration(request *httputil.ProxyRequest) {
	mapped := request.In.Context().Value(integrationRequestKey{}).(integrationRequest)
	upgrade, trailers := request.Out.Header.Get("Upgrade"), request.Out.Header.Get("Te")
	request.Out.URL = mapped.target
	request.Out.Host = mapped.target.Host
	request.Out.Header = mapped.headers
	if trailers != "" {
		request.Out.Header.Set("Te", trailers)
	}
	if upgrade != "" {
		request.Out.Header.Set("Connection", "Upgrade")
		request.Out.Header.Set("Upgrade", upgrade)
	}
	request.SetXForwarded()
}

func removeBackendRequestID(response *http.Response) error {
	response.Header.Del("X-Request-Id")
	return nil
}
func writeGatewayError(w http.ResponseWriter, status int) {
	message := "Internal server error"
	switch status {
	case http.StatusUnauthorized:
		message = "Unauthorized"
	case http.StatusForbidden:
		message = "Forbidden"
	case http.StatusBadRequest:
		message = "Bad request"
	case http.StatusRequestURITooLong:
		message = "Request URI too long"
	case http.StatusRequestEntityTooLarge:
		message = "Request too large"
	case http.StatusBadGateway:
		message = "Bad gateway"
	case http.StatusServiceUnavailable:
		message = "Service unavailable"
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"message": message})
}
func (gateway *Gateway) newFrontend() (http.Handler, error) {
	if gateway.options.FrontendProxy != "" && gateway.options.FrontendDir != "" {
		return nil, errors.New("select either frontend directory or frontend proxy")
	}
	if gateway.options.FrontendProxy != "" {
		target, err := validHTTPURL(gateway.options.FrontendProxy)
		if err != nil {
			return nil, errors.New("invalid frontend proxy URL")
		}
		target.RawPath = escapedPath(target)
		return gateway.newProxy(func(request *httputil.ProxyRequest) {
			request.SetURL(target)
			request.SetXForwarded()
		}), nil
	}
	if gateway.options.FrontendDir == "" {
		return nil, nil
	}
	root, err := filepath.Abs(gateway.options.FrontendDir)
	if err != nil {
		return nil, err
	}
	if info, err := os.Stat(filepath.Join(root, "index.html")); err != nil || !info.Mode().IsRegular() {
		return nil, errors.New("frontend directory must contain index.html")
	}
	files := http.FileServer(http.Dir(root))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.NotFound(w, r)
			return
		}
		filename := filepath.Join(root, filepath.FromSlash(strings.TrimPrefix(r.URL.Path, "/")))
		if info, err := os.Stat(filename); err == nil && info.Mode().IsRegular() {
			files.ServeHTTP(w, r)
			return
		}
		http.ServeFile(w, r, filepath.Join(root, "index.html"))
	}), nil
}

// Each gateway client owns its pool. An embedded host may have replaced
// the process default with a RoundTripper that cannot be cloned or closed.
func newGatewayClient(dial func(context.Context, string, string) (net.Conn, error)) (*http.Client, *http.Transport) {
	var transport *http.Transport
	if base, ok := http.DefaultTransport.(*http.Transport); ok && base != nil {
		transport = base.Clone()
	} else {
		transport = &http.Transport{
			Proxy: http.ProxyFromEnvironment, ForceAttemptHTTP2: true,
			IdleConnTimeout: 90 * time.Second, TLSHandshakeTimeout: 10 * time.Second,
			ExpectContinueTimeout: time.Second,
		}
	}
	// A host TLS hook takes precedence over DialContext. Keep the cloned
	// TLS configuration, but connect through the owner for both protocols.
	transport.Dial, transport.DialContext = nil, dial
	transport.DialTLS, transport.DialTLSContext = nil, nil
	client := &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return client, transport
}

type connectionTracker struct {
	mu          sync.Mutex
	connections map[*trackedConnection]struct{}
	closed      bool
	dialing     sync.WaitGroup
	dialer      net.Dialer
}
type trackedConnection struct {
	net.Conn
	owner      *connectionTracker
	dialCancel context.CancelFunc // under owner.mu until the socket is ready
	once       lifecycle.Once
}

func newConnectionTracker() *connectionTracker {
	return &connectionTracker{connections: make(map[*trackedConnection]struct{}), dialer: net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}}
}
func (tracker *connectionTracker) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	// net/http can keep a dial alive independently of its original request.
	// Register before dialing so shutdown also owns that interval.
	tracker.mu.Lock()
	if tracker.closed {
		tracker.mu.Unlock()
		return nil, net.ErrClosed
	}
	ctx, cancel := context.WithCancel(ctx)
	wrapped := &trackedConnection{owner: tracker, dialCancel: cancel}
	tracker.connections[wrapped] = struct{}{}
	tracker.dialing.Add(1)
	tracker.mu.Unlock()
	defer tracker.dialing.Done()
	connection, err := tracker.dialer.DialContext(ctx, network, address)
	cancel()
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	wrapped.dialCancel = nil
	if err != nil {
		delete(tracker.connections, wrapped)
		return nil, err
	}
	wrapped.Conn = connection
	if tracker.closed {
		// Shutdown already selected this entry and will close the socket.
		return nil, net.ErrClosed
	}
	return wrapped, nil
}
func (connection *trackedConnection) Close() error {
	return connection.once.Do(func() error {
		err := connection.Conn.Close()
		connection.owner.mu.Lock()
		delete(connection.owner.connections, connection)
		connection.owner.mu.Unlock()
		return err
	})
}
func (tracker *connectionTracker) Close() error {
	tracker.mu.Lock()
	tracker.closed = true
	connections := make([]*trackedConnection, 0, len(tracker.connections))
	for connection := range tracker.connections {
		if connection.dialCancel != nil {
			connection.dialCancel()
		}
		connections = append(connections, connection)
	}
	tracker.mu.Unlock()
	tracker.dialing.Wait()
	var failures []error
	for _, connection := range connections {
		if connection.Conn == nil { // A canceled or failed dial has no socket.
			continue
		}
		if err := connection.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}
