package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lyeith/eventbus/internal/cognito"
	"github.com/lyeith/eventbus/internal/firehose"
	"github.com/lyeith/eventbus/internal/listen"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"github.com/stretchr/testify/require"
)

func TestRunBindFailureOpensNothing(t *testing.T) {
	occupied, err := net.Listen("tcp", ":0")
	require.NoError(t, err)
	defer occupied.Close()
	cfg := runTestConfig(t)
	cfg.port = boundPort(occupied)
	require.ErrorContains(t, run(context.Background(), cfg), "address already in use")
	_, err = os.Stat(cfg.cognitoDB)
	require.ErrorIs(t, err, os.ErrNotExist, "a port conflict must fail before stores open")
}

func TestListenEventBusBindsTheSelectedAddress(t *testing.T) {
	free := func() int {
		reserved, err := listen.Loopback.Listen(0)
		require.NoError(t, err)
		defer reserved.Close()
		return boundPort(reserved)
	}
	for _, test := range []struct {
		name       string
		cfg        config
		everywhere bool
	}{
		{"default", config{}, true},
		{"host", config{host: listen.Loopback}, false},
		{"retained", config{retainedCallbackPort: free()}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			sockets, err := listenEventBus(test.cfg)
			require.NoError(t, err)
			defer sockets.Close()
			bound := sockets.aws.Addr().(*net.TCPAddr).IP
			require.Equal(t, test.everywhere, bound.IsUnspecified(), "bound %s", bound)
			require.Equal(t, !test.everywhere, bound.IsLoopback(), "bound %s", bound)
			if sockets.callbacks != nil {
				require.True(t, sockets.callbacks.Addr().(*net.TCPAddr).IP.IsLoopback())
			}
		})
	}
}

func TestEventBusServeFailureReleasesConstructedResources(t *testing.T) {
	socket, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	require.NoError(t, socket.Close())
	store, err := cognito.OpenCognitoStore(filepath.Join(t.TempDir(), "cognito.db"))
	require.NoError(t, err)
	triggerClosed := false
	listener := newEventBusListener(&http.Server{}, &eventBusLifecycle{store: store, triggers: contextCloseFunc(func(context.Context) error { triggerClosed = true; return nil })}, time.Second)
	listener.sockets = eventBusSockets{aws: socket}
	require.Error(t, listener.Run(context.Background()))
	require.Error(t, readCognitoStore(context.Background(), store), "failed serving must close the unused SQLite store")
	require.True(t, triggerClosed, "failed serving must close the unused trigger runtime")
}

func TestEventBusPreCanceledRunClosesSocketWithoutServing(t *testing.T) {
	socket, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	store, err := cognito.OpenCognitoStore(filepath.Join(t.TempDir(), "cognito.db"))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	listener := newEventBusListener(&http.Server{}, &eventBusLifecycle{store: store}, time.Second)
	listener.sockets = eventBusSockets{aws: socket}
	require.NoError(t, listener.Run(ctx))
	_, err = socket.Accept()
	require.ErrorIs(t, err, net.ErrClosed, "canceled-before-start must release its socket unserved")
	require.Error(t, readCognitoStore(context.Background(), store))
}

func TestEventBusReadyReportsEveryBoundListener(t *testing.T) {
	aws, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	callbacks, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	listener := &eventBusListener{sockets: eventBusSockets{aws: aws, callbacks: callbacks}}
	defer listener.sockets.Close()
	var output bytes.Buffer
	logger := log.Logger
	t.Cleanup(func() { log.Logger = logger })
	log.Logger = zerolog.New(&output)
	listener.reportReady()
	var ready struct {
		Message      string `json:"message"`
		Port         int    `json:"port"`
		CallbackPort int    `json:"retained_owner_callback_port"`
	}
	require.NoError(t, json.Unmarshal(output.Bytes(), &ready))
	require.Equal(t, "EventBus ready", ready.Message)
	require.Equal(t, boundPort(aws), ready.Port)
	require.Equal(t, boundPort(callbacks), ready.CallbackPort)
}

// The documented harness contract: start on --port 0, read the bound port from
// the ready line, then use it. URLs EventBus derives name that port too.
func TestCLIPortZeroReportsTheBoundPort(t *testing.T) {
	t.Run("every address", func(t *testing.T) { requireCLIPortZero(t, "localhost") })
	t.Run("one address", func(t *testing.T) { requireCLIPortZero(t, "127.0.0.1", "--host", "127.0.0.1") })
}

func requireCLIPortZero(t *testing.T, host string, flags ...string) {
	t.Helper()
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("production process cleanup and signals require Linux or Darwin")
	}
	directory := t.TempDir()
	args, _ := cliStartupArguments(directory, 0)
	args = append(args, flags...)
	executable, err := os.Executable()
	require.NoError(t, err)
	logPath := filepath.Join(directory, "eventbus.log")
	output, err := os.Create(logPath)
	require.NoError(t, err)
	defer output.Close()
	command := exec.Command(executable, append([]string{"-test.run=^TestCLIStartupProcess$", "--"}, args...)...)
	command.Dir, command.Env = directory, append(os.Environ(), "EVENTBUS_CLI_STARTUP_CHILD=1")
	command.Stdout, command.Stderr = output, output
	command.WaitDelay = time.Second
	require.NoError(t, command.Start())
	exited := make(chan struct{})
	var waitErr error
	go func() { waitErr = command.Wait(); close(exited) }()
	t.Cleanup(func() {
		_ = command.Process.Kill()
		<-exited
		if t.Failed() {
			data, _ := os.ReadFile(logPath)
			t.Logf("EventBus output:\n%s", data)
		}
	})

	// Console colors wrap the time, level, message and field names, never values.
	colors := regexp.MustCompile(`\x1b\[[0-9;]*m`)
	ready := regexp.MustCompile(`(?m) INF EventBus ready port=([0-9]+) retained_owner_callback_port=0$`)
	var port string
	require.Eventually(t, func() bool {
		data, err := os.ReadFile(logPath)
		match := ready.FindSubmatch(colors.ReplaceAll(data, nil))
		if err != nil || match == nil {
			return false
		}
		port = string(match[1])
		return true
	}, 10*time.Second, 10*time.Millisecond, "no ready line")
	require.NotEqual(t, "0", port)

	client := &http.Client{Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()
	endpoint := "http://127.0.0.1:" + port
	response, err := client.Get(endpoint + "/health")
	require.NoError(t, err)
	var health struct {
		Issuer string `json:"cognito_issuer"`
	}
	require.NoError(t, json.NewDecoder(response.Body).Decode(&health))
	require.NoError(t, response.Body.Close())
	require.Equal(t, "http://"+host+":"+port, health.Issuer, "an omitted issuer base follows the bound listener")
	request, err := http.NewRequest(http.MethodPost, endpoint+"/", strings.NewReader(`{"QueueName":"bound"}`))
	require.NoError(t, err)
	request.Header.Set("Content-Type", "application/x-amz-json-1.0")
	request.Header.Set("X-Amz-Target", "AmazonSQS.CreateQueue")
	response, err = client.Do(request)
	require.NoError(t, err)
	var queue struct{ QueueUrl string }
	require.NoError(t, json.NewDecoder(response.Body).Decode(&queue))
	require.NoError(t, response.Body.Close())
	require.Equal(t, "http://"+host+":"+port+"/queue/bound", queue.QueueUrl)

	require.NoError(t, command.Process.Signal(syscall.SIGTERM))
	select {
	case <-exited:
		require.NoError(t, waitErr)
	case <-time.After(10 * time.Second):
		t.Fatal("EventBus did not stop on SIGTERM")
	}
}

func TestEventBusCancellationDrainsWithFreshBudget(t *testing.T) {
	store, err := cognito.OpenCognitoStore(filepath.Join(t.TempDir(), "cognito.db"))
	require.NoError(t, err)
	ready := make(chan string, 1)
	entered, release := make(chan struct{}), make(chan struct{})
	server := &http.Server{
		BaseContext: func(bound net.Listener) context.Context {
			ready <- bound.Addr().String()
			return context.Background()
		},
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			close(entered)
			<-release
			if err := readCognitoStore(r.Context(), store); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusOK)
		}),
	}
	socket, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	listener := newEventBusListener(server, &eventBusLifecycle{store: store}, time.Second)
	listener.sockets = eventBusSockets{aws: socket}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- listener.Run(ctx) }()
	address := <-ready
	responseDone := make(chan error, 1)
	go func() {
		client := &http.Client{Timeout: time.Second}
		response, err := client.Get("http://" + address)
		if err == nil {
			defer response.Body.Close()
			if response.StatusCode != http.StatusOK {
				err = errors.New("live handler lost its SQLite store")
			}
		}
		responseDone <- err
	}()
	<-entered
	cancel()
	select {
	case err := <-runDone:
		t.Fatalf("cancellation skipped drain: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	require.NoError(t, readCognitoStore(context.Background(), store), "store must remain usable while the HTTP handler drains")
	close(release)
	require.NoError(t, <-responseDone)
	require.NoError(t, <-runDone)
	require.Error(t, readCognitoStore(context.Background(), store))
}

func TestEventBusShutdownInterruptedOwnerPublishesFailure(t *testing.T) {
	owned := &eventBusLifecycle{ses: closeFunc(func() error {
		runtime.Goexit()
		return nil
	})}
	listener := newEventBusListener(&http.Server{}, owned, time.Second)
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		_ = listener.Shutdown(t.Context())
		t.Error("interrupted shutdown returned")
	}()
	<-exited
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := listener.Shutdown(ctx)
	require.Error(t, err)
	require.NotErrorIs(t, err, context.Canceled, "the owner exited without publishing its result")
	require.ErrorIs(t, listener.Shutdown(ctx), err)
}

func TestEventBusInterruptedQuiesceStillStopsServing(t *testing.T) {
	socket, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer socket.Close()
	ready := make(chan struct{})
	server := &http.Server{BaseContext: func(net.Listener) context.Context {
		close(ready)
		return context.Background()
	}}
	defer server.Close()
	owned := &eventBusLifecycle{mappings: contextCloseFunc(func(context.Context) error {
		runtime.Goexit()
		return nil
	})}
	listener := newEventBusListener(server, owned, time.Second)
	listener.sockets.aws = socket
	result := make(chan error, 1)
	go func() { result <- listener.Run(t.Context()) }()
	<-ready
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		_ = listener.Shutdown(t.Context())
	}()
	<-exited
	select {
	case err := <-result:
		require.Error(t, err)
	case <-time.After(time.Second):
		_ = server.Close()
		<-result
		t.Fatal("Run still awaited the serving socket after interrupted quiescence")
	}
}

func TestEventBusConcurrentShutdownCanceledWaiterCannotStopCleanup(t *testing.T) {
	store, err := cognito.OpenCognitoStore(filepath.Join(t.TempDir(), "cognito.db"))
	require.NoError(t, err)
	entered, release := make(chan struct{}), make(chan struct{})
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-release
		w.WriteHeader(http.StatusOK)
	}))
	defer sink.Close()
	fm := firehose.NewFirehoseManager("us-east-1", "000000000000", sink.URL, "test", "test")
	stream, err := fm.CreateStream("final", "bucket", "", "", 100, 3600)
	require.NoError(t, err)
	_, err = fm.PutRecord(stream, []byte("owned\n"))
	require.NoError(t, err)
	listener := newEventBusListener(&http.Server{}, &eventBusLifecycle{store: store, firehose: fm}, time.Second)
	ownerResult := make(chan error, 1)
	go func() { ownerResult <- listener.Shutdown(context.Background()) }()
	<-entered
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, listener.Shutdown(canceled), context.Canceled)
	require.NoError(t, readCognitoStore(context.Background(), store), "canceled waiter must not release the owner's resource")
	results := make(chan error, 8)
	for range 8 {
		go func() { results <- listener.Shutdown(context.Background()) }()
	}
	close(release)
	require.NoError(t, <-ownerResult)
	for range 8 {
		require.NoError(t, <-results)
	}
	require.Error(t, readCognitoStore(context.Background(), store))
}
