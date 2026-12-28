package lambda

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/lyeith/eventbus/internal/awsprotocol"
	"github.com/lyeith/eventbus/internal/devcapture"
	"github.com/lyeith/eventbus/internal/localexec"
)

const (
	invokePrefix = "/2015-03-31/functions/"
	invokeSuffix = "/invocations"
	maxPayload   = 6 << 20
	maxLogs      = 64 << 10
)

type executableFunction struct {
	name, runtime, workDir, module, exported string
	command                                  []string
	environment                              map[string]string
	timeout                                  time.Duration
	generation                               *functionGeneration
	contextFunctionName                      string
}

// Service owns all admitted invocations until their process groups and
// required Runtime API listeners have stopped. Warm environments remain owned
// through retirement; registry snapshots are replaced only under mu.
type Service struct {
	functions       map[string]executableFunction
	root            string
	warm            *warmWorkers
	executionPolicy *ExecutionPolicy
	initTimeout     time.Duration // on-demand Init limit; private override for focused tests
	devActivity     DevActivity
	// Immutable in normal construction; private tests can wrap real cleanup to
	// prove that ownership uncertainty stays separate from native responses.
	processCleanup func(*exec.Cmd) error
	mu             sync.Mutex
	closed         bool
	aborted        bool
	next           uint64
	active         map[uint64]invocationOwner
	inflight       sync.WaitGroup
	done           chan struct{}
	closeErr       error
	// Async transitions take asyncTransitionMu before mu. Capture I/O may
	// hold only the transition mutex; admission fences/cancellation use mu.
	asyncTransitionMu                                  sync.Mutex
	asyncIdentity                                      AsyncIdentity
	asyncDestinations                                  AsyncDestinationSink
	eventInvokeConfigs                                 map[string]EventInvokeConfig
	asyncAdmissions                                    sync.WaitGroup
	asyncQueue                                         []*asyncTask
	asyncTasks                                         map[string]*asyncTask
	asyncHistory                                       []AsyncRecord
	asyncHistoryNext                                   int
	asyncCompletionLossEnabled                         bool
	workerCrashEnabled                                 bool
	asyncOutstanding, asyncCapacity, asyncHistoryLimit int
	asyncRetryDelays                                   [2]time.Duration
	asyncWake                                          chan struct{}
	asyncContext                                       context.Context
	asyncCancel                                        context.CancelCauseFunc
	asyncWorkers                                       sync.WaitGroup
	asyncCapture                                       *devcapture.Sink
	asyncEvidenceErr                                   error
	asyncOwnershipErr                                  error
	diagnosticCapture                                  *devcapture.Sink
	diagnosticPath                                     string
	diagnosticMode                                     DevDiagnosticsMode
	diagnosticEvidenceErr                              error
	diagnosticMu                                       sync.Mutex
	diagnosticClosed                                   bool
	diagnosticCloseErr                                 error
	invocationEvidenceErr                              error
	pythonStacks                                       *DevPythonStacksConfig
	devAsyncShutdown                                   devAsyncShutdownState
	devAsyncDrainSummary                               *DevAsyncDrainSummary
	asyncClosed, asyncAborted                          bool
	asyncAbortErr                                      error
	asyncDrainDone                                     chan struct{}
}
type invocationOwner struct {
	cancel       context.CancelFunc
	asynchronous bool
	metadata     InvocationMetadata
	pythonStacks *pythonStackSession
	workerCrash  *devWorkerCrashTarget
}

func New(filename, workDir string) (*Service, error) {
	if !filepath.IsAbs(filename) {
		filename = filepath.Join(workDir, filename)
	}
	config, err := LoadConfig(filename)
	if err != nil {
		return nil, err
	}
	return NewService(config, workDir)
}

// NewService resolves handlers and executables at startup, before accepting
// requests. It is also useful to hosts which construct fixtures in memory.
func NewService(config *Config, workDir string) (*Service, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	if err := processGroupsSupported(); err != nil {
		return nil, err
	}
	root, err := filepath.Abs(workDir)
	if err != nil {
		return nil, err
	}
	service := &Service{functions: make(map[string]executableFunction), initTimeout: initialInitTimeout, devActivity: config.DevActivity, processCleanup: localexec.Cleanup, active: make(map[uint64]invocationOwner), done: make(chan struct{})}
	service.root = root
	service.asyncIdentity = config.AsyncIdentity
	if service.asyncIdentity.Region == "" {
		service.asyncIdentity.Region = "us-east-1"
	}
	if service.asyncIdentity.AccountID == "" {
		service.asyncIdentity.AccountID = "000000000000"
	}
	service.asyncDestinations = config.AsyncDestinations
	service.eventInvokeConfigs = make(map[string]EventInvokeConfig)
	service.workerCrashEnabled = config.DevWorkerCrash != nil && config.DevWorkerCrash.Enabled
	if config.ExecutionPolicy != nil {
		copied := *config.ExecutionPolicy
		service.executionPolicy = &copied
	}
	if config.DevWarm != nil {
		service.warm = newWarmWorkers(config.DevWarm.MaxWorkers, config.DevWarm.MaxConcurrency)
	}
	for name, function := range config.Functions {
		entry, err := resolveExecutable(name, function, root)
		if err != nil {
			return nil, err
		}
		service.functions[name] = entry
	}
	if err := service.configureDiagnostics(config.DevDiagnostics, config.DevAsync, root); err != nil {
		return nil, err
	}
	if err := service.configureAsync(config.DevAsync, root); err != nil {
		if service.diagnosticCapture != nil {
			err = errors.Join(err, service.diagnosticCapture.Close())
		}
		return nil, err
	}
	return service, nil
}

func requestFunctionName(request *http.Request) string {
	return strings.TrimSuffix(strings.TrimPrefix(request.URL.Path, invokePrefix), invokeSuffix)
}

func (service *Service) Match(request *http.Request) bool {
	return strings.HasPrefix(request.URL.Path, invokePrefix) || awsprotocol.IsLambdaEventInvokeConfigPath(request.URL.Path)
}

func (service *Service) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	writer.Header().Set("X-Amzn-RequestId", uuid.NewString())
	writer.Header().Set("Content-Type", "application/json")
	if reference, list, ok := awsprotocol.LambdaEventInvokeConfigPath(request.URL.Path); ok {
		service.serveEventInvokeConfig(writer, request, reference, list)
		return
	}
	if getFunctionPath(request) {
		service.serveGetFunction(writer, request)
		return
	}
	if !service.Match(request) || !strings.HasSuffix(request.URL.Path, invokeSuffix) {
		invokeError(writer, http.StatusNotFound, "ResourceNotFoundException", "Lambda operation not found")
		return
	}
	if request.Method != http.MethodPost {
		writer.Header().Set("Allow", http.MethodPost)
		invokeError(writer, http.StatusMethodNotAllowed, "InvalidRequestContentException", "Lambda Invoke requires POST")
		return
	}
	requestedFunction := requestFunctionName(request)
	entry, name, err := service.resolveTarget(requestedFunction, request.URL.Query().Get("Qualifier"))
	if err != nil {
		var invokeErr *InvokeError
		if errors.As(err, &invokeErr) {
			invokeError(writer, invokeErr.Status, invokeErr.Code, invokeErr.Message)
		}
		return
	}
	invocationType := request.Header.Get("X-Amz-Invocation-Type")
	if invocationType == "" {
		invocationType = "RequestResponse"
	}
	if invocationType != "RequestResponse" && invocationType != "DryRun" && invocationType != "Event" {
		invokeError(writer, http.StatusBadRequest, "InvalidParameterValueException", "InvocationType must be RequestResponse, Event or DryRun")
		return
	}
	logType := request.Header.Get("X-Amz-Log-Type")
	if logType != "" && logType != "None" && logType != "Tail" {
		invokeError(writer, http.StatusBadRequest, "InvalidParameterValueException", "LogType must be None or Tail")
		return
	}
	payloadLimit := maxPayload
	if invocationType == "Event" {
		payloadLimit = maxEventPayload
	}
	payload, err := io.ReadAll(io.LimitReader(request.Body, int64(payloadLimit+1)))
	if err != nil {
		invokeError(writer, http.StatusBadRequest, "InvalidRequestContentException", "Cannot read invocation payload")
		return
	}
	if len(payload) > payloadLimit {
		invokeError(writer, http.StatusRequestEntityTooLarge, "RequestTooLargeException", fmt.Sprintf("Request exceeds the %d byte limit", payloadLimit))
		return
	}
	clientContext := ""
	if encoded := request.Header.Get("X-Amz-Client-Context"); encoded != "" {
		data, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil || len(encoded) > 3583 || !json.Valid(data) {
			invokeError(writer, http.StatusBadRequest, "InvalidParameterValueException", "ClientContext must contain at most 3583 bytes of base64 encoded JSON")
			return
		}
		clientContext = string(data)
	}
	if invocationType == "DryRun" {
		writer.WriteHeader(http.StatusNoContent)
		return
	}
	if !json.Valid(payload) {
		invokeError(writer, http.StatusBadRequest, "InvalidRequestContentException", "Invocation payload must be JSON")
		return
	}
	if invocationType == "Event" {
		requestedName := requestFunctionName(request)
		_, err := service.Admit(request.Context(), InvokeInput{FunctionName: requestedName, Qualifier: request.URL.Query().Get("Qualifier"), Payload: payload, TraceID: request.Header.Get("X-Amzn-Trace-Id")})
		if err != nil {
			var admissionErr *InvokeError
			if errors.As(err, &admissionErr) {
				if admissionErr.Status == http.StatusTooManyRequests {
					writer.Header().Set("Retry-After", "1")
				}
				invokeError(writer, admissionErr.Status, admissionErr.Code, admissionErr.Message)
			} else if request.Context().Err() == nil {
				invokeError(writer, http.StatusInternalServerError, "ServiceException", "Cannot admit invocation")
			}
			return
		}
		writer.WriteHeader(http.StatusAccepted)
		return
	}
	invocation := prepareInvocation(entry, name, InvokeInput{
		FunctionName: requestedFunction, Qualifier: request.URL.Query().Get("Qualifier"), Payload: payload,
		ClientContext: clientContext, TraceID: request.Header.Get("X-Amzn-Trace-Id"),
	}, uuid.NewString())
	result, err := service.invoke(request.Context(), entry, invocation)
	if err != nil {
		var executionErr *InvokeError
		if errors.As(err, &executionErr) {
			if executionErr.Status == http.StatusTooManyRequests {
				writer.Header().Set("Retry-After", "1")
			}
			invokeError(writer, executionErr.Status, executionErr.Code, executionErr.Message)
		} else if errors.Is(err, errClosed) {
			invokeError(writer, http.StatusServiceUnavailable, "ServiceException", "Lambda service is closing")
		} else if request.Context().Err() == nil {
			invokeError(writer, http.StatusInternalServerError, "ServiceException", "Cannot execute invocation")
		}
		return
	}
	if request.Context().Err() != nil {
		return
	}
	if result.functionError {
		writer.Header().Set("X-Amz-Function-Error", "Unhandled")
	}
	writer.Header().Set("X-Amz-Executed-Version", executedVersion(name))
	if logType == "Tail" {
		logs := result.logs
		if len(logs) > 4096 {
			logs = logs[len(logs)-4096:]
		}
		writer.Header().Set("X-Amz-Log-Result", base64.StdEncoding.EncodeToString(logs))
	}
	writer.WriteHeader(http.StatusOK)
	_, _ = writer.Write(result.payload)
}

func resolveName(name, qualifier string) (string, error) {
	if strings.HasPrefix(name, "arn:") {
		parts := functionARNReference.FindStringSubmatch(name)
		if parts == nil {
			return "", errors.New("Invalid Lambda function ARN")
		}
		name = parts[1]
	} else if account, suffix, found := strings.Cut(name, ":function:"); found {
		if len(account) != 12 || strings.Trim(account, "0123456789") != "" {
			return "", errors.New("Invalid partial Lambda function ARN")
		}
		name = suffix
	}
	if qualifier != "" {
		if strings.Contains(name, ":") {
			return "", errors.New("Qualifier must not be supplied in both FunctionName and Qualifier")
		}
		name += ":" + qualifier
	}
	if !functionName.MatchString(name) {
		return "", errors.New("Invalid Lambda function name")
	}
	return name, nil
}

func invokeError(writer http.ResponseWriter, status int, kind, message string) {
	writer.Header().Set("X-Amzn-ErrorType", kind)
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(map[string]string{"Type": "User", "message": message})
}

var errClosed = errors.New("Lambda service is closed")

type invocation struct {
	payload                                              []byte
	requestID, name, functionARN, clientContext, traceID string
	deadline                                             time.Time
	attempt                                              int
	onAdmission                                          func(InvocationMetadata) error
	diagnostics                                          bool
	pythonStacks                                         *pythonStackSession
	phase                                                *runtimePhase
	responseLimit                                        int
	privateErrors                                        bool
	workerCrash                                          *devWorkerCrashTarget
}

type invocationResult struct {
	payload         []byte
	functionError   bool
	logs            []byte
	state           InvocationState
	completionScope CompletionScope
	admitted        bool
	// Native prelaunch rejection, separate from function and ownership failures.
	admissionError    *InvokeError
	devCompletionLoss bool
	devWorkerCrash    bool
	diagnostics       invocationDiagnostics
	phases            []runtimePhaseRecord
	// Private ownership uncertainty cannot be supplied by a handler or projected
	// onto native responses. It only makes a developer lifecycle lease dirty.
	ownershipErr error
}

func failure(kind, message string) invocationResult {
	payload, _ := json.Marshal(map[string]any{"errorType": kind, "errorMessage": message})
	return invocationResult{payload: payload, functionError: true, state: InvocationFailed}
}

func (service *Service) invoke(parent context.Context, entry executableFunction, input invocation) (invocationResult, error) {
	return service.invokeOwned(parent, entry, input, false)
}
func (service *Service) invokeOwned(parent context.Context, entry executableFunction, input invocation, asynchronous bool) (result invocationResult, err error) {
	ctx, stop := context.WithCancelCause(parent)
	defer stop(nil)
	cancel := func() { stop(errServiceCancellation) }
	input.deadline = time.Now().Add(service.initTimeout)
	if entry.runtime == "command" {
		input.deadline = time.Now().Add(entry.timeout)
	}
	if deadline, ok := ctx.Deadline(); ok && deadline.Before(input.deadline) {
		input.deadline = deadline
	}
	service.mu.Lock()
	if service.closed && !asynchronous || service.aborted || asynchronous && service.asyncAborted {
		service.mu.Unlock()
		return invocationResult{}, errClosed
	}
	var release func(error)
	if !asynchronous {
		release, err = service.beginActivityLocked("lambda_invoke", input.requestID)
		if err != nil {
			service.mu.Unlock()
			return invocationResult{}, err
		}
	}
	service.next++
	id := service.next
	started := time.Now()
	if entry.runtime == "python" && service.pythonStacks != nil {
		input.pythonStacks = newPythonStackSession(service, invocationMetadata(entry, input), started, input.deadline, *service.pythonStacks)
	}
	input.workerCrash = service.newWorkerCrashLocked(input)
	service.active[id] = invocationOwner{cancel: cancel, asynchronous: asynchronous, metadata: invocationMetadata(entry, input), pythonStacks: input.pythonStacks, workerCrash: input.workerCrash}
	service.inflight.Add(1)
	service.mu.Unlock()
	var completion diagnosticCompletion
	var phase *runtimePhase
	defer func() { phase.stop() }()
	normalCompletion, runnerEntered, diagnosticCompletion := false, false, false
	input.diagnostics = service.diagnosticCapture != nil
	if service.executionPolicy != nil {
		input.responseLimit = service.executionPolicy.MaxResponseBytes
		input.privateErrors = service.executionPolicy.PrivateErrors
	}
	defer func() {
		service.finishWorkerCrash(input, err)
		// Even an observer/runner panic or Goexit must retire this admitted
		// lifetime with dirty evidence. Never infer success from zero values.
		defer func() {
			if !diagnosticCompletion {
				result.ownershipErr = errors.Join(result.ownershipErr, errors.New("Lambda invocation diagnostic completion was interrupted"))
			}
			service.mu.Lock()
			if result.ownershipErr != nil && service.invocationEvidenceErr == nil {
				service.invocationEvidenceErr = result.ownershipErr
			}
			delete(service.active, id)
			service.inflight.Done()
			if release != nil {
				release(result.ownershipErr)
			}
			service.mu.Unlock()
		}()
		result.admitted = true
		if result.completionScope == "" {
			result.completionScope = CompletionProcess
		}
		if !normalCompletion {
			result.state = InvocationNotStarted
			if runnerEntered {
				result.state = InvocationFailed
			}
			result.ownershipErr = errors.Join(result.ownershipErr, errors.New("Lambda invocation exited without normal joined completion"))
		}
		if result.state == "" {
			result.state = InvocationSucceeded
			if result.functionError || err != nil {
				result.state = InvocationFailed
			}
		}
		if input.pythonStacks != nil {
			result.ownershipErr = errors.Join(result.ownershipErr, input.pythonStacks.finish())
		}
		if completion.at.IsZero() {
			completion = snapshotDiagnosticCompletion(ctx, false)
		}
		// Cause/native projection is frozen at runner completion. Optional
		// evidence may hold this lifetime through append/join, never turn an
		// already completed function into a configured-budget timeout.
		completion.at = time.Now()
		if asynchronous && normalCompletion && result.state != InvocationNotStarted {
			result.devCompletionLoss = service.devCompleteAsyncAttempt(input, err == nil && !result.functionError && result.ownershipErr == nil && result.state == InvocationSucceeded)
		}
		result.ownershipErr = errors.Join(result.ownershipErr, service.captureDiagnostics(entry, input, result, asynchronous, started, completion))
		diagnosticCompletion = true
	}()
	if input.onAdmission != nil {
		if err := input.onAdmission(invocationMetadata(entry, input)); err != nil {
			normalCompletion = true
			return invocationResult{state: InvocationNotStarted, ownershipErr: err}, err
		}
	}
	runnerEntered = true
	mode := "initial"
	if entry.runtime == "command" {
		mode = "command"
	}
	var records []runtimePhaseRecord
	var reservedWorker *warmWorker
	defer func() {
		if reservedWorker != nil {
			_, retireErr := service.warm.release(reservedWorker, false)
			result.ownershipErr = errors.Join(result.ownershipErr, retireErr)
		}
	}()
	launchInput := input
	for initAttempt := 1; initAttempt <= 2; initAttempt++ {
		var onReady func(time.Time)
		if launchInput.pythonStacks != nil {
			onReady = launchInput.pythonStacks.updateDeadline
		}
		var worker *warmWorker
		if service.warm != nil {
			allowReuse := (entry.runtime == "python" || entry.runtime == "node") && launchInput.pythonStacks == nil
			worker, err = service.warm.acquire(ctx, entry, allowReuse)
			if err != nil {
				var admissionErr *InvokeError
				if len(records) > 0 {
					// Capacity can change after a timed-out Init retires. Its
					// real joined launch remains this invocation's final attempt;
					// fallback admission failure cannot make it never launched.
					if ctx.Err() != nil {
						completion = snapshotDiagnosticCompletion(ctx, true)
					} else if !errors.As(err, &admissionErr) || admissionErr.Status != http.StatusTooManyRequests {
						result.ownershipErr = errors.Join(result.ownershipErr, err)
					}
					err = nil
					break
				}
				if errors.As(err, &admissionErr) {
					// Freeze this native decision before optional evidence joins.
					completion = snapshotDiagnosticCompletion(ctx, false)
					normalCompletion = true
					return invocationResult{state: InvocationNotStarted, admissionError: admissionErr}, err
				}
				result = failure("Sandbox.Timedout", "Function invocation canceled before warm worker reservation")
				completion = snapshotDiagnosticCompletion(ctx, true)
				if ctx.Err() == nil {
					result = notStartedFailure("Runtime.InternalError", "Warm worker ownership is unavailable")
					result.ownershipErr = err
				}
				break
			}
			if worker != nil && !worker.freshOnly && worker.command != nil {
				mode = "warm"
			}
		}
		reservedWorker = worker
		phase = newRuntimePhase(ctx, entry.timeout, service.initTimeout, mode, onReady)
		launchInput.phase, launchInput.deadline = phase, phase.deadline
		if launchInput.pythonStacks != nil {
			launchInput.pythonStacks.updateDeadline(phase.deadline)
		}
		var launched invocationResult
		if worker != nil && !worker.freshOnly {
			launched = service.runWarm(phase.ctx, worker, launchInput)
		} else if entry.runtime == "provided" {
			launched = runProvided(phase.ctx, entry, launchInput, service.processCleanup)
		} else {
			launched = runCommand(phase.ctx, entry, launchInput, service.processCleanup)
		}
		fired, _ := launchInput.workerCrash.finish()
		if fired {
			launched = preserveLaunchEvidence(launched, failure("Runtime.ExitError", "Function process terminated by development worker crash"))
			launched.devWorkerCrash = true
		}
		launched = service.applyExecutionPolicy(entry.name, launched)
		// Actual native cleanup decides this launch before any optional evidence
		// join. Internal Init retry never releases the admitted invocation owner.
		var record runtimePhaseRecord
		record, completion = phase.complete(initAttempt, launched)
		if worker != nil {
			scope, retireErr := service.warm.release(worker, !launched.functionError && completion.contextError == "" && launched.ownershipErr == nil)
			launched.ownershipErr = errors.Join(launched.ownershipErr, retireErr)
			launched.completionScope = scope
			reservedWorker = nil
			record.OwnershipErr = launched.ownershipErr
		}
		if launched.completionScope == "" {
			launched.completionScope = CompletionProcess
		}
		record.CompletionScope = launched.completionScope
		records = append(records, record)
		phase.stop()
		result = mergeLaunchDiagnostics(result, launched)
		if mode != "initial" || completion.cause != "initialization_timeout" || result.ownershipErr != nil {
			break
		}
		if ctx.Err() != nil {
			// This failed Init selected an internal fallback, so the invocation
			// still has pending native execution. Cancellation stops that retry;
			// the completed initial phase remains an immutable launch fact.
			completion = snapshotDiagnosticCompletion(ctx, true)
			break
		}
		if launchInput.pythonStacks != nil {
			result.ownershipErr = errors.Join(result.ownershipErr, launchInput.pythonStacks.finish())
			// Preserve one optional snapshot per native execution attempt. The
			// initial process's collector must join before launching its fallback.
			launchInput.pythonStacks = nil
		}
		if ctx.Err() != nil {
			completion = snapshotDiagnosticCompletion(ctx, true)
			break
		}
		if result.ownershipErr != nil {
			break
		}
		mode = "fallback"
	}
	result.phases = records
	if completion.contextError != "" {
		logs, ownershipErr, diagnostics, phases, scope := result.logs, result.ownershipErr, result.diagnostics, result.phases, result.completionScope
		result = failure("Sandbox.Timedout", fmt.Sprintf("Task timed out after %.2f seconds", entry.timeout.Seconds()))
		if completion.cause == "runtime_protocol_error" {
			result = failure("Runtime.InvalidResponse", "Managed runtime readiness protocol failed")
		}
		result.logs, result.ownershipErr, result.diagnostics, result.phases, result.completionScope = logs, ownershipErr, diagnostics, phases, scope
		result.state = InvocationCanceled
		if completion.contextError == "deadline_exceeded" {
			result.state = InvocationTimedOut
		}
		if completion.cause == "runtime_protocol_error" {
			result.state = InvocationFailed
		}
		if completion.cause == "injected_worker_crash" {
			result = preserveLaunchEvidence(result, failure("Runtime.ExitError", "Function process terminated by development worker crash"))
			result.phases, result.completionScope, result.devWorkerCrash = phases, scope, true
		}
	}
	normalCompletion = true
	return result, nil
}

// Close stops admission, cancels synchronous invocations, and drains accepted
// Events. A deadline aborts queued/running Events, records cancellation, and
// joins all process cleanup before returning the deadline error. A later Close
// retains that error: canceled accepted work is never called a healthy drain.
// Joined private ownership/capture uncertainty also remains a strict close error,
// independent of ordinary native handler failures and retry decisions.
func (service *Service) Close(ctx context.Context) error {
	if service == nil {
		return nil
	}
	service.mu.Lock()
	first := !service.closed
	if first {
		service.closed = true
		service.asyncClosed = true
		for _, owner := range service.active {
			if !owner.asynchronous {
				owner.cancel()
			}
		}
		service.wakeAsyncLocked()
	}
	service.mu.Unlock()
	if first {
		go func() {
			<-service.asyncDrainDone
			service.inflight.Wait()
			workerErr := service.closeWarmWorkers()
			service.asyncCancel(errServiceCancellation)
			captureErr := service.asyncCapture.Close()
			if service.diagnosticCapture != nil {
				// Serialize terminal health with completed closure. No invocation
				// can still append after inflight joined, and Lambda.mu stays free.
				service.diagnosticMu.Lock()
				service.diagnosticCloseErr = service.diagnosticCapture.Close()
				service.diagnosticClosed = true
				captureErr = errors.Join(captureErr, service.diagnosticCloseErr)
				service.diagnosticMu.Unlock()
			}
			service.mu.Lock()
			service.closeErr = errors.Join(service.closeErr, service.asyncAbortErr, service.asyncEvidenceErr, service.asyncOwnershipErr, service.invocationEvidenceErr, workerErr, captureErr)
			close(service.done)
			service.mu.Unlock()
		}()
	}
	select {
	case <-service.done:
		service.mu.Lock()
		err := service.closeErr
		service.mu.Unlock()
		return err
	case <-ctx.Done():
		service.mu.Lock()
		select {
		case <-service.done:
			err := service.closeErr
			service.mu.Unlock()
			return err
		default:
		}
		if !service.aborted {
			service.aborted = true
			service.closeErr = errors.Join(service.closeErr, ctx.Err())
			service.abortAsyncLocked(ctx.Err())
			for _, owner := range service.active {
				owner.cancel()
			}
		}
		service.mu.Unlock()
		<-service.done
		service.mu.Lock()
		err := service.closeErr
		service.mu.Unlock()
		return err
	}
}
