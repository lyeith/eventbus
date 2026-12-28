package lambda

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"sort"
	"time"

	"github.com/google/uuid"
	"github.com/lyeith/eventbus/internal/devactivity"
	"github.com/lyeith/eventbus/internal/lifecycle"
)

const maxEventPayload = 1 << 20
const maxEventAge = 6 * time.Hour

// AsyncRecord is redacted local evidence, never a claim that 202 completed the
// handler. No input, function output, error message, credentials or logs enter
// this record. Completed records are bounded by the explicit harness history.
type AsyncRecord struct {
	SchemaVersion          string    `json:"schema_version"`
	RequestID              string    `json:"request_id"`
	FunctionName           string    `json:"function_name"`
	State                  string    `json:"state"`
	Attempts               int       `json:"attempts"`
	QueuedAt               time.Time `json:"queued_at"`
	UpdatedAt              time.Time `json:"updated_at"`
	NextAttemptAt          time.Time `json:"next_attempt_at,omitempty"`
	CompletedAt            time.Time `json:"completed_at,omitempty"`
	ErrorType              string    `json:"error_type,omitempty"`
	InjectedWorkerCrash    bool      `json:"injected_worker_crash,omitempty"`
	InjectedCompletionLoss bool      `json:"injected_completion_loss,omitempty"`
	DestinationStatus      string    `json:"destination_status,omitempty"`
}
type asyncTask struct {
	policy                    asyncInvokePolicy
	finishing                 bool
	entry                     executableFunction
	input                     invocation
	record                    AsyncRecord
	readyAt                   time.Time
	lease                     *devactivity.Lease
	ownershipErr              error
	workerCrashAttempt        int
	workerCrashDecidedAttempt int
	completionLossAttempt     int
	completionDecidedAttempt  int
	throttleRetries           int
}

// Admit transfers a private copy into this instance's bounded in-memory queue.
// Capacity includes queued, retry-waiting and running tasks. Accepted events
// outlive caller cancellation; no persistent/restart guarantee is implied.
func (service *Service) Admit(ctx context.Context, input InvokeInput) (Admission, error) {
	return service.admit(ctx, input, false)
}

func (service *Service) admit(ctx context.Context, input InvokeInput, completionLoss bool) (Admission, error) {
	if err := ctx.Err(); err != nil {
		return Admission{}, err
	}
	entry, name, err := service.resolveTarget(input.FunctionName, input.Qualifier)
	if err != nil {
		return Admission{}, err
	}
	if err := validateExecution(input, maxEventPayload); err != nil {
		return Admission{}, err
	}
	input.Payload = append([]byte(nil), input.Payload...)
	input.ClientContext = "" // Native Event never passes ClientContext to handlers.
	now := time.Now().UTC()
	requestID := uuid.NewString()
	task := &asyncTask{entry: entry, input: prepareInvocation(entry, name, input, requestID), readyAt: now, record: AsyncRecord{SchemaVersion: "eventbus.lambda.async.v1", RequestID: requestID, FunctionName: name, State: "queued", QueuedAt: now, UpdatedAt: now}}
	if completionLoss {
		task.completionLossAttempt = 1
	}
	// Async transitions serialize durable capture and publication independently
	// of the shared invocation/registry mutex. Always take transitionMu before mu.
	service.asyncTransitionMu.Lock()
	defer service.asyncTransitionMu.Unlock()
	service.mu.Lock()
	if err := ctx.Err(); err != nil {
		service.mu.Unlock()
		return Admission{}, err
	}
	if service.closed || service.asyncClosed {
		service.mu.Unlock()
		return Admission{}, invocationError(http.StatusServiceUnavailable, "ServiceException", "Lambda service is closing")
	}
	if service.asyncEvidenceErr != nil {
		service.mu.Unlock()
		return Admission{}, invocationError(http.StatusInternalServerError, "ServiceException", "Lambda async evidence is unavailable")
	}
	if service.asyncOutstanding >= service.asyncCapacity {
		service.mu.Unlock()
		return Admission{}, invocationError(http.StatusTooManyRequests, "TooManyRequestsException", "Lambda async queue capacity is exhausted")
	}
	task.lease, err = service.beginActivityLocked("lambda_async", requestID)
	if err != nil {
		service.mu.Unlock()
		return Admission{}, err
	}
	if policy, configured := service.eventInvokeConfigs[canonicalAsyncFunction(name)]; configured {
		task.policy = policy.policy()
	}
	// A reservation wins admission against a later Close and counts capacity
	// and retained work, but is neither executable nor a published queued record.
	service.asyncOutstanding++
	service.asyncAdmissions.Add(1)
	service.mu.Unlock()
	reserved := true
	defer service.asyncAdmissions.Done()
	defer func() {
		if reserved {
			// Propagate a borrowed writer's panic/Goexit without orphaning this
			// unpublished reservation or treating interrupted evidence as healthy.
			service.rollbackAsyncAdmission(task, errors.New("Lambda async admission capture was interrupted"))
		}
	}()
	captureErr := service.asyncCapture.Append(task.record)
	reserved = false
	if captureErr != nil {
		service.rollbackAsyncAdmission(task, captureErr)
		return Admission{}, invocationError(http.StatusInternalServerError, "ServiceException", "Cannot capture Lambda async admission")
	}
	service.mu.Lock()
	service.asyncTasks[requestID] = task
	aborted := service.asyncAborted
	if !aborted {
		service.asyncQueue = append(service.asyncQueue, task)
	}
	service.wakeAsyncLocked()
	service.mu.Unlock()
	if aborted {
		// The reservation preceded shutdown, so successful queued capture still
		// returns native acceptance. Actual abort owns a canceled terminal record
		// and never launches this event.
		service.finishAsync(task, "canceled", "ServiceShutdown")
	}
	return Admission{RequestID: requestID}, nil
}

// The caller still owns the unpublished transition. A failed synchronous
// release must unwind through the mutex before asyncAdmissions is joined.
func (service *Service) rollbackAsyncAdmission(task *asyncTask, err error) {
	service.mu.Lock()
	defer service.mu.Unlock()
	if service.asyncEvidenceErr == nil {
		service.asyncEvidenceErr = err
	}
	service.asyncOutstanding--
	service.wakeAsyncLocked()
	task.lease.Release(err, &service.asyncEvidenceErr)
	task.lease = nil
}

func (service *Service) wakeAsyncLocked() {
	close(service.asyncWake)
	service.asyncWake = make(chan struct{})
}

// AsyncSnapshot returns value copies. Terminal records may age out of this
// bounded diagnostic history; an optional dev_async.log_path retains JSONL.
func (service *Service) AsyncSnapshot() []AsyncRecord {
	service.mu.Lock()
	records := make([]AsyncRecord, len(service.asyncHistory), len(service.asyncHistory)+len(service.asyncTasks))
	copy(records, service.asyncHistory)
	for _, task := range service.asyncTasks {
		records = append(records, task.record)
	}
	service.mu.Unlock()
	sort.Slice(records, func(i, j int) bool {
		if records[i].QueuedAt.Equal(records[j].QueuedAt) {
			return records[i].RequestID < records[j].RequestID
		}
		return records[i].QueuedAt.Before(records[j].QueuedAt)
	})
	return records
}

// nextAsyncRecord copies an immutable proposed transition. The task's published
// state changes only after its capture attempt has completed.
func nextAsyncRecord(record AsyncRecord, state, errorType string) AsyncRecord {
	record.State = state
	record.ErrorType = errorType
	record.InjectedCompletionLoss = false
	record.InjectedWorkerCrash = false
	record.UpdatedAt = time.Now().UTC()
	if state == "succeeded" || state == "failed" || state == "canceled" {
		record.CompletedAt = record.UpdatedAt
	}
	return record
}

// recordAsync and finishAsync require asyncTransitionMu, with mu released. All
// filesystem/borrowed-writer I/O stays outside the shared service mutex.
func (service *Service) captureAsyncRecord(record AsyncRecord) {
	err := service.asyncCapture.Append(record)
	service.mu.Lock()
	firstFailure := err != nil && service.asyncEvidenceErr == nil
	if firstFailure {
		service.asyncEvidenceErr = err
	}
	service.mu.Unlock()
	if firstFailure {
		log.Printf("Lambda async evidence failed request_id=%s function=%s state=%s", record.RequestID, record.FunctionName, record.State)
	}
}

func (service *Service) recordAsync(task *asyncTask, record AsyncRecord) {
	service.captureAsyncRecord(record)
	service.mu.Lock()
	task.record = record
	service.mu.Unlock()
}

func (service *Service) finishAsync(task *asyncTask, state, errorType string) {
	service.finishAsyncCrash(task, state, errorType, false)
}
func (service *Service) finishAsyncCrash(task *asyncTask, state, errorType string, workerCrash bool) {
	service.mu.Lock()
	record := asyncTerminalRecord(task.record, state, errorType, workerCrash)
	service.mu.Unlock()
	service.settleAsyncRecord(task, record)
}

func asyncTerminalRecord(previous AsyncRecord, state, errorType string, workerCrash bool) AsyncRecord {
	record := nextAsyncRecord(previous, state, errorType)
	record.InjectedCompletionLoss = errorType == devCompletionLostError
	record.InjectedWorkerCrash = workerCrash
	record.NextAttemptAt = time.Time{}
	return record
}

// settleAsyncRecord is the sole terminal capture/publication owner. Callers
// hold asyncTransitionMu and supply an immutable terminal proposal, allowing
// native throttle bookkeeping to settle without publishing uncaptured state.
func (service *Service) settleAsyncRecord(task *asyncTask, record AsyncRecord) {
	service.captureAsyncRecord(record)
	service.mu.Lock()
	defer service.mu.Unlock()
	service.recordDevAsyncDiscardLocked(task, record)
	task.record = record
	delete(service.asyncTasks, task.record.RequestID)
	service.asyncOutstanding--
	service.appendAsyncHistoryLocked(task.record)
	service.wakeAsyncLocked()
	if task.lease != nil {
		// The worker or final drain still owns any remaining tasks.
		cause := errors.Join(task.ownershipErr, service.asyncEvidenceErr)
		if err := task.lease.Join(cause); err != nil && service.asyncEvidenceErr == nil {
			service.asyncEvidenceErr = err
		}
		task.lease = nil
	}
}

// appendAsyncHistoryLocked retains the most recently completed records without
// shifting the entire bounded history on every completion. Snapshot ordering is
// independent of this physical ring layout and is applied to detached copies.
func (service *Service) appendAsyncHistoryLocked(record AsyncRecord) {
	if service.asyncHistoryLimit <= 0 {
		return
	}
	if len(service.asyncHistory) < service.asyncHistoryLimit {
		service.asyncHistory = append(service.asyncHistory, record)
		return
	}
	service.asyncHistory[service.asyncHistoryNext] = record
	service.asyncHistoryNext = (service.asyncHistoryNext + 1) % service.asyncHistoryLimit
}

// pollAsync owns one selection/capture transaction. A nil wake with no task
// means an expired event was settled and the worker should select again.
func (service *Service) pollAsync() (*asyncTask, <-chan struct{}, time.Time, bool) {
	service.asyncTransitionMu.Lock()
	defer service.asyncTransitionMu.Unlock()
	service.mu.Lock()
	if service.asyncAborted || service.asyncClosed && service.asyncOutstanding == 0 {
		service.mu.Unlock()
		return nil, nil, time.Time{}, true
	}
	now := time.Now()
	selected := -1
	var earliest time.Time
	for index, task := range service.asyncQueue {
		ready := task.readyAt
		expires := task.record.QueuedAt.Add(task.policy.maximumAge())
		if ready.After(expires) {
			ready = expires
		}
		if earliest.IsZero() || ready.Before(earliest) {
			earliest = ready
			selected = index
		}
	}
	if selected >= 0 && (service.devAsyncShutdown.discardPending || !now.Before(earliest)) {
		task := service.asyncQueue[selected]
		copy(service.asyncQueue[selected:], service.asyncQueue[selected+1:])
		service.asyncQueue[len(service.asyncQueue)-1] = nil
		service.asyncQueue = service.asyncQueue[:len(service.asyncQueue)-1]
		if service.devAsyncShutdown.discardPending {
			service.mu.Unlock()
			service.finishAsync(task, "canceled", devAsyncShutdownDiscarded)
			return nil, nil, time.Time{}, false
		}
		if now.Sub(task.record.QueuedAt) >= task.policy.maximumAge() {
			service.mu.Unlock()
			service.finishAsyncDestination(task, "failed", "EventAgeExceeded", "EventAgeExceeded", invocationResult{}, 0)
			return nil, nil, time.Time{}, false
		}
		record := nextAsyncRecord(task.record, "running", "")
		record.Attempts++
		record.NextAttemptAt = time.Time{}
		service.mu.Unlock()
		service.recordAsync(task, record)
		return task, nil, time.Time{}, false
	}
	wake := service.asyncWake
	service.mu.Unlock()
	return nil, wake, earliest, false
}

func (service *Service) takeAsync() *asyncTask {
	for {
		task, wake, earliest, stopped := service.pollAsync()
		if stopped || task != nil {
			return task
		}
		if wake == nil {
			continue
		}
		if earliest.IsZero() {
			select {
			case <-wake:
			case <-service.asyncContext.Done():
				return nil
			}
		} else {
			timer := time.NewTimer(time.Until(earliest))
			select {
			case <-wake:
			case <-timer.C:
			case <-service.asyncContext.Done():
				timer.Stop()
				return nil
			}
			timer.Stop()
		}
	}
}

func asyncErrorType(result invocationResult) string {
	if result.devCompletionLoss {
		return devCompletionLostError
	}
	var value struct {
		Type string `json:"errorType"`
	}
	_ = json.Unmarshal(result.payload, &value)
	switch value.Type {
	case "Sandbox.Timedout", "Runtime.ExitError", "Runtime.InvalidResponse", "Runtime.InvalidEntrypoint", "Runtime.InternalError", "Function.ResponseSizeTooLarge":
		return value.Type
	default:
		return "FunctionError"
	}
}

func (service *Service) asyncWorker() {
	defer service.asyncWorkers.Done()
	for {
		task := service.takeAsync()
		if task == nil {
			return
		}
		input := task.input
		input.attempt = task.record.Attempts
		result, err := service.invokeOwned(service.asyncContext, task.entry, input, true)
		service.completeAsync(task, result, err)
	}
}

// The native attempt has actually joined before its terminal/retry transaction.
func (service *Service) completeAsync(task *asyncTask, result invocationResult, err error) {
	var invokeErr *InvokeError
	nativeError := errors.As(err, &invokeErr)
	throttled := nativeError && invokeErr.Status == http.StatusTooManyRequests && invokeErr.Code == "TooManyRequestsException"
	systemRetry := nativeError && invokeErr.Status >= 500 && !result.admitted
	retryWithoutAttempt := throttled || systemRetry
	service.asyncTransitionMu.Lock()
	defer service.asyncTransitionMu.Unlock()
	service.mu.Lock()
	task.ownershipErr = errors.Join(task.ownershipErr, result.ownershipErr)
	if result.ownershipErr != nil && service.asyncOwnershipErr == nil {
		service.asyncOwnershipErr = result.ownershipErr
	}
	if retryWithoutAttempt {
		task.throttleRetries++
	} else {
		task.throttleRetries = 0
	}
	throttleRetries := task.throttleRetries
	aborted := service.asyncAborted
	record := task.record
	service.mu.Unlock()
	switch {
	case aborted || errors.Is(err, context.Canceled):
		service.finishAsync(task, "canceled", "ServiceShutdown")
	case retryWithoutAttempt:
		// Admission already succeeded, but no handler ran. Retain the original
		// event and function-error retry budget in the same bounded queue.
		if record.Attempts > 0 {
			record.Attempts--
		}
		delay := time.Second
		for index := 1; index < throttleRetries && delay < time.Minute; index++ {
			delay *= 2
		}
		if delay > time.Minute {
			delay = time.Minute
		}
		reason := "ServiceError"
		if throttled {
			reason = "TooManyRequestsException"
		}
		service.retryAsync(task, record, reason, delay, false, false)
	case err != nil:
		status := http.StatusInternalServerError
		if nativeError {
			status = invokeErr.Status
		}
		service.finishAsyncDestination(task, "failed", "ServiceError", "RetriesExhausted", result, status)
	case !result.functionError && !result.devCompletionLoss:
		service.finishAsyncDestination(task, "succeeded", "", "Success", result, http.StatusOK)
	case record.Attempts <= task.policy.maximumRetries():
		service.retryAsync(task, record, asyncErrorType(result), service.asyncRetryDelays[record.Attempts-1], result.devCompletionLoss, result.devWorkerCrash)
	default:
		service.finishAsyncDestination(task, "failed", asyncErrorType(result), "RetriesExhausted", result, http.StatusOK)
	}
}

// The caller owns asyncTransitionMu; capture remains outside service.mu.
func (service *Service) retryAsync(task *asyncTask, record AsyncRecord, errorType string, delay time.Duration, completionLost, workerCrash bool) {
	service.mu.Lock()
	aborted, discard := service.asyncAborted, service.devAsyncShutdown.discardPending
	service.mu.Unlock()
	if aborted || discard {
		reason := devAsyncShutdownDiscarded
		if aborted {
			reason = "ServiceShutdown"
		}
		record = nextAsyncRecord(record, "canceled", reason)
		record.NextAttemptAt = time.Time{}
		service.settleAsyncRecord(task, record)
		return
	}
	readyAt := time.Now().Add(delay)
	record = nextAsyncRecord(record, "retrying", errorType)
	record.InjectedCompletionLoss = completionLost
	record.InjectedWorkerCrash = workerCrash
	record.NextAttemptAt = readyAt.UTC()
	service.recordAsync(task, record)
	service.mu.Lock()
	aborted, discard = service.asyncAborted, service.devAsyncShutdown.discardPending
	if !aborted && !discard {
		task.readyAt = readyAt
		service.asyncQueue = append(service.asyncQueue, task)
		service.wakeAsyncLocked()
	}
	service.mu.Unlock()
	if aborted {
		service.finishAsync(task, "canceled", "ServiceShutdown")
	} else if discard {
		service.finishAsync(task, "canceled", devAsyncShutdownDiscarded)
	}
}

// joinAsync waits accepted children and admission reservations before settling
// aborted queued events. No new reservation can be added after workers stop:
// shutdown fenced admission under mu before making worker exit possible.
func (service *Service) joinAsync() {
	service.asyncWorkers.Wait()
	service.asyncAdmissions.Wait()
	service.asyncTransitionMu.Lock()
	defer service.asyncTransitionMu.Unlock()
	for {
		service.mu.Lock()
		if len(service.asyncQueue) == 0 {
			close(service.asyncDrainDone)
			service.mu.Unlock()
			return
		}
		task := service.asyncQueue[0]
		service.asyncQueue[0] = nil
		service.asyncQueue = service.asyncQueue[1:]
		service.mu.Unlock()
		service.finishAsync(task, "canceled", "ServiceShutdown")
	}
}

// DrainAsync fences Event admission while accepted handlers can still make
// synchronous calls. Only the first drain may abort Events on its deadline.
// A drain that starts after final Close joins the existing shutdown.
// Synchronous ownership and sink closure belong to Close.
func (service *Service) DrainAsync(ctx context.Context) error {
	if service == nil {
		return nil
	}
	return service.asyncDrainOnce.Do(func() error {
		service.mu.Lock()
		if service.closed {
			ctx = context.WithoutCancel(ctx)
		} else if !service.asyncClosed {
			service.closeAsyncAdmissionLocked()
		}
		service.mu.Unlock()
		return service.waitAsyncDrain(ctx)
	})
}

// A pending-discard policy can change even after admission was fenced.
// Wake workers on that transition too, including those waiting for retries.
func (service *Service) closeAsyncAdmissionLocked() {
	service.asyncClosed = true
	service.wakeAsyncLocked()
}

// The drain and final Close have independent budgets. Either may abort work
// still owned by joinAsync, which publishes completion under the same lock.
func (service *Service) waitAsyncDrain(ctx context.Context) error {
	if err := lifecycle.Wait(ctx, service.asyncDrainDone); err != nil {
		service.mu.Lock()
		select {
		case <-service.asyncDrainDone:
		default:
			service.abortAsyncLocked(err)
		}
		service.mu.Unlock()
		<-service.asyncDrainDone
	}
	return service.asyncDrainError()
}

func (service *Service) asyncDrainError() error {
	service.mu.Lock()
	defer service.mu.Unlock()
	return service.asyncDrainErrorLocked()
}

func (service *Service) asyncDrainErrorLocked() error {
	return errors.Join(service.asyncAbortErr, service.asyncEvidenceErr, service.asyncOwnershipErr)
}

// The caller owns mu. Fencing/cancellation never waits for capture. joinAsync
// owns queued terminal capture after workers and pending admissions join.
// Synchronous invocations retain their caller contexts and final Close owner.
func (service *Service) abortAsyncLocked(reason error) {
	if service.asyncAborted {
		return
	}
	service.captureDevAsyncDrainLocked()
	service.asyncAborted = true
	service.asyncAbortErr = reason
	service.asyncCancel(errServiceCancellation)
	for _, owner := range service.active {
		if owner.asynchronous {
			owner.cancel()
		}
	}
	service.closeAsyncAdmissionLocked()
}

// AsyncIdle snapshots the same ownership count used for queue capacity. Native
// admissions that are still capturing and terminal deliveries both count.
func (service *Service) AsyncIdle() bool {
	if service == nil {
		return true
	}
	service.mu.Lock()
	defer service.mu.Unlock()
	return service.asyncOutstanding == 0
}

// WaitAsyncIdle waits for admitted work to reach zero without fencing Event
// admission. Hosts can coordinate dependent delivery owners before DrainAsync.
func (service *Service) WaitAsyncIdle(ctx context.Context) error {
	if service == nil {
		return nil
	}
	for {
		service.mu.Lock()
		if service.asyncOutstanding == 0 {
			err := service.asyncDrainErrorLocked()
			service.mu.Unlock()
			return err
		}
		wake := service.asyncWake
		service.mu.Unlock()
		if err := lifecycle.Wait(ctx, wake); err != nil {
			return err
		}
	}
}
