package lambda

import (
	"net/http"

	"github.com/lyeith/eventbus/internal/devactivity"
)

// DevActivity is the optional application-owned lifecycle observer. A successful
// BeginActivity returns a lease that Lambda releases after all owned work
// has joined. Release receives evidence or cleanup uncertainty, never an
// ordinary handler error. Callbacks may run under Lambda's mutex and must
// only update their own coordinator.
// This port is configured before startup and is not part of the AWS API.
type DevActivity = devactivity.Activity

func (service *Service) beginActivityLocked(kind, requestID string) (*devactivity.Lease, error) {
	if service.devActivity == nil {
		return nil, nil
	}
	lease, err := service.devActivity.BeginActivity(kind, requestID)
	if err != nil || lease == nil {
		return nil, invocationError(http.StatusServiceUnavailable, "ServiceException", "Lambda invocation is unavailable during developer lifecycle control")
	}
	return lease, nil
}

// Synchronous invocations and budget updates both hold admission until the
// observer returns. Preserve the first ownership error through final Close.
func (service *Service) finishInvocationLocked(lease *devactivity.Lease, cause error) {
	if service.invocationEvidenceErr == nil {
		service.invocationEvidenceErr = cause
	}
	lease.Release(cause, &service.invocationEvidenceErr)
}
