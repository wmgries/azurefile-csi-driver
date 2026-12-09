/*
Copyright 2026 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package azurefile

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/runtime"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/policy/retryrepectthrottled"
)

const (
	armCodeAuthorizationFailed             = "AuthorizationFailed"
	armCodeMissingSubscriptionRegistration = "MissingSubscriptionRegistration"
	armCodeLocationNotAvailable            = "LocationNotAvailableForResourceType"
	armCodeRequestDisallowedByPolicy       = "RequestDisallowedByPolicy"
	armCodeScopeLocked                     = "ScopeLocked"

	// The Microsoft.FileShares service writes its own error codes as signed decimal strings of the
	// 32-bit value, for example 0x80F01003 as "-2131750909".
	mfsCodeFileShareLimitReached = "-2131750909" // 0x80F01003, too many file shares in the subscription
	mfsCodeSnapshotLimitReached  = "-2131750908" // 0x80F01004, too many snapshots in the file share
	mfsCodeDeletionDependency    = "-2131750906" // 0x80F01006, the file share still has private endpoint connections
	mfsCodeBadArgument           = "-2134347775" // 0x80C87001, a generic code that the validation of a property uses
	mfsCodePreconditionFailed    = "-2134347744" // 0x80C87020, a generic code that many validations use

	// The message of the precondition error for a decrease that is not allowed yet.
	mfsDowngradeNotAllowedMessage = "cannot be downgraded at this time"
)

// toMFSStatusError maps an error from a Microsoft.FileShares ARM call to a gRPC status. The message is
// the ARM message, the file share resource ID, and for some errors a hint on how to fix it.
// A long-running operation that fails returns the HTTP status of the status poll (200), so the error
// code decides before the HTTP status does.
func toMFSStatusError(err error, resourceID string) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, errMFSLeaseLost) {
		return newMFSStatusError(codes.Aborted, err.Error(), resourceID, "")
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return newMFSStatusError(codes.DeadlineExceeded, err.Error(), resourceID, "")
	}

	// The azclient throttling policy returns this error and not a ResponseError, after the retries ended.
	// The code is Unavailable and not ResourceExhausted. The throttle can come from a status poll after ARM
	// accepted the write, and external-provisioner treats Unavailable, not ResourceExhausted, as possibly in progress.
	if errors.Is(err, retryrepectthrottled.ErrTooManyRequest) {
		return newMFSStatusError(codes.Unavailable, err.Error(), resourceID, "")
	}

	var respErr *azcore.ResponseError
	if !errors.As(err, &respErr) {
		return newMFSStatusError(codes.Internal, err.Error(), resourceID, "")
	}

	message := getMFSErrorMessage(respErr)
	// A policy denial has the HTTP status 403, and a lock can come with 404 or 409, so these come before the checks of
	// the HTTP status, and before the check for a missing permission.
	if policyOrLock := newMFSPolicyOrLockError(respErr, message, resourceID); policyOrLock != nil {
		return policyOrLock
	}
	switch {
	case respErr.ErrorCode == mfsCodeFileShareLimitReached:
		return newMFSStatusError(codes.ResourceExhausted, message, resourceID,
			"Delete file shares that are not used, or use another subscription.")
	case respErr.ErrorCode == mfsCodeSnapshotLimitReached:
		return newMFSStatusError(codes.ResourceExhausted, message, resourceID,
			"Delete snapshots of this file share that are not used.")
	case respErr.ErrorCode == mfsCodeDeletionDependency:
		return newMFSStatusError(codes.FailedPrecondition, message, resourceID,
			"Delete the private endpoints that connect to this file share. The driver deletes the file share on the next retry.")
	case respErr.ErrorCode == mfsCodeBadArgument:
		return newMFSStatusError(codes.InvalidArgument, message, resourceID, "")
	case respErr.ErrorCode == armCodeMissingSubscriptionRegistration:
		return newMFSStatusError(codes.FailedPrecondition, message, resourceID,
			`Register the resource provider that the message names, for example with "az provider register --namespace Microsoft.FileShares".`)
	case isMFSPermissionDenied(respErr):
		return newMFSStatusError(codes.PermissionDenied, message, resourceID,
			"Assign a role that includes Microsoft.FileShares/fileShares/* on that scope.")
	case respErr.ErrorCode == armCodeLocationNotAvailable:
		return newMFSStatusError(codes.InvalidArgument, message, resourceID,
			"Set location to a region where Microsoft.FileShares is available, or remove resourceProvider to create a classic file share.")
	case isMFSDowngradeNotAllowed(err):
		return newMFSStatusError(codes.FailedPrecondition, message, resourceID, "Try again after the next allowed time.")
	case respErr.StatusCode == http.StatusTooManyRequests:
		return newMFSStatusError(codes.Unavailable, message, resourceID, "")
	case respErr.StatusCode == http.StatusNotFound:
		return newMFSStatusError(codes.NotFound, message, resourceID, "")
	}
	return newMFSStatusError(codes.Internal, message, resourceID, "")
}

// newMFSNetworkError returns the error of a call on a network resource of a file share, such as a private endpoint.
// resource says which one, for example "private endpoint x in resource group y". The message is the ARM message, which
// tells the customer what is wrong, and the file share ID, as for the file share errors. The code says what the
// customer or the sidecar can do about it: PermissionDenied for a missing permission, FailedPrecondition for an Azure
// Policy or a resource lock, Unavailable for throttling, DeadlineExceeded for a timeout, and Internal for any other
// error.
//
// Differs from classic: classic wraps every error of these calls as Internal with the raw text. For a missing permission,
// throttling, and a timeout, the codes are the ones that toMFSStatusError gives to a file share.
func newMFSNetworkError(err error, action, resource string, id MFSVolumeID) error {
	message := newMFSNetworkMessage(err, action, resource)
	// respErr stays nil for an error that is not an ARM error.
	var respErr *azcore.ResponseError
	errors.As(err, &respErr)

	switch {
	case errors.Is(err, errMFSLeaseLost):
		return newMFSStatusError(codes.Aborted, message, id.String(), "")
	case errors.Is(err, context.DeadlineExceeded):
		return newMFSStatusError(codes.DeadlineExceeded, message, id.String(), "")
	case errors.Is(err, retryrepectthrottled.ErrTooManyRequest):
		return newMFSStatusError(codes.Unavailable, message, id.String(), "")
	case respErr == nil:
		return newMFSStatusError(codes.Internal, message, id.String(), "")
	}
	if policyOrLock := newMFSPolicyOrLockError(respErr, message, id.String()); policyOrLock != nil {
		return policyOrLock
	}
	switch {
	case respErr.ErrorCode == armCodeAuthorizationFailed:
		return newMFSStatusError(codes.PermissionDenied, message, id.String(),
			"Assign a role that includes the action in the message on that scope.")
	// A 403 with another code does not say that a role is missing, for example a deny assignment, so it has no hint.
	case isMFSPermissionDenied(respErr):
		return newMFSStatusError(codes.PermissionDenied, message, id.String(), "")
	case respErr.StatusCode == http.StatusTooManyRequests:
		return newMFSStatusError(codes.Unavailable, message, id.String(), "")
	}
	return newMFSStatusError(codes.Internal, message, id.String(), "")
}

const (
	mfsPolicyDeniedHint = "An Azure Policy denied the request: change the request to comply with the policy that the message names, or ask the owner of the policy for an exemption."
	mfsScopeLockedHint  = "A resource lock blocks the change: remove the lock on the scope that the message names, or ask its owner."
)

// newMFSPolicyOrLockError returns the FailedPrecondition error, with a hint, for an Azure Policy denial or a resource
// lock, and nil for any other error. The customer or an administrator can fix both, and then the same request can
// succeed. The error code decides and not the HTTP status: a policy denial has the status 403, a lock can have 404 or
// 409, and the error of an operation has the status of its status poll.
func newMFSPolicyOrLockError(respErr *azcore.ResponseError, message, resourceID string) error {
	switch respErr.ErrorCode {
	case armCodeRequestDisallowedByPolicy:
		return newMFSStatusError(codes.FailedPrecondition, message, resourceID, mfsPolicyDeniedHint)
	case armCodeScopeLocked:
		return newMFSStatusError(codes.FailedPrecondition, message, resourceID, mfsScopeLockedHint)
	}
	return nil
}

// newMFSNetworkMessage returns "could not <action> <resource>: <message>" for the error of a call on a network
// resource. The message is the ARM message when the error is an ARM error, and the text of the error otherwise.
// A caller that needs a code that newMFSNetworkError does not give builds the error from this message.
func newMFSNetworkMessage(err error, action, resource string) string {
	message := err.Error()
	var respErr *azcore.ResponseError
	if errors.As(err, &respErr) {
		message = getMFSErrorMessage(respErr)
	}
	return fmt.Sprintf("could not %s %s: %s", action, resource, message)
}

// newMFSStatusError returns the status error with the message format of every Microsoft.FileShares error: the ARM
// message, then "File share <ID>.", then the hint, if there is one.
func newMFSStatusError(code codes.Code, message, resourceID, hint string) error {
	text := fmt.Sprintf("%s. File share %s.", strings.TrimRight(strings.TrimSpace(message), ". "), resourceID)
	if hint != "" {
		text += " " + hint
	}
	return status.Error(code, text)
}

// isMFSDowngradeNotAllowed returns true for the error of a decrease of the IOPS, the throughput, or the size that is
// too soon after the last change. The error code is generic, so the message decides too.
func isMFSDowngradeNotAllowed(err error) bool {
	var respErr *azcore.ResponseError
	if !errors.As(err, &respErr) || respErr == nil {
		return false
	}
	return respErr.ErrorCode == mfsCodePreconditionFailed && strings.Contains(getMFSErrorMessage(respErr), mfsDowngradeNotAllowedMessage)
}

// newMFSDowngradeNotAllowedError returns the error of a decrease that is too soon, with the time at which the decrease is
// allowed. The error must be one that isMFSDowngradeNotAllowed accepts.
func newMFSDowngradeNotAllowedError(err error, resourceID string, allowedAt time.Time) error {
	var respErr *azcore.ResponseError
	if !errors.As(err, &respErr) || respErr == nil {
		return toMFSStatusError(err, resourceID)
	}
	return newMFSStatusError(codes.FailedPrecondition, getMFSErrorMessage(respErr), resourceID, "Try again after "+allowedAt.UTC().Format(time.RFC3339)+".")
}

// getMFSErrorMessage returns error.message from the ARM error body. The full text of a ResponseError
// has the whole request and response, which is too long for a gRPC message.
// mfsErrorText returns the message that an ARM error has for the customer, and the text of an error that is not an ARM
// error. It is for an error that a message carries as a reason, next to the error that the call returns.
func mfsErrorText(err error) string {
	var respErr *azcore.ResponseError
	if errors.As(err, &respErr) {
		return getMFSErrorMessage(respErr)
	}
	return err.Error()
}

func getMFSErrorMessage(respErr *azcore.ResponseError) string {
	if respErr.RawResponse != nil {
		if body, err := runtime.Payload(respErr.RawResponse); err == nil {
			var parsed struct {
				Error struct {
					Message string `json:"message"`
				} `json:"error"`
			}
			if json.Unmarshal(body, &parsed) == nil && parsed.Error.Message != "" {
				return parsed.Error.Message
			}
		}
	}
	return fmt.Sprintf("ARM returned HTTP status %d with error code %q", respErr.StatusCode, respErr.ErrorCode)
}

// isMFSPermissionDenied returns true for the ARM error of an identity that does not have a permission. An Azure Policy
// denial also has the status 403, and it is not a missing permission, so it is not counted: its error code says what
// the customer can do, see newMFSPolicyOrLockError.
func isMFSPermissionDenied(respErr *azcore.ResponseError) bool {
	return respErr != nil && respErr.ErrorCode != armCodeRequestDisallowedByPolicy &&
		(respErr.ErrorCode == armCodeAuthorizationFailed || respErr.StatusCode == http.StatusForbidden)
}

// isMFSPermissionDeniedError returns true for the error of a call that the identity is not allowed to make, whatever
// the HTTP status: the code AuthorizationFailed decides, as in isMFSNotFound, so a 404 with that code is a denial too.
func isMFSPermissionDeniedError(err error) bool {
	var respErr *azcore.ResponseError
	return errors.As(err, &respErr) && isMFSPermissionDenied(respErr)
}

// isMFSNotFound returns true for the ARM error of a resource that does not exist. The error code decides before the
// HTTP status does, as in toMFSStatusError, so a 404 with the code of a missing permission, an Azure Policy denial, or
// a lock is that error and not a missing resource. A caller that took it for a missing resource would create one.
func isMFSNotFound(err error) bool {
	var respErr *azcore.ResponseError
	if !errors.As(err, &respErr) || respErr == nil || respErr.StatusCode != http.StatusNotFound {
		return false
	}
	switch respErr.ErrorCode {
	case armCodeAuthorizationFailed, armCodeRequestDisallowedByPolicy, armCodeScopeLocked:
		return false
	}
	return true
}
