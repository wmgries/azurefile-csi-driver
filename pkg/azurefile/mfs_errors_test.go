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
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/runtime"
	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/policy/retryrepectthrottled"
)

// newTestARMError returns the error that azcore returns for a failed ARM call, with the ARM error body.
func newTestARMError(statusCode int, errorCode, message string) error {
	body := fmt.Sprintf(`{"status":"Failed","error":{"code":%q,"message":%q}}`, errorCode, message)
	resp := &http.Response{
		StatusCode: statusCode,
		Header:     http.Header{},
		Body:       io.NopCloser(strings.NewReader(body)),
		Request:    &http.Request{Method: http.MethodPut, URL: &url.URL{Scheme: "https", Host: "management.azure.com", Path: "/test"}},
	}
	return runtime.NewResponseErrorWithErrorCode(resp, errorCode)
}

// newTestRawARMError returns the error that the SDK builds from the body of a response, as it does for a GET: an error
// object with no operation envelope, with the code that the SDK finds in the body.
func newTestRawARMError(statusCode int, body string) error {
	resp := &http.Response{
		StatusCode: statusCode,
		Header:     http.Header{},
		Body:       io.NopCloser(strings.NewReader(body)),
		Request:    &http.Request{Method: http.MethodGet, URL: &url.URL{Scheme: "https", Host: "management.azure.com", Path: "/test"}},
	}
	return runtime.NewResponseError(resp)
}

// A 404 is a missing resource unless its error code is a higher priority one, because a caller takes a missing resource
// for a reason to create it.
func TestIsMFSNotFound(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "a missing resource", err: newTestARMError(http.StatusNotFound, "ResourceNotFound", "Not found."), want: true},
		{name: "a missing resource group", err: newTestARMError(http.StatusNotFound, "ResourceGroupNotFound", "Not found."), want: true},
		{name: "a missing parent", err: newTestARMError(http.StatusNotFound, "ParentResourceNotFound", "Not found."), want: true},
		{name: "a 404 with no code", err: newTestARMError(http.StatusNotFound, "", "Not found."), want: true},
		{name: "wrapped", err: fmt.Errorf("get failed: %w", newTestARMError(http.StatusNotFound, "ResourceNotFound", "Not found.")), want: true},
		{name: "404 with the code of a missing permission", err: newTestARMError(http.StatusNotFound, "AuthorizationFailed", "No permission."), want: false},
		{name: "404 with the code of an Azure Policy denial", err: newTestARMError(http.StatusNotFound, "RequestDisallowedByPolicy", "Denied."), want: false},
		{name: "404 with the code of a lock", err: newTestARMError(http.StatusNotFound, "ScopeLocked", "Locked."), want: false},
		{name: "403", err: newTestARMError(http.StatusForbidden, "Forbidden", "Not allowed."), want: false},
		{name: "409", err: newTestARMError(http.StatusConflict, "Conflict", "Conflict."), want: false},
		{name: "an error that is not from ARM", err: errors.New("not found"), want: false},
		{name: "no error", err: nil, want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.want, isMFSNotFound(test.err))
		})
	}
}

func TestIsMFSPermissionDeniedError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "403 with the code of a missing permission", err: newTestARMError(http.StatusForbidden, "AuthorizationFailed", "No permission."), want: true},
		{name: "403 with another code", err: newTestARMError(http.StatusForbidden, "Forbidden", "Not allowed."), want: true},
		{name: "404 with the code of a missing permission", err: newTestARMError(http.StatusNotFound, "AuthorizationFailed", "No permission."), want: true},
		// A policy denial has the status 403, and the customer fixes it with the policy and not with a role.
		{name: "403 with the code of an Azure Policy denial", err: newTestARMError(http.StatusForbidden, "RequestDisallowedByPolicy", "Denied."), want: false},
		{name: "404 with the code of an Azure Policy denial", err: newTestARMError(http.StatusNotFound, "RequestDisallowedByPolicy", "Denied."), want: false},
		{name: "wrapped", err: fmt.Errorf("get failed: %w", newTestARMError(http.StatusForbidden, "AuthorizationFailed", "No permission.")), want: true},
		{name: "a missing resource", err: newTestARMError(http.StatusNotFound, "ResourceNotFound", "Not found."), want: false},
		{name: "409", err: newTestARMError(http.StatusConflict, "Conflict", "Conflict."), want: false},
		{name: "429", err: newTestARMError(http.StatusTooManyRequests, "TooManyRequests", "Slow down."), want: false},
		{name: "an error that is not from ARM", err: errors.New("authorization failed"), want: false},
		{name: "no error", err: nil, want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.want, isMFSPermissionDeniedError(test.err))
		})
	}
}

func TestToMFSStatusError(t *testing.T) {
	const resourceID = "/subscriptions/s/resourceGroups/r/providers/Microsoft.FileShares/fileShares/f"
	tests := []struct {
		name        string
		err         error
		wantCode    codes.Code
		wantMessage string
	}{
		{
			name:        "file share limit reached",
			err:         newTestARMError(http.StatusConflict, "-2131750909", "Maximum number of FileShare resources in a subscription has been exceeded. Current count: 5, Limit: 5"),
			wantCode:    codes.ResourceExhausted,
			wantMessage: "Maximum number of FileShare resources in a subscription has been exceeded. Current count: 5, Limit: 5. File share " + resourceID + ". Delete file shares that are not used, or use another subscription.",
		},
		{
			// The message is the one that the service source writes for the limit, in ResourceLimitsValidator.
			name:        "snapshot limit reached",
			err:         newTestARMError(http.StatusConflict, "-2131750908", "Maximum number of FileShareSnapshot resources for a File Share has been exceeded. Current count: 200, Limit: 200"),
			wantCode:    codes.ResourceExhausted,
			wantMessage: "Maximum number of FileShareSnapshot resources for a File Share has been exceeded. Current count: 200, Limit: 200. File share " + resourceID + ". Delete snapshots of this file share that are not used.",
		},
		{
			// The response body of a live test, for a file share with a private endpoint connection.
			name:        "file share still has private endpoint connections",
			err:         newTestARMError(http.StatusConflict, "-2131750906", "Can be deleted only if there are no private endpoint connections in this file share."),
			wantCode:    codes.FailedPrecondition,
			wantMessage: "Can be deleted only if there are no private endpoint connections in this file share. File share " + resourceID + ". Delete the private endpoints that connect to this file share. The driver deletes the file share on the next retry.",
		},
		{
			// The response body of a live test, for a size above the maximum.
			name:        "a property with a value that is not valid",
			err:         newTestARMError(http.StatusBadRequest, "-2134347775", "Resource property 'ProvisionedStorageGiB' has invalid value. Details: Maximum value is 262144"),
			wantCode:    codes.InvalidArgument,
			wantMessage: "Resource property 'ProvisionedStorageGiB' has invalid value. Details: Maximum value is 262144. File share " + resourceID + ".",
		},
		{
			// azclient turns a 429 into this error, also on a status poll, and it returns this error without
			// a request while a Retry-After window is open. It is not a ResponseError.
			name:        "throttled, in a wrapped error",
			err:         fmt.Errorf("get failed: %w", retryrepectthrottled.ErrTooManyRequest),
			wantCode:    codes.Unavailable,
			wantMessage: "get failed: throttled due to too many requests. File share " + resourceID + ".",
		},
		{
			name:        "resource provider not registered",
			err:         newTestARMError(http.StatusConflict, "MissingSubscriptionRegistration", "The subscription is not registered to use namespace 'Microsoft.FileShares'."),
			wantCode:    codes.FailedPrecondition,
			wantMessage: `The subscription is not registered to use namespace 'Microsoft.FileShares'. File share ` + resourceID + `. Register the resource provider that the message names, for example with "az provider register --namespace Microsoft.FileShares".`,
		},
		{
			name:        "permission denied by status, in a wrapped error",
			err:         fmt.Errorf("create failed: %w", newTestARMError(http.StatusForbidden, "Forbidden", "The client does not have authorization to perform action.")),
			wantCode:    codes.PermissionDenied,
			wantMessage: "The client does not have authorization to perform action. File share " + resourceID + ". Assign a role that includes Microsoft.FileShares/fileShares/* on that scope.",
		},
		{
			// The error code decides before the HTTP status does, as for the other codes in this table.
			name:        "permission denied by code wins over a not found status",
			err:         newTestARMError(http.StatusNotFound, "AuthorizationFailed", "The client does not have authorization to perform action."),
			wantCode:    codes.PermissionDenied,
			wantMessage: "The client does not have authorization to perform action. File share " + resourceID + ". Assign a role that includes Microsoft.FileShares/fileShares/* on that scope.",
		},
		{
			name:        "region not available",
			err:         newTestARMError(http.StatusBadRequest, "LocationNotAvailableForResourceType", "The provided location 'x' is not available for resource type 'Microsoft.FileShares/fileShares'."),
			wantCode:    codes.InvalidArgument,
			wantMessage: "The provided location 'x' is not available for resource type 'Microsoft.FileShares/fileShares'. File share " + resourceID + ". Set location to a region where Microsoft.FileShares is available, or remove resourceProvider to create a classic file share.",
		},
		{
			// A failed long-running operation has the HTTP status of the status poll.
			name:        "decrease not allowed yet, in a long-running operation",
			err:         newTestARMError(http.StatusOK, "-2134347744", "File Share property ProvisionedOpsPerSec cannot be downgraded at this time. Please, consult with NextAllowedProvisionedIopsDowngradeTime."),
			wantCode:    codes.FailedPrecondition,
			wantMessage: "File Share property ProvisionedOpsPerSec cannot be downgraded at this time. Please, consult with NextAllowedProvisionedIopsDowngradeTime. File share " + resourceID + ". Try again after the next allowed time.",
		},
		{
			// The same code is used for other validations, so the code alone is not enough.
			name:        "precondition failed for another reason",
			err:         newTestARMError(http.StatusOK, "-2134347744", "Something else failed."),
			wantCode:    codes.Internal,
			wantMessage: "Something else failed. File share " + resourceID + ".",
		},
		{
			// A policy denial has the HTTP status 403, so the code decides before the check for a missing permission.
			name:        "an Azure Policy denial, with the status 403",
			err:         newTestARMError(http.StatusForbidden, "RequestDisallowedByPolicy", "Resource was disallowed by policy."),
			wantCode:    codes.FailedPrecondition,
			wantMessage: "Resource was disallowed by policy. File share " + resourceID + ". " + policyHint,
		},
		{
			name:        "an Azure Policy denial, with the status 404, which is not a missing file share",
			err:         newTestARMError(http.StatusNotFound, "RequestDisallowedByPolicy", "Resource was disallowed by policy."),
			wantCode:    codes.FailedPrecondition,
			wantMessage: "Resource was disallowed by policy. File share " + resourceID + ". " + policyHint,
		},
		{
			name:        "an Azure Policy denial in an operation, with the status of the poll",
			err:         newTestARMError(http.StatusOK, "RequestDisallowedByPolicy", "Resource was disallowed by policy."),
			wantCode:    codes.FailedPrecondition,
			wantMessage: "Resource was disallowed by policy. File share " + resourceID + ". " + policyHint,
		},
		{
			name:        "a resource lock, with the status 409",
			err:         newTestARMError(http.StatusConflict, "ScopeLocked", "The scope is locked."),
			wantCode:    codes.FailedPrecondition,
			wantMessage: "The scope is locked. File share " + resourceID + ". " + lockHint,
		},
		{
			name:        "a resource lock, with the status 404, which is not a missing file share, in a wrapped error",
			err:         fmt.Errorf("delete failed: %w", newTestARMError(http.StatusNotFound, "ScopeLocked", "The scope is locked.")),
			wantCode:    codes.FailedPrecondition,
			wantMessage: "The scope is locked. File share " + resourceID + ". " + lockHint,
		},
		{
			name:        "a throttle of Azure, with the status 429",
			err:         newTestARMError(http.StatusTooManyRequests, "TooManyRequests", "Too many requests were sent."),
			wantCode:    codes.Unavailable,
			wantMessage: "Too many requests were sent. File share " + resourceID + ".",
		},
		{
			name:        "not found",
			err:         newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found."),
			wantCode:    codes.NotFound,
			wantMessage: "The Resource was not found. File share " + resourceID + ".",
		},
		{
			name:        "context deadline, in a wrapped error",
			err:         fmt.Errorf("wait failed: %w", context.DeadlineExceeded),
			wantCode:    codes.DeadlineExceeded,
			wantMessage: "wait failed: context deadline exceeded. File share " + resourceID + ".",
		},
		{
			// The text of a ResponseError has the whole HTTP request and response, so it must not be used.
			name:        "error with no message",
			err:         newTestARMError(http.StatusInternalServerError, "Boom", ""),
			wantCode:    codes.Internal,
			wantMessage: `ARM returned HTTP status 500 with error code "Boom". File share ` + resourceID + ".",
		},
		{
			name:        "any other error",
			err:         errors.New("connection reset"),
			wantCode:    codes.Internal,
			wantMessage: "connection reset. File share " + resourceID + ".",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := toMFSStatusError(test.err, resourceID)
			assert.Equal(t, test.wantCode, status.Code(err))
			assert.Equal(t, test.wantMessage, status.Convert(err).Message())
		})
	}
}

func TestIsMFSDowngradeNotAllowed(t *testing.T) {
	const downgradeMessage = "File Share property ProvisionedOpsPerSec cannot be downgraded at this time. Please, consult with NextAllowedProvisionedIopsDowngradeTime."
	tests := []struct {
		name string
		err  error
		want bool
	}{
		// A failed long-running operation has the HTTP status of the status poll.
		{name: "the error of a live decrease that is too soon", err: newTestARMError(http.StatusOK, "-2134347744", downgradeMessage), want: true},
		{name: "the same error, in a wrapped error", err: fmt.Errorf("update failed: %w", newTestARMError(http.StatusOK, "-2134347744", downgradeMessage)), want: true},
		{name: "the code that many validations use, with another message", err: newTestARMError(http.StatusOK, "-2134347744", "Something else failed."), want: false},
		{name: "the message of a decrease with another code", err: newTestARMError(http.StatusConflict, "SomethingElse", downgradeMessage), want: false},
		{name: "an error that is not an ARM error", err: errors.New(downgradeMessage), want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.want, isMFSDowngradeNotAllowed(test.err))
		})
	}
}

// The hints after a missing permission, an Azure Policy denial, and a resource lock. The tests spell them out, so that a
// change of the text in the driver fails them.
const (
	permissionDeniedHint = "Assign a role that includes the action in the message on that scope."
	policyHint           = "An Azure Policy denied the request: change the request to comply with the policy that the message names, or ask the owner of the policy for an exemption."
	lockHint             = "A resource lock blocks the change: remove the lock on the scope that the message names, or ask its owner."
)

// The code of a network error says what the customer or the sidecar can do. A long running operation that fails has the
// HTTP status of its status poll, 200, so the error code decides before the status does, and a policy denial has the
// status 403, so it comes before the check for a missing permission.
func TestNewMFSNetworkError(t *testing.T) {
	id := MFSVolumeID{SubscriptionID: "sub1", ResourceGroup: "rg1", Name: "share1"}
	tests := []struct {
		name     string
		err      error
		wantCode codes.Code
		wantText string
		wantHint string
	}{
		{name: "a missing permission", err: newTestARMError(http.StatusForbidden, "AuthorizationFailed", "No permission."), wantCode: codes.PermissionDenied, wantText: "No permission", wantHint: permissionDeniedHint},
		{name: "a missing permission in an operation, with the status of the poll", err: newTestARMError(http.StatusOK, "AuthorizationFailed", "No permission."), wantCode: codes.PermissionDenied, wantText: "No permission", wantHint: permissionDeniedHint},
		// A 403 with another code does not say that a role is missing, for example a deny assignment, so it has no hint.
		{name: "a 403 with another code", err: newTestARMError(http.StatusForbidden, "Forbidden", "Not allowed."), wantCode: codes.PermissionDenied, wantText: "Not allowed"},
		{name: "an Azure Policy that denies the request, which has the status 403", err: newTestARMError(http.StatusForbidden, "RequestDisallowedByPolicy", "Resource was disallowed by policy."), wantCode: codes.FailedPrecondition, wantText: "Resource was disallowed by policy", wantHint: policyHint},
		{name: "an Azure Policy that denies an operation", err: newTestARMError(http.StatusOK, "RequestDisallowedByPolicy", "Resource was disallowed by policy."), wantCode: codes.FailedPrecondition, wantText: "Resource was disallowed by policy", wantHint: policyHint},
		{name: "a resource lock", err: newTestARMError(http.StatusConflict, "ScopeLocked", "The scope is locked."), wantCode: codes.FailedPrecondition, wantText: "The scope is locked", wantHint: lockHint},
		{name: "a resource lock in an operation", err: newTestARMError(http.StatusOK, "ScopeLocked", "The scope is locked."), wantCode: codes.FailedPrecondition, wantText: "The scope is locked", wantHint: lockHint},
		// The error code decides before the status does, for a 429 too, and a wrapped error keeps its ARM body and code.
		{name: "a wrapped resource lock", err: fmt.Errorf("delete failed: %w", newTestARMError(http.StatusConflict, "ScopeLocked", "The scope is locked.")), wantCode: codes.FailedPrecondition, wantText: "The scope is locked", wantHint: lockHint},
		{name: "a resource lock with the status 429", err: newTestARMError(http.StatusTooManyRequests, "ScopeLocked", "The scope is locked."), wantCode: codes.FailedPrecondition, wantText: "The scope is locked", wantHint: lockHint},
		{name: "throttling by Azure", err: newTestARMError(http.StatusTooManyRequests, "TooManyRequests", "Slow down."), wantCode: codes.Unavailable, wantText: "Slow down"},
		{name: "throttling by the client, after its retries", err: fmt.Errorf("get failed: %w", retryrepectthrottled.ErrTooManyRequest), wantCode: codes.Unavailable, wantText: "get failed: " + retryrepectthrottled.ErrTooManyRequest.Error()},
		{name: "a timeout", err: fmt.Errorf("poll: %w", context.DeadlineExceeded), wantCode: codes.DeadlineExceeded, wantText: "poll: context deadline exceeded"},
		{name: "a conflict", err: newTestARMError(http.StatusConflict, "Conflict", "Another operation is pending."), wantCode: codes.Internal, wantText: "Another operation is pending"},
		{name: "a missing resource", err: newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found."), wantCode: codes.Internal, wantText: "The Resource was not found"},
		{name: "an error that is not from ARM", err: errors.New("boom"), wantCode: codes.Internal, wantText: "boom"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			want := "could not get thing: " + test.wantText + ". File share " + id.String() + "."
			if test.wantHint != "" {
				want += " " + test.wantHint
			}
			assert.Equal(t, status.Error(test.wantCode, want), newMFSNetworkError(test.err, "get", "thing", id))
		})
	}
}
