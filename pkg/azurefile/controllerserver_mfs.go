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
	"fmt"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/filesharesrpclient"
)

// getFileSharesRPClientForSub returns the client for file shares of Microsoft.FileShares in a subscription. The write
// methods of the client wait until the long-running operation ends, or until the context ends. The error is the
// gRPC error that the caller returns.
func (d *fileSharesResourceProvider) getFileSharesRPClientForSub(subscriptionID string) (filesharesrpclient.Interface, error) {
	if d.cloud == nil || d.cloud.ComputeClientFactory == nil {
		return nil, newMFSClientError("file share", subscriptionID, fmt.Errorf("cloud or ComputeClientFactory is nil"))
	}
	client, err := d.cloud.ComputeClientFactory.GetFileSharesRPClientForSub(subscriptionID)
	if err != nil {
		return nil, newMFSClientError("file share", subscriptionID, err)
	}
	return client, nil
}

// The methods of fileSharesResourceProvider are placeholders until each file share operation is implemented.

// newMFSClientError returns the error for a client that the driver cannot get. The client factory has no client for
// the subscription, or the cloud config has no client factory, so the caller cannot fix the request: Internal.
func newMFSClientError(kind, subscriptionID string, err error) error {
	return status.Errorf(codes.Internal, "failed to get %s client for subscription %s: %v", kind, subscriptionID, err)
}

func (d *fileSharesResourceProvider) createVolume(_ context.Context, _ *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error) {
	return nil, status.Error(codes.Unimplemented, "fileSharesResourceProvider.createVolume is not implemented")
}

func (d *fileSharesResourceProvider) deleteVolume(_ context.Context, _ *csi.DeleteVolumeRequest) (*csi.DeleteVolumeResponse, error) {
	return nil, status.Error(codes.Unimplemented, "fileSharesResourceProvider.deleteVolume is not implemented")
}

func (d *fileSharesResourceProvider) controllerExpandVolume(_ context.Context, _ *csi.ControllerExpandVolumeRequest) (*csi.ControllerExpandVolumeResponse, error) {
	return nil, status.Error(codes.Unimplemented, "fileSharesResourceProvider.controllerExpandVolume is not implemented")
}

func (d *fileSharesResourceProvider) controllerModifyVolume(_ context.Context, _ *csi.ControllerModifyVolumeRequest) (*csi.ControllerModifyVolumeResponse, error) {
	return nil, status.Error(codes.Unimplemented, "fileSharesResourceProvider.controllerModifyVolume is not implemented")
}

func (d *fileSharesResourceProvider) validateVolumeCapabilities(_ context.Context, _ *csi.ValidateVolumeCapabilitiesRequest) (*csi.ValidateVolumeCapabilitiesResponse, error) {
	return nil, status.Error(codes.Unimplemented, "fileSharesResourceProvider.validateVolumeCapabilities is not implemented")
}

func (d *fileSharesResourceProvider) createSnapshot(_ context.Context, _ *csi.CreateSnapshotRequest) (*csi.CreateSnapshotResponse, error) {
	return nil, status.Error(codes.Unimplemented, "fileSharesResourceProvider.createSnapshot is not implemented")
}

func (d *fileSharesResourceProvider) deleteSnapshot(_ context.Context, _ *csi.DeleteSnapshotRequest) (*csi.DeleteSnapshotResponse, error) {
	return nil, status.Error(codes.Unimplemented, "fileSharesResourceProvider.deleteSnapshot is not implemented")
}
