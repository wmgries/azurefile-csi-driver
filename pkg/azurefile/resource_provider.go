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
	"maps"
	"slices"
	"strings"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	resourceProviderField = "resourceprovider"

	microsoftFileShares = "Microsoft.FileShares"
	microsoftStorage    = "Microsoft.Storage"

	// mfsEnableHint ends the error of a Microsoft.FileShares request while the driver option is off.
	mfsEnableHint = "use the --enable-microsoft-fileshares driver option to enable it"

	volumeHandleKind = "volume handle"
	snapshotIDKind   = "snapshot ID"
)

// resourceProvider creates, changes, and deletes volumes for one Azure Files
// resource provider: Microsoft.Storage or Microsoft.FileShares.
//
// The names of these methods differ from the RPC methods of Driver on purpose. The Driver methods select a
// provider and then call one of these methods. A shared name would make a provider call the selector again.
type resourceProvider interface {
	createVolume(context.Context, *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error)
	deleteVolume(context.Context, *csi.DeleteVolumeRequest) (*csi.DeleteVolumeResponse, error)
	controllerExpandVolume(context.Context, *csi.ControllerExpandVolumeRequest) (*csi.ControllerExpandVolumeResponse, error)
	controllerModifyVolume(context.Context, *csi.ControllerModifyVolumeRequest) (*csi.ControllerModifyVolumeResponse, error)
	validateVolumeCapabilities(context.Context, *csi.ValidateVolumeCapabilitiesRequest) (*csi.ValidateVolumeCapabilitiesResponse, error)
	createSnapshot(context.Context, *csi.CreateSnapshotRequest) (*csi.CreateSnapshotResponse, error)
	deleteSnapshot(context.Context, *csi.DeleteSnapshotRequest) (*csi.DeleteSnapshotResponse, error)
	// getNodeStageVolumeContext returns the volume context that NodeStageVolume uses to mount the file share:
	// protocol, server, shareName, storageAccount, and encryptInTransit.
	getNodeStageVolumeContext(ctx context.Context, volumeID string, volumeContext map[string]string) (map[string]string, error)
}

type storageResourceProvider struct{ *Driver }    // Microsoft.Storage: classic file shares in storage accounts
type fileSharesResourceProvider struct{ *Driver } // Microsoft.FileShares

var _ resourceProvider = &storageResourceProvider{}
var _ resourceProvider = &fileSharesResourceProvider{}

// metricResourceProvider returns the value of the resource_provider label of a node operation on this volume handle,
// because the node code of classic serves both providers. It follows the ID and not the driver option, so a handle of
// Microsoft.FileShares counts under that provider also while the option is off.
func metricResourceProvider(id string) string {
	if isMFSResourceID(id) {
		return microsoftFileShares
	}
	return microsoftStorage
}

// getResourceProvider selects the provider for a volume handle or a snapshot ID. With the Microsoft.FileShares driver
// option off, every ID goes to the storage provider. The RPCs that name a volume or a snapshot in the request use
// getResourceProviderForID, which returns an error for a Microsoft.FileShares ID while the option is off.
func (d *Driver) getResourceProvider(id string) resourceProvider {
	if d.enableMicrosoftFileShares && isMFSResourceID(id) {
		return &fileSharesResourceProvider{d}
	}
	return &storageResourceProvider{d}
}

// getResourceProviderForID selects the provider for the volume handle or snapshot ID of an RPC. kind is the kind of ID
// that the error names. This driver version has the Microsoft.FileShares code, so with the option off the error says how
// to enable it. The error of the storage provider, "update the driver", is for a version that has only the guard.
func (d *Driver) getResourceProviderForID(kind, id string) (resourceProvider, error) {
	if !d.enableMicrosoftFileShares && isMFSResourceID(id) {
		return nil, newMFSNotEnabledError(kind, id)
	}
	return d.getResourceProvider(id), nil
}

// newMFSNotEnabledError is returned for a volume handle or a snapshot ID of Microsoft.FileShares while the driver option is off.
func newMFSNotEnabledError(kind, id string) error {
	return status.Errorf(codes.InvalidArgument, "%s %s is for %s, which is not enabled: %s", kind, id, microsoftFileShares, mfsEnableHint)
}

// getResourceProviderForCreate selects the provider from the resourceProvider parameter of a CreateVolume request.
//
// The StorageClass sets the provider, and nothing else can. A volume has one provider for its whole life, and its handle
// says which, so a VolumeAttributesClass, which only changes values of a volume, cannot change it. A resourceProvider
// in the mutable parameters returns InvalidArgument, also when the option is off, and also for the value that the
// StorageClass has. The CSI spec lets a driver reject a mutable parameter that it does not support. Without this rule
// the mutable value would win, as in the parameter merge of classic, and a key in another case would make classic
// reject the value that is left in its parameters, so that the spelling of the key decided the result.
func (d *Driver) getResourceProviderForCreate(req *csi.CreateVolumeRequest) (resourceProvider, error) {
	for _, k := range slices.Sorted(maps.Keys(req.GetMutableParameters())) {
		if strings.EqualFold(k, resourceProviderField) {
			return nil, status.Errorf(codes.InvalidArgument, "parameter %q is not allowed in the mutable parameters of a VolumeAttributesClass: set it in the StorageClass", k)
		}
	}
	for k, v := range req.GetParameters() {
		if !strings.EqualFold(k, resourceProviderField) {
			continue
		}
		// A value other than Microsoft.FileShares selects the storage provider, whose parameter switch checks the value.
		if !strings.EqualFold(v, microsoftFileShares) {
			return &storageResourceProvider{d}, nil
		}
		if !d.enableMicrosoftFileShares {
			return nil, status.Errorf(codes.InvalidArgument, "resourceProvider %s is not enabled: %s", microsoftFileShares, mfsEnableHint)
		}
		return &fileSharesResourceProvider{d}, nil
	}
	return &storageResourceProvider{d}, nil
}

// CreateVolume provisions an azure file
func (d *Driver) CreateVolume(ctx context.Context, req *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error) {
	provider, err := d.getResourceProviderForCreate(req)
	if err != nil {
		return nil, err
	}
	return provider.createVolume(ctx, req)
}

// DeleteVolume delete an azure file
func (d *Driver) DeleteVolume(ctx context.Context, req *csi.DeleteVolumeRequest) (*csi.DeleteVolumeResponse, error) {
	provider, err := d.getResourceProviderForID(volumeHandleKind, req.GetVolumeId())
	if err != nil {
		return nil, err
	}
	return provider.deleteVolume(ctx, req)
}

// ValidateVolumeCapabilities return the capabilities of the volume
func (d *Driver) ValidateVolumeCapabilities(ctx context.Context, req *csi.ValidateVolumeCapabilitiesRequest) (*csi.ValidateVolumeCapabilitiesResponse, error) {
	provider, err := d.getResourceProviderForID(volumeHandleKind, req.GetVolumeId())
	if err != nil {
		return nil, err
	}
	return provider.validateVolumeCapabilities(ctx, req)
}

// CreateSnapshot create a snapshot
func (d *Driver) CreateSnapshot(ctx context.Context, req *csi.CreateSnapshotRequest) (*csi.CreateSnapshotResponse, error) {
	provider, err := d.getResourceProviderForID(volumeHandleKind, req.GetSourceVolumeId())
	if err != nil {
		return nil, err
	}
	return provider.createSnapshot(ctx, req)
}

// DeleteSnapshot delete a snapshot
func (d *Driver) DeleteSnapshot(ctx context.Context, req *csi.DeleteSnapshotRequest) (*csi.DeleteSnapshotResponse, error) {
	provider, err := d.getResourceProviderForID(snapshotIDKind, req.GetSnapshotId())
	if err != nil {
		return nil, err
	}
	return provider.deleteSnapshot(ctx, req)
}

// ControllerExpandVolume controller expand volume
func (d *Driver) ControllerExpandVolume(ctx context.Context, req *csi.ControllerExpandVolumeRequest) (*csi.ControllerExpandVolumeResponse, error) {
	provider, err := d.getResourceProviderForID(volumeHandleKind, req.GetVolumeId())
	if err != nil {
		return nil, err
	}
	return provider.controllerExpandVolume(ctx, req)
}

// ControllerModifyVolume modifies a volume's mutable parameters (e.g. provisioned IOPS, bandwidth)
func (d *Driver) ControllerModifyVolume(ctx context.Context, req *csi.ControllerModifyVolumeRequest) (*csi.ControllerModifyVolumeResponse, error) {
	provider, err := d.getResourceProviderForID(volumeHandleKind, req.GetVolumeId())
	if err != nil {
		return nil, err
	}
	return provider.controllerModifyVolume(ctx, req)
}

// getNodeStageVolumeContext returns the volume context with no change, so the node mounts as it does today.
func (d *storageResourceProvider) getNodeStageVolumeContext(_ context.Context, _ string, volumeContext map[string]string) (map[string]string, error) {
	return volumeContext, nil
}
