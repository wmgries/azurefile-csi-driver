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
	"net/http"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/to"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/fileshares/armfileshares"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/filesharesrpclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/filesharesrpsnapshotclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/consts"
)

// getFileSharesRPClientForSub returns the client for Microsoft.FileShares file shares in a subscription. The write
// methods of the client wait until the long-running operation ends, or until the context ends.
func (d *fileSharesResourceProvider) getFileSharesRPClientForSub(subscriptionID string) (filesharesrpclient.Interface, error) {
	if d.cloud == nil || d.cloud.ComputeClientFactory == nil {
		return nil, fmt.Errorf("cloud or ComputeClientFactory is nil")
	}
	return d.cloud.ComputeClientFactory.GetFileSharesRPClientForSub(subscriptionID)
}

// getFileSharesRPSnapshotClientForSub returns the client for snapshots of Microsoft.FileShares file shares in a subscription.
func (d *fileSharesResourceProvider) getFileSharesRPSnapshotClientForSub(subscriptionID string) (filesharesrpsnapshotclient.Interface, error) {
	if d.cloud == nil || d.cloud.ComputeClientFactory == nil {
		return nil, fmt.Errorf("cloud or ComputeClientFactory is nil")
	}
	return d.cloud.ComputeClientFactory.GetFileSharesRPSnapshotClientForSub(subscriptionID)
}

// ensureMFSFileShare creates the file share, or returns an existing file share that the driver created for this
// volume. A request with the same volume name finds its own file share again, so a retry is safe.
func (d *fileSharesResourceProvider) ensureMFSFileShare(ctx context.Context, client filesharesrpclient.Interface, id MFSVolumeID, opts *mfsCreateOptions, volName string) (*armfileshares.FileShare, error) {
	// Two volumes with the same fixed shareName have different names, so the lock of the volume name does not
	// stop them. Without this lock, both can find no file share and both send a PUT. LockEntry waits, and the
	// wait cannot be canceled.
	lockKey := strings.ToLower(id.String())
	d.volLockMap.LockEntry(lockKey)
	defer d.volLockMap.UnlockEntry(lockKey)

	share, err := client.Get(ctx, id.ResourceGroup, id.Name)
	if err != nil {
		var respErr *azcore.ResponseError
		if !errors.As(err, &respErr) || respErr == nil || respErr.StatusCode != http.StatusNotFound {
			return nil, toMFSStatusError(err, id.String())
		}
	} else {
		ready, err := checkExistingMFSFileShare(share, id, opts, volName)
		if err != nil {
			return nil, err
		}
		if ready {
			klog.V(2).Infof("file share(%s) already exists, skip creating", id)
			return share, nil
		}
		klog.V(2).Infof("file share(%s) is in provisioning state(%s), creating it again", id, ptr.Deref(share.Properties.ProvisioningState, ""))
	}

	klog.V(2).Infof("begin to create file share(%s) location(%s) size(%d) mediaTier(%s) redundancy(%s)", id, opts.Location, opts.SizeGiB, opts.MediaTier, opts.Redundancy)
	start := time.Now()
	share, err = client.CreateOrUpdate(ctx, id.ResourceGroup, id.Name, newMFSFileShare(opts, volName))
	if err != nil {
		return nil, toMFSStatusError(err, id.String())
	}
	if share == nil || share.Properties == nil {
		return nil, status.Errorf(codes.Internal, "file share %s has no properties after it was created", id)
	}
	klog.V(2).Infof("create file share %s successfully in %s", id, time.Since(start).Round(time.Millisecond))
	return share, nil
}

// checkExistingMFSFileShare returns true for a file share that is ready to use, and false for a file share that
// needs a new PUT. It returns an error for a file share that the request cannot use.
func checkExistingMFSFileShare(share *armfileshares.FileShare, id MFSVolumeID, opts *mfsCreateOptions, volName string) (bool, error) {
	// Classic returns an error for a file share with no properties.
	if share.Properties == nil {
		return false, status.Errorf(codes.Internal, "file share %s has no properties", id)
	}
	props := share.Properties

	// The service keeps the case of a tag name, but a tag name is not case sensitive.
	var owner string
	for key, value := range share.Tags {
		if strings.EqualFold(key, mfsVolumeNameTag) {
			owner = ptr.Deref(value, "")
		}
	}
	if owner != volName {
		return false, status.Errorf(codes.AlreadyExists, "file share %s already exists and belongs to another volume: %s supports one volume for each file share, use a different shareName, or include ${pvc.metadata.name} in shareName", id, microsoftFileShares)
	}

	if mediaTier := ptr.Deref(props.MediaTier, ""); !strings.EqualFold(string(mediaTier), string(opts.MediaTier)) {
		return false, status.Errorf(codes.AlreadyExists, "file share %s already exists, but its mediaTier %q is not %q", id, mediaTier, opts.MediaTier)
	}
	if redundancy := ptr.Deref(props.Redundancy, ""); !strings.EqualFold(string(redundancy), string(opts.Redundancy)) {
		return false, status.Errorf(codes.AlreadyExists, "file share %s already exists, but its redundancy %q is not %q", id, redundancy, opts.Redundancy)
	}
	if protocol := ptr.Deref(props.Protocol, ""); !strings.EqualFold(string(protocol), string(armfileshares.ProtocolNFS)) {
		return false, status.Errorf(codes.AlreadyExists, "file share %s already exists, but its protocol %q is not %q", id, protocol, armfileshares.ProtocolNFS)
	}
	if size := ptr.Deref(props.ProvisionedStorageGiB, 0); size < opts.SizeGiB {
		return false, status.Errorf(codes.AlreadyExists, "file share %s already exists, but its capacity %d GiB is smaller than %d GiB", id, size, opts.SizeGiB)
	}

	switch state := ptr.Deref(props.ProvisioningState, ""); state {
	case armfileshares.FileShareProvisioningStateSucceeded:
		// A file share that is failed or canceled is created again with the requested subnets, so only a ready one is checked.
		if subnet := findMissingMFSSubnet(props, opts.AllowedSubnets); subnet != "" {
			return false, status.Errorf(codes.AlreadyExists, "file share %s already exists, but its allowed subnets do not include %s", id, subnet)
		}
		return true, nil
	case armfileshares.FileShareProvisioningStateFailed, armfileshares.FileShareProvisioningStateCanceled:
		return false, nil
	default:
		// An operation of an earlier attempt can still run, and the state can be empty. The sidecar retries.
		return false, status.Errorf(codes.Aborted, "file share %s is being provisioned", id)
	}
}

// findMissingMFSSubnet returns a requested subnet that the file share does not allow, or an empty string.
// A resource ID is not case sensitive.
func findMissingMFSSubnet(props *armfileshares.FileShareProperties, subnets []string) string {
	allowed := make(map[string]struct{})
	if props.PublicAccessProperties != nil {
		for _, subnet := range props.PublicAccessProperties.AllowedSubnets {
			allowed[strings.ToLower(ptr.Deref(subnet, ""))] = struct{}{}
		}
	}
	for _, subnet := range subnets {
		if _, ok := allowed[strings.ToLower(subnet)]; !ok {
			return subnet
		}
	}
	return ""
}

// newMFSFileShare builds the request body and adds the created-by tag and the ownership tag of this volume.
func newMFSFileShare(opts *mfsCreateOptions, volName string) armfileshares.FileShare {
	tags := make(map[string]*string, len(opts.Tags)+2)
	for key, value := range opts.Tags {
		tags[key] = to.Ptr(value)
	}
	tags[consts.CreatedByTag] = to.Ptr("azure")
	tags[mfsVolumeNameTag] = to.Ptr(volName)

	encryptionInTransit := armfileshares.EncryptionInTransitRequiredDisabled
	if opts.EncryptInTransit {
		encryptionInTransit = armfileshares.EncryptionInTransitRequiredEnabled
	}
	share := armfileshares.FileShare{
		Location: to.Ptr(opts.Location),
		Tags:     tags,
		Properties: &armfileshares.FileShareProperties{
			MediaTier:                      to.Ptr(opts.MediaTier),
			Redundancy:                     to.Ptr(opts.Redundancy),
			Protocol:                       to.Ptr(armfileshares.ProtocolNFS),
			ProvisionedStorageGiB:          to.Ptr(opts.SizeGiB),
			ProvisionedIOPerSec:            to.Ptr(opts.ProvisionedIOPerSec),
			ProvisionedThroughputMiBPerSec: to.Ptr(opts.ProvisionedThroughputMiBPerSec),
			NfsProtocolProperties: &armfileshares.NfsProtocolProperties{
				EncryptionInTransitRequired: to.Ptr(encryptionInTransit),
				RootSquash:                  opts.RootSquash,
			},
			PublicNetworkAccess: opts.PublicNetworkAccess,
		},
	}
	if len(opts.AllowedSubnets) > 0 {
		subnets := make([]*string, len(opts.AllowedSubnets))
		for i := range opts.AllowedSubnets {
			subnets[i] = to.Ptr(opts.AllowedSubnets[i])
		}
		share.Properties.PublicAccessProperties = &armfileshares.PublicAccessProperties{AllowedSubnets: subnets}
	}
	return share
}

// The methods of fileSharesResourceProvider are placeholders until each file share operation is implemented.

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
