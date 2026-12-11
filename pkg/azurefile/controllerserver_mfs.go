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
	"maps"
	"math"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/to"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/fileshares/armfileshares"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"

	csiMetrics "sigs.k8s.io/azurefile-csi-driver/pkg/metrics"
	"sigs.k8s.io/azurefile-csi-driver/pkg/util"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/filesharesrpclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/filesharesrpsnapshotclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/policy/retryrepectthrottled"
	"sigs.k8s.io/cloud-provider-azure/pkg/consts"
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

// getFileSharesRPSnapshotClientForSub returns the client for snapshots of file shares of Microsoft.FileShares in a
// subscription. The error is the gRPC error that the caller returns.
func (d *fileSharesResourceProvider) getFileSharesRPSnapshotClientForSub(subscriptionID string) (filesharesrpsnapshotclient.Interface, error) {
	if d.cloud == nil || d.cloud.ComputeClientFactory == nil {
		return nil, newMFSClientError("file share snapshot", subscriptionID, fmt.Errorf("cloud or ComputeClientFactory is nil"))
	}
	client, err := d.cloud.ComputeClientFactory.GetFileSharesRPSnapshotClientForSub(subscriptionID)
	if err != nil {
		return nil, newMFSClientError("file share snapshot", subscriptionID, err)
	}
	return client, nil
}

// mfsVolumeLockKey is the key of the volume lock of a file share. Azure resource IDs are not case sensitive, and two
// handles that differ only in case, such as the provider name of a static volume, address the same file share, so
// they must take the same lock. CreateVolume, DeleteVolume, and CreateSnapshot use it to exclude each other.
func mfsVolumeLockKey(id MFSVolumeID) string {
	return strings.ToLower(id.String())
}

// newMFSClientError returns the error for a client that the driver cannot get. The client factory has no client for
// the subscription, or the cloud config has no client factory, so the caller cannot fix the request: Internal.
func newMFSClientError(kind, subscriptionID string, err error) error {
	return status.Errorf(codes.Internal, "failed to get %s client for subscription %s: %v", kind, subscriptionID, err)
}

// newMFSMetricContext starts the metric context of an operation on a Microsoft.FileShares volume or snapshot. The
// operation names are the ones of classic, and the resource_provider label tells the two apart.
func newMFSMetricContext(operation string) *csiMetrics.CSIMetricContext {
	return csiMetrics.NewCSIMetricContext(operation).WithResourceProvider(microsoftFileShares)
}

// findMFSTag returns the value of the tag with this name on a resource, and whether the resource has the tag.
// The service keeps the case of a tag name, but a tag name is not case sensitive.
func findMFSTag(tags map[string]*string, name string) (string, bool) {
	for key, value := range tags {
		if strings.EqualFold(key, name) {
			return ptr.Deref(value, ""), true
		}
	}
	return "", false
}

// ensureMFSFileShare creates the file share, or returns an existing file share that the driver created for this
// volume. A request with the same volume name finds its own file share again, so a retry is safe. A share that
// already exists in Failed or Canceled state is repaired with a new PUT. The result of a PUT can have no properties,
// and the caller checks for them.
//
// The caller holds the volume lock of the file share ID, in lower case. Two volumes with the same fixed shareName have
// different names, so the lock of the volume name does not stop them, and without the lock of the file share both can
// find no file share and both send a PUT.
func (d *fileSharesResourceProvider) ensureMFSFileShare(ctx context.Context, client filesharesrpclient.Interface, id MFSVolumeID, opts *mfsCreateOptions, volName string) (*armfileshares.FileShare, error) {
	share, err := client.Get(ctx, id.ResourceGroup, id.Name)
	if err != nil {
		if !isMFSNotFound(err) {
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

	// The ownership check comes first, so the driver never sends a PUT for the file share of another volume, also
	// when that file share failed.
	// Differs from classic: only a file share that the driver created for this volume is used. Classic uses any
	// existing file share that is large enough. Two volumes on one file share would have the same handle.
	if owner, _ := findMFSTag(share.Tags, mfsVolumeNameTag); owner != volName {
		return false, status.Errorf(codes.AlreadyExists, "file share %s already exists and belongs to another volume: %s supports one volume for each file share, use a different shareName, or include ${pvc.metadata.name} in shareName", id, microsoftFileShares)
	}

	// Repair owned Failed/Canceled shares (when properties are present) before checking fields so a partial failed PUT can be retried.
	state := ptr.Deref(props.ProvisioningState, "")
	if state == armfileshares.FileShareProvisioningStateFailed || state == armfileshares.FileShareProvisioningStateCanceled {
		return false, nil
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

	if state == armfileshares.FileShareProvisioningStateSucceeded {
		if subnet := findMissingMFSSubnet(props, opts.AllowedSubnets); subnet != "" {
			return false, status.Errorf(codes.AlreadyExists, "file share %s already exists, but its allowed subnets do not include %s", id, subnet)
		}
		wantEncrypt := armfileshares.EncryptionInTransitRequiredDisabled
		if opts.EncryptInTransit {
			wantEncrypt = armfileshares.EncryptionInTransitRequiredEnabled
		}
		var actualEncrypt armfileshares.EncryptionInTransitRequired
		if props.NfsProtocolProperties != nil {
			actualEncrypt = ptr.Deref(props.NfsProtocolProperties.EncryptionInTransitRequired, "")
		}
		if !strings.EqualFold(string(actualEncrypt), string(wantEncrypt)) {
			return false, status.Errorf(codes.AlreadyExists, "file share %s already exists, but its encryptionInTransitRequired %q is not %q", id, actualEncrypt, wantEncrypt)
		}
		if opts.PublicNetworkAccess != nil {
			actualPublic := ptr.Deref(props.PublicNetworkAccess, "")
			if !strings.EqualFold(string(actualPublic), string(*opts.PublicNetworkAccess)) {
				return false, status.Errorf(codes.AlreadyExists, "file share %s already exists, but its publicNetworkAccess %q is not %q", id, actualPublic, *opts.PublicNetworkAccess)
			}
		}
		if opts.RootSquash != nil {
			var actualSquash armfileshares.ShareRootSquash
			if props.NfsProtocolProperties != nil {
				actualSquash = ptr.Deref(props.NfsProtocolProperties.RootSquash, "")
			}
			if !strings.EqualFold(string(actualSquash), string(*opts.RootSquash)) {
				return false, status.Errorf(codes.AlreadyExists, "file share %s already exists, but its rootSquash %q is not %q", id, actualSquash, *opts.RootSquash)
			}
		}
		return true, nil
	}
	// An operation of an earlier attempt can still run, and the state can be empty. The sidecar retries.
	return false, status.Errorf(codes.Aborted, "file share %s is being provisioned", id)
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
	tags[consts.CreatedByTag] = to.Ptr(mfsCreatedByValue)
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

// createVolume creates the file share of a new volume, or returns the one that an earlier
// attempt of the same request created. The checks and the lock come in the order of the classic createVolume.
func (d *fileSharesResourceProvider) createVolume(ctx context.Context, req *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error) {
	if err := d.ValidateControllerServiceRequest(csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME); err != nil {
		klog.Errorf("invalid create volume req: %v", req)
		return nil, err
	}

	volName := req.GetName()
	if len(volName) == 0 {
		return nil, status.Error(codes.InvalidArgument, "CreateVolume Name must be provided")
	}
	if strings.Contains(volName, "#") {
		return nil, status.Errorf(codes.InvalidArgument, "CreateVolume Name %q must not contain '#'", volName)
	}
	if err := isValidVolumeCapabilities(req.GetVolumeCapabilities()); err != nil {
		return nil, status.Error(codes.InvalidArgument, fmt.Sprintf("CreateVolume Volume capabilities not valid: %v", err))
	}
	// Differs from classic: restore and clone are not supported yet. The check comes before the lock and before
	// any call to Azure.
	if req.GetVolumeContentSource() != nil {
		return nil, status.Errorf(codes.InvalidArgument, "restore from a snapshot and volume clone are not supported for %s volumes yet: create an empty volume and copy the data from a pod that mounts both volumes", microsoftFileShares)
	}

	// Differs from classic: two keys of one map that differ only in case are an error. The parameters are matched
	// without regard to case, so the order of a Go map would decide which value the driver used, and a retry of the same
	// request could name another file share. The two maps are checked each on its own, because the merge below lets a
	// mutable key replace a key of the StorageClass in another case, and that is not a duplicate.
	if err := checkMFSParameterKeys(req.GetParameters(), "the StorageClass"); err != nil {
		return nil, err
	}
	if err := checkMFSMutableParameters(req.GetMutableParameters()); err != nil {
		return nil, err
	}
	if err := checkMFSParameterKeys(req.GetMutableParameters(), "the VolumeAttributesClass"); err != nil {
		return nil, err
	}

	requestGiB := util.RoundUpGiB(req.GetCapacityRange().GetRequiredBytes())
	if requestGiB == 0 {
		requestGiB = defaultAzureFileQuota
		klog.Warningf("no quota specified, set as default value(%d GiB)", defaultAzureFileQuota)
	}

	if acquired := d.volumeLocks.TryAcquire(volName); !acquired {
		return nil, status.Errorf(codes.Aborted, volumeOperationAlreadyExistsFmt, volName)
	}
	defer d.volumeLocks.Release(volName)

	// Merge mutable parameters (from VolumeAttributesClass) into a copy of the parameters.
	// Mutable parameters take precedence over storage class parameters.
	// Differs from classic: a key in another case replaces the old key. Classic writes into the map of the request,
	// where both keys stay and the map order decides which one wins.
	parameters := make(map[string]string, len(req.GetParameters())+len(req.GetMutableParameters()))
	for k, v := range req.GetParameters() {
		parameters[k] = v
	}
	for k, v := range req.GetMutableParameters() {
		setKeyValueInMap(parameters, k, v)
	}

	opts, err := parseMFSCreateParameters(parameters, volName, requestGiB, mfsCreateDefaults{
		Location:       d.cloud.Location,
		SubscriptionID: d.cloud.SubscriptionID,
		ResourceGroup:  d.cloud.ResourceGroup,
		SubnetName:     d.cloud.SubnetName,
	})
	if err != nil {
		return nil, err
	}

	// Differs from classic: two volumes with the same fixed shareName have different names, so the lock of the volume
	// name does not exclude them, and neither does a DeleteVolume or a CreateSnapshot of the file share. The lock of the
	// file share covers the whole call, so a second request returns Aborted at once and the sidecar retries it. The
	// retry finds the file share of the first volume and returns AlreadyExists.
	id := MFSVolumeID{
		SubscriptionID:  opts.SubscriptionID,
		ResourceGroup:   opts.ResourceGroup,
		Name:            opts.ShareName,
		OwnerVolumeName: volName,
	}
	shareLockKey := mfsVolumeLockKey(id)
	if acquired := d.volumeLocks.TryAcquire(shareLockKey); !acquired {
		return nil, status.Errorf(codes.Aborted, volumeOperationAlreadyExistsFmt, id)
	}
	defer d.volumeLocks.Release(shareLockKey)

	var volumeID string
	// Differs from classic: the context starts before the service endpoint step, so a subnet that cannot be read or
	// updated counts as a failed create. Classic starts its context after that step. The service endpoint is the
	// default network, so without this, a cluster whose identity cannot update the subnet fails every PVC and the
	// failure counter of the provider stays at zero.
	mc := newMFSMetricContext("controller_create_volume").WithBasicVolumeInfo(opts.ResourceGroup, opts.SubscriptionID, d.Name)
	isOperationSucceeded := false
	defer func() {
		// Differs from classic: the file share has no SKU, so the type is the media tier and the redundancy.
		mc.WithAdditionalVolumeInfo(VolumeID, volumeID).ObserveWithLabels(isOperationSucceeded,
			csiMetrics.Protocol, nfs, csiMetrics.StorageAccountType, fmt.Sprintf("%s_%s", opts.MediaTier, opts.Redundancy))
	}()

	if strings.EqualFold(opts.NetworkEndpointType, serviceEndpoint) {
		// set AllowedSubnets for the file share firewall setting
		if opts.AllowedSubnets, err = d.updateSubnetServiceEndpoints(ctx, opts.VNetResourceGroup, opts.VNetName, opts.SubnetName); err != nil {
			return nil, status.Errorf(codes.Internal, "update service endpoints failed with error: %v", err)
		}
	}

	client, err := d.getFileSharesRPClientForSub(id.SubscriptionID)
	if err != nil {
		return nil, err
	}
	// The settings are used only with a private endpoint, and they are resolved once, so that every step uses the same values.
	network := d.resolveMFSNetwork(opts)
	// The private DNS zone and the VNet link come before the file share, as in classic they come before the storage
	// account, so that a missing permission on the DNS resource group fails the call before a billed file share exists.
	if strings.EqualFold(opts.NetworkEndpointType, privateEndpoint) {
		if err := d.ensureMFSPrivateDNS(ctx, network, id); err != nil {
			return nil, err
		}
	}

	share, err := d.ensureMFSFileShare(ctx, client, id, opts, volName)
	if err != nil {
		return nil, err
	}
	hostName, mountName, err := d.finishMFSFileShare(ctx, opts, network, id, share)
	if err != nil {
		return nil, err
	}

	volumeID = fmt.Sprintf("%s#%s", id.String(), volName)
	isOperationSucceeded = true
	return &csi.CreateVolumeResponse{
		Volume: &csi.Volume{
			VolumeId: volumeID,
			// The actual provisioned capacity, which can be larger than the request
			CapacityBytes: util.GiBToBytes(int64(ptr.Deref(share.Properties.ProvisionedStorageGiB, opts.SizeGiB))),
			VolumeContext: newMFSVolumeContext(parameters, opts, hostName, mountName),
		},
	}, nil
}

// finishMFSFileShare does the steps that need the file share: it checks that the file share has the values that the
// node mounts with, and for a private endpoint it creates the private endpoint and its DNS zone group. It returns the
// host name and the mount name of the file share.
func (d *fileSharesResourceProvider) finishMFSFileShare(ctx context.Context, opts *mfsCreateOptions, network *mfsNetwork, id MFSVolumeID, share *armfileshares.FileShare) (hostName, mountName string, err error) {
	if share == nil || share.Properties == nil {
		return "", "", status.Errorf(codes.Internal, "file share %s has no properties", id)
	}
	// The node mounts with these two values, and without them it would read the file share with its own identity.
	hostName, mountName = ptr.Deref(share.Properties.HostName, ""), ptr.Deref(share.Properties.MountName, "")
	if hostName == "" || mountName == "" {
		return "", "", status.Errorf(codes.Internal, "file share %s has no hostName or mountName", id)
	}
	if strings.EqualFold(opts.NetworkEndpointType, privateEndpoint) {
		endpoint, err := d.ensureMFSPrivateEndpoint(ctx, opts, network, id)
		if err != nil {
			return "", "", err
		}
		if err := d.ensureMFSPrivateDNSZoneGroup(ctx, network, id, endpoint); err != nil {
			return "", "", err
		}
	}
	return hostName, mountName, nil
}

// newMFSVolumeContext returns the volume context of a new volume: a copy of the parameters, with the values that
// the node mounts with. setKeyValueInMap replaces a key that is spelled in another case, so the context has one
// key for each setting.
func newMFSVolumeContext(parameters map[string]string, opts *mfsCreateOptions, hostName, mountName string) map[string]string {
	volumeContext := make(map[string]string, len(parameters)+6)
	for k, v := range parameters {
		volumeContext[k] = v
	}
	setKeyValueInMap(volumeContext, serverNameField, hostName)
	setKeyValueInMap(volumeContext, shareNameField, mountName)
	// The node mounts <server>:/<storageAccount>/<shareName>. The account is the first DNS label of the host name.
	account, _, _ := strings.Cut(hostName, ".")
	setKeyValueInMap(volumeContext, storageAccountField, account)
	setKeyValueInMap(volumeContext, protocolField, nfs)
	// The node accepts fsType only in lower case, and the parameter is not case sensitive for these volumes.
	if getValueInMap(volumeContext, fsTypeField) != "" {
		setKeyValueInMap(volumeContext, fsTypeField, nfs)
	}
	setKeyValueInMap(volumeContext, encryptInTransitField, strconv.FormatBool(opts.EncryptInTransit))
	// The node has no pvc and pv names to replace the templates of the folder name with.
	if opts.FolderName != "" {
		setKeyValueInMap(volumeContext, folderNameField, opts.FolderName)
	}
	return volumeContext
}

// deleteVolume deletes the file share that a volume handle names
func (d *fileSharesResourceProvider) deleteVolume(ctx context.Context, req *csi.DeleteVolumeRequest) (resp *csi.DeleteVolumeResponse, returnedErr error) {
	volumeID := req.GetVolumeId()
	if err := d.ValidateControllerServiceRequest(csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid delete volume request: %v", req)
	}

	// Differs from classic: a handle that does not parse returns InvalidArgument. Classic returns success, which
	// would let Kubernetes forget the volume while the file share stays in Azure.
	id, err := GetMFSFileShareInfo(volumeID)
	if err != nil {
		return nil, err
	}

	lock, err := d.acquireMFSShareLock(ctx, *id, volumeID)
	if err != nil {
		return nil, err
	}
	defer lock.Release()
	lockCtx := lock.Ctx()

	mc := newMFSMetricContext("controller_delete_volume").WithBasicVolumeInfo(id.ResourceGroup, id.SubscriptionID, d.Name)
	defer func() {
		mc.WithAdditionalVolumeInfo(VolumeID, volumeID).Observe(returnedErr == nil)
	}()

	client, err := d.getFileSharesRPClientForSub(id.SubscriptionID)
	if err != nil {
		return nil, err
	}
	snapshotClient, err := d.getFileSharesRPSnapshotClientForSub(id.SubscriptionID)
	if err != nil {
		return nil, err
	}
	if err := d.deleteMFSFileShare(lockCtx, client, snapshotClient, lock, *id); err != nil {
		if lockErr := checkMFSLockContext(lockCtx, volumeID); lockErr != nil {
			return nil, lockErr
		}
		return nil, err
	}
	return &csi.DeleteVolumeResponse{}, nil
}

// deleteMFSFileShare deletes the private endpoint of the file share, and then the file share, if the driver created
// them, and waits for each operation. A file share that does not exist counts as deleted. The private endpoint comes
// first, because the service refuses to delete a file share that has a private endpoint connection. With a snapshot
// client, a file share that has snapshots is not touched: see ensureNoMFSSnapshots.
func (d *fileSharesResourceProvider) deleteMFSFileShare(ctx context.Context, client filesharesrpclient.Interface, snapshotClient filesharesrpsnapshotclient.Interface, lock *mfsShareLock, id MFSVolumeID) error {
	share, err := client.Get(ctx, id.ResourceGroup, id.Name)
	if err != nil {
		if isMFSNotFound(err) {
			klog.V(2).Infof("file share(%s) does not exist, skip deleting", id)
			if lockErr := lock.VerifyHeld(ctx, id.String()); lockErr != nil {
				return lockErr
			}
			for snapName := range lock.PendingSnapshots() {
				lock.ClearPendingSnapshot(snapName)
			}
			// The file share can have been deleted outside the driver, and its private endpoint is then still there,
			// so the private endpoint is still looked for.
			return d.deleteMFSPrivateEndpoint(ctx, lock, id, nil)
		}
		return toMFSStatusError(err, id.String())
	}

	// Differs from classic: only a file share with the ownership tag is deleted. Classic deletes the file share
	// with no check. Legacy bare handles have no OwnerVolumeName, so only the tag key counts; dynamic handles carry
	// #<ownerVolumeName>, so a retried DeleteVolume does not delete a replacement share created for another PVC.
	owner, found := findMFSTag(share.Tags, mfsVolumeNameTag)
	if !found {
		return status.Errorf(codes.FailedPrecondition, "file share %s was not created by the driver for a PersistentVolume, so the driver does not delete it: set the reclaim policy of the PersistentVolume to Retain, or delete the file share", id)
	}
	if id.OwnerVolumeName != "" && owner != id.OwnerVolumeName {
		klog.V(2).Infof("file share(%s) belongs to volume %q, not %q; skipping delete", id, owner, id.OwnerVolumeName)
		return nil
	}

	if snapshotClient != nil {
		if err := reconcileMFSPendingSnapshots(ctx, snapshotClient, lock, id); err != nil {
			return err
		}
		shareGone, err := ensureNoMFSSnapshots(ctx, client, snapshotClient, id)
		if err != nil {
			return err
		}
		if shareGone {
			if lockErr := lock.VerifyHeld(ctx, id.String()); lockErr != nil {
				return lockErr
			}
			// The file share was deleted after the first read, and a file share with its name can be another one now,
			// so no delete follows. Only the private endpoint is left, as for a file share that is gone at the first read.
			klog.V(2).Infof("file share(%s) is gone, skip deleting", id)
			return d.deleteMFSPrivateEndpoint(ctx, lock, id, share)
		}
	}

	if lockErr := lock.VerifyHeld(ctx, id.String()); lockErr != nil {
		return lockErr
	}
	// Differs from classic: the private endpoint of the file share is deleted with the file share. Classic never
	// deletes a private endpoint, because one private endpoint serves every file share of a storage account.
	if err := d.deleteMFSPrivateEndpoint(ctx, lock, id, share); err != nil {
		return err
	}

	if lockErr := lock.VerifyHeld(ctx, id.String()); lockErr != nil {
		return lockErr
	}
	klog.V(2).Infof("begin to delete file share(%s)", id)
	start := time.Now()
	// The service returns 204 for a file share that is gone. ARM returns 404 only when the resource group is gone.
	if err := client.Delete(ctx, id.ResourceGroup, id.Name); err != nil {
		if !isMFSNotFound(err) {
			return toMFSStatusError(err, id.String())
		}
		klog.Warningf("DeleteFileShare(%s) failed with error(%v), return as success", id, err)
		return nil
	}
	klog.V(2).Infof("delete file share %s successfully in %s", id, time.Since(start).Round(time.Millisecond))
	return nil
}

// mfsSnapshotNamesInError is the number of snapshot names that the error of a blocked delete lists.
const mfsSnapshotNamesInError = 3

// ensureNoMFSSnapshots returns FailedPrecondition when the file share has snapshots, so that the delete changes
// nothing: the snapshots of a file share are deleted with it, and the CSI spec says that a driver whose snapshots do
// not outlive the volume must refuse the delete and leave the volume as it is. The sidecar retries the delete, which
// succeeds after the snapshots are deleted. A list that fails is an error and never means "no snapshots". A list that
// returns not found reports that the file share is gone only when a read of the file share says so too, because the 404
// of a later page names the URL of that page. The caller then sends no delete, because the file share it read is gone.
// Otherwise the delete is refused with Internal, with the reason of the second read, and retried.
//
// Differs from classic: classic deletes the file share and its snapshots with the management API, and fails with
// Internal through the data plane API, where the service refuses with ShareHasSnapshots. The service has no option to
// refuse the delete of a file share that has snapshots, so this is a read before the delete. A snapshot that
// CreateSnapshot adds in between is deleted with the file share, except that CreateSnapshot and DeleteVolume of one
// volume exclude each other through the volume lock.
func ensureNoMFSSnapshots(ctx context.Context, shareClient filesharesrpclient.Interface, snapshotClient filesharesrpsnapshotclient.Interface, id MFSVolumeID) (shareGone bool, err error) {
	snapshots, err := snapshotClient.List(ctx, id.ResourceGroup, id.Name)
	if err != nil {
		if !isMFSNotFound(err) {
			return false, toMFSStatusError(err, id.String())
		}
		_, getErr := shareClient.Get(ctx, id.ResourceGroup, id.Name)
		if getErr != nil && isMFSNotFound(getErr) {
			return true, nil
		}
		confirmation := "the file share still exists"
		if getErr != nil {
			confirmation = "the read of the file share failed: " + mfsErrorText(getErr)
		}
		return false, status.Errorf(codes.Internal, "the list of the snapshots returned not found, and the file share was not confirmed missing (%s), so the driver does not delete it: %s", confirmation, status.Convert(toMFSStatusError(err, id.String())).Message())
	}
	if len(snapshots) == 0 {
		return false, nil
	}

	var names []string
	for _, snapshot := range snapshots {
		if snapshot != nil && ptr.Deref(snapshot.Name, "") != "" {
			names = append(names, *snapshot.Name)
		}
	}
	sort.Strings(names)
	shown := names[:min(len(names), mfsSnapshotNamesInError)]
	listed := strings.Join(shown, ", ")
	if more := len(snapshots) - len(shown); more > 0 {
		if listed == "" {
			listed = fmt.Sprintf("%d with no name", more)
		} else {
			listed += fmt.Sprintf(" and %d more", more)
		}
	}
	klog.V(2).Infof("file share(%s) has %d snapshots, so it is not deleted: %s", id, len(snapshots), listed)
	return false, status.Errorf(codes.FailedPrecondition, "file share %s has snapshots (%s), so the driver does not delete it: delete these snapshots in Azure, or delete their VolumeSnapshots if the deletion policy is Delete, and the delete is retried", id, listed)
}

// controllerExpandVolume grows the file share that a volume handle names. The checks come in
// the order of the classic controllerExpandVolume, and there is no lock, as in classic.
func (d *fileSharesResourceProvider) controllerExpandVolume(ctx context.Context, req *csi.ControllerExpandVolumeRequest) (*csi.ControllerExpandVolumeResponse, error) {
	volumeID := req.GetVolumeId()

	capacityBytes := req.GetCapacityRange().GetRequiredBytes()
	if capacityBytes == 0 {
		return nil, status.Error(codes.InvalidArgument, "volume capacity range missing in request")
	}
	requestGiB := util.RoundUpGiB(capacityBytes)
	// Differs from classic: a size that does not fit in an int32 returns InvalidArgument. Classic converts the size
	// with no check, and a size that wraps can look smaller than the file share, so the call succeeds and grows nothing.
	if requestGiB > math.MaxInt32 {
		return nil, status.Errorf(codes.InvalidArgument, "volume size %d GiB is too large", requestGiB)
	}
	if err := d.ValidateControllerServiceRequest(csi.ControllerServiceCapability_RPC_EXPAND_VOLUME); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid expand volume request: %v", req)
	}

	id, err := GetMFSFileShareInfo(volumeID)
	if err != nil {
		return nil, err
	}

	mc := newMFSMetricContext("controller_expand_volume").WithBasicVolumeInfo(id.ResourceGroup, id.SubscriptionID, d.Name)
	isOperationSucceeded := false
	defer func() {
		mc.WithAdditionalVolumeInfo(VolumeID, volumeID).Observe(isOperationSucceeded)
	}()

	client, err := d.getFileSharesRPClientForSub(id.SubscriptionID)
	if err != nil {
		return nil, err
	}
	share, err := client.Get(ctx, id.ResourceGroup, id.Name)
	if err != nil {
		return nil, toMFSStatusError(err, id.String())
	}
	if err := checkMFSShareOwner(share, *id); err != nil {
		return nil, err
	}
	if share.Properties == nil {
		return nil, status.Errorf(codes.Internal, "file share %s has no properties", id)
	}

	// The service accepts a decrease and carries it out 24 hours later, so the driver never sends one. A request
	// for the current size or less succeeds with no update. Every file share has at least the 32 GiB minimum, so
	// this also covers a request below the minimum.
	// Differs from classic: the response has the size of the file share. Classic returns the size of the request.
	currentGiB := ptr.Deref(share.Properties.ProvisionedStorageGiB, 0)
	if int64(currentGiB) >= requestGiB {
		klog.Warningf("file share size(%dGi) is already greater or equal than requested size(%dGi), file share: %s", currentGiB, requestGiB, id)
		isOperationSucceeded = true
		klog.V(2).Infof("ControllerExpandVolume(%s) successfully, currentQuota: %d Gi", id, currentGiB)
		return &csi.ControllerExpandVolumeResponse{CapacityBytes: util.GiBToBytes(int64(currentGiB))}, nil
	}

	klog.V(2).Infof("begin to expand file share(%s) from %d GiB to %d GiB", id, currentGiB, requestGiB)
	start := time.Now()
	// The update has only the size, so that the IOPS and the throughput stay as they are.
	updated, err := client.Update(ctx, id.ResourceGroup, id.Name, armfileshares.FileShareUpdate{
		Properties: &armfileshares.FileShareUpdateProperties{ProvisionedStorageGiB: to.Ptr(int32(requestGiB))},
	})
	if err != nil {
		return nil, toMFSStatusError(err, id.String())
	}
	newGiB := int32(requestGiB)
	if updated != nil && updated.Properties != nil {
		newGiB = ptr.Deref(updated.Properties.ProvisionedStorageGiB, newGiB)
	}

	isOperationSucceeded = true
	klog.V(2).Infof("ControllerExpandVolume(%s) successfully in %s, currentQuota: %d Gi", id, time.Since(start).Round(time.Millisecond), newGiB)
	return &csi.ControllerExpandVolumeResponse{CapacityBytes: util.GiBToBytes(int64(newGiB))}, nil
}

// controllerModifyVolume changes the IOPS and the throughput of the file share that a volume handle names.
// It uses the classic parameter parser, so the parameter rules and messages are the same for both providers.
func (d *fileSharesResourceProvider) controllerModifyVolume(ctx context.Context, req *csi.ControllerModifyVolumeRequest) (*csi.ControllerModifyVolumeResponse, error) {
	volumeID := req.GetVolumeId()
	if err := d.ValidateControllerServiceRequest(csi.ControllerServiceCapability_RPC_MODIFY_VOLUME); err != nil {
		return nil, err
	}

	id, err := GetMFSFileShareInfo(volumeID)
	if err != nil {
		return nil, err
	}

	mutableParams := req.GetMutableParameters()
	if len(mutableParams) == 0 {
		klog.V(2).Infof("ControllerModifyVolume(%s) succeeded with no mutable parameters", volumeID)
		return &csi.ControllerModifyVolumeResponse{}, nil
	}

	provisionedIops, provisionedBandwidthMibps, err := parseModifyVolumeParameters(mutableParams)
	if err != nil {
		return nil, err
	}

	mc := newMFSMetricContext("controller_modify_volume").WithBasicVolumeInfo(id.ResourceGroup, id.SubscriptionID, d.Name)
	isOperationSucceeded := false
	defer func() {
		mc.WithAdditionalVolumeInfo(VolumeID, volumeID).Observe(isOperationSucceeded)
	}()

	client, err := d.getFileSharesRPClientForSub(id.SubscriptionID)
	if err != nil {
		return nil, err
	}

	if id.OwnerVolumeName != "" {
		share, err := client.Get(ctx, id.ResourceGroup, id.Name)
		if err != nil {
			return nil, toMFSStatusError(err, id.String())
		}
		if err := checkMFSShareOwner(share, *id); err != nil {
			return nil, err
		}
	}

	klog.V(2).Infof("ControllerModifyVolume: volumeID(%s) provisionedIOPS(%s) provisionedBandwidth(%s)",
		volumeID, optionalInt32String(provisionedIops), optionalInt32String(provisionedBandwidthMibps))
	start := time.Now()
	// The update has only the values that the request sets. A value that the request does not set is not sent, so the
	// service keeps the other value and the size.
	// Differs from classic: classic reads the whole file share and writes all of it back.
	if _, err = client.Update(ctx, id.ResourceGroup, id.Name, armfileshares.FileShareUpdate{
		Properties: &armfileshares.FileShareUpdateProperties{
			ProvisionedIOPerSec:            provisionedIops,
			ProvisionedThroughputMiBPerSec: provisionedBandwidthMibps,
		},
	}); err != nil {
		if isMFSDowngradeNotAllowed(err) {
			return nil, toMFSDowngradeError(ctx, client, *id, err, provisionedIops, provisionedBandwidthMibps)
		}
		return nil, toMFSStatusError(err, id.String())
	}

	isOperationSucceeded = true
	klog.V(2).Infof("ControllerModifyVolume(%s) succeeded in %s", volumeID, time.Since(start).Round(time.Millisecond))
	return &csi.ControllerModifyVolumeResponse{}, nil
}

// toMFSDowngradeError returns the error for a decrease that is too soon, with the time at which the decrease is
// allowed. It reads the file share for the time. The update fails as a whole, and the service names only one
// property, so the time is the latest one of the properties that the request lowers. When the file share gives
// no usable time, the error is the one of toMFSStatusError, with no time.
func toMFSDowngradeError(ctx context.Context, client filesharesrpclient.Interface, id MFSVolumeID, updateErr error, provisionedIops, provisionedBandwidthMibps *int32) error {
	plainErr := toMFSStatusError(updateErr, id.String())
	share, err := client.Get(ctx, id.ResourceGroup, id.Name)
	if err != nil || share == nil || share.Properties == nil {
		klog.Warningf("file share(%s) cannot be read to get the time of the next decrease: %v", id, err)
		return plainErr
	}

	now := time.Now()
	var latest time.Time
	for _, property := range []struct {
		requested, current *int32
		allowedAt          *time.Time
	}{
		{provisionedIops, share.Properties.ProvisionedIOPerSec, share.Properties.ProvisionedIOPerSecNextAllowedDowngrade},
		{provisionedBandwidthMibps, share.Properties.ProvisionedThroughputMiBPerSec, share.Properties.ProvisionedThroughputNextAllowedDowngrade},
	} {
		// A property is blocked if the request sets it, its next allowed time is in the future, and the request
		// lowers it. A current value that the file share does not report counts as lowered.
		if property.requested == nil || property.allowedAt == nil || !property.allowedAt.After(now) ||
			(property.current != nil && *property.requested >= *property.current) {
			continue
		}
		if property.allowedAt.After(latest) {
			latest = *property.allowedAt
		}
	}
	if latest.IsZero() {
		return plainErr
	}
	return newMFSDowngradeNotAllowedError(updateErr, id.String(), latest)
}

// optionalInt32String returns the value, or "unset" for a value that is not set. The logs use it to show the value.
func optionalInt32String(value *int32) string {
	if value == nil {
		return "unset"
	}
	return strconv.Itoa(int(*value))
}

// validateVolumeCapabilities confirms the requested capabilities for the file share that a volume handle names
func (d *fileSharesResourceProvider) validateVolumeCapabilities(ctx context.Context, req *csi.ValidateVolumeCapabilitiesRequest) (*csi.ValidateVolumeCapabilitiesResponse, error) {
	volumeID := req.GetVolumeId()
	volCaps := req.GetVolumeCapabilities()
	if len(volCaps) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Volume capabilities not provided")
	}

	id, err := GetMFSFileShareInfo(volumeID)
	if err != nil {
		return nil, err
	}

	client, err := d.getFileSharesRPClientForSub(id.SubscriptionID)
	if err != nil {
		return nil, err
	}
	// Only the existence (and owner match for suffixed handles) of the file share counts, as in classic.
	share, err := client.Get(ctx, id.ResourceGroup, id.Name)
	if err != nil {
		return nil, toMFSStatusError(err, id.String())
	}
	if err := checkMFSShareOwner(share, *id); err != nil {
		return nil, err
	}

	// Differs from classic: the capabilities are checked, and the response confirms all of them or none of them,
	// as the CSI spec requires. Classic confirms the capabilities with no check.
	if err := isValidVolumeCapabilities(volCaps); err != nil {
		return &csi.ValidateVolumeCapabilitiesResponse{Message: err.Error()}, nil
	}
	return &csi.ValidateVolumeCapabilitiesResponse{Confirmed: &csi.ValidateVolumeCapabilitiesResponse_Confirmed{VolumeCapabilities: volCaps}}, nil
}

// parseMFSSnapshotParameters returns the metadata of a snapshot from the parameters of a CreateSnapshot request. It
// follows the loop of the classic createSnapshot, with the same messages for a parameter that is not known and for
// metadata that is not valid. The result is nil when there is no metadata.
func parseMFSSnapshotParameters(parameters map[string]string) (map[string]*string, error) {
	var metadata map[string]*string
	hasMetadata := false
	for k, v := range parameters {
		switch strings.ToLower(k) {
		case useDataPlaneAPIField:
			// Differs from classic: the parameter is rejected for every value. Classic accepts it, and also uses the
			// data plane when the request has secrets. Microsoft.FileShares is managed through Azure Resource Manager
			// only, so the secrets of the request are not used either.
			return nil, status.Errorf(codes.InvalidArgument, "parameter %q is not supported for a %s volume: %s manages snapshots through Azure Resource Manager only, remove the parameter",
				k, microsoftFileShares, microsoftFileShares)
		case metadataField:
			// Differs from classic: two spellings of the parameter are an error. Classic keeps the one that the map
			// iteration visits last, so the same request can send different metadata.
			if hasMetadata {
				return nil, status.Errorf(codes.InvalidArgument, "the parameter %s is set more than once, in different spellings: keep one", metadataField)
			}
			hasMetadata = true
			// Differs from classic: the key "initiator" is not reserved. Classic keeps the snapshot name in that
			// key, and the snapshot of this provider has its name in its resource ID.
			pairs, err := ConvertTagsToMap(v, "")
			if err != nil {
				return nil, status.Errorf(codes.InvalidArgument, "invalid %s in snapshot storage class: %v", metadataField, err)
			}
			if len(pairs) > 0 {
				metadata = make(map[string]*string, len(pairs))
				for key, value := range pairs {
					metadata[key] = to.Ptr(value)
				}
			}
		default:
			return nil, status.Errorf(codes.InvalidArgument, "invalid parameter %q in storage class", k)
		}
	}
	return metadata, nil
}

// newMFSSnapshotID returns the ID of the snapshot with this name in the file share. A name that the snapshot ID
// parser does not accept returns InvalidArgument before any call. The service does not check the name, and the ARM
// client cleans the path of its request, so a snapshot named ".." would send the PUT to the file share itself.
// Such a snapshot could not be deleted either, because the parser rejects its ID.
//
// Differs from classic: the snapshot ID is the resource ID of the snapshot, which has the name of the request.
// Classic keeps the name in the metadata key "initiator", so any name works, and its ID is
// <volume>#<snapshot time>#<subscription>.
func newMFSSnapshotID(share MFSVolumeID, name string) (*MFSSnapshotID, error) {
	id := MFSSnapshotID{Share: share, Snapshot: name}
	if _, err := GetMFSInfoFromSnapshotID(id.String()); err != nil {
		return nil, status.Errorf(codes.InvalidArgument,
			`snapshot name %q is not valid for a %s snapshot: use one name that is not "." or "..", has no "/" or "#", and has no spaces at either end`, name, microsoftFileShares)
	}
	return &id, nil
}

// createSnapshot creates a snapshot of the file share that the source volume handle names, or
// returns the snapshot of this name when the file share has it already. The steps follow the classic createSnapshot:
// check the request, parse the parameters, start the metric, look for the snapshot, create it, and return it. As in
// classic, there is no check of the driver capabilities. A second create of the same name that another driver process
// sends at the same time ends with one snapshot in the file share, because the service keeps one snapshot for a name
// within a file share.
//
// The snapshot ID is the resource ID of the snapshot. The initiator of the snapshot is the volume handle: the driver
// does not know the resource ID of the AKS cluster, and the service does not accept another value for the same
// snapshot later, so the value must not change.
//
// The size is the size of the file share when this call reads it, for a new snapshot and for one that exists. The
// snapshot has no size of its own, so a retry after the file share was resized returns the new size.
// Differs from classic: classic reads the size of the snapshot, and uses the quota of the file share only when that
// size is 0.
func (d *fileSharesResourceProvider) createSnapshot(ctx context.Context, req *csi.CreateSnapshotRequest) (resp *csi.CreateSnapshotResponse, returnedErr error) {
	sourceVolumeID := req.GetSourceVolumeId()
	snapshotName := req.GetName()
	if len(snapshotName) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Snapshot name must be provided")
	}

	// Differs from classic: a source volume handle that does not parse returns InvalidArgument. Classic returns Internal.
	shareID, err := GetMFSFileShareInfo(sourceVolumeID)
	if err != nil {
		return nil, err
	}
	metadata, err := parseMFSSnapshotParameters(req.GetParameters())
	if err != nil {
		return nil, err
	}
	snapshotID, err := newMFSSnapshotID(*shareID, snapshotName)
	if err != nil {
		return nil, err
	}

	// Differs from classic: CreateSnapshot and DeleteVolume of one volume exclude each other across controller
	// replicas (via Kubernetes Lease when kubeClient is configured) and within one process (via d.volumeLocks), so a
	// delete cannot pass its check for snapshots while this call adds one. The loser returns Aborted, and the sidecar
	// retries. Two creates of one volume exclude each other too.
	lock, err := d.acquireMFSShareLock(ctx, *shareID, sourceVolumeID)
	if err != nil {
		return nil, err
	}
	defer lock.Release()
	lockCtx := lock.Ctx()

	mc := newMFSMetricContext("controller_create_snapshot").WithBasicVolumeInfo(shareID.ResourceGroup, shareID.SubscriptionID, d.Name)
	defer func() {
		mc.WithAdditionalVolumeInfo(SourceResourceID, sourceVolumeID, SnapshotName, snapshotName).Observe(returnedErr == nil)
	}()

	// The file share is read first. A 404 for the snapshot cannot tell a file share that does not exist from a snapshot
	// that does not, and the size of the snapshot comes from the file share.
	// Differs from classic: a source volume that does not exist returns NotFound, and each error has its own gRPC
	// code. Classic returns Internal for these errors, and it lists the file shares of the account, and not the one
	// snapshot, to find a snapshot of this name.
	shareClient, err := d.getFileSharesRPClientForSub(shareID.SubscriptionID)
	if err != nil {
		return nil, err
	}
	share, err := shareClient.Get(lockCtx, shareID.ResourceGroup, shareID.Name)
	if err != nil {
		if lockErr := checkMFSLockContext(lockCtx, sourceVolumeID); lockErr != nil {
			return nil, lockErr
		}
		return nil, toMFSStatusError(err, shareID.String())
	}
	if err := checkMFSShareOwner(share, *shareID); err != nil {
		return nil, err
	}
	if share == nil || share.Properties == nil {
		return nil, status.Errorf(codes.Internal, "file share %s has no properties", shareID)
	}
	// A size of 0 means that the size is not known, in the CSI spec.
	sizeBytes := util.GiBToBytes(int64(ptr.Deref(share.Properties.ProvisionedStorageGiB, 0)))

	snapshotClient, err := d.getFileSharesRPSnapshotClientForSub(shareID.SubscriptionID)
	if err != nil {
		return nil, err
	}
	// Only a missing snapshot leads to a create. A read that returns no error returns the snapshot, and a result that
	// is empty is an error of the response, so that no PUT follows a read that did not say 404.
	snapshot, err := snapshotClient.Get(lockCtx, shareID.ResourceGroup, shareID.Name, snapshotName)
	if err == nil {
		klog.V(2).Infof("snapshot(%s) already exists", snapshotID)
		lock.ClearPendingSnapshot(snapshotName)
		return newMFSCreateSnapshotResponse(snapshot, *snapshotID, sourceVolumeID, sizeBytes)
	}
	if !isMFSNotFound(err) {
		if lockErr := checkMFSLockContext(lockCtx, sourceVolumeID); lockErr != nil {
			return nil, lockErr
		}
		return nil, toMFSStatusError(err, snapshotID.String())
	}

	if lockErr := checkMFSLockContext(lockCtx, sourceVolumeID); lockErr != nil {
		return nil, lockErr
	}
	existingPending, wasPending := lock.PendingSnapshot(snapshotName)
	if wasPending && existingPending.ResumeToken != "" {
		klog.V(2).Infof("resuming pending snapshot(%s)", snapshotID)
		snapshot, resumeErr := snapshotClient.ResumeCreateOrUpdate(lockCtx, shareID.ResourceGroup, existingPending.ResumeToken)
		if resumeErr == nil {
			lock.ClearPendingSnapshot(snapshotName)
			return newMFSCreateSnapshotResponse(snapshot, *snapshotID, sourceVolumeID, sizeBytes)
		}
		if lockErr := checkMFSLockContext(lockCtx, sourceVolumeID); lockErr != nil {
			return nil, lockErr
		}
		if isTerminalSnapshotLROFailure(resumeErr) {
			lock.ClearPendingSnapshot(snapshotName)
			return nil, toMFSStatusError(resumeErr, snapshotID.String())
		}
		if !isExpiredOrMissingResumeTokenError(resumeErr) {
			return nil, toMFSStatusError(resumeErr, snapshotID.String())
		}
		klog.Warningf("resume token for snapshot(%s) is no longer valid (%v); re-submitting PUT", snapshotID, resumeErr)
	}

	recordedAt := mfsLockNow()
	if wasPending && !existingPending.RecordedAt.IsZero() {
		recordedAt = existingPending.RecordedAt
	}
	if !wasPending {
		if err := lock.PersistPendingSnapshot(lockCtx, snapshotName, mfsPendingSnapshot{RecordedAt: recordedAt}, sourceVolumeID); err != nil {
			return nil, err
		}
	}
	klog.V(2).Infof("begin to create snapshot(%s)", snapshotID)
	start := time.Now()
	// Differs from classic: the driver does not switch to the data plane when ARM throttles. The error is Unavailable,
	// and the sidecar tries again.
	snapshot, resumeToken, err := snapshotClient.BeginCreateOrUpdate(lockCtx, shareID.ResourceGroup, shareID.Name, snapshotName, armfileshares.FileShareSnapshot{
		Properties: &armfileshares.FileShareSnapshotProperties{InitiatorID: to.Ptr(shareID.String()), Metadata: metadata},
	})
	if err != nil {
		if lockErr := checkMFSLockContext(lockCtx, sourceVolumeID); lockErr != nil {
			return nil, lockErr
		}
		if !wasPending && isDefinitiveSnapshotSubmitError(lockCtx, err) {
			lock.ClearPendingSnapshot(snapshotName)
		}
		return nil, toMFSStatusError(err, snapshotID.String())
	}
	if resumeToken != "" {
		if err := lock.PersistPendingSnapshot(lockCtx, snapshotName, mfsPendingSnapshot{
			RecordedAt:  recordedAt,
			ResumeToken: resumeToken,
		}, sourceVolumeID); err != nil {
			return nil, err
		}
		snapshot, err = snapshotClient.ResumeCreateOrUpdate(lockCtx, shareID.ResourceGroup, resumeToken)
		if err != nil {
			if lockErr := checkMFSLockContext(lockCtx, sourceVolumeID); lockErr != nil {
				return nil, lockErr
			}
			if isTerminalSnapshotLROFailure(err) {
				lock.ClearPendingSnapshot(snapshotName)
			}
			return nil, toMFSStatusError(err, snapshotID.String())
		}
	}
	lock.ClearPendingSnapshot(snapshotName)
	klog.V(2).Infof("created snapshot %s in %s", snapshotID, time.Since(start).Round(time.Millisecond))
	return newMFSCreateSnapshotResponse(snapshot, *snapshotID, sourceVolumeID, sizeBytes)
}

// checkMFSShareOwner verifies that share carries mfsVolumeNameTag == id.OwnerVolumeName when id is an owned
// dynamic handle, returning codes.NotFound on mismatch or missing tag. Legacy bare handles (OwnerVolumeName == "")
// are allowed without a tag check.
func checkMFSShareOwner(share *armfileshares.FileShare, id MFSVolumeID) error {
	if id.OwnerVolumeName == "" {
		return nil
	}
	if share == nil {
		return status.Errorf(codes.Internal, "file share %s has no properties", id)
	}
	owner, found := findMFSTag(share.Tags, mfsVolumeNameTag)
	if !found {
		return status.Errorf(codes.NotFound, "file share %s has no ownership tag for volume %q", id, id.OwnerVolumeName)
	}
	if owner != id.OwnerVolumeName {
		return status.Errorf(codes.NotFound, "file share %s belongs to volume %q, not %q", id, owner, id.OwnerVolumeName)
	}
	return nil
}

var mfsPendingSnapshotResumeTimeout = 10 * time.Second

// isDefinitiveSnapshotSubmitError reports whether an error from BeginCreateOrUpdate (initial PUT,
// before any 202 Accepted LRO exists) proves the snapshot create was rejected by ARM.
func isDefinitiveSnapshotSubmitError(ctx context.Context, err error) bool {
	if ctx.Err() != nil ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, retryrepectthrottled.ErrTooManyRequest) {
		return false
	}
	var respErr *azcore.ResponseError
	if !errors.As(err, &respErr) {
		return false
	}
	return respErr.StatusCode >= 400 && respErr.StatusCode < 500 &&
		respErr.StatusCode != 408 && respErr.StatusCode != 429
}

// isTerminalSnapshotLROFailure reports whether an error from ResumeCreateOrUpdate represents a
// terminal LRO Failed/Canceled outcome (azcore surfaces the 2xx async-op poll response as ResponseError).
func isTerminalSnapshotLROFailure(err error) bool {
	var respErr *azcore.ResponseError
	if !errors.As(err, &respErr) {
		return false
	}
	return respErr.StatusCode >= 200 && respErr.StatusCode < 300
}

// isExpiredOrMissingResumeTokenError reports whether polling an LRO resume token failed because the
// operation URL expired or is no longer recognized by ARM (400/404/410), so callers can fall back
// to token-less handling instead of wedging on the stale token.
func isExpiredOrMissingResumeTokenError(err error) bool {
	var respErr *azcore.ResponseError
	if !errors.As(err, &respErr) {
		return false
	}
	return respErr.StatusCode == http.StatusBadRequest ||
		respErr.StatusCode == http.StatusNotFound ||
		respErr.StatusCode == http.StatusGone
}

func reconcileMFSPendingSnapshots(ctx context.Context, snapshotClient filesharesrpsnapshotclient.Interface, lock *mfsShareLock, id MFSVolumeID) error {
	pending := lock.PendingSnapshots()
	if len(pending) == 0 {
		return nil
	}
	for _, snapName := range slices.Sorted(maps.Keys(pending)) {
		entry := pending[snapName]
		_, err := snapshotClient.Get(ctx, id.ResourceGroup, id.Name, snapName)
		if err == nil {
			return status.Errorf(codes.FailedPrecondition, "cannot delete file share %s because it has snapshot %q: delete the snapshot first", id, snapName)
		}
		if isMFSNotFound(err) {
			if entry.ResumeToken != "" {
				pollCtx, cancel := context.WithTimeout(ctx, mfsPendingSnapshotResumeTimeout)
				_, resumeErr := snapshotClient.ResumeCreateOrUpdate(pollCtx, id.ResourceGroup, entry.ResumeToken)
				cancel()
				if resumeErr == nil {
					return status.Errorf(codes.FailedPrecondition, "cannot delete file share %s because it has snapshot %q: delete the snapshot first", id, snapName)
				}
				if lockErr := checkMFSLockContext(ctx, id.String()); lockErr != nil {
					return lockErr
				}
				if isTerminalSnapshotLROFailure(resumeErr) {
					lock.ClearPendingSnapshot(snapName)
					continue
				}
			}
			return status.Errorf(codes.FailedPrecondition, "cannot delete file share %s because snapshot %q has an unresolved create outcome: retry CreateSnapshot or run DeleteSnapshot to resolve it", id, snapName)
		}
		if lockErr := checkMFSLockContext(ctx, id.String()); lockErr != nil {
			return lockErr
		}
		return toMFSStatusError(err, id.String())
	}
	return nil
}

// newMFSCreateSnapshotResponse returns the response for a snapshot. The creation time is its snapshot time, and it
// must be a time that a protobuf timestamp can hold: the service writes seven fractional digits, and Go also parses
// a year that protobuf does not. A snapshot with no usable snapshot time returns an error. A snapshot that a create
// returned exists then, and the next call returns it if the service gives it a usable time by then.
func newMFSCreateSnapshotResponse(snapshot *armfileshares.FileShareSnapshot, id MFSSnapshotID, sourceVolumeID string, sizeBytes int64) (*csi.CreateSnapshotResponse, error) {
	if snapshot == nil || snapshot.Properties == nil || snapshot.Properties.SnapshotTime == nil {
		return nil, status.Errorf(codes.Internal, "snapshot %s has no snapshot time", id)
	}
	creationTime, err := time.Parse(time.RFC3339Nano, *snapshot.Properties.SnapshotTime)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "snapshot %s has a snapshot time that is not valid: %v", id, err)
	}
	timestamp := timestamppb.New(creationTime)
	// The message does not repeat the error of the protobuf library, which spells its prefix with a no-break space.
	if timestamp.CheckValid() != nil {
		return nil, status.Errorf(codes.Internal, "snapshot %s has a snapshot time that is not valid: %s is outside the range from 0001-01-01 to 9999-12-31", id, *snapshot.Properties.SnapshotTime)
	}
	return &csi.CreateSnapshotResponse{
		Snapshot: &csi.Snapshot{
			SizeBytes:      sizeBytes,
			SnapshotId:     id.String(),
			SourceVolumeId: sourceVolumeID,
			CreationTime:   timestamp,
			// The snapshot is ready when the create ends.
			ReadyToUse: true,
		},
	}, nil
}

// deleteSnapshot deletes the snapshot of a file share that a snapshot ID names, and waits for the
// delete. A snapshot that does not exist counts as deleted. It acquires the per-share lock so a
// confirmed deletion can safely clear any pending-snapshot marker on the share's Lease.
//
// Differs from classic: the secrets of the request are not used. Classic deletes the snapshot through the data plane
// when the request has secrets, and a file share of this provider has no account key for that.
func (d *fileSharesResourceProvider) deleteSnapshot(ctx context.Context, req *csi.DeleteSnapshotRequest) (resp *csi.DeleteSnapshotResponse, returnedErr error) {
	snapshotID := req.GetSnapshotId()

	// Differs from classic: a snapshot ID that does not parse returns InvalidArgument. Classic returns success, which
	// would let Kubernetes forget the snapshot while it stays in Azure, and is billed.
	id, err := GetMFSInfoFromSnapshotID(snapshotID)
	if err != nil {
		return nil, err
	}

	lock, err := d.acquireMFSShareLock(ctx, id.Share, snapshotID)
	if err != nil {
		return nil, err
	}
	defer lock.Release()
	lockCtx := lock.Ctx()

	mc := newMFSMetricContext("controller_delete_snapshot").WithBasicVolumeInfo(id.Share.ResourceGroup, id.Share.SubscriptionID, d.Name)
	// Differs from classic: a snapshot that does not exist counts as a success of the operation. Classic records it as a failure.
	defer func() {
		mc.WithAdditionalVolumeInfo(SnapshotID, snapshotID).Observe(returnedErr == nil)
	}()

	client, err := d.getFileSharesRPSnapshotClientForSub(id.Share.SubscriptionID)
	if err != nil {
		return nil, err
	}

	pendingEntry, wasPending := lock.PendingSnapshot(id.Snapshot)
	lroFailed := false
	if wasPending && pendingEntry.ResumeToken != "" {
		_, resumeErr := client.ResumeCreateOrUpdate(lockCtx, id.Share.ResourceGroup, pendingEntry.ResumeToken)
		if resumeErr != nil {
			if lockErr := checkMFSLockContext(lockCtx, snapshotID); lockErr != nil {
				return nil, lockErr
			}
			if isTerminalSnapshotLROFailure(resumeErr) {
				lroFailed = true
			} else if isExpiredOrMissingResumeTokenError(resumeErr) {
				klog.Warningf("resume token for snapshot(%s) is no longer valid (%v); falling back to Delete", id, resumeErr)
				pendingEntry.ResumeToken = ""
			} else {
				return nil, toMFSStatusError(resumeErr, snapshotID)
			}
		}
	}

	if lockErr := lock.VerifyHeld(lockCtx, snapshotID); lockErr != nil {
		return nil, lockErr
	}
	klog.V(2).Infof("begin to delete snapshot(%s)", id)
	start := time.Now()
	// The service ends the delete of a snapshot that does not exist with success. A 404 means that the file share or its
	// resource group does not exist, or that the file share is not provisioned yet, so there is no snapshot to delete.
	// Differs from classic: a 404 that isMFSNotFound accepts is success, and each other ARM error has its own gRPC code.
	// Classic matches the text ShareSnapshotNotFound for success and returns Internal for every other error.
	if err := client.Delete(lockCtx, id.Share.ResourceGroup, id.Share.Name, id.Snapshot); err != nil {
		if lockErr := checkMFSLockContext(lockCtx, snapshotID); lockErr != nil {
			return nil, lockErr
		}
		if !isMFSNotFound(err) {
			return nil, toMFSStatusError(err, id.String())
		}
		if wasPending && pendingEntry.ResumeToken == "" && !lroFailed {
			// If the share itself is gone (404), the pending create cannot materialize; otherwise keep the marker.
			shareGone := false
			if shareClient, shareClientErr := d.getFileSharesRPClientForSub(id.Share.SubscriptionID); shareClientErr == nil {
				if _, shareErr := shareClient.Get(lockCtx, id.Share.ResourceGroup, id.Share.Name); isMFSNotFound(shareErr) {
					shareGone = true
				} else if lockErr := checkMFSLockContext(lockCtx, snapshotID); lockErr != nil {
					return nil, lockErr
				}
			}
			if !shareGone {
				return nil, status.Errorf(codes.Aborted, "snapshot %s has an unresolved create without an operation token; retry delete after create settles", snapshotID)
			}
		}
		klog.Warningf("DeleteSnapshot(%s) failed with error(%v), return as success", id, err)
	} else {
		klog.V(2).Infof("delete snapshot %s successfully in %s", id, time.Since(start).Round(time.Millisecond))
	}
	if err := lock.PersistClearPendingSnapshot(lockCtx, id.Snapshot, snapshotID); err != nil {
		return nil, err
	}
	return &csi.DeleteSnapshotResponse{}, nil
}
