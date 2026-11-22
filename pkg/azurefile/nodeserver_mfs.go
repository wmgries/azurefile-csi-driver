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
	"maps"
	"runtime"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/fileshares/armfileshares"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"

	csiMetrics "sigs.k8s.io/azurefile-csi-driver/pkg/metrics"
)

// hasClassicMountKeys returns true when the volume context has the three keys that the classic NFS mount needs:
// server, shareName, and storageAccount.
func hasClassicMountKeys(volumeContext map[string]string) bool {
	return getValueInMap(volumeContext, serverNameField) != "" &&
		getValueInMap(volumeContext, shareNameField) != "" &&
		getValueInMap(volumeContext, storageAccountField) != ""
}

// getNodeStageContext returns the volume context that the classic mount code of NodeStageVolume reads, and counts an
// error as a failed node_stage_volume. The metric context of NodeStageVolume starts after this step, as in classic,
// where this step cannot fail. Differs from classic: for a Microsoft.FileShares volume the step can fail, for example
// when the provider reads the file share from ARM and the identity of the node has no role, and a volume that cannot
// be staged must show in the metric. A classic volume gets its context back with no error, so it adds no observation.
func (d *Driver) getNodeStageContext(ctx context.Context, volumeID string, volumeContext map[string]string) (map[string]string, error) {
	mc := csiMetrics.NewCSIMetricContext("node_stage_volume").WithBasicVolumeInfo(d.cloud.ResourceGroup, "", d.Name).WithResourceProvider(metricResourceProvider(volumeID))
	stageContext, err := d.getResourceProvider(volumeID).getNodeStageVolumeContext(ctx, volumeID, volumeContext)
	// The classic mount code takes the account name from the volume handle, which an MFS handle cannot give. A volume
	// that has server, shareName, and storageAccount in its context does not need the handle, so it mounts through the
	// classic path. With the Microsoft.FileShares option on, the context has the three keys here, so this check is for
	// the option off.
	if err == nil && isMFSResourceID(volumeID) && !hasClassicMountKeys(stageContext) {
		err = newMFSNotEnabledError(volumeHandleKind, volumeID)
	}
	if err != nil {
		mc.WithAdditionalVolumeInfo(VolumeID, volumeID).Observe(false)
		return nil, err
	}
	return stageContext, nil
}

// getNodeStageVolumeContext returns the volume context that the classic NFS mount code of NodeStageVolume reads for a
// Microsoft.FileShares volume: protocol, server, shareName, storageAccount, and encryptInTransit. The mount source is
// <server>:/<storageAccount>/<shareName>. A static volume that sets neither server nor shareName makes one read of the
// file share, with the identity of the node. It returns a new map, except for a volume that needs no change.
func (d *fileSharesResourceProvider) getNodeStageVolumeContext(ctx context.Context, volumeID string, volumeContext map[string]string) (map[string]string, error) {
	// Differs from classic: the node returns an error on Windows. Classic has no check for NFS, and the mount fails with
	// an error that does not name the cause.
	if runtime.GOOS == "windows" {
		return nil, status.Errorf(codes.InvalidArgument, "%s volumes use NFS, which Windows nodes do not support: schedule the pod on a Linux node", microsoftFileShares)
	}

	// A volume that has the three keys needs no change, and its handle is not parsed. A dynamic volume has them,
	// because CreateVolume writes them. So does a static PV that mounted a file share through the classic path before
	// MFS support, and the handle of that PV can have a suffix.
	if hasClassicMountKeys(volumeContext) {
		return volumeContext, nil
	}

	id, err := GetMFSFileShareInfo(volumeID)
	if err != nil {
		return nil, err
	}

	// Differs from classic: the node rejects a folderName with createFolderIfNotExist. The classic node fetches an
	// account key and creates the folder with FileREST. MFS supports neither, so the mount would fail later with an
	// error about a storage account that does not exist. Remove this check, and the createFolderIfNotExist entry of
	// mfsUnsupportedParameters, when MFS supports FileREST and OAuth.
	if strings.EqualFold(getValueInMap(volumeContext, createFolderIfNotExistField), trueValue) && getValueInMap(volumeContext, folderNameField) != "" {
		return nil, status.Errorf(codes.InvalidArgument, `volume attribute "createFolderIfNotExist" is not supported for a %s volume: %s, remove the attribute, and create the folder from a pod that mounts the file share`, microsoftFileShares, mfsCreateFolderReason)
	}

	// The handle has the subscription and the resource group. An empty value counts as unset, as on the classic node.
	for _, attribute := range []struct{ field, name, handleValue string }{
		{subscriptionIDField, "subscriptionID", id.SubscriptionID},
		{resourceGroupField, "resourceGroup", id.ResourceGroup},
	} {
		if value := getValueInMap(volumeContext, attribute.field); value != "" && !strings.EqualFold(value, attribute.handleValue) {
			return nil, status.Errorf(codes.InvalidArgument, "volume attribute %q is %q, but the volume handle has %q: the volume handle has the subscription and resource group, remove the attribute, or set it to the handle's value", attribute.name, value, attribute.handleValue)
		}
	}

	// Differs from classic: the values are not case sensitive, as in the parser of the controller. The code below writes
	// the lower case spelling, because the classic code of NodeStageVolume compares them as they are.
	for _, attribute := range []struct{ field, name string }{{protocolField, "protocol"}, {fsTypeField, "fsType"}} {
		if value := getValueInMap(volumeContext, attribute.field); value != "" && !strings.EqualFold(value, nfs) {
			return nil, status.Errorf(codes.InvalidArgument, "volume attribute %q is %q: %s supports NFS only, set it to %q, or remove it", attribute.name, value, microsoftFileShares, nfs)
		}
	}

	// Differs from classic: the node needs both keys or neither. Classic takes a missing shareName from the handle, and
	// the MFS handle has no mount name.
	server, shareName := getValueInMap(volumeContext, serverNameField), getValueInMap(volumeContext, shareNameField)
	if (server == "") != (shareName == "") {
		return nil, status.Errorf(codes.InvalidArgument, "volume attributes server and shareName must be set together for a %s volume: set both, or remove both to read them from the file share", microsoftFileShares)
	}
	// Differs from classic: the node reads the host name and the mount name from the file share, because an MFS handle has
	// neither. A classic handle has the account and the share, so the classic node makes no ARM call for an NFS mount,
	// except to get an account key when createFolderIfNotExist has a folderName.
	if server == "" {
		if server, shareName, err = d.readMFSMountNames(ctx, id); err != nil {
			return nil, err
		}
	}

	nodeContext := make(map[string]string, len(volumeContext)+5)
	maps.Copy(nodeContext, volumeContext)
	// Differs from classic: encryption in transit is on by default, and an empty value counts as unset. Classic
	// defaults to false. The value is written under one key, so that the classic code does not read an empty copy.
	encryptInTransit := getValueInMap(volumeContext, encryptInTransitField)
	if encryptInTransit == "" {
		encryptInTransit = trueValue
	}
	setKeyValueInMap(nodeContext, encryptInTransitField, encryptInTransit)
	setKeyValueInMap(nodeContext, protocolField, nfs)
	if getValueInMap(volumeContext, fsTypeField) != "" {
		setKeyValueInMap(nodeContext, fsTypeField, nfs)
	}
	setKeyValueInMap(nodeContext, serverNameField, server)
	setKeyValueInMap(nodeContext, shareNameField, shareName)
	// The account is the first label of the host name, with or without a DNS zone. The code does not check the domain,
	// so that a new cloud needs no change.
	account, _, _ := strings.Cut(server, ".")
	setKeyValueInMap(nodeContext, storageAccountField, account)
	return nodeContext, nil
}

// readMFSMountNames returns the host name and the mount name of the file share that a handle names. It reads the file
// share with the identity of the node.
func (d *fileSharesResourceProvider) readMFSMountNames(ctx context.Context, id *MFSVolumeID) (hostName, mountName string, err error) {
	client, err := d.getFileSharesRPClientForSub(id.SubscriptionID)
	if err != nil {
		return "", "", err
	}
	share, err := client.Get(ctx, id.ResourceGroup, id.Name)
	if err != nil {
		return "", "", d.toMFSNodeReadError(err, id)
	}
	if share == nil || share.Properties == nil {
		return "", "", status.Errorf(codes.Internal, "file share %s has no properties", id)
	}

	// Differs from classic: the node returns an error for a file share that is not NFS, which it cannot mount. Classic
	// does not read the file share. A file share with no protocol counts as NFS, as every file share does today. Remove
	// this check when the node mounts SMB file shares of Microsoft.FileShares.
	if protocol := share.Properties.Protocol; protocol != nil && !strings.EqualFold(string(*protocol), string(armfileshares.ProtocolNFS)) {
		return "", "", status.Errorf(codes.InvalidArgument, "file share %s has the protocol %q: %s volumes support NFS only, use an NFS file share", id, string(*protocol), microsoftFileShares)
	}

	hostName, mountName = ptr.Deref(share.Properties.HostName, ""), ptr.Deref(share.Properties.MountName, "")
	if hostName == "" || mountName == "" {
		return "", "", status.Errorf(codes.Internal, "file share %s has no hostName or mountName", id)
	}
	klog.V(2).Infof("read hostName(%s) and mountName(%s) of file share(%s) for the mount", hostName, mountName, id)
	return hostName, mountName, nil
}

// toMFSNodeReadError maps the error of the read of a file share on the node to a gRPC status.
// Differs from classic: a permission error returns PermissionDenied, with what the customer can do and the message of
// ARM. Classic returns InvalidArgument for every error of its account key lookup, with the text of the ARM error and
// no hint.
func (d *fileSharesResourceProvider) toMFSNodeReadError(err error, id *MFSVolumeID) error {
	var respErr *azcore.ResponseError
	if !errors.As(err, &respErr) || !isMFSPermissionDenied(respErr) {
		return toMFSStatusError(err, id.String())
	}
	identity := "the identity"
	if clientID := d.nodeIdentityClientID(); clientID != "" {
		identity += " " + clientID
	}
	return status.Errorf(codes.PermissionDenied,
		"%s that the node uses cannot read file share %s: set server and shareName in volumeAttributes, or assign the Reader role to this identity on the file share. ARM message: %s",
		identity, id, strings.TrimSpace(getMFSErrorMessage(respErr)))
}

// nodeIdentityClientID returns the client ID that the cloud config sets for the identity that the node uses for ARM
// calls: the user-assigned identity ID for a managed identity, and the AAD client ID otherwise. It returns an empty
// string when the config names none, for example for the system-assigned identity of the node. It does not handle
// federated workload identity, which the webhook sets up for workload pods and not for the node plugin. On AKS the
// identity is the kubelet identity.
func (d *fileSharesResourceProvider) nodeIdentityClientID() string {
	auth := &d.cloud.Config.AzureAuthConfig
	if auth.UseManagedIdentityExtension {
		return auth.UserAssignedIdentityID
	}
	return auth.AADClientID
}
