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
	"runtime"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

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
// where this step cannot fail. For a Microsoft.FileShares volume the step can fail, for example when the provider
// reads the file share from ARM and the identity of the node has no role, and a volume that cannot be staged must show
// in the metric. A classic volume gets its context back with no error, so its metrics do not change.
func (d *Driver) getNodeStageContext(ctx context.Context, volumeID string, volumeContext map[string]string) (map[string]string, error) {
	mc := csiMetrics.NewCSIMetricContext("node_stage_volume").WithBasicVolumeInfo(d.cloud.ResourceGroup, "", d.Name)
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
// <server>:/<storageAccount>/<shareName>. It returns a new map, except for a volume that needs no change.
func (d *fileSharesResourceProvider) getNodeStageVolumeContext(_ context.Context, volumeID string, volumeContext map[string]string) (map[string]string, error) {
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
	if server == "" {
		return nil, status.Error(codes.Unimplemented, "reading the host name and the mount name of the file share is not implemented")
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
