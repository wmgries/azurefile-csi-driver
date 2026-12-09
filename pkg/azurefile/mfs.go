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
	"fmt"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/arm"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	mediaTierField  = "mediatier"
	redundancyField = "redundancy"

	// mfsVolumeNameTag is the tag that holds the CSI volume name on a file share that the driver created.
	// Do not change the key. The driver tells its own file shares from the others by this key.
	mfsVolumeNameTag = "k8s-azure-csi-volume-name"

	// mfsCreatedByValue is the value of the created-by tag on every resource that the driver creates in Azure.
	mfsCreatedByValue = "azure"

	mfsFileSharesType         = "fileShares"
	mfsFileShareSnapshotsType = "fileShareSnapshots"
)

// MFSVolumeID is the volume handle of a file share of Microsoft.FileShares: its ARM resource ID,
// optionally paired with the creating volume name on dynamic handles.
type MFSVolumeID struct {
	SubscriptionID  string
	ResourceGroup   string
	Name            string
	OwnerVolumeName string
}

// String always writes the provider and type in the same case, so that the same share has the same handle.
// OwnerVolumeName is excluded so ARM resource IDs, lock keys, and snapshot IDs stay canonical.
func (id MFSVolumeID) String() string {
	return fmt.Sprintf("/subscriptions/%s/resourceGroups/%s/providers/%s/%s/%s",
		id.SubscriptionID, id.ResourceGroup, microsoftFileShares, mfsFileSharesType, id.Name)
}

// MFSSnapshotID is the ID of a Microsoft.FileShares snapshot: the ARM resource ID of the snapshot.
type MFSSnapshotID struct {
	Share    MFSVolumeID
	Snapshot string
}

// String uses MFSVolumeID.String for the share, so that the same snapshot has the same ID.
func (id MFSSnapshotID) String() string {
	return fmt.Sprintf("%s/%s/%s", id.Share, mfsFileShareSnapshotsType, id.Snapshot)
}

// GetMFSFileShareInfo parses a Microsoft.FileShares volume handle. The provider selection accepts any ID that names
// the provider, and this parser is strict, so an RPC returns InvalidArgument for an ID that does not parse. Dynamic
// handles append #<ownerVolumeName> to bind the handle to the creating volume; other '#' suffixes are reserved for
// later driver versions and return an error.
func GetMFSFileShareInfo(handle string) (*MFSVolumeID, error) {
	resourceID, ownerVolumeName, hasSuffix := strings.Cut(handle, "#")
	share, _, ok := parseMFSResourceID(resourceID, false)
	if !ok {
		return nil, status.Errorf(codes.InvalidArgument,
			"volume handle %q is not a Microsoft.FileShares volume ID: expected /subscriptions/<subscription>/resourceGroups/<group>/providers/Microsoft.FileShares/fileShares/<name>", handle)
	}
	if hasSuffix {
		if ownerVolumeName == "" || strings.Contains(ownerVolumeName, "#") {
			return nil, newUnsupportedHandleError(handle)
		}
		share.OwnerVolumeName = ownerVolumeName
	}
	return &share, nil
}

// GetMFSInfoFromSnapshotID parses a Microsoft.FileShares snapshot ID, with the same suffix rule as a volume handle.
func GetMFSInfoFromSnapshotID(snapshotID string) (*MFSSnapshotID, error) {
	resourceID, _, hasSuffix := strings.Cut(snapshotID, "#")
	share, snapshot, ok := parseMFSResourceID(resourceID, true)
	if !ok {
		return nil, status.Errorf(codes.InvalidArgument,
			"snapshot ID %q is not a Microsoft.FileShares snapshot ID: expected /subscriptions/<subscription>/resourceGroups/<group>/providers/Microsoft.FileShares/fileShares/<name>/fileShareSnapshots/<snapshot>", snapshotID)
	}
	if hasSuffix {
		return nil, newUnsupportedSnapshotIDError(snapshotID)
	}
	return &MFSSnapshotID{Share: share, Snapshot: snapshot}, nil
}

// parseMFSResourceID parses id as a file share, or as a snapshot of a file share if isSnapshot is true.
// It returns the share and, for a snapshot, the snapshot name. The provider and type are compared
// without regard to case. The ARM parser accepts more than the handle format: it drops empty segments,
// trims spaces, and allows other scopes. So the id must also equal the ID that the returned fields
// format to, which gives each share one handle. A segment of "." or ".." is not accepted: the ARM client cleans
// the path of its request, so such a name would address another resource. A snapshot named ".." would address
// its file share, and a delete of the snapshot would delete the file share with no ownership check.
func parseMFSResourceID(id string, isSnapshot bool) (share MFSVolumeID, snapshot string, ok bool) {
	resource, err := arm.ParseResourceID(id)
	if err != nil {
		return MFSVolumeID{}, "", false
	}

	expectedType := microsoftFileShares + "/" + mfsFileSharesType
	shareResource := resource
	if isSnapshot {
		expectedType += "/" + mfsFileShareSnapshotsType
		shareResource = resource.Parent
		snapshot = resource.Name
	}
	if !strings.EqualFold(resource.ResourceType.String(), expectedType) || resource.Name == "" || shareResource == nil {
		return MFSVolumeID{}, "", false
	}

	share = MFSVolumeID{SubscriptionID: shareResource.SubscriptionID, ResourceGroup: shareResource.ResourceGroupName, Name: shareResource.Name}
	for _, segment := range []string{share.SubscriptionID, share.ResourceGroup, share.Name, snapshot} {
		if segment == "." || segment == ".." {
			return MFSVolumeID{}, "", false
		}
	}
	canonical := share.String()
	if isSnapshot {
		canonical = MFSSnapshotID{Share: share, Snapshot: snapshot}.String()
	}
	if !strings.EqualFold(canonical, id) {
		return MFSVolumeID{}, "", false
	}
	return share, snapshot, true
}
