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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/network/armnetwork/v9"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/cloud-provider-azure/pkg/consts"
)

// Differs from classic: the private endpoint code for file shares of Microsoft.FileShares is in the driver. Classic has
// its private endpoint code in the storage package of cloud-provider-azure (EnsureStorageAccount), because it is
// storage account logic that the Blob and Azure Files drivers share. A file share has no storage account, and no
// other driver needs this code.

const (
	// mfsPrivateEndpointSuffix ends every private endpoint name that the driver creates.
	mfsPrivateEndpointSuffix = "-pe"
	// mfsPrivateEndpointMaxLength is the longest private endpoint name that Azure accepts.
	mfsPrivateEndpointMaxLength = 64
	// mfsPrivateEndpointShareNameLength is the number of characters of the file share name that the hashed private
	// endpoint name keeps, so that a person can tell which file share the private endpoint is for.
	mfsPrivateEndpointShareNameLength = 40
	// mfsPrivateEndpointHashBytes is the number of bytes of the hash in the private endpoint name, 16 hex characters.
	mfsPrivateEndpointHashBytes = 8
)

// getMFSPrivateEndpointName returns the fixed name of the private endpoint of a file share. generatedShareName is
// true when the driver made up the file share name from the volume name, and false when the StorageClass set it with
// shareName. The same file share always has the same name, whatever the case of its ID, so a retry and a delete find
// the private endpoint that an earlier call created. A caller that does not know how the file share name was made
// (DeleteVolume, when the file share is gone) tries both values.
//
// A generated name is <file share name>-pe, so a person can tell which file share the private endpoint is for. A
// generated name has the UID of the volume in it, so it is unique. Any other name is
// <first 40 characters of the file share name>-<first 16 hex characters of the SHA-256 of the lowercase resource ID>-pe,
// at most 60 characters. A generated name that is too long for Azure, 64 characters, also gets the hashed name.
func getMFSPrivateEndpointName(id MFSVolumeID, generatedShareName bool) string {
	name := strings.ToLower(id.Name)
	if generatedShareName && len(name)+len(mfsPrivateEndpointSuffix) <= mfsPrivateEndpointMaxLength {
		return name + mfsPrivateEndpointSuffix
	}
	if len(name) > mfsPrivateEndpointShareNameLength {
		name = name[:mfsPrivateEndpointShareNameLength]
	}
	// Differs from classic: the name has a hash of the resource ID, so it is unique across subscriptions and resource
	// groups. Classic names the private endpoint <account>-pvtendpoint, which is unique because a storage account name
	// is unique in Azure. A file share name is unique only in its resource group, and a name that the StorageClass sets
	// can repeat.
	sum := sha256.Sum256([]byte(strings.ToLower(id.String())))
	return fmt.Sprintf("%s-%s%s", name, hex.EncodeToString(sum[:mfsPrivateEndpointHashBytes]), mfsPrivateEndpointSuffix)
}

// isOwnedMFSPrivateEndpoint reports whether the driver created the private endpoint for this file share: it has the
// created-by tag, and one of its connections targets the file share. The driver uses, accepts, or deletes a private
// endpoint with the fixed name only if this is true. A private endpoint that fails the check is not the driver's.
func isOwnedMFSPrivateEndpoint(pe *armnetwork.PrivateEndpoint, id MFSVolumeID) bool {
	if pe == nil || pe.Properties == nil {
		return false
	}
	// Differs from classic: a private endpoint is the driver's only if it has the created-by tag. Classic puts no tag
	// on its private endpoints and does not check for one.
	if createdBy, found := findMFSTag(pe.Tags, consts.CreatedByTag); !found || createdBy != mfsCreatedByValue {
		return false
	}
	// The driver creates a private endpoint with a connection that needs no approval. A connection that needs
	// approval is in ManualPrivateLinkServiceConnections, and the driver never creates one.
	for _, connection := range pe.Properties.PrivateLinkServiceConnections {
		if connection != nil && connection.Properties != nil &&
			strings.EqualFold(ptr.Deref(connection.Properties.PrivateLinkServiceID, ""), id.String()) {
			return true
		}
	}
	return false
}
