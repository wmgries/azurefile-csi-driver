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
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/to"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/network/armnetwork/v9"
	"github.com/stretchr/testify/assert"
)

func TestGetMFSPrivateEndpointName(t *testing.T) {
	base := MFSVolumeID{SubscriptionID: "00000000-0000-0000-0000-000000000001", ResourceGroup: "rg1", Name: "share1"}

	// The expected names were computed outside the driver. A hashed name has the first 40 characters of the file share
	// name, then the first 16 hex characters of the SHA-256 of the lowercase resource ID.
	t.Run("long name set by the StorageClass", func(t *testing.T) {
		id := base
		id.Name = "very-long-file-share-name-for-the-private-endpoint-test-0123456" // 63 characters
		assert.Equal(t, "very-long-file-share-name-for-the-privat-76c69211e38b2310-pe", getMFSPrivateEndpointName(id, false))
	})

	// The longest name that the driver generates: a shareNamePrefix of 20 characters, then pvc-<uuid>. With "-pe" it
	// has 64 characters, which Azure accepts.
	t.Run("generated name at the limit of Azure", func(t *testing.T) {
		id := base
		id.Name = "abcdefghijklmnopqrst-pvc-3f2b8a1c-5d4e-4f6a-9b7c-0d1e2f3a4b5c"
		assert.Equal(t, "abcdefghijklmnopqrst-pvc-3f2b8a1c-5d4e-4f6a-9b7c-0d1e2f3a4b5c-pe", getMFSPrivateEndpointName(id, true))
	})

	// With "-pe" this name has 65 characters, one more than Azure accepts.
	t.Run("generated name that is too long for Azure", func(t *testing.T) {
		id := base
		id.Name = "pvcn-3f2b8a1c-5d4e-4f6a-9b7c-0d1e2f3a4b5c-xxxxxxxxxxxxxxxxxxxx" // 62 characters
		assert.Equal(t, "pvcn-3f2b8a1c-5d4e-4f6a-9b7c-0d1e2f3a4b5-3eb91bca3d588f2a-pe", getMFSPrivateEndpointName(id, true))
	})

	t.Run("case of the ID", func(t *testing.T) {
		upper := MFSVolumeID{SubscriptionID: "00000000-0000-0000-0000-00000000000A", ResourceGroup: "RG1", Name: "SHARE1"}
		lower := MFSVolumeID{SubscriptionID: "00000000-0000-0000-0000-00000000000a", ResourceGroup: "rg1", Name: "share1"}
		for _, generated := range []bool{false, true} {
			assert.Equal(t, getMFSPrivateEndpointName(lower, generated), getMFSPrivateEndpointName(upper, generated), "generated: %t", generated)
		}
	})

	t.Run("collisions", func(t *testing.T) {
		tests := []struct {
			name  string
			other MFSVolumeID
		}{
			{
				name:  "same name in another subscription",
				other: MFSVolumeID{SubscriptionID: "00000000-0000-0000-0000-000000000002", ResourceGroup: base.ResourceGroup, Name: base.Name},
			},
			{
				name:  "same name in another resource group",
				other: MFSVolumeID{SubscriptionID: base.SubscriptionID, ResourceGroup: "rg2", Name: base.Name},
			},
		}
		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				assert.NotEqual(t, getMFSPrivateEndpointName(base, false), getMFSPrivateEndpointName(test.other, false))
			})
		}
	})
}

func TestIsOwnedMFSPrivateEndpoint(t *testing.T) {
	id := MFSVolumeID{SubscriptionID: "sub1", ResourceGroup: "rg1", Name: "share1"}
	createdBy := map[string]*string{"k8s-azure-created-by": to.Ptr("azure")}
	connection := func(target string) []*armnetwork.PrivateLinkServiceConnection {
		return []*armnetwork.PrivateLinkServiceConnection{{
			Properties: &armnetwork.PrivateLinkServiceConnectionProperties{PrivateLinkServiceID: to.Ptr(target)},
		}}
	}

	tests := []struct {
		name string
		pe   *armnetwork.PrivateEndpoint
		want bool
	}{
		{
			name: "ID in another case",
			pe: &armnetwork.PrivateEndpoint{Tags: createdBy, Properties: &armnetwork.PrivateEndpointProperties{
				PrivateLinkServiceConnections: connection("/SUBSCRIPTIONS/sub1/resourcegroups/RG1/providers/microsoft.fileshares/FILESHARES/Share1"),
			}},
			want: true,
		},
		{
			name: "tag name in another case",
			pe: &armnetwork.PrivateEndpoint{Tags: map[string]*string{"K8S-Azure-Created-By": to.Ptr("azure")},
				Properties: &armnetwork.PrivateEndpointProperties{PrivateLinkServiceConnections: connection(id.String())}},
			want: true,
		},
		{
			name: "no created-by tag",
			pe:   &armnetwork.PrivateEndpoint{Properties: &armnetwork.PrivateEndpointProperties{PrivateLinkServiceConnections: connection(id.String())}},
			want: false,
		},
		{
			name: "created-by tag value in another case",
			pe: &armnetwork.PrivateEndpoint{Tags: map[string]*string{"k8s-azure-created-by": to.Ptr("Azure")},
				Properties: &armnetwork.PrivateEndpointProperties{PrivateLinkServiceConnections: connection(id.String())}},
			want: false,
		},
		{
			name: "connection to a file share with the same name in another resource group",
			pe: &armnetwork.PrivateEndpoint{Tags: createdBy, Properties: &armnetwork.PrivateEndpointProperties{
				PrivateLinkServiceConnections: connection(MFSVolumeID{SubscriptionID: "sub1", ResourceGroup: "rg2", Name: "share1"}.String()),
			}},
			want: false,
		},
		{
			name: "connection that needs approval",
			pe: &armnetwork.PrivateEndpoint{Tags: createdBy, Properties: &armnetwork.PrivateEndpointProperties{
				ManualPrivateLinkServiceConnections: connection(id.String()),
			}},
			want: false,
		},
		{
			// A check of the first connection only would reject a private endpoint that has the connection to this file share
			// after another one.
			name: "several connections, and the second one is to this file share",
			pe: &armnetwork.PrivateEndpoint{Tags: createdBy, Properties: &armnetwork.PrivateEndpointProperties{
				PrivateLinkServiceConnections: append(connection("/subscriptions/sub1/resourceGroups/rg1/providers/Microsoft.FileShares/fileShares/other"), connection(id.String())...),
			}},
			want: true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.want, isOwnedMFSPrivateEndpoint(test.pe, id))
		})
	}
}
