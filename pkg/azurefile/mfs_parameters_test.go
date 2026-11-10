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
	"strings"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/to"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/fileshares/armfileshares"
	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var testMFSDefaults = mfsCreateDefaults{Location: "eastus2", SubscriptionID: "cluster-sub", ResourceGroup: "cluster-rg"}

func TestParseMFSCreateParametersDefaults(t *testing.T) {
	// An empty value is the same as no value, as in classic.
	options, err := parseMFSCreateParameters(map[string]string{
		"resourceProvider": "Microsoft.FileShares",
		"location":         "",
		"subscriptionID":   "",
		"resourceGroup":    "",
	}, "pvc-abc", 10, testMFSDefaults)
	assert.NoError(t, err)
	assert.Equal(t, &mfsCreateOptions{
		ShareName:           "pvcn-abc",
		Location:            "eastus2",
		SubscriptionID:      "cluster-sub",
		ResourceGroup:       "cluster-rg",
		SizeGiB:             32,
		MediaTier:           armfileshares.MediaTierSSD,
		Redundancy:          armfileshares.RedundancyLocal,
		EncryptInTransit:    true,
		NetworkEndpointType: "serviceendpoint",
		// 3000 + 32 IOPS and 100 + ceil(0.1 * 32) MiB/s, the provisioned v2 SSD values for 32 GiB.
		ProvisionedIOPerSec:            3032,
		ProvisionedThroughputMiBPerSec: 104,
		Tags:                           map[string]string{},
	}, options)
}

func TestParseMFSCreateParametersExplicitValues(t *testing.T) {
	options, err := parseMFSCreateParameters(map[string]string{
		"resourceProvider":                 "Microsoft.FileShares",
		"MediaTier":                        "SSD",
		"redundancy":                       "Zone",
		"protocol":                         "nfs",
		"fsType":                           "nfs",
		"LoCaTiOn":                         "westus2",
		"subscriptionID":                   "other-sub",
		"resourceGroup":                    "other-rg",
		"shareName":                        "my-share",
		"shareNamePrefix":                  "ignored",
		"folderName":                       "/${pvc.metadata.name}-dir/",
		"provisionedIOPS":                  "4000",
		"provisionedBandwidth":             "200",
		"rootSquashType":                   "RootSquash",
		"encryptInTransit":                 "false",
		"publicNetworkAccess":              "Disabled",
		"networkEndpointType":              "privateEndpoint",
		"vnetResourceGroup":                "vnet-rg",
		"vnetName":                         "vnet",
		"subnetName":                       "subnet",
		"vnetLinkName":                     "link",
		"privateDNSZoneResourceGroup":      "dns-rg",
		"tags":                             "a=1;b=2",
		"tagValueDelimiter":                ";",
		"mountPermissions":                 "0777",
		"fsGroupChangePolicy":              "OnRootMismatch",
		"csi.storage.k8s.io/pvc/name":      "claim",
		"csi.storage.k8s.io/pvc/namespace": "ns",
		"csi.storage.k8s.io/pv/name":       "pvc-abc",
	}, "pvc-abc", 100, testMFSDefaults)
	assert.NoError(t, err)
	assert.Equal(t, &mfsCreateOptions{
		ShareName:                      "my-share",
		Location:                       "westus2",
		SubscriptionID:                 "other-sub",
		ResourceGroup:                  "other-rg",
		SizeGiB:                        100,
		MediaTier:                      armfileshares.MediaTierSSD,
		Redundancy:                     armfileshares.RedundancyZone,
		ProvisionedIOPerSec:            4000,
		ProvisionedThroughputMiBPerSec: 200,
		RootSquash:                     to.Ptr(armfileshares.ShareRootSquashRootSquash),
		EncryptInTransit:               false,
		PublicNetworkAccess:            to.Ptr(armfileshares.PublicNetworkAccessDisabled),
		NetworkEndpointType:            "privateEndpoint",
		VNetResourceGroup:              "vnet-rg",
		VNetName:                       "vnet",
		SubnetName:                     "subnet",
		VNetLinkName:                   "link",
		PrivateDNSZoneResourceGroup:    "dns-rg",
		Tags:                           map[string]string{"a": "1", "b": "2"},
		FolderName:                     "claim-dir",
	}, options)
}

func TestParseMFSCreateParametersNamesAndInvalidValues(t *testing.T) {
	tests := []struct {
		name        string
		parameters  map[string]string
		requestGiB  int64
		wantName    string
		wantMessage string
	}{
		{name: "a prefix", parameters: map[string]string{"shareNamePrefix": "team"}, wantName: "team-pvc-abc"},
		{
			// A name from shareName is used as it is, as in classic, even when the template gives a name with "pvc".
			name: "a share name that has pvc keeps it",
			parameters: map[string]string{
				"shareName":                  "${pv.metadata.name}",
				"csi.storage.k8s.io/pv/name": "pvc-1",
			},
			wantName: "pvc-1",
		},
		{
			name: "templates",
			parameters: map[string]string{
				"shareName":                        "${pvc.metadata.namespace}-${pvc.metadata.name}-${pv.metadata.name}",
				"csi.storage.k8s.io/pvc/namespace": "ns",
				"csi.storage.k8s.io/pvc/name":      "claim",
				"csi.storage.k8s.io/pv/name":       "pv1",
			},
			wantName: "ns-claim-pv1",
		},
		{name: "upper case is lowered", parameters: map[string]string{"shareName": "My-Share"}, wantName: "my-share"},
		{name: "double hyphens are collapsed", parameters: map[string]string{"shareName": "a--b"}, wantName: "a-b"},
		{
			// Classic replaces "--" once, so three hyphens leave two, which MFS does not allow.
			name:        "two hyphens left after the collapse are rejected",
			parameters:  map[string]string{"shareName": "a---b"},
			wantMessage: `file share name "a---b" is not valid for Microsoft.FileShares: a name has 3 to 63 lowercase letters, numbers, and hyphens, starts and ends with a letter or number, and has no two hyphens in a row, set shareName to a valid name, or remove it to use the volume name`,
		},
		{name: "a long name is cut to 63", parameters: map[string]string{"shareName": strings.Repeat("a", 70)}, wantName: strings.Repeat("a", 63)},
		{
			// Classic makes up a random name here. A random name is different on every retry.
			name:        "a name that is too short is rejected",
			parameters:  map[string]string{"shareName": "ab"},
			wantMessage: `file share name "ab" is not valid for Microsoft.FileShares: a name has 3 to 63 lowercase letters, numbers, and hyphens, starts and ends with a letter or number, and has no two hyphens in a row, set shareName to a valid name, or remove it to use the volume name`,
		},
		{
			name:        "a prefix with upper case is rejected",
			parameters:  map[string]string{"shareNamePrefix": "Team"},
			wantMessage: "shareNamePrefix(Team) can only contain lowercase letters, numbers, hyphens, and length should be less than 21",
		},
		{
			name:        "another subscription needs a resource group",
			parameters:  map[string]string{"subscriptionID": "other-sub"},
			wantMessage: "resourceGroup must be provided in cross subscription(other-sub)",
		},
		{
			name:        "a parameter that is not known",
			parameters:  map[string]string{"skuName": "Premium_LRS"},
			wantMessage: `invalid parameter "skuName" in storage class`,
		},
		{
			// The node rejects this folder name later, so the volume would be created and never mount.
			name:        "a folder name with a path traversal is rejected",
			parameters:  map[string]string{"folderName": "a/../b"},
			wantMessage: `invalid folderName in storage class: folderName("a/../b") contains disallowed path segment ".."`,
		},
		{
			// 4294967328 GiB is 2^32 + 32, which is 32 after a conversion to 32 bits.
			name:        "a size that does not fit in 32 bits is rejected",
			requestGiB:  4294967328,
			wantMessage: "volume size 4294967328 GiB is too large",
		},
		{
			name:        "an invalid number",
			parameters:  map[string]string{"provisionedIOPS": "many"},
			wantMessage: "invalid provisionedIops many in storage class",
		},
		// A negative number parses as an integer, so only the sign check rejects it here. Without the check the request
		// reaches the service, which rejects it later and with a less clear message.
		{
			name:        "a negative IOPS",
			parameters:  map[string]string{"provisionedIOPS": "-1"},
			wantMessage: "invalid provisionedIops -1 in storage class",
		},
		{
			name:        "a negative bandwidth",
			parameters:  map[string]string{"provisionedBandwidth": "-5"},
			wantMessage: "invalid provisionedBandwidth -5 in storage class",
		},
		// The node reads mountPermissions as an octal number and rejects any other value when it mounts, so a value that the
		// parser accepted would create a billed file share that never mounts. 999 is a number, and not an octal number.
		{
			name:        "a mountPermissions that is not octal",
			parameters:  map[string]string{"mountPermissions": "999"},
			wantMessage: "invalid mountPermissions 999 in storage class",
		},
		{
			name:        "a mountPermissions that is not a number",
			parameters:  map[string]string{"mountPermissions": "rwx"},
			wantMessage: "invalid mountPermissions rwx in storage class",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			requestGiB := test.requestGiB
			if requestGiB == 0 {
				requestGiB = 10
			}
			options, err := parseMFSCreateParameters(test.parameters, "pvc-abc", requestGiB, testMFSDefaults)
			if test.wantMessage != "" {
				assert.Nil(t, options)
				assert.Equal(t, codes.InvalidArgument, status.Code(err))
				assert.Equal(t, test.wantMessage, status.Convert(err).Message())
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, test.wantName, options.ShareName)
		})
	}
}

// An empty value is the same as no value, also for the two numbers and the boolean, so that a StorageClass that a
// template fills in does not fail on a value that the template leaves empty. A value that is not empty and not valid
// still fails.
func TestParseMFSCreateParametersEmptyOptionalValues(t *testing.T) {
	defaults, err := parseMFSCreateParameters(map[string]string{}, "pvc-abc", 10, testMFSDefaults)
	assert.NoError(t, err)
	for _, key := range []string{"encryptInTransit", "provisionedIOPS", "provisionedBandwidth"} {
		t.Run(key, func(t *testing.T) {
			options, err := parseMFSCreateParameters(map[string]string{key: ""}, "pvc-abc", 10, testMFSDefaults)
			assert.NoError(t, err)
			assert.Equal(t, defaults, options)

			_, err = parseMFSCreateParameters(map[string]string{key: "invalid"}, "pvc-abc", 10, testMFSDefaults)
			assert.Equal(t, codes.InvalidArgument, status.Code(err))
		})
	}
}

// The subscription of the cluster in another case is the same subscription, so a file share in it needs no resource
// group. Azure IDs are not case sensitive, and a customer can copy the ID with upper case letters. The options keep the
// spelling of the request, and the resource group is the one of the cluster.
func TestParseMFSCreateParametersSameSubscriptionInAnotherCase(t *testing.T) {
	options, err := parseMFSCreateParameters(map[string]string{"subscriptionID": "CLUSTER-SUB"}, "pvc-abc", 10, testMFSDefaults)
	assert.NoError(t, err)
	assert.Equal(t, "CLUSTER-SUB", options.SubscriptionID)
	assert.Equal(t, "cluster-rg", options.ResourceGroup)
}

// False and zero are values, so the default does not replace them.
func TestParseMFSCreateParametersFalseAndZeroAreValues(t *testing.T) {
	options, err := parseMFSCreateParameters(map[string]string{
		"encryptInTransit":     "false",
		"provisionedIOPS":      "0",
		"provisionedBandwidth": "0",
	}, "pvc-abc", 10, testMFSDefaults)
	assert.NoError(t, err)
	assert.False(t, options.EncryptInTransit)
	assert.Equal(t, int32(0), options.ProvisionedIOPerSec)
	assert.Equal(t, int32(0), options.ProvisionedThroughputMiBPerSec)
}
