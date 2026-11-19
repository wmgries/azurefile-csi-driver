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
		GeneratedShareName:  true,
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

// The private endpoint name and the cleanup after a failed CreateVolume depend on whether the driver made the file
// share name, so the parser says it.
func TestParseMFSCreateParametersGeneratedShareName(t *testing.T) {
	tests := []struct {
		name       string
		parameters map[string]string
		want       bool
	}{
		// The name is the one that the driver would make for this volume, but the StorageClass set it, so it is fixed.
		{name: "a shareName equal to the generated name", parameters: map[string]string{"shareName": "pvcn-abc"}, want: false},
		{name: "empty shareName", parameters: map[string]string{"shareName": ""}, want: true},
		{name: "a prefix", parameters: map[string]string{"shareNamePrefix": "team"}, want: true},
		{name: "a fixed shareName", parameters: map[string]string{"shareName": "my-share"}, want: false},
		{name: "a template in shareName", parameters: map[string]string{"shareName": "${pvc.metadata.name}-data", "csi.storage.k8s.io/pvc/name": "claim"}, want: false},
		// The template gives an empty name, so the driver uses the volume name, as getMFSFileShareName does.
		{name: "a template that gives an empty name", parameters: map[string]string{"shareName": "${pvc.metadata.name}", "csi.storage.k8s.io/pvc/name": ""}, want: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			parameters := map[string]string{"resourceProvider": "Microsoft.FileShares"}
			for k, v := range test.parameters {
				parameters[k] = v
			}
			options, err := parseMFSCreateParameters(parameters, "pvc-abc", 10, testMFSDefaults)
			if !assert.NoError(t, err) {
				return
			}
			assert.Equal(t, test.want, options.GeneratedShareName)
		})
	}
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
		"publicNetworkAccess":              "Enabled",
		"networkEndpointType":              "PrivateEndpoint",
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
		PublicNetworkAccess:            to.Ptr(armfileshares.PublicNetworkAccessEnabled),
		NetworkEndpointType:            "privateendpoint", // The value is not case sensitive, so the options have the driver's spelling.
		VNetResourceGroup:              "vnet-rg",
		VNetName:                       "vnet",
		SubnetName:                     "subnet",
		VNetLinkName:                   "link",
		PrivateDNSZoneResourceGroup:    "dns-rg",
		Tags:                           map[string]string{"a": "1", "b": "2"},
		FolderName:                     "claim-dir",
	}, options)
}

// The values of protocol, fsType, rootSquashType, and publicNetworkAccess are not case sensitive, as the values of
// mediaTier, redundancy, and networkEndpointType are. The options have the spelling of the API, which the service
// and the node need.
func TestParseMFSCreateParametersValuesInAnyCase(t *testing.T) {
	options, err := parseMFSCreateParameters(map[string]string{
		"resourceProvider":    "Microsoft.FileShares",
		"protocol":            "NFS",
		"fsType":              "Nfs",
		"rootSquashType":      "allsquash",
		"publicNetworkAccess": "DISABLED",
		"networkEndpointType": "privateEndpoint",
		"subnetName":          "subnet",
	}, "pvc-abc", 10, testMFSDefaults)
	assert.NoError(t, err)
	assert.Equal(t, to.Ptr(armfileshares.ShareRootSquashAllSquash), options.RootSquash)
	assert.Equal(t, to.Ptr(armfileshares.PublicNetworkAccessDisabled), options.PublicNetworkAccess)
}

// A private endpoint has one subnet. The check comes after the default from the cloud config, so a subnet name that
// would fail at Azure after the file share exists fails before any call.
func TestParseMFSCreateParametersPrivateEndpointSubnet(t *testing.T) {
	const noSubnet = "a private endpoint needs a subnet: set subnetName in the StorageClass, or subnetName in the cloud config"
	tests := []struct {
		name       string
		parameters map[string]string
		configured string
		wantSubnet string
		// wantFromConfig is true when the cloud config gave the subnet, which changes the code of an error about it.
		wantFromConfig bool
		wantMessage    string
	}{
		{name: "the StorageClass sets the subnet", parameters: map[string]string{"networkEndpointType": "privateEndpoint", "subnetName": "aks"}, wantSubnet: "aks"},
		{name: "the cloud config has the subnet", parameters: map[string]string{"networkEndpointType": "privateEndpoint"}, configured: "node", wantSubnet: "node", wantFromConfig: true},
		{name: "the StorageClass wins over the cloud config", parameters: map[string]string{"networkEndpointType": "privateEndpoint", "subnetName": "aks"}, configured: "node", wantSubnet: "aks"},
		{name: "an empty subnetName in the StorageClass is the default", parameters: map[string]string{"networkEndpointType": "privateEndpoint", "subnetName": ""}, configured: "node", wantSubnet: "node", wantFromConfig: true},
		// The value of networkEndpointType is not case sensitive, so the check applies to any spelling.
		{name: "another spelling of the endpoint type", parameters: map[string]string{"networkEndpointType": "PRIVATEENDPOINT"}, configured: "node", wantSubnet: "node", wantFromConfig: true},
		{name: "public network access disabled is for a private endpoint", parameters: map[string]string{"networkEndpointType": "privateEndpoint", "publicNetworkAccess": "Disabled", "subnetName": "aks"}, wantSubnet: "aks"},
		{
			name:        "a list of subnets in the StorageClass",
			parameters:  map[string]string{"networkEndpointType": "privateEndpoint", "subnetName": "aks,gpu"},
			wantMessage: "subnetName(aks,gpu) can only contain one subnet for private endpoint: set subnetName in the StorageClass to the subnet of the private endpoint",
		},
		{
			// The list comes from the cloud config, where it is valid for service endpoints.
			name:        "a list of subnets in the cloud config",
			parameters:  map[string]string{"networkEndpointType": "privateEndpoint"},
			configured:  "aks,gpu",
			wantMessage: "subnetName(aks,gpu) can only contain one subnet for private endpoint: set subnetName in the StorageClass to the subnet of the private endpoint",
		},
		{name: "no subnet anywhere", parameters: map[string]string{"networkEndpointType": "privateEndpoint"}, wantMessage: noSubnet},
		// A subnet name has no white space. A value of only spaces is not empty, so it does not take the default.
		{name: "only spaces in the StorageClass", parameters: map[string]string{"networkEndpointType": "privateEndpoint", "subnetName": "  "}, configured: "node", wantMessage: `subnetName("  ") cannot contain white space: set subnetName in the StorageClass, or in the cloud config, to the name of one subnet`},
		// unicode.IsSpace rejects more than the ASCII white space: a no-break space looks like a space and is not a valid
		// subnet name.
		{name: "a no-break space in the name", parameters: map[string]string{"networkEndpointType": "privateEndpoint", "subnetName": "aks\u00a0gpu"}, wantMessage: `subnetName("aks\u00a0gpu") cannot contain white space: set subnetName in the StorageClass, or in the cloud config, to the name of one subnet`},
		{name: "a space inside the name", parameters: map[string]string{"networkEndpointType": "privateEndpoint", "subnetName": "my subnet"}, wantMessage: `subnetName("my subnet") cannot contain white space: set subnetName in the StorageClass, or in the cloud config, to the name of one subnet`},
		{name: "a space after the name", parameters: map[string]string{"networkEndpointType": "privateEndpoint", "subnetName": "aks "}, wantMessage: `subnetName("aks ") cannot contain white space: set subnetName in the StorageClass, or in the cloud config, to the name of one subnet`},
		{name: "a tab in the cloud config", parameters: map[string]string{"networkEndpointType": "privateEndpoint"}, configured: "aks\t", wantMessage: `subnetName("aks\t") cannot contain white space: set subnetName in the StorageClass, or in the cloud config, to the name of one subnet`},
		// The list check comes first, with the message of classic, and the white space after a comma is a list.
		{name: "a list with a space after the comma", parameters: map[string]string{"networkEndpointType": "privateEndpoint", "subnetName": "aks, gpu"}, wantMessage: "subnetName(aks, gpu) can only contain one subnet for private endpoint: set subnetName in the StorageClass to the subnet of the private endpoint"},
		// A service endpoint does not use the rule: its list can have spaces, and the service endpoint code splits it.
		{name: "a service endpoint with a space", parameters: map[string]string{"networkEndpointType": "serviceEndpoint", "subnetName": "aks, gpu"}, wantSubnet: "aks, gpu"},
		// A service endpoint with no subnetName updates every subnet of the VNet, so the default must not fill the field.
		{name: "a service endpoint leaves the subnet empty", parameters: map[string]string{"networkEndpointType": "serviceEndpoint"}, configured: "node", wantSubnet: ""},
		{name: "a service endpoint with a list of subnets", parameters: map[string]string{"networkEndpointType": "serviceEndpoint", "subnetName": "aks,gpu"}, wantSubnet: "aks,gpu"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			parameters := map[string]string{"resourceProvider": "Microsoft.FileShares"}
			for k, v := range test.parameters {
				parameters[k] = v
			}
			defaults := testMFSDefaults
			defaults.SubnetName = test.configured
			options, err := parseMFSCreateParameters(parameters, "pvc-abc", 10, defaults)
			if test.wantMessage != "" {
				assert.Equal(t, status.Error(codes.InvalidArgument, test.wantMessage), err)
				return
			}
			// A failed parse has no options, so the check stops the row instead of reading nil options.
			if !assert.NoError(t, err) {
				return
			}
			assert.Equal(t, test.wantSubnet, options.SubnetName)
			assert.Equal(t, test.wantFromConfig, options.SubnetFromCloudConfig)
		})
	}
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
			parameters:  map[string]string{"notAParameter": "x"},
			wantMessage: `invalid parameter "notAParameter" in storage class`,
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

func TestParseMFSCreateParametersRejectedValues(t *testing.T) {
	tests := []struct {
		name        string
		parameters  map[string]string
		wantMessage string
	}{
		// Three of the guidance categories. Every key in the table gets the same message format, and a key that is not in
		// the table gets the unknown parameter error.
		{
			// The key is not case sensitive, and the message has the key as the customer wrote it.
			name:        "storage account, with a mixed case key",
			parameters:  map[string]string{"StorageAccount": "acct"},
			wantMessage: `parameter "StorageAccount" is not supported when resourceProvider is Microsoft.FileShares: a file share is a top-level resource and does not use a storage account, remove the parameter`,
		},
		{
			name:        "create folder",
			parameters:  map[string]string{"createFolderIfNotExist": "true"},
			wantMessage: `parameter "createFolderIfNotExist" is not supported when resourceProvider is Microsoft.FileShares: the driver creates the folder with FileREST and a storage account key, and Microsoft.FileShares does not support either, remove the parameter, and create the folder from a pod that mounts the file share`,
		},
		{
			name:        "SMB only",
			parameters:  map[string]string{"diskName": "disk.vhd"},
			wantMessage: `parameter "diskName" is not supported when resourceProvider is Microsoft.FileShares: the parameter applies to SMB only and Microsoft.FileShares supports NFS only, remove the parameter, or remove resourceProvider to create a classic SMB file share`,
		},
		// The value checks.
		{
			name:        "protocol smb",
			parameters:  map[string]string{"protocol": "smb"},
			wantMessage: `protocol "smb" is not supported when resourceProvider is Microsoft.FileShares: Microsoft.FileShares supports NFS only, use protocol "nfs", or remove resourceProvider to create a classic SMB file share`,
		},
		{
			// Classic lets fsType win here and makes the volume NFS. A mismatch is an error for Microsoft.FileShares.
			name:        "fsType nfs with protocol smb is not an NFS volume",
			parameters:  map[string]string{"fsType": "nfs", "protocol": "smb"},
			wantMessage: `protocol "smb" is not supported when resourceProvider is Microsoft.FileShares: Microsoft.FileShares supports NFS only, use protocol "nfs", or remove resourceProvider to create a classic SMB file share`,
		},
		{
			name:        "fsType for a disk",
			parameters:  map[string]string{"fsType": "ext4"},
			wantMessage: `fsType "ext4" is not supported when resourceProvider is Microsoft.FileShares: the driver puts disk file systems in a VHD on an SMB file share, remove fsType, or set it to "nfs"`,
		},
		{
			name:        "fsType for a disk in upper case",
			parameters:  map[string]string{"fsType": "EXT4"},
			wantMessage: `fsType "EXT4" is not supported when resourceProvider is Microsoft.FileShares: the driver puts disk file systems in a VHD on an SMB file share, remove fsType, or set it to "nfs"`,
		},
		{
			name:        "protocol smb in upper case",
			parameters:  map[string]string{"protocol": "SMB"},
			wantMessage: `protocol "SMB" is not supported when resourceProvider is Microsoft.FileShares: Microsoft.FileShares supports NFS only, use protocol "nfs", or remove resourceProvider to create a classic SMB file share`,
		},
		{
			// The check of the blocked service endpoint must see the value in any case.
			name:        "public network access disabled in lower case with a service endpoint",
			parameters:  map[string]string{"publicNetworkAccess": "disabled"},
			wantMessage: `publicNetworkAccess "Disabled" blocks service endpoint access to the file share: set networkEndpointType to privateEndpoint, or set publicNetworkAccess to "Enabled"`,
		},
		{
			// cifs is a valid classic value for SMB, and it is not a disk file system.
			name:        "fsType for SMB",
			parameters:  map[string]string{"fsType": "cifs"},
			wantMessage: `fsType "cifs" is not supported when resourceProvider is Microsoft.FileShares: Microsoft.FileShares supports NFS only, remove fsType, or set it to "nfs"`,
		},
		{
			// The node rejects this value when it mounts, so the volume would be created and never mount.
			name:        "fsGroupChangePolicy that does not exist",
			parameters:  map[string]string{"fsGroupChangePolicy": "Sometimes"},
			wantMessage: `fsGroupChangePolicy(Sometimes) is not supported, supported fsGroupChangePolicy list: [None Always OnRootMismatch]`,
		},
		{
			// A parameter that has no effect without a private endpoint is an error, as in classic.
			name:        "private DNS zone without a private endpoint",
			parameters:  map[string]string{"privateDNSZoneResourceGroup": "dns-rg"},
			wantMessage: `privatednszoneresourcegroup(dns-rg) is only supported with private endpoint`,
		},
		{
			name:        "media tier HDD",
			parameters:  map[string]string{"mediaTier": "HDD"},
			wantMessage: `mediaTier "HDD" is not supported by Microsoft.FileShares yet: use "SSD"`,
		},
		{
			name:        "geo redundancy",
			parameters:  map[string]string{"redundancy": "Geo"},
			wantMessage: `redundancy "Geo" is not supported by Microsoft.FileShares yet: use "Local" or "Zone"`,
		},
		{
			name:        "public network access with a perimeter",
			parameters:  map[string]string{"publicNetworkAccess": "SecuredByPerimeter"},
			wantMessage: `publicNetworkAccess "SecuredByPerimeter" is not supported when resourceProvider is Microsoft.FileShares: use "Enabled" or "Disabled"`,
		},
		{
			name:        "public network access disabled with a service endpoint",
			parameters:  map[string]string{"publicNetworkAccess": "Disabled"},
			wantMessage: `publicNetworkAccess "Disabled" blocks service endpoint access to the file share: set networkEndpointType to privateEndpoint, or set publicNetworkAccess to "Enabled"`,
		},
		{
			name:        "an endpoint type that does not exist",
			parameters:  map[string]string{"networkEndpointType": "tunnel"},
			wantMessage: `networkEndpointType "tunnel" is not supported when resourceProvider is Microsoft.FileShares: use "serviceEndpoint" or "privateEndpoint"`,
		},
		{
			name:        "root squash that does not exist",
			parameters:  map[string]string{"rootSquashType": "Everyone"},
			wantMessage: `rootSquashType "Everyone" is not supported when resourceProvider is Microsoft.FileShares: use one of [AllSquash NoRootSquash RootSquash]`,
		},
		{
			// A customer tag must not replace the ownership tag, because that lets a request take another volume's file share.
			// The key has a space and a delimiter in front of it, so the check must run on the converted tags. A tag name
			// is not case sensitive.
			name:        "the ownership tag",
			parameters:  map[string]string{"tags": "a=1; K8S-Azure-CSI-Volume-Name =other-volume", "tagValueDelimiter": ";"},
			wantMessage: `tag "K8S-Azure-CSI-Volume-Name" in parameter "tags" is reserved for the driver when resourceProvider is Microsoft.FileShares: remove the tag`,
		},
		{
			// The driver also writes the created-by tag on every file share, and the cleanup and the docs name the driver
			// by it, so a customer tag with this name is an error and not a value that is silently replaced.
			name:        "the created-by tag",
			parameters:  map[string]string{"tags": "a=1;K8S-Azure-Created-By=someone", "tagValueDelimiter": ";"},
			wantMessage: `tag "K8S-Azure-Created-By" in parameter "tags" is reserved for the driver when resourceProvider is Microsoft.FileShares: remove the tag`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			options, err := parseMFSCreateParameters(test.parameters, "pvc-abc", 10, testMFSDefaults)
			assert.Nil(t, options)
			assert.Equal(t, codes.InvalidArgument, status.Code(err))
			assert.Equal(t, test.wantMessage, status.Convert(err).Message())
		})
	}
}

func TestParseMFSCreateParametersAcceptedValues(t *testing.T) {
	tests := []struct {
		name           string
		parameters     map[string]string
		wantMediaTier  armfileshares.MediaTier
		wantRedundancy armfileshares.Redundancy
		wantRootSquash *armfileshares.ShareRootSquash
	}{
		{
			// The values of mediaTier and redundancy are not case sensitive, and the request has the API's spelling.
			name:           "media tier and redundancy in lower case",
			parameters:     map[string]string{"mediaTier": "ssd", "redundancy": "zone"},
			wantMediaTier:  armfileshares.MediaTierSSD,
			wantRedundancy: armfileshares.RedundancyZone,
		},
		{
			name:           "an empty media tier is the default, and the other valid values",
			parameters:     map[string]string{"mediaTier": "", "redundancy": "Local", "rootSquashType": "NoRootSquash"},
			wantMediaTier:  armfileshares.MediaTierSSD,
			wantRedundancy: armfileshares.RedundancyLocal,
			wantRootSquash: to.Ptr(armfileshares.ShareRootSquashNoRootSquash),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			options, err := parseMFSCreateParameters(test.parameters, "pvc-abc", 10, testMFSDefaults)
			assert.NoError(t, err)
			assert.Equal(t, test.wantMediaTier, options.MediaTier)
			assert.Equal(t, test.wantRedundancy, options.Redundancy)
			assert.Equal(t, test.wantRootSquash, options.RootSquash)
		})
	}
}
