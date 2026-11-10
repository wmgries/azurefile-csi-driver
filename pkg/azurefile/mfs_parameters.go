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
	"math"
	"regexp"
	"strconv"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/to"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/fileshares/armfileshares"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// mfsShareNameRegexp is the name pattern of a file share of Microsoft.FileShares, 3 to 63 characters, without the
// rule that a name has no two hyphens in a row, because Go's regexp has no lookahead.
var mfsShareNameRegexp = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$`)

// mfsCreateDefaults are the values that a StorageClass can leave out, from the cloud config.
type mfsCreateDefaults struct {
	Location       string
	SubscriptionID string
	ResourceGroup  string
}

// mfsCreateOptions is the request for a new file share, from the StorageClass parameters.
type mfsCreateOptions struct {
	ShareName      string
	Location       string
	SubscriptionID string
	ResourceGroup  string
	SizeGiB        int32

	MediaTier                      armfileshares.MediaTier
	Redundancy                     armfileshares.Redundancy
	ProvisionedIOPerSec            int32
	ProvisionedThroughputMiBPerSec int32

	RootSquash          *armfileshares.ShareRootSquash
	EncryptInTransit    bool
	PublicNetworkAccess *armfileshares.PublicNetworkAccess

	NetworkEndpointType         string
	VNetResourceGroup           string
	VNetName                    string
	SubnetName                  string
	VNetLinkName                string
	PrivateDNSZoneResourceGroup string

	Tags       map[string]string
	FolderName string
}

// parseMFSCreateParameters reads the StorageClass parameters of a Microsoft.FileShares volume. The parameters
// include the mutable parameters of a VolumeAttributesClass. requestGiB is the requested size, rounded up to GiB.
// It is a pure function: the cloud config values come in as defaults.
func parseMFSCreateParameters(parameters map[string]string, volumeName string, requestGiB int64, defaults mfsCreateDefaults) (*mfsCreateOptions, error) {
	options := &mfsCreateOptions{
		MediaTier:           armfileshares.MediaTierSSD,
		Redundancy:          armfileshares.RedundancyLocal,
		EncryptInTransit:    true,
		NetworkEndpointType: serviceEndpoint,
	}
	var shareName, shareNamePrefix, customTags, tagValueDelimiter, folderName, resourceGroup string
	var provisionedIOPerSec, provisionedThroughputMiBPerSec *int32
	volumeMetadataReplaceMap := map[string]string{}

	// Parameter names are not case sensitive.
	for k, v := range parameters {
		switch strings.ToLower(k) {
		case resourceProviderField:
			// The resource provider selects this code. It has no field here.
		case mediaTierField:
			options.MediaTier = armfileshares.MediaTier(v)
		case redundancyField:
			options.Redundancy = armfileshares.Redundancy(v)
		case protocolField, fsTypeField:
			// NFS is the only protocol.
		case locationField:
			options.Location = v
		case subscriptionIDField:
			options.SubscriptionID = v
		case resourceGroupField:
			resourceGroup = v
			options.ResourceGroup = v
		case shareNameField:
			shareName = v
		case shareNamePrefixField:
			shareNamePrefix = v
		case folderNameField:
			folderName = strings.Trim(v, "/") // normalize "/" or "///" to empty (root)
			if folderName != "" {
				if err := isValidFolderName(folderName); err != nil {
					return nil, status.Errorf(codes.InvalidArgument, "invalid folderName in storage class: %v", err)
				}
			}
		case provisionedIopsField:
			// An empty value is the same as no value, as for location, so a template can leave it empty.
			if v == "" {
				break
			}
			value, err := strconv.ParseInt(v, 10, 32)
			if err != nil || value < 0 {
				return nil, status.Errorf(codes.InvalidArgument, "invalid provisionedIops %s in storage class", v)
			}
			provisionedIOPerSec = to.Ptr(int32(value))
		case provisionedBandwidthField:
			if v == "" {
				break
			}
			value, err := strconv.ParseInt(v, 10, 32)
			if err != nil || value < 0 {
				return nil, status.Errorf(codes.InvalidArgument, "invalid provisionedBandwidth %s in storage class", v)
			}
			provisionedThroughputMiBPerSec = to.Ptr(int32(value))
		case rootSquashTypeField:
			if v != "" {
				rootSquash := armfileshares.ShareRootSquash(v)
				options.RootSquash = &rootSquash
			}
		case encryptInTransitField:
			if v == "" {
				break
			}
			value, err := strconv.ParseBool(v)
			if err != nil {
				return nil, status.Errorf(codes.InvalidArgument, "invalid %s: %s in storage class", encryptInTransitField, v)
			}
			options.EncryptInTransit = value
		case publicNetworkAccessField:
			if v != "" {
				publicNetworkAccess := armfileshares.PublicNetworkAccess(v)
				options.PublicNetworkAccess = &publicNetworkAccess
			}
		case networkEndpointTypeField:
			if v != "" {
				options.NetworkEndpointType = v
			}
		case vnetResourceGroupField:
			options.VNetResourceGroup = v
		case vnetNameField:
			options.VNetName = v
		case subnetNameField:
			options.SubnetName = v
		case vnetLinkNameField:
			options.VNetLinkName = v
		case privateDNSZoneResourceGroupField:
			options.PrivateDNSZoneResourceGroup = v
		case tagsField:
			customTags = v
		case tagValueDelimiterField:
			tagValueDelimiter = v
		case fsGroupChangePolicyField:
			// Used on the node.
		case mountPermissionsField:
			// Used on the node. Only the value is checked here.
			if _, err := strconv.ParseUint(v, 8, 32); err != nil {
				return nil, status.Errorf(codes.InvalidArgument, "invalid mountPermissions %s in storage class", v)
			}
		case pvcNamespaceKey:
			volumeMetadataReplaceMap[pvcNamespaceMetadata] = v
		case pvcNameKey:
			volumeMetadataReplaceMap[pvcNameMetadata] = v
		case pvNameKey:
			volumeMetadataReplaceMap[pvNameMetadata] = v
		default:
			return nil, status.Errorf(codes.InvalidArgument, "invalid parameter %q in storage class", k)
		}
	}

	// The default resource group is the cluster's, so a file share in another subscription needs its own.
	if options.SubscriptionID != "" && !strings.EqualFold(options.SubscriptionID, defaults.SubscriptionID) && resourceGroup == "" {
		return nil, status.Errorf(codes.InvalidArgument, "resourceGroup must be provided in cross subscription(%s)", options.SubscriptionID)
	}
	// An empty value means the default, as in classic.
	if options.Location == "" {
		options.Location = defaults.Location
	}
	if options.SubscriptionID == "" {
		options.SubscriptionID = defaults.SubscriptionID
	}
	if options.ResourceGroup == "" {
		options.ResourceGroup = defaults.ResourceGroup
	}

	tags, err := ConvertTagsToMap(customTags, tagValueDelimiter)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}
	options.Tags = tags
	options.FolderName = replaceWithMap(folderName, volumeMetadataReplaceMap)

	// NFS is the only protocol that Microsoft.FileShares supports, so every request that passes the checks above is for NFS.
	options.ShareName, err = getMFSFileShareName(shareName, shareNamePrefix, volumeName, nfs, volumeMetadataReplaceMap)
	if err != nil {
		return nil, err
	}

	// A file share has at least the minimum size of a provisioned v2 share. The default IOPS and throughput
	// are the provisioned v2 SSD values for the size.
	if requestGiB > math.MaxInt32 {
		return nil, status.Errorf(codes.InvalidArgument, "volume size %d GiB is too large", requestGiB)
	}
	options.SizeGiB = int32(max(requestGiB, minimumV2ShareSize))
	options.ProvisionedIOPerSec = *getDefaultIOPS(int(options.SizeGiB), premiumv2)
	options.ProvisionedThroughputMiBPerSec = *getDefaultBandwidth(int(options.SizeGiB), premiumv2)
	if provisionedIOPerSec != nil {
		options.ProvisionedIOPerSec = *provisionedIOPerSec
	}
	if provisionedThroughputMiBPerSec != nil {
		options.ProvisionedThroughputMiBPerSec = *provisionedThroughputMiBPerSec
	}
	return options, nil
}

// getMFSFileShareName returns the name of the file share: shareName with the templates replaced, or the
// optional prefix and the volume name. An NFS file share with no prefix gets "pvcn" in place of the first "pvc"
// of the volume name, as in classic. It changes the name as classic does: lowercase, at most 63 characters,
// and "--" replaced once.
// Differs from classic: an invalid name returns InvalidArgument. Classic makes up a random name, which is
// different on every retry of the same request.
func getMFSFileShareName(shareName, shareNamePrefix, volumeName, protocol string, replaceMap map[string]string) (string, error) {
	if !isSupportedShareNamePrefix(shareNamePrefix) {
		return "", status.Errorf(codes.InvalidArgument,
			"shareNamePrefix(%s) can only contain lowercase letters, numbers, hyphens, and length should be less than 21", shareNamePrefix)
	}

	name := replaceWithMap(shareName, replaceMap)
	if name == "" {
		name = volumeName
		if shareNamePrefix != "" {
			name = shareNamePrefix + "-" + volumeName
		} else if protocol == nfs {
			name = strings.Replace(name, "pvc", "pvcn", 1)
		}
	}

	validName := strings.ToLower(name)
	if len(validName) > fileShareNameMaxLength {
		validName = validName[:fileShareNameMaxLength]
	}
	validName = strings.ReplaceAll(validName, "--", "-")
	if !mfsShareNameRegexp.MatchString(validName) || strings.Contains(validName, "--") {
		return "", status.Errorf(codes.InvalidArgument,
			"file share name %q is not valid for Microsoft.FileShares: a name has 3 to 63 lowercase letters, numbers, and hyphens, starts and ends with a letter or number, and has no two hyphens in a row, set shareName to a valid name, or remove it to use the volume name", name)
	}
	return validName, nil
}
