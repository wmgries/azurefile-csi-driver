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
	"unicode"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/to"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/fileshares/armfileshares"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"sigs.k8s.io/cloud-provider-azure/pkg/consts"
)

// mfsUnsupportedParameter is the guidance for a StorageClass parameter that does not apply to Microsoft.FileShares.
type mfsUnsupportedParameter struct {
	reason string
	fix    string
}

const mfsRemoveParameter = "remove the parameter"

// mfsCreateFolderReason is the reason that createFolderIfNotExist does not apply, as a StorageClass parameter and as a
// volume attribute.
const mfsCreateFolderReason = "the driver creates the folder with FileREST and a storage account key, and " + microsoftFileShares + " does not support either"

var (
	mfsSMBOnly = mfsUnsupportedParameter{
		reason: "the parameter applies to SMB only and " + microsoftFileShares + " supports NFS only",
		fix:    "remove the parameter, or remove resourceProvider to create a classic SMB file share",
	}
	mfsNoStorageAccount = mfsUnsupportedParameter{
		reason: "a file share is a top-level resource and does not use a storage account",
		fix:    mfsRemoveParameter,
	}
	mfsNoHostName = mfsUnsupportedParameter{
		reason: microsoftFileShares + " sets the host name of each file share",
		fix:    mfsRemoveParameter,
	}
	mfsNoAccountKey = mfsUnsupportedParameter{
		reason: microsoftFileShares + " does not support storage account keys",
		fix:    mfsRemoveParameter,
	}
	mfsNoAccessTier = mfsUnsupportedParameter{
		reason: "file shares use the provisioned v2 billing model",
		fix:    "remove the parameter, and use provisionedIOPS and provisionedBandwidth to set performance",
	}
)

// mfsUnsupportedParameters are the StorageClass parameters of the classic driver that do not apply to
// Microsoft.FileShares, with the reason and the fix for each. The key is the lower case parameter name.
var mfsUnsupportedParameters = map[string]mfsUnsupportedParameter{
	skuNameField: {
		reason: microsoftFileShares + " sets media tier and redundancy as separate parameters",
		fix:    "use mediaTier and redundancy",
	},
	storageAccountTypeField: {
		reason: microsoftFileShares + " sets media tier and redundancy as separate parameters",
		fix:    "use mediaTier and redundancy",
	},
	shareAccessTierField: mfsNoAccessTier,
	accessTierField:      mfsNoAccessTier,

	storageAccountField:              mfsNoStorageAccount,
	createAccountField:               mfsNoStorageAccount,
	matchTagsField:                   mfsNoStorageAccount,
	selectRandomMatchingAccountField: mfsNoStorageAccount,
	accountQuotaField:                mfsNoStorageAccount,
	enableLargeFileSharesField:       mfsNoStorageAccount,
	accountAccessTierField:           mfsNoStorageAccount,
	allowBlobPublicAccessField:       mfsNoStorageAccount,
	allowCrossTenantReplicationField: mfsNoStorageAccount,

	serverNameField:            mfsNoHostName,
	storageEndpointSuffixField: mfsNoHostName,

	allowSharedKeyAccessField: mfsNoAccountKey,
	storeAccountKeyField:      mfsNoAccountKey,
	getLatestAccountKeyField:  mfsNoAccountKey,
	secretNameField:           mfsNoAccountKey,
	secretNamespaceField:      mfsNoAccountKey,
	useSecretCacheField:       mfsNoAccountKey,

	useDataPlaneAPIField: {
		reason: microsoftFileShares + " manages file shares through Azure Resource Manager only",
		fix:    mfsRemoveParameter,
	},
	createFolderIfNotExistField: {
		reason: mfsCreateFolderReason,
		fix:    "remove the parameter, and create the folder from a pod that mounts the file share",
	},
	requireInfraEncryptionField: {
		reason: microsoftFileShares + " does not support infrastructure encryption yet",
		fix:    "remove the parameter, or remove resourceProvider to create a classic file share",
	},
	disableDeleteRetentionPolicyField: {
		reason: microsoftFileShares + " does not support soft-delete yet and does not keep deleted file shares",
		fix:    mfsRemoveParameter,
	},

	diskNameField:                   mfsSMBOnly,
	enableMultichannelField:         mfsSMBOnly,
	clientIDField:                   mfsSMBOnly,
	tenantIDField:                   mfsSMBOnly,
	mountWithManagedIdentityField:   mfsSMBOnly,
	mountWithWITokenField:           mfsSMBOnly,
	mountWithOAuthTokenField:        mfsSMBOnly,
	confidentialContainerLabelField: mfsSMBOnly,
	runtimeClassHandlerField:        mfsSMBOnly,
}

// mfsShareNameRegexp is the name pattern of a file share of Microsoft.FileShares, 3 to 63 characters, without the
// rule that a name has no two hyphens in a row, because Go's regexp has no lookahead.
var mfsShareNameRegexp = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$`)

// mfsCreateDefaults are the values that a StorageClass can leave out, from the cloud config.
type mfsCreateDefaults struct {
	Location       string
	SubscriptionID string
	ResourceGroup  string
	// SubnetName is the subnet of a private endpoint when the StorageClass sets none. A service endpoint does not use it:
	// with no subnetName, the driver enables the service endpoint on every subnet of the VNet.
	SubnetName string
}

// mfsCreateOptions is the request for a new file share, from the StorageClass parameters.
type mfsCreateOptions struct {
	ShareName string
	// GeneratedShareName is true when the driver made the file share name from the volume name, and false when the
	// StorageClass set it with shareName. The name of the private endpoint and the cleanup after a failed
	// CreateVolume depend on it.
	GeneratedShareName bool
	Location           string
	SubscriptionID     string
	ResourceGroup      string
	SizeGiB            int32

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

	// SubnetFromCloudConfig is true when the StorageClass sets no subnetName of a private endpoint, and the subnet comes
	// from the cloud config. A subnet that does not exist is then a problem of the cluster and not of the request.
	SubnetFromCloudConfig bool

	// AllowedSubnets are the resource IDs of the subnets that can reach the file share. The parser leaves them
	// empty. The caller sets them after it enables the service endpoint on each subnet.
	AllowedSubnets []string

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
	var mediaTier, redundancy, protocol, fsType, rootSquashType, publicNetworkAccess, networkEndpointType string
	var fsGroupChangePolicy, privateDNSZoneResourceGroup string
	var provisionedIOPerSec, provisionedThroughputMiBPerSec *int32
	volumeMetadataReplaceMap := map[string]string{}

	// Parameter names are not case sensitive.
	for k, v := range parameters {
		switch strings.ToLower(k) {
		case resourceProviderField:
			// The resource provider selects this code. It has no field here.
		case mediaTierField:
			mediaTier = v
		case redundancyField:
			redundancy = v
		case protocolField:
			protocol = v
		case fsTypeField:
			fsType = v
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
			rootSquashType = v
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
			publicNetworkAccess = v
		case networkEndpointTypeField:
			networkEndpointType = v
		case vnetResourceGroupField:
			options.VNetResourceGroup = v
		case vnetNameField:
			options.VNetName = v
		case subnetNameField:
			options.SubnetName = v
		case vnetLinkNameField:
			options.VNetLinkName = v
		case privateDNSZoneResourceGroupField:
			privateDNSZoneResourceGroup = v
		case tagsField:
			customTags = v
		case tagValueDelimiterField:
			tagValueDelimiter = v
		case fsGroupChangePolicyField:
			fsGroupChangePolicy = v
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
			if unsupported, ok := mfsUnsupportedParameters[strings.ToLower(k)]; ok {
				return nil, status.Errorf(codes.InvalidArgument, "parameter %q is not supported when resourceProvider is %s: %s, %s", k, microsoftFileShares, unsupported.reason, unsupported.fix)
			}
			return nil, status.Errorf(codes.InvalidArgument, "invalid parameter %q in storage class", k)
		}
	}

	// The values of mediaTier and redundancy are not case sensitive, and neither is networkEndpointType, as in
	// classic. Differs from classic: the values of protocol, fsType, rootSquashType, and publicNetworkAccess are not case
	// sensitive either. Classic compares them as they are, and the other values here are not case sensitive, so a
	// customer would have to know which are. The driver writes the spelling of the API and of the node.
	if !isSupportedMFSMediaTier(mediaTier) {
		return nil, status.Errorf(codes.InvalidArgument, "mediaTier %q is not supported by %s yet: use %q", mediaTier, microsoftFileShares, armfileshares.MediaTierSSD)
	}
	if !isSupportedMFSRedundancy(redundancy) {
		return nil, status.Errorf(codes.InvalidArgument, "redundancy %q is not supported by %s yet: use %q or %q", redundancy, microsoftFileShares, armfileshares.RedundancyLocal, armfileshares.RedundancyZone)
	}
	if !isSupportedMFSRootSquashType(rootSquashType) {
		return nil, status.Errorf(codes.InvalidArgument, "rootSquashType %q is not supported when resourceProvider is %s: use one of %v", rootSquashType, microsoftFileShares, armfileshares.PossibleShareRootSquashValues())
	}
	// The node uses this value, and it rejects an invalid one, so a volume would be created and never mount.
	if !isSupportedFSGroupChangePolicy(fsGroupChangePolicy) {
		return nil, status.Errorf(codes.InvalidArgument, "fsGroupChangePolicy(%s) is not supported, supported fsGroupChangePolicy list: %v", fsGroupChangePolicy, supportedFSGroupChangePolicyList)
	}
	if !isSupportedMFSPublicNetworkAccess(publicNetworkAccess) {
		return nil, status.Errorf(codes.InvalidArgument, "publicNetworkAccess %q is not supported when resourceProvider is %s: use %q or %q", publicNetworkAccess, microsoftFileShares, armfileshares.PublicNetworkAccessEnabled, armfileshares.PublicNetworkAccessDisabled)
	}
	if !isSupportedNetworkEndpointType(networkEndpointType) {
		return nil, status.Errorf(codes.InvalidArgument, "networkEndpointType %q is not supported when resourceProvider is %s: use \"serviceEndpoint\" or \"privateEndpoint\"", networkEndpointType, microsoftFileShares)
	}
	if protocol != "" && !strings.EqualFold(protocol, nfs) {
		return nil, status.Errorf(codes.InvalidArgument, "protocol %q is not supported when resourceProvider is %s: %s supports NFS only, use protocol %q, or remove resourceProvider to create a classic SMB file share", protocol, microsoftFileShares, microsoftFileShares, nfs)
	}
	if fsType != "" && !strings.EqualFold(fsType, nfs) {
		if isDiskFsType(strings.ToLower(fsType)) {
			return nil, status.Errorf(codes.InvalidArgument, "fsType %q is not supported when resourceProvider is %s: the driver puts disk file systems in a VHD on an SMB file share, remove fsType, or set it to %q", fsType, microsoftFileShares, nfs)
		}
		return nil, status.Errorf(codes.InvalidArgument, "fsType %q is not supported when resourceProvider is %s: %s supports NFS only, remove fsType, or set it to %q", fsType, microsoftFileShares, microsoftFileShares, nfs)
	}

	// Differs from classic: the subnet of a private endpoint is resolved and checked here, before any file share exists.
	// Classic uses the subnetName of the cloud config when the StorageClass sets none, and does not check it. An empty
	// subnet fails in the Azure SDK, and a list of subnets fails at Azure, in the step that creates the private
	// endpoint, which comes after the storage account. For a file share, that step comes after the file share, so the
	// driver would create it and then delete it. The check of a list in the StorageClass is the one of classic.
	if strings.EqualFold(networkEndpointType, privateEndpoint) {
		if options.SubnetName == "" {
			options.SubnetName = defaults.SubnetName
			options.SubnetFromCloudConfig = true
		}
		if strings.Contains(options.SubnetName, ",") {
			return nil, status.Errorf(codes.InvalidArgument, "subnetName(%s) can only contain one subnet for private endpoint: set subnetName in the StorageClass to the subnet of the private endpoint", options.SubnetName)
		}
		// A subnet name has letters, numbers, underscores, periods, and hyphens, so a name with white space, such as a
		// value of only spaces, can only fail at Azure. A value of only spaces is not the default, so it is an error too.
		if strings.ContainsFunc(options.SubnetName, unicode.IsSpace) {
			return nil, status.Errorf(codes.InvalidArgument, "subnetName(%q) cannot contain white space: set subnetName in the StorageClass, or in the cloud config, to the name of one subnet", options.SubnetName)
		}
		if options.SubnetName == "" {
			return nil, status.Errorf(codes.InvalidArgument, "a private endpoint needs a subnet: set subnetName in the StorageClass, or subnetName in the cloud config")
		}
	}
	if strings.EqualFold(publicNetworkAccess, string(armfileshares.PublicNetworkAccessDisabled)) && !strings.EqualFold(networkEndpointType, privateEndpoint) {
		return nil, status.Errorf(codes.InvalidArgument, "publicNetworkAccess \"Disabled\" blocks service endpoint access to the file share: set networkEndpointType to privateEndpoint, or set publicNetworkAccess to \"Enabled\"")
	}
	// Without a private endpoint the parameter has no effect, and the driver does not ignore it, as classic.
	if privateDNSZoneResourceGroup != "" && !strings.EqualFold(networkEndpointType, privateEndpoint) {
		return nil, status.Errorf(codes.InvalidArgument, "%s(%s) is only supported with private endpoint", privateDNSZoneResourceGroupField, privateDNSZoneResourceGroup)
	}

	// The defaults are SSD and Local, so only a value that is not the default changes the options.
	// The API spelling is used, because the value of the parameter is not case sensitive.
	if strings.EqualFold(redundancy, string(armfileshares.RedundancyZone)) {
		options.Redundancy = armfileshares.RedundancyZone
	}
	if rootSquashType != "" {
		// isSupportedMFSRootSquashType accepted the value, so it matches one spelling of the API.
		options.RootSquash = matchMFSValue(armfileshares.PossibleShareRootSquashValues(), rootSquashType)
	}
	if publicNetworkAccess != "" {
		options.PublicNetworkAccess = matchMFSValue(armfileshares.PossiblePublicNetworkAccessValues(), publicNetworkAccess)
	}
	if networkEndpointType != "" {
		// The value is not case sensitive. Store the driver's lower case spelling, so that a comparison with
		// serviceEndpoint or privateEndpoint works for any spelling in the StorageClass.
		options.NetworkEndpointType = strings.ToLower(networkEndpointType)
	}
	options.PrivateDNSZoneResourceGroup = privateDNSZoneResourceGroup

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
	// The driver sets these two tags on every file share it creates. A customer tag must not replace them,
	// because the ownership tag decides whether a request can take an existing file share.
	for _, reserved := range []string{consts.CreatedByTag, mfsVolumeNameTag} {
		for key := range tags {
			if strings.EqualFold(key, reserved) {
				return nil, status.Errorf(codes.InvalidArgument, "tag %q in parameter \"tags\" is reserved for the driver when resourceProvider is %s: remove the tag", key, microsoftFileShares)
			}
		}
	}
	options.Tags = tags
	options.FolderName = replaceWithMap(folderName, volumeMetadataReplaceMap)

	// NFS is the only protocol that Microsoft.FileShares supports, so every request that passes the checks above is for NFS.
	options.ShareName, options.GeneratedShareName, err = getMFSFileShareName(shareName, shareNamePrefix, volumeName, nfs, volumeMetadataReplaceMap)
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
// and "--" replaced once. The second result is true when the driver made the name from the volume name.
//
// Differs from classic: an invalid name returns InvalidArgument. Classic makes up a random name, which is
// different on every retry of the same request.
//
// Differs from classic: the name is generated when shareName expands to an empty name, for example a template with a
// parameter that has no value, because the file share then has the name of the volume. The classic cleanup tests the
// shareName parameter before the templates are replaced.
func getMFSFileShareName(shareName, shareNamePrefix, volumeName, protocol string, replaceMap map[string]string) (string, bool, error) {
	if !isSupportedShareNamePrefix(shareNamePrefix) {
		return "", false, status.Errorf(codes.InvalidArgument,
			"shareNamePrefix(%s) can only contain lowercase letters, numbers, hyphens, and length should be less than 21", shareNamePrefix)
	}

	name := replaceWithMap(shareName, replaceMap)
	generated := name == ""
	if generated {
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
		return "", false, status.Errorf(codes.InvalidArgument,
			"file share name %q is not valid for Microsoft.FileShares: a name has 3 to 63 lowercase letters, numbers, and hyphens, starts and ends with a letter or number, and has no two hyphens in a row, set shareName to a valid name, or remove it to use the volume name", name)
	}
	return validName, generated, nil
}

// The isSupportedMFS functions are like isSupportedPublicNetworkAccess and the other classic checks. An empty
// value is valid, because it means the default.

func isSupportedMFSMediaTier(mediaTier string) bool {
	return mediaTier == "" || strings.EqualFold(mediaTier, string(armfileshares.MediaTierSSD))
}

func isSupportedMFSRedundancy(redundancy string) bool {
	return redundancy == "" ||
		strings.EqualFold(redundancy, string(armfileshares.RedundancyLocal)) ||
		strings.EqualFold(redundancy, string(armfileshares.RedundancyZone))
}

func isSupportedMFSRootSquashType(rootSquashType string) bool {
	return rootSquashType == "" || matchMFSValue(armfileshares.PossibleShareRootSquashValues(), rootSquashType) != nil
}

func isSupportedMFSPublicNetworkAccess(publicNetworkAccess string) bool {
	return publicNetworkAccess == "" || matchMFSValue(armfileshares.PossiblePublicNetworkAccessValues(), publicNetworkAccess) != nil
}

// matchMFSValue returns the value of the API that equals the value of the request without regard to case, or nil.
func matchMFSValue[T ~string](possible []T, value string) *T {
	for _, candidate := range possible {
		if strings.EqualFold(string(candidate), value) {
			return &candidate
		}
	}
	return nil
}
