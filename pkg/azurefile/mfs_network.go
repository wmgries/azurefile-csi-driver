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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/arm"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/fileshares/armfileshares"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/network/armnetwork/v9"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/privatedns/armprivatedns"
	"google.golang.org/grpc/codes"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/cloud-provider-azure/pkg/azclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/privateendpointclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/consts"
	"sigs.k8s.io/cloud-provider-azure/pkg/provider/storage"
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

// getMFSNetworkClientFactory returns the client factory for the subscription of the network resources of the cluster.
func (d *fileSharesResourceProvider) getMFSNetworkClientFactory() (azclient.ClientFactory, error) {
	if d.cloud == nil || d.cloud.NetworkClientFactory == nil {
		return nil, fmt.Errorf("cloud or NetworkClientFactory is nil")
	}
	return d.cloud.NetworkClientFactory, nil
}

// getMFSPrivateEndpointClient returns the client for private endpoints in the subscription of the network resources
// of the cluster. CreateVolume creates the private endpoint in this subscription, so no other subscription has one
// that the driver created.
func (d *fileSharesResourceProvider) getMFSPrivateEndpointClient() (privateendpointclient.Interface, error) {
	factory, err := d.getMFSNetworkClientFactory()
	if err != nil {
		return nil, err
	}
	return factory.GetPrivateEndpointClient(), nil
}

// getMFSNetworkSubscriptionID returns the subscription of the network resources of the cluster, the one that the
// client of getMFSPrivateEndpointClient uses. It is the compute subscription when the cloud config sets no other.
func (d *fileSharesResourceProvider) getMFSNetworkSubscriptionID() string {
	if d.cloud.NetworkResourceSubscriptionID != "" {
		return d.cloud.NetworkResourceSubscriptionID
	}
	return d.cloud.SubscriptionID
}

// getMFSDefaultVNetResourceGroup returns the resource group where CreateVolume creates the private endpoint when the
// StorageClass sets no vnetResourceGroup: the one of the cloud config, or the resource group of the cluster.
func (d *fileSharesResourceProvider) getMFSDefaultVNetResourceGroup() string {
	if d.cloud.VnetResourceGroup != "" {
		return d.cloud.VnetResourceGroup
	}
	return d.cloud.ResourceGroup
}

// mfsPrivateEndpointRef is the resource group and the name of a private endpoint that can belong to a file share.
type mfsPrivateEndpointRef struct {
	resourceGroup string
	name          string
}

// String describes the private endpoint in a message.
func (e mfsPrivateEndpointRef) String() string {
	return fmt.Sprintf("private endpoint %s in resource group %s", e.name, e.resourceGroup)
}

// findMFSPrivateEndpoints returns the private endpoints that can be the ones that the driver created for the file
// share. DeleteVolume does not know how the name of the file share was made, so it looks for both names of the private
// endpoint. share is nil when the file share does not exist.
//
// With a file share, the connections of the file share give each private endpoint with its resource group, so this
// finds a private endpoint in any VNet resource group. A connection counts only if it has one of the two names and
// is in the network subscription, because the client can reach no other subscription.
//
// Without a file share there are no connections, so this returns the two names in the default VNet resource group.
// A private endpoint in another resource group is not found. That needs a file share that someone deleted outside the
// driver, because the driver deletes the private endpoint before the file share. The design spec asks whether
// CreateVolume should record the resource group, so that the lookup finds it (question 18).
func (d *fileSharesResourceProvider) findMFSPrivateEndpoints(id MFSVolumeID, share *armfileshares.FileShare) []mfsPrivateEndpointRef {
	names := []string{getMFSPrivateEndpointName(id, true)}
	if hashed := getMFSPrivateEndpointName(id, false); hashed != names[0] {
		names = append(names, hashed)
	}

	var found []mfsPrivateEndpointRef
	if share == nil {
		resourceGroup := d.getMFSDefaultVNetResourceGroup()
		klog.V(2).Infof("file share(%s) does not exist, so there are no connections, and the driver looks for its private endpoint only in the default VNet resource group %s", id, resourceGroup)
		for _, name := range names {
			found = append(found, mfsPrivateEndpointRef{resourceGroup: resourceGroup, name: name})
		}
		return found
	}
	if share.Properties == nil {
		return nil
	}

	networkSubscriptionID := d.getMFSNetworkSubscriptionID()
	for _, connection := range share.Properties.PrivateEndpointConnections {
		if connection == nil || connection.Properties == nil || connection.Properties.PrivateEndpoint == nil {
			continue
		}
		privateEndpointID, err := arm.ParseResourceID(ptr.Deref(connection.Properties.PrivateEndpoint.ID, ""))
		if err != nil || !slices.ContainsFunc(names, func(name string) bool { return strings.EqualFold(name, privateEndpointID.Name) }) {
			continue
		}
		if !strings.EqualFold(privateEndpointID.SubscriptionID, networkSubscriptionID) {
			klog.V(2).Infof("private endpoint %s of file share(%s) is in another subscription than the network resources of the cluster, so the driver does not delete it", privateEndpointID, id)
			continue
		}
		found = append(found, mfsPrivateEndpointRef{resourceGroup: privateEndpointID.ResourceGroupName, name: privateEndpointID.Name})
	}
	return found
}

// deleteMFSPrivateEndpoint deletes the private endpoint that the driver created for the file share, and waits for the
// operation. A private endpoint that the read does not find counts as deleted, and so does one that the read does not
// find after its delete returned not found. When the file share does not exist, a read that the identity is not allowed
// to make counts as not found too, with a warning, see the loop. A private endpoint that fails the ownership check is
// not the driver's, so the driver does not change it. The file share delete then fails, if the private endpoint
// connects to this file share, and the customer must delete the private endpoint. share is nil when the file share does
// not exist.
func (d *fileSharesResourceProvider) deleteMFSPrivateEndpoint(ctx context.Context, id MFSVolumeID, share *armfileshares.FileShare) error {
	endpoints := d.findMFSPrivateEndpoints(id, share)
	if len(endpoints) == 0 {
		return nil
	}
	client, err := d.getMFSPrivateEndpointClient()
	if err != nil {
		return newMFSStatusError(codes.Internal, fmt.Sprintf("failed to get private endpoint client: %v", err), id.String(), "")
	}

	for _, endpoint := range endpoints {
		what := endpoint.String()
		privateEndpoint, err := client.Get(ctx, endpoint.resourceGroup, endpoint.name, nil)
		if err != nil {
			if isMFSNotFound(err) {
				klog.V(2).Infof("%s does not exist, skip deleting", endpoint)
				continue
			}
			// With no file share, nothing says that a private endpoint exists. A controller that never created one can lack
			// Microsoft.Network/privateEndpoints/read, because the create reads the private endpoint first, and the error
			// would stop DeleteVolume on every retry, also for a volume with a service endpoint. A file share that has a
			// connection names a private endpoint, so the denial is returned for it. Without a file share every candidate is
			// in the default VNet resource group, so one denial is the answer for all of them.
			if share == nil && isMFSPermissionDeniedError(err) {
				klog.Warningf("could not read %s, so the driver does not look for a private endpoint of file share(%s), which does not exist: %v", endpoint, id, err)
				break
			}
			return newMFSNetworkError(err, "get", what, id)
		}
		if !isOwnedMFSPrivateEndpoint(privateEndpoint, id) {
			klog.V(2).Infof("private endpoint %s was not created by the driver for file share(%s), so the driver does not delete it", ptr.Deref(privateEndpoint.ID, endpoint.name), id)
			continue
		}

		klog.V(2).Infof("begin to delete %s", endpoint)
		if err := client.Delete(ctx, endpoint.resourceGroup, endpoint.name); err != nil {
			// The client waits for the operation, so this 404 can come from the status poll, not the resource. NRP's code
			// returns 404 for an unknown operation, so it looks possible for private endpoints, but looks
			// unlikely for MFS itself. A read decides: 404 means deleted, anything else is the delete error.
			if isMFSNotFound(err) {
				_, getErr := client.Get(ctx, endpoint.resourceGroup, endpoint.name, nil)
				if isMFSNotFound(getErr) {
					klog.V(2).Infof("%s is gone after its delete returned not found", endpoint)
					continue
				}
				if getErr != nil {
					klog.V(2).Infof("could not confirm that %s is gone after its delete returned not found: %v", endpoint, getErr)
				}
			}
			return newMFSNetworkError(err, "delete", what, id)
		}
	}
	return nil
}

const (
	// mfsPrivateDNSZonePrefix comes before the storage endpoint suffix of the cloud in the name of the private DNS zone.
	// Classic builds the same name from "privatelink", the storage type file, and the suffix.
	mfsPrivateDNSZonePrefix = "privatelink.file."
	// mfsVNetLinkSuffix comes after the VNet name in the default name of the VNet link, as for classic.
	mfsVNetLinkSuffix = "-vnetlink"
)

// mfsPrivateDNS says where the private DNS zone and the VNet link of a file share are.
type mfsPrivateDNS struct {
	zoneResourceGroup string
	zoneName          string
	linkName          string
	vnetID            string
}

// mfsNetwork says where the network resources of the private endpoint of a file share are: the VNet, and the private
// DNS zone and the VNet link. CreateVolume resolves it once, so that every step uses the same values.
type mfsNetwork struct {
	vnetResourceGroup string
	vnetName          string
	dns               mfsPrivateDNS
}

// resolveMFSNetwork returns the network resources of the private endpoint of a file share, with the defaults of
// classic. The VNet and its resource group come from the StorageClass, else from the cloud config. The zone is in the
// resource group of the VNet, unless the StorageClass sets privateDNSZoneResourceGroup.
func (d *fileSharesResourceProvider) resolveMFSNetwork(opts *mfsCreateOptions) *mfsNetwork {
	vnetResourceGroup := opts.VNetResourceGroup
	if vnetResourceGroup == "" {
		vnetResourceGroup = d.getMFSDefaultVNetResourceGroup()
	}
	vnetName := opts.VNetName
	if vnetName == "" {
		vnetName = d.cloud.VnetName
	}
	zoneResourceGroup := opts.PrivateDNSZoneResourceGroup
	if zoneResourceGroup == "" {
		zoneResourceGroup = vnetResourceGroup
	}
	linkName := opts.VNetLinkName
	if linkName == "" {
		linkName = vnetName + mfsVNetLinkSuffix
	}
	return &mfsNetwork{
		vnetResourceGroup: vnetResourceGroup,
		vnetName:          vnetName,
		dns: mfsPrivateDNS{
			zoneResourceGroup: zoneResourceGroup,
			zoneName:          mfsPrivateDNSZonePrefix + d.getStorageEndPointSuffix(),
			linkName:          linkName,
			// Differs from classic: the ID has the subscription of the network resources, which is the subscription of the
			// client that creates the link. Classic uses the subscription of the cluster, so with a
			// networkResourceSubscriptionID in the cloud config its link names a VNet that is not in that subscription.
			vnetID: fmt.Sprintf("/subscriptions/%s/resourceGroups/%s/providers/Microsoft.Network/virtualNetworks/%s",
				d.getMFSNetworkSubscriptionID(), vnetResourceGroup, vnetName),
		},
	}
}

// ensureMFSPrivateDNS creates the private DNS zone, and then the VNet link, for the private endpoint of a file share.
// A zone or a link that exists is used as it is, as in classic. The driver does not check the VNet of a link that has
// the name. CreateVolume will call this before it creates the file share, as classic does before it creates a storage
// account, so that a missing permission on the DNS resource group fails the call before the file share exists. The
// driver never deletes the zone or the link, because other volumes, and classic volumes, use them.
//
// Differs from classic: the create is the create-only Create of the azclient, which sends If-None-Match: *. Classic calls
// CreateOrUpdate, an unconditional PUT, which can update a zone or a link that another request created after our read.
// With the header, the create of a resource that exists fails with PreconditionFailed.
func (d *fileSharesResourceProvider) ensureMFSPrivateDNS(ctx context.Context, network *mfsNetwork, id MFSVolumeID) error {
	factory, err := d.getMFSNetworkClientFactory()
	if err != nil {
		return newMFSStatusError(codes.Internal, fmt.Sprintf("failed to get network client: %v", err), id.String(), "")
	}
	dns := network.dns

	zone := fmt.Sprintf("private DNS zone %s in resource group %s", dns.zoneName, dns.zoneResourceGroup)
	zoneClient := factory.GetPrivateZoneClient()
	if err := ensureMFSNetworkResource(id, zone,
		func() error {
			_, err := zoneClient.Get(ctx, dns.zoneResourceGroup, dns.zoneName)
			return err
		},
		func() error {
			_, err := zoneClient.Create(ctx, dns.zoneResourceGroup, dns.zoneName,
				armprivatedns.PrivateZone{Location: ptr.To(storage.LocationGlobal)})
			return err
		}); err != nil {
		return err
	}

	link := fmt.Sprintf("virtual network link %s of the %s", dns.linkName, zone)
	linkClient := factory.GetVirtualNetworkLinkClient()
	return ensureMFSNetworkResource(id, link,
		func() error {
			_, err := linkClient.Get(ctx, dns.zoneResourceGroup, dns.zoneName, dns.linkName)
			return err
		},
		func() error {
			_, err := linkClient.Create(ctx, dns.zoneResourceGroup, dns.zoneName, dns.linkName, armprivatedns.VirtualNetworkLink{
				Location: ptr.To(storage.LocationGlobal),
				Properties: &armprivatedns.VirtualNetworkLinkProperties{
					VirtualNetwork:      &armprivatedns.SubResource{ID: ptr.To(dns.vnetID)},
					RegistrationEnabled: ptr.To(false),
				},
			})
			return err
		})
}

// ensureMFSNetworkResource creates a network resource that other volumes share, when a read says it does not exist.
// resource says which one, for the messages.
//
// Differs from classic: a read error means "not found" when its HTTP status is 404. Classic looks for the text NotFound
// in the error, which also matches a 403 for a resource group that has NotFound in its name.
//
// Differs from classic: a failed create is not an error when a read finds the resource afterwards. Another CreateVolume
// can create the resource between our read and our create, and the create then fails with PreconditionFailed, or with
// 409 while the other create still runs. The create can also fail with 404 after it created the resource, because the
// SDK reads the resource when the operation succeeds, and that read can miss it. Classic accepts only an "exists
// already" error of the zone create, and no error of the link create. That error came from the If-None-Match header
// that the older clients of classic sent, and the azclient clients that classic uses send none, so the service does not
// return it for a zone that exists, and the accept path of classic is not reached.
func ensureMFSNetworkResource(id MFSVolumeID, resource string, get, create func() error) error {
	err := get()
	if err == nil {
		return nil
	}
	if !isMFSNotFound(err) {
		return newMFSNetworkError(err, "get", resource, id)
	}
	klog.V(2).Infof("create %s", resource)
	if err := create(); err != nil {
		if get() == nil {
			klog.V(2).Infof("%s exists after its create failed with: %v", resource, err)
			return nil
		}
		return newMFSNetworkError(err, "create", resource, id)
	}
	return nil
}
