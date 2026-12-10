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
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/arm"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/fileshares/armfileshares"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/network/armnetwork/v9"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/privatedns/armprivatedns"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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
	// mfsPrivateEndpointConnectionSuffix ends the name of the connection of a private endpoint to its file share.
	// Differs from classic: the name of the connection has the name of the private endpoint, where classic has the
	// name of the storage account.
	mfsPrivateEndpointConnectionSuffix = "-pvtsvcconn"
	// mfsPrivateEndpointGroupID is the group ID of a file share for a private endpoint connection.
	// Differs from classic: classic uses the storage type, file, for a storage account.
	mfsPrivateEndpointGroupID = "FileShare"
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
	if id.OwnerVolumeName != "" {
		if owner, found := findMFSTag(pe.Tags, mfsVolumeNameTag); !found || owner != id.OwnerVolumeName {
			return false
		}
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
func (d *fileSharesResourceProvider) deleteMFSPrivateEndpoint(ctx context.Context, lock *mfsShareLock, id MFSVolumeID, share *armfileshares.FileShare) error {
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

		if lockErr := lock.VerifyHeld(ctx, id.String()); lockErr != nil {
			return lockErr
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
	// mfsPrivateDNSZoneGroupName is the name of the DNS zone group of a private endpoint. The DNS zone group is a child
	// of the private endpoint, so a fixed name is unique.
	// Differs from classic: classic names it <storage account>-dnszonegroup.
	mfsPrivateDNSZoneGroupName = "default"
)

// mfsPrivateDNS says where the private DNS zone and the VNet link of a file share are.
type mfsPrivateDNS struct {
	zoneResourceGroup string
	zoneName          string
	linkName          string
	vnetID            string
	zoneID            string
}

// mfsNetwork says where the network resources of the private endpoint of a file share are: the VNet and the subnet of
// the private endpoint, and the private DNS zone and the VNet link. CreateVolume resolves it once, so that every step
// of the private endpoint uses the same values.
type mfsNetwork struct {
	vnetResourceGroup string
	vnetName          string
	subnetName        string
	// namedByRequest is true when the StorageClass sets the subnet, or the VNet. Otherwise all of them come from the
	// cloud config, so a subnet that does not exist is a problem of the cluster, and not of the request.
	namedByRequest bool
	// vnetNamedByRequest is true when the StorageClass sets the VNet or its resource group. A StorageClass that sets
	// only the subnet uses the VNet of the cloud config, so a VNet that does not exist is a problem of the cluster.
	vnetNamedByRequest bool
	dns                mfsPrivateDNS
}

// resolveMFSNetwork returns the network resources of the private endpoint of a file share, with the defaults of
// classic. The VNet and its resource group come from the StorageClass, else from the cloud config. The zone is in the
// resource group of the VNet, unless the StorageClass sets privateDNSZoneResourceGroup. opts.SubnetName has the subnet
// of the StorageClass, else the one of the cloud config, from the parser.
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
	zoneName := mfsPrivateDNSZonePrefix + d.getStorageEndPointSuffix()
	networkSubscriptionID := d.getMFSNetworkSubscriptionID()
	// Differs from classic: the IDs of the VNet of the link and of the zone of the DNS zone group have the subscription
	// of the network resources, which is the subscription of the clients that create the link and the zone. Classic uses
	// the subscription of the cluster, so with a networkResourceSubscriptionID in the cloud config its link names a VNet
	// that is not in that subscription, and its DNS zone group names a zone that is not in it.
	return &mfsNetwork{
		vnetResourceGroup:  vnetResourceGroup,
		vnetName:           vnetName,
		subnetName:         opts.SubnetName,
		namedByRequest:     !opts.SubnetFromCloudConfig || opts.VNetName != "" || opts.VNetResourceGroup != "",
		vnetNamedByRequest: opts.VNetName != "" || opts.VNetResourceGroup != "",
		dns: mfsPrivateDNS{
			zoneResourceGroup: zoneResourceGroup,
			zoneName:          zoneName,
			linkName:          linkName,
			vnetID: fmt.Sprintf("/subscriptions/%s/resourceGroups/%s/providers/Microsoft.Network/virtualNetworks/%s",
				networkSubscriptionID, vnetResourceGroup, vnetName),
			zoneID: fmt.Sprintf("/subscriptions/%s/resourceGroups/%s/providers/Microsoft.Network/privateDnsZones/%s",
				networkSubscriptionID, zoneResourceGroup, zoneName),
		},
	}
}

// ensureMFSPrivateDNS creates the private DNS zone, and then the VNet link, for the private endpoint of a file share.
// An existing zone is used as it is; an existing VNet link must point to the target VNet (otherwise FailedPrecondition,
// unlike classic which does not check the link's VNet). CreateVolume calls this before it creates the file share, as
// classic does before it creates a storage account, so that a missing permission on the DNS resource group fails the
// call before the file share exists. The driver never deletes the zone or the link, because other volumes, and classic
// volumes, use them.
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
			existing, err := linkClient.Get(ctx, dns.zoneResourceGroup, dns.zoneName, dns.linkName)
			if err != nil {
				return err
			}
			var existingVNetID string
			if existing != nil && existing.Properties != nil && existing.Properties.VirtualNetwork != nil {
				existingVNetID = ptr.Deref(existing.Properties.VirtualNetwork.ID, "")
			}
			if !strings.EqualFold(existingVNetID, dns.vnetID) {
				actualDesc := existingVNetID
				if actualDesc == "" {
					actualDesc = "no virtual network"
				}
				return newMFSStatusError(codes.FailedPrecondition,
					fmt.Sprintf("%s points to %s, not %s", link, actualDesc, dns.vnetID),
					id.String(),
					"the driver did not overwrite the existing link: set vnetLinkName in the StorageClass to another name, or update the existing virtual network link to point to "+dns.vnetID)
			}
			return nil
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
	if _, ok := status.FromError(err); ok {
		return err
	}
	if !isMFSNotFound(err) {
		return newMFSNetworkError(err, "get", resource, id)
	}
	klog.V(2).Infof("create %s", resource)
	if err := create(); err != nil {
		rereadErr := get()
		if rereadErr == nil {
			klog.V(2).Infof("%s exists after its create failed with: %v", resource, err)
			return nil
		}
		if _, ok := status.FromError(rereadErr); ok {
			return rereadErr
		}
		return newMFSNetworkError(err, "create", resource, id)
	}
	return nil
}

// ensureMFSPrivateEndpoint creates the private endpoint that connects a VNet subnet to the file share, or accepts the
// one that the driver created for this file share earlier. The private endpoint has the fixed name of
// getMFSPrivateEndpointName, in the VNet resource group, and the created-by tag. It returns where the private
// endpoint is, for its DNS zone group. opts.SubnetName must be the one subnet of the private endpoint.
//
// A private endpoint with the name that the driver did not create for this file share is never changed:
// FailedPrecondition. One that the driver created, and that is not provisioned, is written again, which repairs a
// failed one, and an operation that is still running returns Aborted, so that the sidecar retries.
//
// The private endpoint is in the region of its VNet, and not in the region of the file share. Network rejects a private
// endpoint in another region than its VNet, and a file share can be in a region other than the one of the cluster, so
// the private endpoint has the region of the VNet: see getMFSVNetLocation.
//
// Differs from classic: the driver reads the private endpoint first, and checks that it is its own. Classic sends an
// unconditional CreateOrUpdate on every call, with no read. Classic also puts the private endpoint in the region of the
// storage account, so for an account in a region other than the one of the VNet, Network rejects it.
func (d *fileSharesResourceProvider) ensureMFSPrivateEndpoint(ctx context.Context, opts *mfsCreateOptions, network *mfsNetwork, id MFSVolumeID) (mfsPrivateEndpointRef, error) {
	factory, err := d.getMFSNetworkClientFactory()
	if err != nil {
		return mfsPrivateEndpointRef{}, newMFSStatusError(codes.Internal, fmt.Sprintf("failed to get network client: %v", err), id.String(), "")
	}
	endpoint := mfsPrivateEndpointRef{resourceGroup: network.vnetResourceGroup, name: getMFSPrivateEndpointName(id, opts.GeneratedShareName)}
	what := endpoint.String()

	client := factory.GetPrivateEndpointClient()
	existing, err := client.Get(ctx, endpoint.resourceGroup, endpoint.name, nil)
	switch {
	case err == nil:
		if !isOwnedMFSPrivateEndpoint(existing, id) {
			return mfsPrivateEndpointRef{}, newMFSPrivateEndpointConflict(existing, endpoint, id)
		}
		switch state := ptr.Deref(existing.Properties.ProvisioningState, ""); state {
		case armnetwork.ProvisioningStateSucceeded:
			klog.V(2).Infof("%s already exists, skip creating", what)
			return endpoint, nil
		case armnetwork.ProvisioningStateFailed, armnetwork.ProvisioningStateCanceled:
			klog.V(2).Infof("%s is in provisioning state %s, creating it again", what, state)
		default:
			return mfsPrivateEndpointRef{}, status.Errorf(codes.Aborted, "%s is being provisioned, its provisioning state is %q", what, state)
		}
	case isMFSNotFound(err):
	default:
		return mfsPrivateEndpointRef{}, newMFSNetworkError(err, "get", what, id)
	}

	// The VNet comes before the subnet, because the read of the subnet can write it.
	location, err := d.getMFSVNetLocation(ctx, factory, network, id)
	if err != nil {
		return mfsPrivateEndpointRef{}, err
	}
	subnet, err := d.getMFSPrivateEndpointSubnet(ctx, factory, network, id)
	if err != nil {
		return mfsPrivateEndpointRef{}, err
	}
	klog.V(2).Infof("begin to create %s in subnet %s of VNet %s in %s, for the file share in %s", what, network.subnetName, network.vnetName, location, opts.Location)
	start := time.Now()
	tags := map[string]*string{consts.CreatedByTag: ptr.To(mfsCreatedByValue)}
	if id.OwnerVolumeName != "" {
		tags[mfsVolumeNameTag] = ptr.To(id.OwnerVolumeName)
	}
	_, err = client.CreateOrUpdate(ctx, endpoint.resourceGroup, endpoint.name, armnetwork.PrivateEndpoint{
		Location: ptr.To(location),
		Tags:     tags,
		Properties: &armnetwork.PrivateEndpointProperties{
			Subnet: subnet,
			PrivateLinkServiceConnections: []*armnetwork.PrivateLinkServiceConnection{{
				Name: ptr.To(endpoint.name + mfsPrivateEndpointConnectionSuffix),
				Properties: &armnetwork.PrivateLinkServiceConnectionProperties{
					GroupIDs:             []*string{ptr.To(mfsPrivateEndpointGroupID)},
					PrivateLinkServiceID: ptr.To(id.String()),
				},
			}},
		},
	})
	if err != nil {
		return mfsPrivateEndpointRef{}, newMFSNetworkError(err, "create", what, id)
	}
	klog.V(2).Infof("create %s successfully in %s", what, time.Since(start).Round(time.Millisecond))
	return endpoint, nil
}

// getMFSVNetLocation returns the region of the VNet of the private endpoint, which is the region that the private
// endpoint must have. The subnet has no region, so a VNet that the StorageClass names is read, which needs
// Microsoft.Network/virtualNetworks/read. The region of a VNet cannot change, so the driver does not cache it.
//
// The VNet of the cloud config is the VNet of the nodes, and a network interface is in the region of its VNet, so its
// region is the location of the cloud config. The driver does not read that VNet, so the cluster needs no permission
// that classic does not need: classic never reads a VNet. A cloud config with no location is read as well.
func (d *fileSharesResourceProvider) getMFSVNetLocation(ctx context.Context, factory azclient.ClientFactory, network *mfsNetwork, id MFSVolumeID) (string, error) {
	if !network.vnetNamedByRequest && d.cloud.Location != "" {
		return d.cloud.Location, nil
	}
	what := fmt.Sprintf("VNet %s in resource group %s", network.vnetName, network.vnetResourceGroup)
	vnet, err := factory.GetVirtualNetworkClient().Get(ctx, network.vnetResourceGroup, network.vnetName, nil)
	if err != nil {
		if isMFSNotFound(err) {
			return "", newMFSNetworkNotFoundError(err, what, network.vnetNamedByRequest, mfsVNetFromCloudConfigHint, id)
		}
		return "", newMFSNetworkError(err, "get", what, id)
	}
	if vnet == nil || ptr.Deref(vnet.Location, "") == "" {
		return "", newMFSStatusError(codes.Internal, fmt.Sprintf("the %s has no location", what), id.String(), "")
	}
	return *vnet.Location, nil
}

const (
	mfsSubnetFromCloudConfigHint = "The StorageClass names no subnet and no VNet, so they come from the cloud config: fix the cloud config, or set subnetName, vnetName, and vnetResourceGroup in the StorageClass."
	mfsVNetFromCloudConfigHint   = "The StorageClass names no VNet, so it comes from the cloud config: fix the cloud config, or set vnetName and vnetResourceGroup in the StorageClass."
)

// newMFSNetworkNotFoundError returns the error for a subnet or a VNet that does not exist: InvalidArgument when the
// request names it, and FailedPrecondition, with the hint for the cloud config, when the cloud config does, because
// the cluster has the problem and an administrator can fix it, and then the same request can succeed.
func newMFSNetworkNotFoundError(err error, what string, namedByRequest bool, cloudConfigHint string, id MFSVolumeID) error {
	message := newMFSNetworkMessage(err, "get", what)
	if namedByRequest {
		return newMFSStatusError(codes.InvalidArgument, message, id.String(), "Check subnetName, vnetName, and vnetResourceGroup in the StorageClass and in the cloud config.")
	}
	return newMFSStatusError(codes.FailedPrecondition, message, id.String(), cloudConfigHint)
}

// getMFSPrivateEndpointSubnet reads the subnet for a private endpoint. If the subnet does not say whether private
// endpoint network policies apply, it sets them to Disabled before the private endpoint is created, as classic does.
// A subnet that sets the policies is not changed. A subnet or a VNet that does not exist is InvalidArgument when the
// request names it, and FailedPrecondition when the cloud config does: see newMFSNetworkNotFoundError.
func (d *fileSharesResourceProvider) getMFSPrivateEndpointSubnet(ctx context.Context, factory azclient.ClientFactory, network *mfsNetwork, id MFSVolumeID) (*armnetwork.Subnet, error) {
	client := factory.GetSubnetClient()
	what := fmt.Sprintf("subnet %s of VNet %s in resource group %s", network.subnetName, network.vnetName, network.vnetResourceGroup)
	subnet, err := client.Get(ctx, network.vnetResourceGroup, network.vnetName, network.subnetName, nil)
	if err != nil {
		if isMFSNotFound(err) {
			return nil, newMFSNetworkNotFoundError(err, what, network.namedByRequest, mfsSubnetFromCloudConfigHint, id)
		}
		return nil, newMFSNetworkError(err, "get", what, id)
	}
	if subnet == nil || subnet.Properties == nil {
		klog.Errorf("the properties of %s are nil", what)
		return subnet, nil
	}
	if subnet.Properties.PrivateEndpointNetworkPolicies != nil {
		klog.V(2).Infof("the private endpoint network policies of %s are %s", what, ptr.Deref(subnet.Properties.PrivateEndpointNetworkPolicies, ""))
		return subnet, nil
	}
	klog.V(2).Infof("the private endpoint network policies of %s are not set, so the driver disables them", what)
	subnet.Properties.PrivateEndpointNetworkPolicies = ptr.To(armnetwork.VirtualNetworkPrivateEndpointNetworkPoliciesDisabled)
	if _, err := client.CreateOrUpdate(ctx, network.vnetResourceGroup, network.vnetName, network.subnetName, *subnet); err != nil {
		return nil, newMFSNetworkError(err, "update", what, id)
	}
	return subnet, nil
}

// newMFSPrivateEndpointConflict returns the error for a private endpoint that has the name of the driver's private
// endpoint, but that the driver did not create for this file share. The driver does not change it.
func newMFSPrivateEndpointConflict(privateEndpoint *armnetwork.PrivateEndpoint, endpoint mfsPrivateEndpointRef, id MFSVolumeID) error {
	target := ""
	if privateEndpoint != nil && privateEndpoint.Properties != nil {
		for _, connections := range [][]*armnetwork.PrivateLinkServiceConnection{privateEndpoint.Properties.PrivateLinkServiceConnections, privateEndpoint.Properties.ManualPrivateLinkServiceConnections} {
			for _, connection := range connections {
				if connection != nil && connection.Properties != nil && target == "" {
					target = ptr.Deref(connection.Properties.PrivateLinkServiceID, "")
				}
			}
		}
	}
	if strings.EqualFold(target, id.String()) {
		return status.Errorf(codes.FailedPrecondition, "%s connects to file share %s, but the driver did not create it: the driver did not change it, delete or rename that private endpoint", endpoint, id)
	}
	if target == "" {
		target = "no private link service"
	}
	return status.Errorf(codes.FailedPrecondition, "%s connects to %s, not to file share %s: the driver did not change it, delete or rename that private endpoint", endpoint, target, id)
}

// ensureMFSPrivateDNSZoneGroup puts the private endpoint in the private DNS zone, so that the host name of the file
// share resolves to the private IP address in the linked VNet. The DNS zone group is a child of the private endpoint
// that ensureMFSPrivateEndpoint returned. It is written on every call, as classic does: the driver created the private
// endpoint and its group, the request says all of the group, and an existing group with the same content is no change.
func (d *fileSharesResourceProvider) ensureMFSPrivateDNSZoneGroup(ctx context.Context, network *mfsNetwork, id MFSVolumeID, endpoint mfsPrivateEndpointRef) error {
	factory, err := d.getMFSNetworkClientFactory()
	if err != nil {
		return newMFSStatusError(codes.Internal, fmt.Sprintf("failed to get network client: %v", err), id.String(), "")
	}
	dns := network.dns
	what := fmt.Sprintf("DNS zone group %s of %s", mfsPrivateDNSZoneGroupName, endpoint)

	klog.V(2).Infof("begin to create %s for private DNS zone %s in resource group %s", what, dns.zoneName, dns.zoneResourceGroup)
	start := time.Now()
	if _, err := factory.GetPrivateDNSZoneGroupClient().CreateOrUpdate(ctx, endpoint.resourceGroup, endpoint.name, mfsPrivateDNSZoneGroupName, armnetwork.PrivateDNSZoneGroup{
		Properties: &armnetwork.PrivateDNSZoneGroupPropertiesFormat{
			PrivateDNSZoneConfigs: []*armnetwork.PrivateDNSZoneConfig{{
				Name:       ptr.To(dns.zoneName),
				Properties: &armnetwork.PrivateDNSZonePropertiesFormat{PrivateDNSZoneID: ptr.To(dns.zoneID)},
			}},
		},
	}); err != nil {
		return newMFSNetworkError(err, "create", what, id)
	}
	klog.V(2).Infof("create %s successfully in %s", what, time.Since(start).Round(time.Millisecond))
	return nil
}
