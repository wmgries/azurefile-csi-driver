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
	"net/http"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/to"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/network/armnetwork/v9"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/privatedns/armprivatedns"
	"github.com/stretchr/testify/assert"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"sigs.k8s.io/cloud-provider-azure/pkg/azclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/mock_azclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/privatednszonegroupclient/mock_privatednszonegroupclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/privateendpointclient/mock_privateendpointclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/privatezoneclient/mock_privatezoneclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/subnetclient/mock_subnetclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/virtualnetworkclient/mock_virtualnetworkclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/virtualnetworklinkclient/mock_virtualnetworklinkclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/consts"
	"sigs.k8s.io/cloud-provider-azure/pkg/provider/storage"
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
		name  string
		owner string
		pe    *armnetwork.PrivateEndpoint
		want  bool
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
			name:  "legacy bare handle owns a volume-tagged PE",
			owner: "",
			pe: &armnetwork.PrivateEndpoint{
				Tags:       map[string]*string{"k8s-azure-created-by": to.Ptr("azure"), mfsVolumeNameTag: to.Ptr("pvc-other")},
				Properties: &armnetwork.PrivateEndpointProperties{PrivateLinkServiceConnections: connection(id.String())},
			},
			want: true,
		},
		{
			name:  "owned handle with matching volume tag",
			owner: "pvc-1234",
			pe: &armnetwork.PrivateEndpoint{
				Tags:       map[string]*string{"k8s-azure-created-by": to.Ptr("azure"), "K8S-Azure-CSI-Volume-Name": to.Ptr("pvc-1234")},
				Properties: &armnetwork.PrivateEndpointProperties{PrivateLinkServiceConnections: connection(id.String())},
			},
			want: true,
		},
		{
			name:  "owned handle with another volume tag",
			owner: "pvc-1234",
			pe: &armnetwork.PrivateEndpoint{
				Tags:       map[string]*string{"k8s-azure-created-by": to.Ptr("azure"), mfsVolumeNameTag: to.Ptr("pvc-other")},
				Properties: &armnetwork.PrivateEndpointProperties{PrivateLinkServiceConnections: connection(id.String())},
			},
			want: false,
		},
		{
			name:  "owned handle with tag value in another case",
			owner: "pvc-1234",
			pe: &armnetwork.PrivateEndpoint{
				Tags:       map[string]*string{"k8s-azure-created-by": to.Ptr("azure"), mfsVolumeNameTag: to.Ptr("PVC-1234")},
				Properties: &armnetwork.PrivateEndpointProperties{PrivateLinkServiceConnections: connection(id.String())},
			},
			want: false,
		},
		{
			name:  "owned handle with missing volume tag",
			owner: "pvc-1234",
			pe: &armnetwork.PrivateEndpoint{
				Tags:       createdBy,
				Properties: &armnetwork.PrivateEndpointProperties{PrivateLinkServiceConnections: connection(id.String())},
			},
			want: false,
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
			checkID := id
			checkID.OwnerVolumeName = test.owner
			assert.Equal(t, test.want, isOwnedMFSPrivateEndpoint(test.pe, checkID))
		})
	}
}

func TestEnsureMFSPrivateEndpoint_OwnerTag(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	endpoints := mock_privateendpointclient.NewMockInterface(ctrl)
	subnets := mock_subnetclient.NewMockInterface(ctrl)
	factory := mock_azclient.NewMockClientFactory(ctrl)
	factory.EXPECT().GetPrivateEndpointClient().Return(endpoints).AnyTimes()
	factory.EXPECT().GetSubnetClient().Return(subnets).AnyTimes()

	d := &fileSharesResourceProvider{Driver: NewFakeDriver()}
	d.cloud = &storage.AccountRepo{NetworkClientFactory: factory}
	d.cloud.SubscriptionID = "cloud-sub"
	d.cloud.Location = "eastus2"
	d.cloud.VnetResourceGroup = "vnet-rg"
	d.cloud.VnetName = "cloud-vnet"

	id := MFSVolumeID{SubscriptionID: "sub1", ResourceGroup: "rg1", Name: "share1", OwnerVolumeName: "pvc-1234"}
	opts := &mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1"}
	network := d.resolveMFSNetwork(opts)

	// 1. New PE is tagged with mfsVolumeNameTag.
	subnet := &armnetwork.Subnet{
		Name:       to.Ptr("sub-1"),
		Properties: &armnetwork.SubnetPropertiesFormat{PrivateEndpointNetworkPolicies: to.Ptr(armnetwork.VirtualNetworkPrivateEndpointNetworkPoliciesDisabled)},
	}
	var sent armnetwork.PrivateEndpoint
	gomock.InOrder(
		endpoints.EXPECT().Get(ctx, "vnet-rg", "share1-pe", nil).Return(nil, newTestARMError(http.StatusNotFound, "ResourceNotFound", "missing")),
		subnets.EXPECT().Get(ctx, "vnet-rg", "cloud-vnet", "sub-1", nil).Return(subnet, nil),
		endpoints.EXPECT().CreateOrUpdate(ctx, "vnet-rg", "share1-pe", gomock.Any()).DoAndReturn(
			func(_ context.Context, _, _ string, pe armnetwork.PrivateEndpoint) (*armnetwork.PrivateEndpoint, error) {
				sent = pe
				return &pe, nil
			}),
	)
	_, err := d.ensureMFSPrivateEndpoint(ctx, opts, network, id)
	assert.NoError(t, err)
	assert.Equal(t, map[string]*string{consts.CreatedByTag: to.Ptr("azure"), mfsVolumeNameTag: to.Ptr("pvc-1234")}, sent.Tags)

	// 2. Existing PE tagged for another volume fails with FailedPrecondition and is not overwritten.
	otherPE := &armnetwork.PrivateEndpoint{
		Tags: map[string]*string{consts.CreatedByTag: to.Ptr("azure"), mfsVolumeNameTag: to.Ptr("pvc-other")},
		Properties: &armnetwork.PrivateEndpointProperties{
			ProvisioningState: to.Ptr(armnetwork.ProvisioningStateSucceeded),
			PrivateLinkServiceConnections: []*armnetwork.PrivateLinkServiceConnection{{
				Properties: &armnetwork.PrivateLinkServiceConnectionProperties{PrivateLinkServiceID: to.Ptr(id.String())},
			}},
		},
	}
	endpoints.EXPECT().Get(ctx, "vnet-rg", "share1-pe", nil).Return(otherPE, nil)
	_, err = d.ensureMFSPrivateEndpoint(ctx, opts, network, id)
	assert.Equal(t, codes.FailedPrecondition, status.Code(err))
}

func TestEnsureMFSPrivateDNS(t *testing.T) {
	id := MFSVolumeID{SubscriptionID: "sub1", ResourceGroup: "rg1", Name: "share1"}
	// The expectations match a context that comes from the context of the request and keeps its cancellation, so a call
	// that detaches from it fails the test, and a call with a child context passes.
	type contextKey struct{}
	cancelable, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	callCtx := context.WithValue(cancelable, contextKey{}, "request")
	ctx := gomock.Cond(func(x context.Context) bool { return x.Value(contextKey{}) == "request" && x.Done() != nil })
	notFound := newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found.")
	// The driver goes by the HTTP status, so a 404 with no ARM code and no NotFound in the message is also a missing
	// resource.
	notFoundNoCode := newTestARMError(http.StatusNotFound, "", "There is nothing at this path.")
	// The 404 that the SDK returns for a create, which has a message of its own so that the test tells it from the 404 of
	// a read.
	const createNotFoundMessage = "The zone was not found after the operation succeeded"
	createNotFound := newTestARMError(http.StatusNotFound, "ResourceNotFound", createNotFoundMessage+".")
	// The message has NotFound in the name of a resource group, so a check of the error text would take this 403 for a
	// missing resource.
	const deniedMessage = "The client does not have authorization over scope '/subscriptions/s/resourceGroups/rg-NotFound'"
	forbidden := newTestARMError(http.StatusForbidden, "AuthorizationFailed", deniedMessage+".")
	// A conflict, as a create of a zone gets while another create of the same zone runs. The link rows also use it as an
	// error of a create that differs from the error of a read.
	const conflictMessage = "Another operation is pending for requested object"
	conflict := newTestARMError(http.StatusConflict, "Conflict", conflictMessage+".")
	// A create of a zone that exists: the service accepts the request, and the operation fails. The status of the error is
	// that of the operation poll, 200, and not 412.
	const preconditionMessage = "The Zone privatelink.file.core.windows.net exists already"
	preconditionFailed := newTestARMError(http.StatusOK, "PreconditionFailed", preconditionMessage+".")
	vnetID := func(subscription, resourceGroup, name string) string {
		return "/subscriptions/" + subscription + "/resourceGroups/" + resourceGroup + "/providers/Microsoft.Network/virtualNetworks/" + name
	}
	zoneBody := armprivatedns.PrivateZone{Location: to.Ptr("global")}
	linkBody := func(vnetID string) armprivatedns.VirtualNetworkLink {
		return armprivatedns.VirtualNetworkLink{
			Location: to.Ptr("global"),
			Properties: &armprivatedns.VirtualNetworkLinkProperties{
				VirtualNetwork:      &armprivatedns.SubResource{ID: to.Ptr(vnetID)},
				RegistrationEnabled: to.Ptr(false),
			},
		}
	}
	failed := func(action, what, message string) error {
		return status.Error(codes.Internal, "could not "+action+" "+what+": "+message+". File share "+id.String()+".")
	}
	denied := func(action, what, message string) error {
		return status.Error(codes.PermissionDenied, "could not "+action+" "+what+": "+message+". File share "+id.String()+". "+permissionDeniedHint)
	}
	const (
		zoneName        = "privatelink.file.core.windows.net"
		zoneDescription = "private DNS zone " + zoneName + " in resource group vnet-rg"
		linkDescription = "virtual network link cloud-vnet-vnetlink of the " + zoneDescription
	)

	type mocks = struct {
		zones *mock_privatezoneclient.MockInterface
		links *mock_virtualnetworklinkclient.MockInterface
	}
	// The expectations are in order: the zone comes before the link, because the link is a child of the zone.
	tests := []struct {
		name    string
		opts    mfsCreateOptions
		cloud   func(cloud *storage.AccountRepo)
		expect  func(m mocks)
		wantErr error
	}{
		{
			// Nothing in the StorageClass, and no VNet resource group in the cloud config, so the zone and the VNet of the
			// link are in the resource group of the cluster.
			name: "the zone and the link do not exist, and everything is the default",
			cloud: func(cloud *storage.AccountRepo) {
				cloud.VnetResourceGroup = ""
			},
			expect: func(m mocks) {
				gomock.InOrder(
					m.zones.EXPECT().Get(ctx, "cloud-rg", zoneName).Return(nil, notFound),
					m.zones.EXPECT().Create(ctx, "cloud-rg", zoneName, zoneBody).Return(nil, nil),
					m.links.EXPECT().Get(ctx, "cloud-rg", zoneName, "cloud-vnet-vnetlink").Return(nil, notFound),
					m.links.EXPECT().Create(ctx, "cloud-rg", zoneName, "cloud-vnet-vnetlink",
						linkBody(vnetID("cloud-sub", "cloud-rg", "cloud-vnet"))).Return(nil, nil),
				)
			},
		},
		{
			// The cloud config has no VNet resource group, so the resource group of the cluster is the default. The
			// StorageClass sets only the VNet name, so the default link name has it. Matching VNet IDs compare case-insensitively.
			name: "the zone and the link exist for the same VNet in another case, so nothing is created",
			opts: mfsCreateOptions{VNetName: "sc-vnet"},
			cloud: func(cloud *storage.AccountRepo) {
				cloud.VnetResourceGroup = ""
			},
			expect: func(m mocks) {
				gomock.InOrder(
					m.zones.EXPECT().Get(ctx, "cloud-rg", zoneName).Return(&armprivatedns.PrivateZone{}, nil),
					m.links.EXPECT().Get(ctx, "cloud-rg", zoneName, "sc-vnet-vnetlink").Return(to.Ptr(linkBody(vnetID("CLOUD-SUB", "Cloud-RG", "SC-VNET"))), nil),
				)
			},
		},
		{
			name: "the link exists for another VNet, so the call fails with FailedPrecondition",
			opts: mfsCreateOptions{VNetName: "sc-vnet"},
			cloud: func(cloud *storage.AccountRepo) {
				cloud.VnetResourceGroup = ""
			},
			expect: func(m mocks) {
				gomock.InOrder(
					m.zones.EXPECT().Get(ctx, "cloud-rg", zoneName).Return(&armprivatedns.PrivateZone{}, nil),
					m.links.EXPECT().Get(ctx, "cloud-rg", zoneName, "sc-vnet-vnetlink").Return(to.Ptr(linkBody(vnetID("cloud-sub", "other-rg", "other-vnet"))), nil),
				)
			},
			wantErr: status.Error(codes.FailedPrecondition,
				"virtual network link sc-vnet-vnetlink of the private DNS zone "+zoneName+" in resource group cloud-rg points to "+
					vnetID("cloud-sub", "other-rg", "other-vnet")+", not "+vnetID("cloud-sub", "cloud-rg", "sc-vnet")+". File share "+id.String()+
					". the driver did not overwrite the existing link: set vnetLinkName in the StorageClass to another name, or update the existing virtual network link to point to "+
					vnetID("cloud-sub", "cloud-rg", "sc-vnet")),
		},
		{
			name: "the link exists for a VNet with the same name in another resource group, so the call fails with FailedPrecondition",
			opts: mfsCreateOptions{VNetName: "sc-vnet"},
			cloud: func(cloud *storage.AccountRepo) {
				cloud.VnetResourceGroup = ""
			},
			expect: func(m mocks) {
				gomock.InOrder(
					m.zones.EXPECT().Get(ctx, "cloud-rg", zoneName).Return(&armprivatedns.PrivateZone{}, nil),
					m.links.EXPECT().Get(ctx, "cloud-rg", zoneName, "sc-vnet-vnetlink").Return(to.Ptr(linkBody(vnetID("cloud-sub", "other-rg", "sc-vnet"))), nil),
				)
			},
			wantErr: status.Error(codes.FailedPrecondition,
				"virtual network link sc-vnet-vnetlink of the private DNS zone "+zoneName+" in resource group cloud-rg points to "+
					vnetID("cloud-sub", "other-rg", "sc-vnet")+", not "+vnetID("cloud-sub", "cloud-rg", "sc-vnet")+". File share "+id.String()+
					". the driver did not overwrite the existing link: set vnetLinkName in the StorageClass to another name, or update the existing virtual network link to point to "+
					vnetID("cloud-sub", "cloud-rg", "sc-vnet")),
		},
		{
			name: "the link exists with nil response, so the call fails with FailedPrecondition",
			expect: func(m mocks) {
				gomock.InOrder(
					m.zones.EXPECT().Get(ctx, "vnet-rg", zoneName).Return(&armprivatedns.PrivateZone{}, nil),
					m.links.EXPECT().Get(ctx, "vnet-rg", zoneName, "cloud-vnet-vnetlink").Return(nil, nil),
				)
			},
			wantErr: status.Error(codes.FailedPrecondition,
				"virtual network link cloud-vnet-vnetlink of the "+zoneDescription+" points to no virtual network, not "+
					vnetID("cloud-sub", "vnet-rg", "cloud-vnet")+". File share "+id.String()+
					". the driver did not overwrite the existing link: set vnetLinkName in the StorageClass to another name, or update the existing virtual network link to point to "+
					vnetID("cloud-sub", "vnet-rg", "cloud-vnet")),
		},
		{
			name: "the link exists with nil Properties, so the call fails with FailedPrecondition",
			expect: func(m mocks) {
				gomock.InOrder(
					m.zones.EXPECT().Get(ctx, "vnet-rg", zoneName).Return(&armprivatedns.PrivateZone{}, nil),
					m.links.EXPECT().Get(ctx, "vnet-rg", zoneName, "cloud-vnet-vnetlink").Return(&armprivatedns.VirtualNetworkLink{}, nil),
				)
			},
			wantErr: status.Error(codes.FailedPrecondition,
				"virtual network link cloud-vnet-vnetlink of the "+zoneDescription+" points to no virtual network, not "+
					vnetID("cloud-sub", "vnet-rg", "cloud-vnet")+". File share "+id.String()+
					". the driver did not overwrite the existing link: set vnetLinkName in the StorageClass to another name, or update the existing virtual network link to point to "+
					vnetID("cloud-sub", "vnet-rg", "cloud-vnet")),
		},
		{
			name: "the link exists with nil VirtualNetwork, so the call fails with FailedPrecondition",
			expect: func(m mocks) {
				gomock.InOrder(
					m.zones.EXPECT().Get(ctx, "vnet-rg", zoneName).Return(&armprivatedns.PrivateZone{}, nil),
					m.links.EXPECT().Get(ctx, "vnet-rg", zoneName, "cloud-vnet-vnetlink").Return(&armprivatedns.VirtualNetworkLink{
						Properties: &armprivatedns.VirtualNetworkLinkProperties{},
					}, nil),
				)
			},
			wantErr: status.Error(codes.FailedPrecondition,
				"virtual network link cloud-vnet-vnetlink of the "+zoneDescription+" points to no virtual network, not "+
					vnetID("cloud-sub", "vnet-rg", "cloud-vnet")+". File share "+id.String()+
					". the driver did not overwrite the existing link: set vnetLinkName in the StorageClass to another name, or update the existing virtual network link to point to "+
					vnetID("cloud-sub", "vnet-rg", "cloud-vnet")),
		},
		{
			name: "the zone and the link do not exist, and the StorageClass has the VNet",
			opts: mfsCreateOptions{VNetResourceGroup: "sc-vnet-rg", VNetName: "sc-vnet"},
			expect: func(m mocks) {
				gomock.InOrder(
					m.zones.EXPECT().Get(ctx, "sc-vnet-rg", zoneName).Return(nil, notFound),
					m.zones.EXPECT().Create(ctx, "sc-vnet-rg", zoneName, zoneBody).Return(nil, nil),
					m.links.EXPECT().Get(ctx, "sc-vnet-rg", zoneName, "sc-vnet-vnetlink").Return(nil, notFoundNoCode),
					m.links.EXPECT().Create(ctx, "sc-vnet-rg", zoneName, "sc-vnet-vnetlink",
						linkBody(vnetID("cloud-sub", "sc-vnet-rg", "sc-vnet"))).Return(nil, nil),
				)
			},
		},
		{
			// The VNet is in the network subscription, and the cloud is not the public cloud. The zone is in the resource
			// group that the StorageClass names for it, and not in the one of the VNet. The parser sets the subscription of
			// the options to the one of the file share, and the VNet ID does not use it.
			name: "the zone and the link do not exist, and the StorageClass sets every name, with a network subscription",
			opts: mfsCreateOptions{
				SubscriptionID:    "sub1",
				VNetResourceGroup: "sc-vnet-rg", VNetName: "sc-vnet", VNetLinkName: "sc-link", PrivateDNSZoneResourceGroup: "sc-dns-rg",
			},
			cloud: func(cloud *storage.AccountRepo) {
				cloud.NetworkResourceSubscriptionID = "network-sub"
				cloud.Environment = &azclient.Environment{StorageEndpointSuffix: "core.usgovcloudapi.net"}
			},
			expect: func(m mocks) {
				const gov = "privatelink.file.core.usgovcloudapi.net"
				gomock.InOrder(
					m.zones.EXPECT().Get(ctx, "sc-dns-rg", gov).Return(nil, notFound),
					m.zones.EXPECT().Create(ctx, "sc-dns-rg", gov, zoneBody).Return(nil, nil),
					m.links.EXPECT().Get(ctx, "sc-dns-rg", gov, "sc-link").Return(nil, notFound),
					m.links.EXPECT().Create(ctx, "sc-dns-rg", gov, "sc-link",
						linkBody(vnetID("network-sub", "sc-vnet-rg", "sc-vnet"))).Return(nil, nil),
				)
			},
		},
		{
			// The error code decides before the status does, so this is a denial and not a missing zone, and the driver does not
			// create a zone. The mock has no create.
			name: "the zone read returns 404 with AuthorizationFailed, so the driver does not create it",
			expect: func(m mocks) {
				m.zones.EXPECT().Get(ctx, "vnet-rg", zoneName).Return(nil, newTestARMError(http.StatusNotFound, "AuthorizationFailed", deniedMessage+"."))
			},
			wantErr: denied("get", zoneDescription, deniedMessage),
		},
		{
			// A 403 with another code than AuthorizationFailed does not say that a role is missing, so it has no hint.
			name: "the zone read returns 403 with another code, so the driver does not create it and gives no hint",
			expect: func(m mocks) {
				m.zones.EXPECT().Get(ctx, "vnet-rg", zoneName).Return(nil, newTestARMError(http.StatusForbidden, "Forbidden", "Not allowed."))
			},
			wantErr: status.Error(codes.PermissionDenied, "could not get "+zoneDescription+": Not allowed. File share "+id.String()+"."),
		},
		{
			name: "the zone read fails, so the driver does not create it",
			expect: func(m mocks) {
				m.zones.EXPECT().Get(ctx, "vnet-rg", zoneName).Return(nil, forbidden)
			},
			wantErr: denied("get", zoneDescription, deniedMessage),
		},
		{
			// The read that follows the failed create is a 404, which is not the error of the create, so the test tells which
			// one the driver returns.
			name: "the zone create fails, and a read does not find the zone, so the driver does not read the link",
			expect: func(m mocks) {
				gomock.InOrder(
					m.zones.EXPECT().Get(ctx, "vnet-rg", zoneName).Return(nil, notFound),
					m.zones.EXPECT().Create(ctx, "vnet-rg", zoneName, zoneBody).Return(nil, forbidden),
					m.zones.EXPECT().Get(ctx, "vnet-rg", zoneName).Return(nil, notFound),
				)
			},
			wantErr: denied("create", zoneDescription, deniedMessage),
		},
		{
			name: "the zone create loses to another volume, so the driver goes on with the link",
			expect: func(m mocks) {
				gomock.InOrder(
					m.zones.EXPECT().Get(ctx, "vnet-rg", zoneName).Return(nil, notFound),
					m.zones.EXPECT().Create(ctx, "vnet-rg", zoneName, zoneBody).Return(nil, conflict),
					m.zones.EXPECT().Get(ctx, "vnet-rg", zoneName).Return(&armprivatedns.PrivateZone{}, nil),
					m.links.EXPECT().Get(ctx, "vnet-rg", zoneName, "cloud-vnet-vnetlink").Return(to.Ptr(linkBody(vnetID("cloud-sub", "vnet-rg", "cloud-vnet"))), nil),
				)
			},
		},
		{
			name: "the zone create fails with PreconditionFailed, and a read does not find the zone, so the call returns the error of the create",
			expect: func(m mocks) {
				gomock.InOrder(
					m.zones.EXPECT().Get(ctx, "vnet-rg", zoneName).Return(nil, notFound),
					m.zones.EXPECT().Create(ctx, "vnet-rg", zoneName, zoneBody).Return(nil, preconditionFailed),
					m.zones.EXPECT().Get(ctx, "vnet-rg", zoneName).Return(nil, notFound),
				)
			},
			wantErr: failed("create", zoneDescription, preconditionMessage),
		},
		{
			// The SDK reads the zone when the operation succeeds, and the read can return 404 for a zone that exists.
			name: "the zone create returns a 404, and a read finds the zone, so the driver goes on with the link",
			expect: func(m mocks) {
				gomock.InOrder(
					m.zones.EXPECT().Get(ctx, "vnet-rg", zoneName).Return(nil, notFound),
					m.zones.EXPECT().Create(ctx, "vnet-rg", zoneName, zoneBody).Return(nil, createNotFound),
					m.zones.EXPECT().Get(ctx, "vnet-rg", zoneName).Return(&armprivatedns.PrivateZone{}, nil),
					m.links.EXPECT().Get(ctx, "vnet-rg", zoneName, "cloud-vnet-vnetlink").Return(to.Ptr(linkBody(vnetID("cloud-sub", "vnet-rg", "cloud-vnet"))), nil),
				)
			},
		},
		{
			// Two 404s do not make a zone: the create says it is not there, and the read does not find it.
			name: "the zone create returns a 404, and a read does not find the zone, so the call returns the error of the create",
			expect: func(m mocks) {
				gomock.InOrder(
					m.zones.EXPECT().Get(ctx, "vnet-rg", zoneName).Return(nil, notFound),
					m.zones.EXPECT().Create(ctx, "vnet-rg", zoneName, zoneBody).Return(nil, createNotFound),
					m.zones.EXPECT().Get(ctx, "vnet-rg", zoneName).Return(nil, notFound),
				)
			},
			wantErr: failed("create", zoneDescription, createNotFoundMessage),
		},
		{
			name: "the link read fails, so the driver does not create it",
			expect: func(m mocks) {
				gomock.InOrder(
					m.zones.EXPECT().Get(ctx, "vnet-rg", zoneName).Return(&armprivatedns.PrivateZone{}, nil),
					m.links.EXPECT().Get(ctx, "vnet-rg", zoneName, "cloud-vnet-vnetlink").Return(nil, forbidden),
				)
			},
			wantErr: denied("get", linkDescription, deniedMessage),
		},
		{
			// The cloud config has the VNet, so this is also the check of the body with the defaults. The create gets a 409 and
			// the read a 403, so the test tells that the driver decides by the read and returns the error of the create.
			name: "the link create conflicts, and the read is forbidden, so the call returns the conflict",
			expect: func(m mocks) {
				gomock.InOrder(
					m.zones.EXPECT().Get(ctx, "vnet-rg", zoneName).Return(&armprivatedns.PrivateZone{}, nil),
					m.links.EXPECT().Get(ctx, "vnet-rg", zoneName, "cloud-vnet-vnetlink").Return(nil, notFound),
					m.links.EXPECT().Create(ctx, "vnet-rg", zoneName, "cloud-vnet-vnetlink",
						linkBody(vnetID("cloud-sub", "vnet-rg", "cloud-vnet"))).Return(nil, conflict),
					m.links.EXPECT().Get(ctx, "vnet-rg", zoneName, "cloud-vnet-vnetlink").Return(nil, forbidden),
				)
			},
			wantErr: failed("create", linkDescription, conflictMessage),
		},
		{
			// An identity that cannot create the link can still read one that another writer created.
			name: "the link create fails, and a read finds the link, so the call succeeds",
			expect: func(m mocks) {
				gomock.InOrder(
					m.zones.EXPECT().Get(ctx, "vnet-rg", zoneName).Return(&armprivatedns.PrivateZone{}, nil),
					m.links.EXPECT().Get(ctx, "vnet-rg", zoneName, "cloud-vnet-vnetlink").Return(nil, notFound),
					m.links.EXPECT().Create(ctx, "vnet-rg", zoneName, "cloud-vnet-vnetlink", gomock.Any()).Return(nil, forbidden),
					m.links.EXPECT().Get(ctx, "vnet-rg", zoneName, "cloud-vnet-vnetlink").Return(to.Ptr(linkBody(vnetID("cloud-sub", "vnet-rg", "cloud-vnet"))), nil),
				)
			},
		},
		{
			name: "the link create conflicts, and the reread finds a link for another VNet",
			expect: func(m mocks) {
				gomock.InOrder(
					m.zones.EXPECT().Get(ctx, "vnet-rg", zoneName).Return(&armprivatedns.PrivateZone{}, nil),
					m.links.EXPECT().Get(ctx, "vnet-rg", zoneName, "cloud-vnet-vnetlink").Return(nil, notFound),
					m.links.EXPECT().Create(ctx, "vnet-rg", zoneName, "cloud-vnet-vnetlink",
						linkBody(vnetID("cloud-sub", "vnet-rg", "cloud-vnet"))).Return(nil, conflict),
					m.links.EXPECT().Get(ctx, "vnet-rg", zoneName, "cloud-vnet-vnetlink").Return(to.Ptr(linkBody(vnetID("cloud-sub", "other-rg", "other-vnet"))), nil),
				)
			},
			wantErr: status.Error(codes.FailedPrecondition,
				"virtual network link cloud-vnet-vnetlink of the "+zoneDescription+" points to "+
					vnetID("cloud-sub", "other-rg", "other-vnet")+", not "+vnetID("cloud-sub", "vnet-rg", "cloud-vnet")+". File share "+id.String()+
					". the driver did not overwrite the existing link: set vnetLinkName in the StorageClass to another name, or update the existing virtual network link to point to "+
					vnetID("cloud-sub", "vnet-rg", "cloud-vnet")),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			m := mocks{zones: mock_privatezoneclient.NewMockInterface(ctrl), links: mock_virtualnetworklinkclient.NewMockInterface(ctrl)}
			factory := mock_azclient.NewMockClientFactory(ctrl)
			factory.EXPECT().GetPrivateZoneClient().Return(m.zones).AnyTimes()
			factory.EXPECT().GetVirtualNetworkLinkClient().Return(m.links).AnyTimes()
			d := NewFakeDriver()
			d.cloud = &storage.AccountRepo{NetworkClientFactory: factory}
			d.cloud.SubscriptionID = "cloud-sub"
			d.cloud.ResourceGroup = "cloud-rg"
			d.cloud.VnetResourceGroup = "vnet-rg"
			d.cloud.VnetName = "cloud-vnet"
			if test.cloud != nil {
				test.cloud(d.cloud)
			}
			test.expect(m)

			provider := &fileSharesResourceProvider{d}
			err := provider.ensureMFSPrivateDNS(callCtx, provider.resolveMFSNetwork(&test.opts), id)
			assert.Equal(t, test.wantErr, err)
		})
	}

	t.Run("no network client factory", func(t *testing.T) {
		d := NewFakeDriver()
		err := (&fileSharesResourceProvider{d}).ensureMFSPrivateDNS(context.Background(), &mfsNetwork{}, id)
		assert.Equal(t, status.Error(codes.Internal, "failed to get network client: cloud or NetworkClientFactory is nil. File share "+id.String()+"."), err)
	})
}

func TestEnsureMFSPrivateEndpoint(t *testing.T) {
	id := MFSVolumeID{SubscriptionID: "sub1", ResourceGroup: "rg1", Name: "share1"}
	shareID := id.String()
	otherID := "/subscriptions/sub1/resourceGroups/rg1/providers/Microsoft.Storage/storageAccounts/other"
	// The expectations match a context that comes from the context of the request and keeps its cancellation.
	type contextKey struct{}
	cancelable, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	callCtx := context.WithValue(cancelable, contextKey{}, "request")
	ctx := gomock.Cond(func(x context.Context) bool { return x.Value(contextKey{}) == "request" && x.Done() != nil })
	notFound := newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found.")
	const deniedMessage = "The client does not have authorization to perform the action"
	forbidden := newTestARMError(http.StatusForbidden, "AuthorizationFailed", deniedMessage+".")
	denied := func(action, what, message string) error {
		return status.Error(codes.PermissionDenied, "could not "+action+" "+what+": "+message+". File share "+shareID+". "+permissionDeniedHint)
	}

	// The generated name is share1-pe. The hashed name is the one for a shareName of the StorageClass: the first 16
	// hexadecimal characters of the SHA-256 of the lowercase file share ID, computed apart from the driver.
	generatedName := getMFSPrivateEndpointName(id, true)
	hashedName := getMFSPrivateEndpointName(id, false)
	assert.Equal(t, "share1-pe", generatedName)
	assert.Equal(t, "share1-bb1a1f036a674240-pe", hashedName)
	const (
		cloudDescription = "private endpoint share1-pe in resource group vnet-rg"
		subnetPath       = "subnet sub-1 of VNet cloud-vnet in resource group vnet-rg"
		vnetPath         = "VNet cloud-vnet in resource group vnet-rg"
	)
	vnetIn := func(location string) *armnetwork.VirtualNetwork {
		return &armnetwork.VirtualNetwork{Name: to.Ptr("cloud-vnet"), Location: to.Ptr(location)}
	}

	endpointOf := func(state armnetwork.ProvisioningState, target string, tags map[string]*string) *armnetwork.PrivateEndpoint {
		return &armnetwork.PrivateEndpoint{
			Tags: tags,
			Properties: &armnetwork.PrivateEndpointProperties{
				ProvisioningState: to.Ptr(state),
				PrivateLinkServiceConnections: []*armnetwork.PrivateLinkServiceConnection{{
					Properties: &armnetwork.PrivateLinkServiceConnectionProperties{PrivateLinkServiceID: to.Ptr(target)},
				}},
			},
		}
	}
	// The subnet has the ID that the private endpoint is placed in. The expected bodies build their own subnet, so a
	// private endpoint that loses the ID, or the subnet that the GET returned, fails the test.
	const subnetID = "/subscriptions/cloud-sub/resourceGroups/vnet-rg/providers/Microsoft.Network/virtualNetworks/cloud-vnet/subnets/sub-1"
	createdByTag := map[string]*string{consts.CreatedByTag: to.Ptr(mfsCreatedByValue)}
	ownedEndpoint := func(state armnetwork.ProvisioningState) *armnetwork.PrivateEndpoint {
		return endpointOf(state, shareID, createdByTag)
	}
	newSubnet := func(policies *armnetwork.VirtualNetworkPrivateEndpointNetworkPolicies) *armnetwork.Subnet {
		return &armnetwork.Subnet{
			ID:         to.Ptr(subnetID),
			Name:       to.Ptr("sub-1"),
			Properties: &armnetwork.SubnetPropertiesFormat{AddressPrefix: to.Ptr("10.0.0.0/24"), PrivateEndpointNetworkPolicies: policies},
		}
	}
	disabled := to.Ptr(armnetwork.VirtualNetworkPrivateEndpointNetworkPoliciesDisabled)
	// The body that the driver sends: the tag, the connection to the file share with the group ID FileShare, and the
	// subnet that the read returned.
	endpointBody := func(name string, location string, subnet *armnetwork.Subnet) armnetwork.PrivateEndpoint {
		return armnetwork.PrivateEndpoint{
			Location: to.Ptr(location),
			Tags:     map[string]*string{"k8s-azure-created-by": to.Ptr("azure")},
			Properties: &armnetwork.PrivateEndpointProperties{
				Subnet: subnet,
				PrivateLinkServiceConnections: []*armnetwork.PrivateLinkServiceConnection{{
					Name: to.Ptr(name + "-pvtsvcconn"),
					Properties: &armnetwork.PrivateLinkServiceConnectionProperties{
						GroupIDs:             []*string{to.Ptr("FileShare")},
						PrivateLinkServiceID: to.Ptr(shareID),
					},
				}},
			},
		}
	}

	type mocks = struct {
		endpoints *mock_privateendpointclient.MockInterface
		subnets   *mock_subnetclient.MockInterface
		vnets     *mock_virtualnetworkclient.MockInterface
	}
	tests := []struct {
		name     string
		opts     mfsCreateOptions
		noClient bool
		// ownVNet is true for a test that sets its own VNet expectations. The other tests get a VNet in the region
		// of the file share, in the VNet that the request names, or else in the one of the cloud config.
		ownVNet bool
		// cloudLocation is the location of the cloud config. With a location, and a request that names no VNet, the
		// driver does not read the VNet.
		cloudLocation string
		expect        func(m mocks)
		wantRef       mfsPrivateEndpointRef
		wantErr       error
	}{
		{
			// The cloud config has the VNet and its resource group. The subnet sets its policies, so the driver does not
			// write the subnet. The body is the whole request, so a wrong tag, group ID, target, name, or location fails.
			name: "the private endpoint does not exist, and the driver creates it with a generated name",
			opts: mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1"},
			expect: func(m mocks) {
				subnet := newSubnet(disabled)
				gomock.InOrder(
					m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(nil, notFound),
					m.subnets.EXPECT().Get(ctx, "vnet-rg", "cloud-vnet", "sub-1", nil).Return(subnet, nil),
					m.endpoints.EXPECT().CreateOrUpdate(ctx, "vnet-rg", generatedName, endpointBody(generatedName, "eastus2", newSubnet(disabled))).Return(nil, nil),
				)
			},
			wantRef: mfsPrivateEndpointRef{resourceGroup: "vnet-rg", name: "share1-pe"},
		},
		{
			// A name that the StorageClass set gets the hashed private endpoint name. The StorageClass sets the VNet.
			name: "the private endpoint does not exist, and the StorageClass sets the file share name and the VNet",
			opts: mfsCreateOptions{Location: "westeurope", SubnetName: "sub-1", VNetResourceGroup: "sc-rg", VNetName: "sc-vnet"},
			expect: func(m mocks) {
				subnet := newSubnet(disabled)
				gomock.InOrder(
					m.endpoints.EXPECT().Get(ctx, "sc-rg", hashedName, nil).Return(nil, notFound),
					m.subnets.EXPECT().Get(ctx, "sc-rg", "sc-vnet", "sub-1", nil).Return(subnet, nil),
					m.endpoints.EXPECT().CreateOrUpdate(ctx, "sc-rg", hashedName, endpointBody(hashedName, "westeurope", newSubnet(disabled))).Return(nil, nil),
				)
			},
			wantRef: mfsPrivateEndpointRef{resourceGroup: "sc-rg", name: hashedName},
		},
		{
			// An old subnet does not say whether the policies apply. The driver disables them first, as classic does.
			name: "the subnet does not set its private endpoint network policies, so the driver disables them first",
			opts: mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1"},
			expect: func(m mocks) {
				subnet := newSubnet(nil)
				written := newSubnet(disabled)
				gomock.InOrder(
					m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(nil, notFound),
					m.subnets.EXPECT().Get(ctx, "vnet-rg", "cloud-vnet", "sub-1", nil).Return(subnet, nil),
					m.subnets.EXPECT().CreateOrUpdate(ctx, "vnet-rg", "cloud-vnet", "sub-1", *written).Return(nil, nil),
					m.endpoints.EXPECT().CreateOrUpdate(ctx, "vnet-rg", generatedName, endpointBody(generatedName, "eastus2", written)).Return(nil, nil),
				)
			},
			wantRef: mfsPrivateEndpointRef{resourceGroup: "vnet-rg", name: "share1-pe"},
		},
		{
			name: "the subnet has no properties, so the driver does not write it",
			opts: mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1"},
			expect: func(m mocks) {
				subnet := &armnetwork.Subnet{ID: to.Ptr(subnetID), Name: to.Ptr("sub-1")}
				gomock.InOrder(
					m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(nil, notFound),
					m.subnets.EXPECT().Get(ctx, "vnet-rg", "cloud-vnet", "sub-1", nil).Return(subnet, nil),
					m.endpoints.EXPECT().CreateOrUpdate(ctx, "vnet-rg", generatedName, endpointBody(generatedName, "eastus2", &armnetwork.Subnet{ID: to.Ptr(subnetID), Name: to.Ptr("sub-1")})).Return(nil, nil),
				)
			},
			wantRef: mfsPrivateEndpointRef{resourceGroup: "vnet-rg", name: "share1-pe"},
		},
		{
			// A subnet that enables the policies keeps them, and the driver does not write the subnet: the mock has no
			// subnet write.
			name: "the subnet enables its private endpoint network policies, so the driver does not write it",
			opts: mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1"},
			expect: func(m mocks) {
				subnet := newSubnet(to.Ptr(armnetwork.VirtualNetworkPrivateEndpointNetworkPoliciesEnabled))
				gomock.InOrder(
					m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(nil, notFound),
					m.subnets.EXPECT().Get(ctx, "vnet-rg", "cloud-vnet", "sub-1", nil).Return(subnet, nil),
					m.endpoints.EXPECT().CreateOrUpdate(ctx, "vnet-rg", generatedName, endpointBody(generatedName, "eastus2", newSubnet(to.Ptr(armnetwork.VirtualNetworkPrivateEndpointNetworkPoliciesEnabled)))).Return(nil, nil),
				)
			},
			wantRef: mfsPrivateEndpointRef{resourceGroup: "vnet-rg", name: "share1-pe"},
		},
		{
			// The private endpoint is not changed and the call does not read the VNet: the test has no VNet expectation.
			name:    "the private endpoint exists and is ready, so nothing is created",
			opts:    mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1"},
			ownVNet: true,
			expect: func(m mocks) {
				m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(ownedEndpoint(armnetwork.ProvisioningStateSucceeded), nil)
			},
			wantRef: mfsPrivateEndpointRef{resourceGroup: "vnet-rg", name: "share1-pe"},
		},
		{
			// A failed create leaves a private endpoint with the tag and the connection. The retry must write it again,
			// because a private endpoint that is not provisioned does not carry traffic.
			name: "the private endpoint exists and its last operation failed, so the driver creates it again",
			opts: mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1"},
			expect: func(m mocks) {
				subnet := newSubnet(disabled)
				gomock.InOrder(
					m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(ownedEndpoint(armnetwork.ProvisioningStateFailed), nil),
					m.subnets.EXPECT().Get(ctx, "vnet-rg", "cloud-vnet", "sub-1", nil).Return(subnet, nil),
					m.endpoints.EXPECT().CreateOrUpdate(ctx, "vnet-rg", generatedName, endpointBody(generatedName, "eastus2", newSubnet(disabled))).Return(nil, nil),
				)
			},
			wantRef: mfsPrivateEndpointRef{resourceGroup: "vnet-rg", name: "share1-pe"},
		},
		{
			name: "the private endpoint exists and its last operation was canceled, so the driver creates it again",
			opts: mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1"},
			expect: func(m mocks) {
				subnet := newSubnet(disabled)
				gomock.InOrder(
					m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(ownedEndpoint(armnetwork.ProvisioningStateCanceled), nil),
					m.subnets.EXPECT().Get(ctx, "vnet-rg", "cloud-vnet", "sub-1", nil).Return(subnet, nil),
					m.endpoints.EXPECT().CreateOrUpdate(ctx, "vnet-rg", generatedName, endpointBody(generatedName, "eastus2", newSubnet(disabled))).Return(nil, nil),
				)
			},
			wantRef: mfsPrivateEndpointRef{resourceGroup: "vnet-rg", name: "share1-pe"},
		},
		{
			// An operation of an earlier attempt can still run on the service after the driver stopped waiting for it.
			name: "the private endpoint exists and an operation is running, so the call is aborted",
			opts: mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1"},
			expect: func(m mocks) {
				m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(ownedEndpoint(armnetwork.ProvisioningStateUpdating), nil)
			},
			wantErr: status.Errorf(codes.Aborted, "%s is being provisioned, its provisioning state is %q", cloudDescription, "Updating"),
		},
		{
			name: "the private endpoint is being deleted, so the call is aborted",
			opts: mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1"},
			expect: func(m mocks) {
				m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(ownedEndpoint(armnetwork.ProvisioningStateDeleting), nil)
			},
			wantErr: status.Errorf(codes.Aborted, "%s is being provisioned, its provisioning state is %q", cloudDescription, "Deleting"),
		},
		{
			name: "the private endpoint has no provisioning state, so the call is aborted",
			opts: mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1"},
			expect: func(m mocks) {
				pe := ownedEndpoint(armnetwork.ProvisioningStateSucceeded)
				pe.Properties.ProvisioningState = nil
				m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(pe, nil)
			},
			wantErr: status.Errorf(codes.Aborted, "%s is being provisioned, its provisioning state is %q", cloudDescription, ""),
		},
		{
			// The driver never changes it: no subnet call, and no write, because the mocks have no expectation.
			name: "the private endpoint with the name connects to another resource",
			opts: mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1"},
			expect: func(m mocks) {
				m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(endpointOf(armnetwork.ProvisioningStateSucceeded, otherID, createdByTag), nil)
			},
			wantErr: status.Errorf(codes.FailedPrecondition, "private endpoint share1-pe in resource group vnet-rg connects to %s, not to file share %s: the driver did not change it, delete or rename that private endpoint", otherID, shareID),
		},
		{
			name: "the private endpoint with the name has no tag and connects to this file share",
			opts: mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1"},
			expect: func(m mocks) {
				m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(endpointOf(armnetwork.ProvisioningStateSucceeded, shareID, nil), nil)
			},
			wantErr: status.Errorf(codes.FailedPrecondition, "private endpoint share1-pe in resource group vnet-rg connects to file share %s, but the driver did not create it: the driver did not change it, delete or rename that private endpoint", shareID),
		},
		{
			// A tag without properties means no connection, so the private endpoint is not the driver's.
			name: "the private endpoint with the name has no properties",
			opts: mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1"},
			expect: func(m mocks) {
				m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(&armnetwork.PrivateEndpoint{Tags: createdByTag}, nil)
			},
			wantErr: status.Errorf(codes.FailedPrecondition, "private endpoint share1-pe in resource group vnet-rg connects to no private link service, not to file share %s: the driver did not change it, delete or rename that private endpoint", shareID),
		},
		{
			name: "the private endpoint with the name has no connection",
			opts: mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1"},
			expect: func(m mocks) {
				pe := &armnetwork.PrivateEndpoint{Tags: createdByTag, Properties: &armnetwork.PrivateEndpointProperties{ProvisioningState: to.Ptr(armnetwork.ProvisioningStateSucceeded)}}
				m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(pe, nil)
			},
			wantErr: status.Errorf(codes.FailedPrecondition, "private endpoint share1-pe in resource group vnet-rg connects to no private link service, not to file share %s: the driver did not change it, delete or rename that private endpoint", shareID),
		},
		{
			// A connection that needs approval is not one that the driver creates, so the private endpoint is not the
			// driver's, and the message names the target of that connection. The mocks have no write.
			name: "the private endpoint with the name has only a connection that needs approval, to another resource",
			opts: mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1"},
			expect: func(m mocks) {
				pe := &armnetwork.PrivateEndpoint{Tags: createdByTag, Properties: &armnetwork.PrivateEndpointProperties{
					ProvisioningState: to.Ptr(armnetwork.ProvisioningStateSucceeded),
					ManualPrivateLinkServiceConnections: []*armnetwork.PrivateLinkServiceConnection{{
						Properties: &armnetwork.PrivateLinkServiceConnectionProperties{PrivateLinkServiceID: to.Ptr(otherID)},
					}},
				}}
				m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(pe, nil)
			},
			wantErr: status.Errorf(codes.FailedPrecondition, "private endpoint share1-pe in resource group vnet-rg connects to %s, not to file share %s: the driver did not change it, delete or rename that private endpoint", otherID, shareID),
		},
		{
			// A policy denial with the status 404 is not a missing private endpoint, so the driver does not read the subnet or
			// write the private endpoint. The mock has no subnet call and no create.
			name: "the private endpoint read returns 404 with RequestDisallowedByPolicy, so the driver does not create it",
			opts: mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1"},
			expect: func(m mocks) {
				m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(nil, newTestARMError(http.StatusNotFound, "RequestDisallowedByPolicy", "Resource was disallowed by policy."))
			},
			wantErr: status.Error(codes.FailedPrecondition, "could not get "+cloudDescription+": Resource was disallowed by policy. File share "+shareID+". An Azure Policy denied the request: change the request to comply with the policy that the message names, or ask the owner of the policy for an exemption."),
		},
		{
			name: "the private endpoint read fails, so the driver does not create it",
			opts: mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1"},
			expect: func(m mocks) {
				m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(nil, forbidden)
			},
			wantErr: denied("get", cloudDescription, deniedMessage),
		},
		{
			name: "the subnet read fails, so the driver does not create the private endpoint",
			opts: mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1"},
			expect: func(m mocks) {
				gomock.InOrder(
					m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(nil, notFound),
					m.subnets.EXPECT().Get(ctx, "vnet-rg", "cloud-vnet", "sub-1", nil).Return(nil, forbidden),
				)
			},
			wantErr: denied("get", subnetPath, deniedMessage),
		},
		{
			// The subnet or the VNet that the request names is not there, and the customer can fix the parameters.
			name: "the subnet does not exist, so the call is InvalidArgument and the driver does not create the private endpoint",
			opts: mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1"},
			expect: func(m mocks) {
				gomock.InOrder(
					m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(nil, notFound),
					m.subnets.EXPECT().Get(ctx, "vnet-rg", "cloud-vnet", "sub-1", nil).Return(nil, notFound),
				)
			},
			wantErr: status.Error(codes.InvalidArgument, "could not get "+subnetPath+": The Resource was not found. File share "+shareID+". Check subnetName, vnetName, and vnetResourceGroup in the StorageClass and in the cloud config."),
		},
		{
			// The cloud config names the subnet, so the cluster has the problem, and the same request can succeed once an
			// administrator fixes the cloud config.
			name: "the subnet from the cloud config does not exist, so the call is FailedPrecondition",
			opts: mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1", SubnetFromCloudConfig: true},
			expect: func(m mocks) {
				gomock.InOrder(
					m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(nil, notFound),
					m.subnets.EXPECT().Get(ctx, "vnet-rg", "cloud-vnet", "sub-1", nil).Return(nil, notFound),
				)
			},
			wantErr: status.Error(codes.FailedPrecondition, "could not get "+subnetPath+": The Resource was not found. File share "+shareID+". The StorageClass names no subnet and no VNet, so they come from the cloud config: fix the cloud config, or set subnetName, vnetName, and vnetResourceGroup in the StorageClass."),
		},
		{
			// The names of the VNet link and of the DNS zone resource group are not references to the subnet or the VNet, so a
			// StorageClass that sets only them leaves the subnet to the cloud config.
			name: "the subnet from the cloud config does not exist, and the StorageClass sets only the VNet link name",
			opts: mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1", SubnetFromCloudConfig: true, VNetLinkName: "custom-link"},
			expect: func(m mocks) {
				gomock.InOrder(
					m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(nil, notFound),
					m.subnets.EXPECT().Get(ctx, "vnet-rg", "cloud-vnet", "sub-1", nil).Return(nil, notFound),
				)
			},
			wantErr: status.Error(codes.FailedPrecondition, "could not get "+subnetPath+": The Resource was not found. File share "+shareID+". The StorageClass names no subnet and no VNet, so they come from the cloud config: fix the cloud config, or set subnetName, vnetName, and vnetResourceGroup in the StorageClass."),
		},
		{
			name: "the subnet from the cloud config does not exist, and the StorageClass sets only the DNS zone resource group",
			opts: mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1", SubnetFromCloudConfig: true, PrivateDNSZoneResourceGroup: "dns-rg"},
			expect: func(m mocks) {
				gomock.InOrder(
					m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(nil, notFound),
					m.subnets.EXPECT().Get(ctx, "vnet-rg", "cloud-vnet", "sub-1", nil).Return(nil, notFound),
				)
			},
			wantErr: status.Error(codes.FailedPrecondition, "could not get "+subnetPath+": The Resource was not found. File share "+shareID+". The StorageClass names no subnet and no VNet, so they come from the cloud config: fix the cloud config, or set subnetName, vnetName, and vnetResourceGroup in the StorageClass."),
		},
		{
			// The StorageClass names the VNet, so the request has the reference even when the subnet is the default.
			name: "the VNet of the StorageClass does not exist, and the subnet is the default, so the call is InvalidArgument",
			opts: mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1", SubnetFromCloudConfig: true, VNetName: "sc-vnet"},
			expect: func(m mocks) {
				gomock.InOrder(
					m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(nil, notFound),
					m.subnets.EXPECT().Get(ctx, "vnet-rg", "sc-vnet", "sub-1", nil).Return(nil, notFound),
				)
			},
			wantErr: status.Error(codes.InvalidArgument, "could not get subnet sub-1 of VNet sc-vnet in resource group vnet-rg: The Resource was not found. File share "+shareID+". Check subnetName, vnetName, and vnetResourceGroup in the StorageClass and in the cloud config."),
		},
		{
			// The StorageClass sets only the resource group of the VNet, so the request names the VNet, and the subnet is the
			// default. The default subnet is not at fault.
			name: "the VNet resource group of the StorageClass has no such subnet, so the call is InvalidArgument",
			opts: mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1", SubnetFromCloudConfig: true, VNetResourceGroup: "sc-rg"},
			expect: func(m mocks) {
				gomock.InOrder(
					m.endpoints.EXPECT().Get(ctx, "sc-rg", generatedName, nil).Return(nil, notFound),
					m.subnets.EXPECT().Get(ctx, "sc-rg", "cloud-vnet", "sub-1", nil).Return(nil, notFound),
				)
			},
			wantErr: status.Error(codes.InvalidArgument, "could not get subnet sub-1 of VNet cloud-vnet in resource group sc-rg: The Resource was not found. File share "+shareID+". Check subnetName, vnetName, and vnetResourceGroup in the StorageClass and in the cloud config."),
		},
		{
			// The error code decides before the status does: this is a denial, and the subnet is not missing.
			name: "the subnet read returns 404 with AuthorizationFailed, so the call is PermissionDenied",
			opts: mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1"},
			expect: func(m mocks) {
				gomock.InOrder(
					m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(nil, notFound),
					m.subnets.EXPECT().Get(ctx, "vnet-rg", "cloud-vnet", "sub-1", nil).Return(nil, newTestARMError(http.StatusNotFound, "AuthorizationFailed", deniedMessage+".")),
				)
			},
			wantErr: denied("get", subnetPath, deniedMessage),
		},
		{
			// A policy that requires, for example, a tag or a region denies the write with the status 403.
			name: "a policy denies the private endpoint, so the call is FailedPrecondition",
			opts: mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1"},
			expect: func(m mocks) {
				subnet := newSubnet(disabled)
				gomock.InOrder(
					m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(nil, notFound),
					m.subnets.EXPECT().Get(ctx, "vnet-rg", "cloud-vnet", "sub-1", nil).Return(subnet, nil),
					m.endpoints.EXPECT().CreateOrUpdate(ctx, "vnet-rg", generatedName, endpointBody(generatedName, "eastus2", newSubnet(disabled))).
						Return(nil, newTestARMError(http.StatusForbidden, "RequestDisallowedByPolicy", "Resource was disallowed by policy.")),
				)
			},
			wantErr: status.Error(codes.FailedPrecondition, "could not create "+cloudDescription+": Resource was disallowed by policy. File share "+shareID+". An Azure Policy denied the request: change the request to comply with the policy that the message names, or ask the owner of the policy for an exemption."),
		},
		{
			name: "the write of the subnet fails, so the driver does not create the private endpoint",
			opts: mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1"},
			expect: func(m mocks) {
				gomock.InOrder(
					m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(nil, notFound),
					m.subnets.EXPECT().Get(ctx, "vnet-rg", "cloud-vnet", "sub-1", nil).Return(newSubnet(nil), nil),
					m.subnets.EXPECT().CreateOrUpdate(ctx, "vnet-rg", "cloud-vnet", "sub-1", *newSubnet(disabled)).Return(nil, forbidden),
				)
			},
			wantErr: denied("update", subnetPath, deniedMessage),
		},
		{
			name: "the create of the private endpoint fails",
			opts: mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1"},
			expect: func(m mocks) {
				subnet := newSubnet(disabled)
				gomock.InOrder(
					m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(nil, notFound),
					m.subnets.EXPECT().Get(ctx, "vnet-rg", "cloud-vnet", "sub-1", nil).Return(subnet, nil),
					m.endpoints.EXPECT().CreateOrUpdate(ctx, "vnet-rg", generatedName, endpointBody(generatedName, "eastus2", newSubnet(disabled))).Return(nil, forbidden),
				)
			},
			wantErr: denied("create", cloudDescription, deniedMessage),
		},
		{
			// Network rejects a private endpoint that is not in the region of its VNet, so the body has the region of the VNet
			// and not the one of the file share. The expected body is the whole request.
			name:    "the VNet is in another region than the file share, so the private endpoint is in the region of the VNet",
			opts:    mfsCreateOptions{GeneratedShareName: true, Location: "centralus", SubnetName: "sub-1"},
			ownVNet: true,
			expect: func(m mocks) {
				gomock.InOrder(
					m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(nil, notFound),
					m.vnets.EXPECT().Get(ctx, "vnet-rg", "cloud-vnet", nil).Return(vnetIn("eastus2"), nil),
					m.subnets.EXPECT().Get(ctx, "vnet-rg", "cloud-vnet", "sub-1", nil).Return(newSubnet(disabled), nil),
					m.endpoints.EXPECT().CreateOrUpdate(ctx, "vnet-rg", generatedName, endpointBody(generatedName, "eastus2", newSubnet(disabled))).Return(nil, nil),
				)
			},
			wantRef: mfsPrivateEndpointRef{resourceGroup: "vnet-rg", name: "share1-pe"},
		},
		{
			// The VNet of the StorageClass is the one that is read, and not the one of the cloud config.
			name:          "the StorageClass sets the VNet, so the private endpoint is in the region of that VNet",
			opts:          mfsCreateOptions{Location: "westeurope", SubnetName: "sub-1", VNetResourceGroup: "sc-rg", VNetName: "sc-vnet"},
			ownVNet:       true,
			cloudLocation: "eastus2",
			expect: func(m mocks) {
				gomock.InOrder(
					m.endpoints.EXPECT().Get(ctx, "sc-rg", hashedName, nil).Return(nil, notFound),
					m.vnets.EXPECT().Get(ctx, "sc-rg", "sc-vnet", nil).Return(&armnetwork.VirtualNetwork{Location: to.Ptr("northeurope")}, nil),
					m.subnets.EXPECT().Get(ctx, "sc-rg", "sc-vnet", "sub-1", nil).Return(newSubnet(disabled), nil),
					m.endpoints.EXPECT().CreateOrUpdate(ctx, "sc-rg", hashedName, endpointBody(hashedName, "northeurope", newSubnet(disabled))).Return(nil, nil),
				)
			},
			wantRef: mfsPrivateEndpointRef{resourceGroup: "sc-rg", name: hashedName},
		},
		{
			// The VNet of the cloud config is the VNet of the nodes, in the region of the cluster, so the driver does not read it,
			// and the private endpoint is in the location of the cloud config, whatever the region of the file share. The mocks
			// have no VNet read, so a read fails the test.
			name:          "the VNet is the one of the cloud config, and the cloud config has a location, so the VNet is not read",
			opts:          mfsCreateOptions{GeneratedShareName: true, Location: "centralus", SubnetName: "sub-1"},
			ownVNet:       true,
			cloudLocation: "eastus2",
			expect: func(m mocks) {
				gomock.InOrder(
					m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(nil, notFound),
					m.subnets.EXPECT().Get(ctx, "vnet-rg", "cloud-vnet", "sub-1", nil).Return(newSubnet(disabled), nil),
					m.endpoints.EXPECT().CreateOrUpdate(ctx, "vnet-rg", generatedName, endpointBody(generatedName, "eastus2", newSubnet(disabled))).Return(nil, nil),
				)
			},
			wantRef: mfsPrivateEndpointRef{resourceGroup: "vnet-rg", name: "share1-pe"},
		},
		{
			// A resource group in the StorageClass makes the VNet the request's, so the cloud config does not say where it is.
			name:          "the StorageClass sets only the VNet resource group, and the cloud config has a location, so the VNet is read",
			opts:          mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1", VNetResourceGroup: "sc-rg"},
			ownVNet:       true,
			cloudLocation: "eastus2",
			expect: func(m mocks) {
				gomock.InOrder(
					m.endpoints.EXPECT().Get(ctx, "sc-rg", generatedName, nil).Return(nil, notFound),
					m.vnets.EXPECT().Get(ctx, "sc-rg", "cloud-vnet", nil).Return(&armnetwork.VirtualNetwork{Location: to.Ptr("westus3")}, nil),
					m.subnets.EXPECT().Get(ctx, "sc-rg", "cloud-vnet", "sub-1", nil).Return(newSubnet(disabled), nil),
					m.endpoints.EXPECT().CreateOrUpdate(ctx, "sc-rg", generatedName, endpointBody(generatedName, "westus3", newSubnet(disabled))).Return(nil, nil),
				)
			},
			wantRef: mfsPrivateEndpointRef{resourceGroup: "sc-rg", name: "share1-pe"},
		},
		{
			// The read of the subnet can write the subnet, so the VNet is read first: a VNet that cannot be read changes nothing.
			name:    "the VNet is read before the driver writes the subnet",
			opts:    mfsCreateOptions{GeneratedShareName: true, Location: "centralus", SubnetName: "sub-1"},
			ownVNet: true,
			expect: func(m mocks) {
				gomock.InOrder(
					m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(nil, notFound),
					m.vnets.EXPECT().Get(ctx, "vnet-rg", "cloud-vnet", nil).Return(vnetIn("eastus2"), nil),
					m.subnets.EXPECT().Get(ctx, "vnet-rg", "cloud-vnet", "sub-1", nil).Return(newSubnet(nil), nil),
					m.subnets.EXPECT().CreateOrUpdate(ctx, "vnet-rg", "cloud-vnet", "sub-1", *newSubnet(disabled)).Return(nil, nil),
					m.endpoints.EXPECT().CreateOrUpdate(ctx, "vnet-rg", generatedName, endpointBody(generatedName, "eastus2", newSubnet(disabled))).Return(nil, nil),
				)
			},
			wantRef: mfsPrivateEndpointRef{resourceGroup: "vnet-rg", name: "share1-pe"},
		},
		{
			name:    "the VNet read is denied, so the driver reads and writes nothing else",
			opts:    mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1"},
			ownVNet: true,
			expect: func(m mocks) {
				gomock.InOrder(
					m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(nil, notFound),
					m.vnets.EXPECT().Get(ctx, "vnet-rg", "cloud-vnet", nil).Return(nil, forbidden),
				)
			},
			wantErr: denied("get", vnetPath, deniedMessage),
		},
		{
			name:    "the VNet from the cloud config does not exist, so the call is FailedPrecondition",
			opts:    mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1", SubnetFromCloudConfig: true},
			ownVNet: true,
			expect: func(m mocks) {
				gomock.InOrder(
					m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(nil, notFound),
					m.vnets.EXPECT().Get(ctx, "vnet-rg", "cloud-vnet", nil).Return(nil, notFound),
				)
			},
			wantErr: status.Error(codes.FailedPrecondition, "could not get "+vnetPath+": The Resource was not found. File share "+shareID+
				". The StorageClass names no VNet, so it comes from the cloud config: fix the cloud config, or set vnetName and vnetResourceGroup in the StorageClass."),
		},
		{
			// A StorageClass that sets only the subnet still uses the VNet of the cloud config, so the VNet is a problem of the
			// cluster. The subnet name does not change who owns the VNet.
			name:    "the StorageClass sets only the subnet, and the VNet from the cloud config does not exist, so the call is FailedPrecondition",
			opts:    mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1"},
			ownVNet: true,
			expect: func(m mocks) {
				gomock.InOrder(
					m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(nil, notFound),
					m.vnets.EXPECT().Get(ctx, "vnet-rg", "cloud-vnet", nil).Return(nil, notFound),
				)
			},
			wantErr: status.Error(codes.FailedPrecondition, "could not get "+vnetPath+": The Resource was not found. File share "+shareID+
				". The StorageClass names no VNet, so it comes from the cloud config: fix the cloud config, or set vnetName and vnetResourceGroup in the StorageClass."),
		},
		{
			// The resource group of the VNet is the request's, so the request names where the VNet is.
			name:    "the StorageClass sets only the VNet resource group, and the VNet is not there, so the call is InvalidArgument",
			opts:    mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1", VNetResourceGroup: "sc-rg"},
			ownVNet: true,
			expect: func(m mocks) {
				gomock.InOrder(
					m.endpoints.EXPECT().Get(ctx, "sc-rg", generatedName, nil).Return(nil, notFound),
					m.vnets.EXPECT().Get(ctx, "sc-rg", "cloud-vnet", nil).Return(nil, notFound),
				)
			},
			wantErr: status.Error(codes.InvalidArgument, "could not get VNet cloud-vnet in resource group sc-rg: The Resource was not found. File share "+shareID+
				". Check subnetName, vnetName, and vnetResourceGroup in the StorageClass and in the cloud config."),
		},
		{
			name:    "the VNet of the StorageClass does not exist, so the call is InvalidArgument",
			opts:    mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1", VNetResourceGroup: "sc-rg", VNetName: "sc-vnet"},
			ownVNet: true,
			expect: func(m mocks) {
				gomock.InOrder(
					m.endpoints.EXPECT().Get(ctx, "sc-rg", generatedName, nil).Return(nil, notFound),
					m.vnets.EXPECT().Get(ctx, "sc-rg", "sc-vnet", nil).Return(nil, notFound),
				)
			},
			wantErr: status.Error(codes.InvalidArgument, "could not get VNet sc-vnet in resource group sc-rg: The Resource was not found. File share "+shareID+
				". Check subnetName, vnetName, and vnetResourceGroup in the StorageClass and in the cloud config."),
		},
		{
			// A VNet always has a region, so a result without one is not a reason to guess, for example the region of the file share.
			name:    "the VNet has no location, so the driver does not create the private endpoint",
			opts:    mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1"},
			ownVNet: true,
			expect: func(m mocks) {
				gomock.InOrder(
					m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(nil, notFound),
					m.vnets.EXPECT().Get(ctx, "vnet-rg", "cloud-vnet", nil).Return(&armnetwork.VirtualNetwork{}, nil),
				)
			},
			wantErr: status.Error(codes.Internal, "the "+vnetPath+" has no location. File share "+shareID+"."),
		},
		{
			name:    "the VNet read returns nothing, so the driver does not create the private endpoint",
			opts:    mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1"},
			ownVNet: true,
			expect: func(m mocks) {
				gomock.InOrder(
					m.endpoints.EXPECT().Get(ctx, "vnet-rg", generatedName, nil).Return(nil, notFound),
					m.vnets.EXPECT().Get(ctx, "vnet-rg", "cloud-vnet", nil).Return(nil, nil),
				)
			},
			wantErr: status.Error(codes.Internal, "the "+vnetPath+" has no location. File share "+shareID+"."),
		},
		{
			name:     "no network client factory",
			opts:     mfsCreateOptions{GeneratedShareName: true, Location: "eastus2", SubnetName: "sub-1"},
			noClient: true,
			expect:   func(m mocks) {},
			wantErr:  status.Errorf(codes.Internal, "failed to get network client: cloud or NetworkClientFactory is nil. File share %s.", shareID),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			m := mocks{endpoints: mock_privateendpointclient.NewMockInterface(ctrl), subnets: mock_subnetclient.NewMockInterface(ctrl), vnets: mock_virtualnetworkclient.NewMockInterface(ctrl)}
			factory := mock_azclient.NewMockClientFactory(ctrl)
			factory.EXPECT().GetPrivateEndpointClient().Return(m.endpoints).AnyTimes()
			factory.EXPECT().GetSubnetClient().Return(m.subnets).AnyTimes()
			factory.EXPECT().GetVirtualNetworkClient().Return(m.vnets).AnyTimes()
			d := NewFakeDriver()
			d.cloud = &storage.AccountRepo{NetworkClientFactory: factory}
			if test.noClient {
				d.cloud.NetworkClientFactory = nil
			}
			d.cloud.SubscriptionID = "cloud-sub"
			d.cloud.ResourceGroup = "cloud-rg"
			d.cloud.VnetResourceGroup = "vnet-rg"
			d.cloud.VnetName = "cloud-vnet"
			d.cloud.Location = test.cloudLocation
			test.expect(m)
			if !test.ownVNet {
				vnetResourceGroup, vnetName := "vnet-rg", "cloud-vnet"
				if test.opts.VNetResourceGroup != "" {
					vnetResourceGroup = test.opts.VNetResourceGroup
				}
				if test.opts.VNetName != "" {
					vnetName = test.opts.VNetName
				}
				m.vnets.EXPECT().Get(ctx, vnetResourceGroup, vnetName, nil).Return(vnetIn(test.opts.Location), nil).AnyTimes()
			}

			provider := &fileSharesResourceProvider{d}
			ref, err := provider.ensureMFSPrivateEndpoint(callCtx, &test.opts, provider.resolveMFSNetwork(&test.opts), id)
			assert.Equal(t, test.wantErr, err)
			assert.Equal(t, test.wantRef, ref)
		})
	}
}

func TestEnsureMFSPrivateDNSZoneGroup(t *testing.T) {
	id := MFSVolumeID{SubscriptionID: "sub1", ResourceGroup: "rg1", Name: "share1"}
	type contextKey struct{}
	cancelable, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	callCtx := context.WithValue(cancelable, contextKey{}, "request")
	ctx := gomock.Cond(func(x context.Context) bool { return x.Value(contextKey{}) == "request" && x.Done() != nil })
	const deniedMessage = "The client does not have authorization to perform the action"
	forbidden := newTestARMError(http.StatusForbidden, "AuthorizationFailed", deniedMessage+".")
	endpoint := mfsPrivateEndpointRef{resourceGroup: "vnet-rg", name: "share1-pe"}
	const zoneName = "privatelink.file.core.windows.net"
	zoneGroupOf := func(name, zoneID string) armnetwork.PrivateDNSZoneGroup {
		return armnetwork.PrivateDNSZoneGroup{
			Properties: &armnetwork.PrivateDNSZoneGroupPropertiesFormat{
				PrivateDNSZoneConfigs: []*armnetwork.PrivateDNSZoneConfig{{
					Name:       to.Ptr(name),
					Properties: &armnetwork.PrivateDNSZonePropertiesFormat{PrivateDNSZoneID: to.Ptr(zoneID)},
				}},
			},
		}
	}
	zoneGroup := func(zoneID string) armnetwork.PrivateDNSZoneGroup {
		return zoneGroupOf(zoneName, zoneID)
	}
	zoneIDOf := func(subscription, resourceGroup string) string {
		return "/subscriptions/" + subscription + "/resourceGroups/" + resourceGroup + "/providers/Microsoft.Network/privateDnsZones/" + zoneName
	}

	tests := []struct {
		name     string
		opts     mfsCreateOptions
		cloud    func(cloud *storage.AccountRepo)
		noClient bool
		expect   func(g *mock_privatednszonegroupclient.MockInterface)
		wantErr  error
	}{
		{
			// The zone group is a child of the private endpoint, so it goes in the resource group of the private endpoint,
			// and the zone ID has the resource group of the zone. They differ in this case.
			name: "the zone is in the resource group of the StorageClass, and the network subscription is another one",
			opts: mfsCreateOptions{PrivateDNSZoneResourceGroup: "dns-rg"},
			cloud: func(cloud *storage.AccountRepo) {
				cloud.NetworkResourceSubscriptionID = "net-sub"
			},
			expect: func(g *mock_privatednszonegroupclient.MockInterface) {
				g.EXPECT().CreateOrUpdate(ctx, "vnet-rg", "share1-pe", "default", zoneGroup(zoneIDOf("net-sub", "dns-rg"))).Return(nil, nil)
			},
		},
		{
			// The zone is in the VNet resource group, and the cloud config has no network subscription, so the zone is in
			// the subscription of the cluster.
			name: "the zone is in the VNet resource group, and there is no network subscription",
			expect: func(g *mock_privatednszonegroupclient.MockInterface) {
				g.EXPECT().CreateOrUpdate(ctx, "vnet-rg", "share1-pe", "default", zoneGroup(zoneIDOf("cloud-sub", "vnet-rg"))).Return(nil, nil)
			},
		},
		{
			name: "the StorageClass sets the VNet resource group, so the zone ID has it",
			opts: mfsCreateOptions{VNetResourceGroup: "sc-rg"},
			expect: func(g *mock_privatednszonegroupclient.MockInterface) {
				g.EXPECT().CreateOrUpdate(ctx, "vnet-rg", "share1-pe", "default", zoneGroup(zoneIDOf("cloud-sub", "sc-rg"))).Return(nil, nil)
			},
		},
		{
			// The zone name has the storage endpoint suffix of the cloud, in the name of the zone config and in the zone ID.
			// The name and the ID are written out, and not built from the name of the public cloud.
			name: "the cloud is Azure Government, so the zone has the suffix of that cloud",
			cloud: func(cloud *storage.AccountRepo) {
				cloud.Environment = &azclient.Environment{StorageEndpointSuffix: "core.usgovcloudapi.net"}
			},
			expect: func(g *mock_privatednszonegroupclient.MockInterface) {
				g.EXPECT().CreateOrUpdate(ctx, "vnet-rg", "share1-pe", "default", zoneGroupOf("privatelink.file.core.usgovcloudapi.net",
					"/subscriptions/cloud-sub/resourceGroups/vnet-rg/providers/Microsoft.Network/privateDnsZones/privatelink.file.core.usgovcloudapi.net")).Return(nil, nil)
			},
		},
		{
			name: "the create fails",
			expect: func(g *mock_privatednszonegroupclient.MockInterface) {
				g.EXPECT().CreateOrUpdate(ctx, "vnet-rg", "share1-pe", "default", gomock.Any()).Return(nil, forbidden)
			},
			wantErr: status.Error(codes.PermissionDenied, "could not create DNS zone group default of private endpoint share1-pe in resource group vnet-rg: "+deniedMessage+". File share "+id.String()+". "+permissionDeniedHint),
		},
		{
			name:     "no network client factory",
			noClient: true,
			expect:   func(g *mock_privatednszonegroupclient.MockInterface) {},
			wantErr:  status.Error(codes.Internal, "failed to get network client: cloud or NetworkClientFactory is nil. File share "+id.String()+"."),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			groups := mock_privatednszonegroupclient.NewMockInterface(ctrl)
			factory := mock_azclient.NewMockClientFactory(ctrl)
			factory.EXPECT().GetPrivateDNSZoneGroupClient().Return(groups).AnyTimes()
			d := NewFakeDriver()
			d.cloud = &storage.AccountRepo{NetworkClientFactory: factory}
			if test.noClient {
				d.cloud.NetworkClientFactory = nil
			}
			d.cloud.SubscriptionID = "cloud-sub"
			d.cloud.ResourceGroup = "cloud-rg"
			d.cloud.VnetResourceGroup = "vnet-rg"
			d.cloud.VnetName = "cloud-vnet"
			if test.cloud != nil {
				test.cloud(d.cloud)
			}
			test.expect(groups)

			provider := &fileSharesResourceProvider{d}
			err := provider.ensureMFSPrivateDNSZoneGroup(callCtx, provider.resolveMFSNetwork(&test.opts), id, endpoint)
			assert.Equal(t, test.wantErr, err)
		})
	}
}
