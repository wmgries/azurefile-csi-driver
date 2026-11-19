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
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/privatezoneclient/mock_privatezoneclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/virtualnetworklinkclient/mock_virtualnetworklinkclient"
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
			// StorageClass sets only the VNet name, so the default link name has it. The link has another VNet, and the
			// driver uses it as it is.
			name: "the zone and the link exist, so nothing is created",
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
					m.links.EXPECT().Get(ctx, "vnet-rg", zoneName, "cloud-vnet-vnetlink").Return(&armprivatedns.VirtualNetworkLink{}, nil),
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
					m.links.EXPECT().Get(ctx, "vnet-rg", zoneName, "cloud-vnet-vnetlink").Return(&armprivatedns.VirtualNetworkLink{}, nil),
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
					m.links.EXPECT().Get(ctx, "vnet-rg", zoneName, "cloud-vnet-vnetlink").Return(&armprivatedns.VirtualNetworkLink{}, nil),
				)
			},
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
