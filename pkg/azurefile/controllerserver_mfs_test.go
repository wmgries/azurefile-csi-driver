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
	"errors"
	"fmt"
	"maps"
	"math"
	"net/http"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/to"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/fileshares/armfileshares"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/network/armnetwork/v9"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/privatedns/armprivatedns"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/filesharesrpclient/mock_filesharesrpclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/filesharesrpsnapshotclient/mock_filesharesrpsnapshotclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/mock_azclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/policy/retryrepectthrottled"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/privatednszonegroupclient/mock_privatednszonegroupclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/privateendpointclient/mock_privateendpointclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/privatezoneclient/mock_privatezoneclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/subnetclient/mock_subnetclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/virtualnetworkclient/mock_virtualnetworkclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/virtualnetworklinkclient/mock_virtualnetworklinkclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/consts"
	"sigs.k8s.io/cloud-provider-azure/pkg/provider/storage"
)

// The helpers return the gRPC error that the caller returns, so that no caller wraps it again.
var _ = ginkgo.DescribeTable("Microsoft.FileShares client helpers",
	func(expect func(*mock_azclient.MockClientFactory), get func(p *fileSharesResourceProvider) error, wantMessage string) {
		// NewFakeDriver has no ComputeClientFactory. The helpers must return an error and not panic.
		d := NewFakeDriver()
		if expect != nil {
			factory := mock_azclient.NewMockClientFactory(gomock.NewController(ginkgo.GinkgoT()))
			expect(factory)
			d.cloud = &storage.AccountRepo{ComputeClientFactory: factory}
		}
		gomega.Expect(get(&fileSharesResourceProvider{d})).To(gomega.Equal(status.Error(codes.Internal, wantMessage)))
	},
	ginkgo.Entry("file share client without a client factory", nil, func(p *fileSharesResourceProvider) error {
		_, err := p.getFileSharesRPClientForSub("sub")
		return err
	}, "failed to get file share client for subscription sub: cloud or ComputeClientFactory is nil"),
	ginkgo.Entry("snapshot client without a client factory", nil, func(p *fileSharesResourceProvider) error {
		_, err := p.getFileSharesRPSnapshotClientForSub("sub")
		return err
	}, "failed to get file share snapshot client for subscription sub: cloud or ComputeClientFactory is nil"),
	ginkgo.Entry("file share client that the factory cannot give", func(factory *mock_azclient.MockClientFactory) {
		factory.EXPECT().GetFileSharesRPClientForSub("sub").Return(nil, errors.New("no client"))
	}, func(p *fileSharesResourceProvider) error {
		_, err := p.getFileSharesRPClientForSub("sub")
		return err
	}, "failed to get file share client for subscription sub: no client"),
	ginkgo.Entry("snapshot client that the factory cannot give", func(factory *mock_azclient.MockClientFactory) {
		factory.EXPECT().GetFileSharesRPSnapshotClientForSub("sub").Return(nil, errors.New("no client"))
	}, func(p *fileSharesResourceProvider) error {
		_, err := p.getFileSharesRPSnapshotClientForSub("sub")
		return err
	}, "failed to get file share snapshot client for subscription sub: no client"),
)

var _ = ginkgo.It("Microsoft.FileShares private endpoint client without a network client factory returns an error and does not panic", func() {
	_, err := (&fileSharesResourceProvider{NewFakeDriver()}).getMFSPrivateEndpointClient()
	gomega.Expect(err).To(gomega.MatchError("cloud or NetworkClientFactory is nil"))
})

// withSortedSubnets returns a copy of the file share with its allowed subnets in order. The allowed subnets are a
// set, so a test compares them in the same order.
func withSortedSubnets(share armfileshares.FileShare) armfileshares.FileShare {
	if share.Properties == nil || share.Properties.PublicAccessProperties == nil {
		return share
	}
	properties := *share.Properties
	access := *properties.PublicAccessProperties
	access.AllowedSubnets = append([]*string(nil), access.AllowedSubnets...)
	sort.Slice(access.AllowedSubnets, func(i, j int) bool { return *access.AllowedSubnets[i] < *access.AllowedSubnets[j] })
	properties.PublicAccessProperties = &access
	share.Properties = &properties
	return share
}

// A key that is spelled in another case would stay beside the key of the driver, and the node would read the first one that it finds.
var _ = ginkgo.Describe("the volume context of a new volume", func() {
	ginkgo.It("replaces the keys of the driver that the parameters have in another case, and does not change the parameters", func() {
		parameters := map[string]string{"Server": "old.example", "ShareName": "${pvc.metadata.name}", "Protocol": "NFS", "FsType": "Nfs", "EncryptInTransit": "true"}
		before := maps.Clone(parameters)

		// The node accepts fsType only in lower case, and the parameter is not case sensitive for these volumes.
		gomega.Expect(newMFSVolumeContext(parameters, &mfsCreateOptions{}, "fs-abc.z22.file.storage.azure.net", "mount1")).To(gomega.Equal(map[string]string{
			"server": "fs-abc.z22.file.storage.azure.net", "sharename": "mount1", "storageaccount": "fs-abc", "protocol": "nfs", "fstype": "nfs", "encryptintransit": "false",
		}))
		gomega.Expect(parameters).To(gomega.Equal(before))
	})

	ginkgo.It("does not add an fsType that the parameters do not have", func() {
		gomega.Expect(newMFSVolumeContext(map[string]string{}, &mfsCreateOptions{}, "fs-abc.z22.file.storage.azure.net", "mount1")).NotTo(gomega.HaveKey("fstype"))
	})
})

var _ = ginkgo.Describe("ensureMFSFileShare", func() {
	const volName = "pvc-1234"
	id := MFSVolumeID{SubscriptionID: "sub", ResourceGroup: "rg", Name: "share"}
	subnets := []string{
		"/subscriptions/sub/resourceGroups/rg/providers/Microsoft.Network/virtualNetworks/vnet/subnets/aks",
		"/subscriptions/sub/resourceGroups/rg/providers/Microsoft.Network/virtualNetworks/vnet/subnets/gpu",
	}
	notFound := newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found.")

	var ctrl *gomock.Controller
	var client *mock_filesharesrpclient.MockInterface
	var provider *fileSharesResourceProvider
	var opts *mfsCreateOptions

	allowed := func(ids ...string) *armfileshares.PublicAccessProperties {
		access := &armfileshares.PublicAccessProperties{}
		for i := range ids {
			access.AllowedSubnets = append(access.AllowedSubnets, to.Ptr(ids[i]))
		}
		return access
	}

	// existing is a file share that the request can use: owned by volName, ready, and open to the subnets of the
	// request. A test changes one property.
	existing := func(modify func(*armfileshares.FileShare)) *armfileshares.FileShare {
		share := &armfileshares.FileShare{
			Tags: map[string]*string{mfsVolumeNameTag: to.Ptr(volName)},
			Properties: &armfileshares.FileShareProperties{
				MediaTier:              to.Ptr(armfileshares.MediaTierSSD),
				Redundancy:             to.Ptr(armfileshares.RedundancyLocal),
				Protocol:               to.Ptr(armfileshares.ProtocolNFS),
				ProvisionedStorageGiB:  to.Ptr(int32(32)),
				ProvisioningState:      to.Ptr(armfileshares.FileShareProvisioningStateSucceeded),
				NfsProtocolProperties:  &armfileshares.NfsProtocolProperties{EncryptionInTransitRequired: to.Ptr(armfileshares.EncryptionInTransitRequiredEnabled)},
				PublicAccessProperties: allowed(subnets...),
				HostName:               to.Ptr("fs-abc.z22.file.storage.azure.net"),
				MountName:              to.Ptr("share"),
			},
		}
		if modify != nil {
			modify(share)
		}
		return share
	}

	// expectPut expects the PUT of a file share, and returns created. The allowed subnets are a set, so the
	// body is compared with the subnets of both sides in the same order.
	expectPut := func(expected armfileshares.FileShare, created *armfileshares.FileShare) {
		client.EXPECT().CreateOrUpdate(gomock.Any(), "rg", "share", gomock.Any()).DoAndReturn(
			func(_ context.Context, _, _ string, body armfileshares.FileShare) (*armfileshares.FileShare, error) {
				gomega.Expect(withSortedSubnets(body)).To(gomega.Equal(withSortedSubnets(expected)))
				return created, nil
			})
	}

	ginkgo.BeforeEach(func() {
		ctrl = gomock.NewController(ginkgo.GinkgoT())
		client = mock_filesharesrpclient.NewMockInterface(ctrl)
		provider = &fileSharesResourceProvider{NewFakeDriver()}
		opts = &mfsCreateOptions{
			Location:                       "eastus2",
			SizeGiB:                        32,
			MediaTier:                      armfileshares.MediaTierSSD,
			Redundancy:                     armfileshares.RedundancyLocal,
			ProvisionedIOPerSec:            3000,
			ProvisionedThroughputMiBPerSec: 100,
			EncryptInTransit:               true,
			AllowedSubnets:                 subnets,
		}
	})
	ginkgo.AfterEach(func() {
		ctrl.Finish()
	})

	// The request changes every value that the PUT body carries from the values of BeforeEach, so that a hard-coded value
	// fails the test. The CreateVolume tests send the other value of encryption in transit.
	ginkgo.It("creates the file share when it does not exist", func() {
		opts.Location = "westus3"
		opts.EncryptInTransit = false
		opts.Redundancy = armfileshares.RedundancyZone
		opts.SizeGiB = 64
		opts.ProvisionedIOPerSec = 6000
		opts.ProvisionedThroughputMiBPerSec = 200
		opts.Tags = map[string]string{"team": "storage"}
		opts.RootSquash = to.Ptr(armfileshares.ShareRootSquashNoRootSquash)
		opts.PublicNetworkAccess = to.Ptr(armfileshares.PublicNetworkAccessEnabled)
		created := existing(nil)
		client.EXPECT().Get(gomock.Any(), "rg", "share").Return(nil, notFound)
		expectPut(armfileshares.FileShare{
			Location: to.Ptr("westus3"),
			Tags: map[string]*string{
				"team":              to.Ptr("storage"),
				consts.CreatedByTag: to.Ptr("azure"),
				mfsVolumeNameTag:    to.Ptr(volName),
			},
			Properties: &armfileshares.FileShareProperties{
				MediaTier:                      to.Ptr(armfileshares.MediaTierSSD),
				Redundancy:                     to.Ptr(armfileshares.RedundancyZone),
				Protocol:                       to.Ptr(armfileshares.ProtocolNFS),
				ProvisionedStorageGiB:          to.Ptr(int32(64)),
				ProvisionedIOPerSec:            to.Ptr(int32(6000)),
				ProvisionedThroughputMiBPerSec: to.Ptr(int32(200)),
				NfsProtocolProperties: &armfileshares.NfsProtocolProperties{
					EncryptionInTransitRequired: to.Ptr(armfileshares.EncryptionInTransitRequiredDisabled),
					RootSquash:                  to.Ptr(armfileshares.ShareRootSquashNoRootSquash),
				},
				PublicAccessProperties: &armfileshares.PublicAccessProperties{AllowedSubnets: []*string{to.Ptr(subnets[1]), to.Ptr(subnets[0])}},
				PublicNetworkAccess:    to.Ptr(armfileshares.PublicNetworkAccessEnabled),
			},
		}, created)

		share, err := provider.ensureMFSFileShare(context.Background(), client, id, opts, volName)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(share).To(gomega.BeIdenticalTo(created))
	})

	// The error of the client for a throttled call is not an ARM error, and it must not look like a missing file share.
	// The message is the ARM message, the file share ID, and the hint of the code.
	ginkgo.DescribeTable("returns the error and does not create when the GET fails with an error other than not found",
		func(getErr error, expected error) {
			client.EXPECT().Get(gomock.Any(), "rg", "share").Return(nil, getErr)

			_, err := provider.ensureMFSFileShare(context.Background(), client, id, opts, volName)
			gomega.Expect(err).To(gomega.Equal(expected))
		},
		ginkgo.Entry("an ARM error", newTestARMError(http.StatusForbidden, "AuthorizationFailed", "The client does not have authorization."),
			status.Error(codes.PermissionDenied, "The client does not have authorization. File share "+id.String()+". Assign a role that includes Microsoft.FileShares/fileShares/* on that scope.")),
		ginkgo.Entry("the throttling error of the client", fmt.Errorf("get failed: %w", retryrepectthrottled.ErrTooManyRequest),
			status.Error(codes.Unavailable, "get failed: throttled due to too many requests. File share "+id.String()+".")),
		// The error code decides before the status does, so this is a denial and not a missing file share, and nothing is created.
		ginkgo.Entry("a 404 with the code of a missing permission", newTestARMError(http.StatusNotFound, "AuthorizationFailed", "The client does not have authorization."),
			status.Error(codes.PermissionDenied, "The client does not have authorization. File share "+id.String()+". Assign a role that includes Microsoft.FileShares/fileShares/* on that scope.")),
		ginkgo.Entry("a 404 with the code of a resource lock", newTestARMError(http.StatusNotFound, "ScopeLocked", "The scope is locked."),
			status.Error(codes.FailedPrecondition, "The scope is locked. File share "+id.String()+". "+lockHint)),
		ginkgo.Entry("a 404 with the code of an Azure Policy denial", newTestARMError(http.StatusNotFound, "RequestDisallowedByPolicy", "Resource was disallowed by policy."),
			status.Error(codes.FailedPrecondition, "Resource was disallowed by policy. File share "+id.String()+". "+policyHint)),
	)

	// The client can wrap the error of a call, and a wrapped not found must still count as not found.
	ginkgo.It("creates the file share when the GET fails with a wrapped not found", func() {
		created := existing(nil)
		client.EXPECT().Get(gomock.Any(), "rg", "share").Return(nil, fmt.Errorf("get failed: %w", notFound))
		client.EXPECT().CreateOrUpdate(gomock.Any(), "rg", "share", gomock.Any()).Return(created, nil)

		share, err := provider.ensureMFSFileShare(context.Background(), client, id, opts, volName)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(share).To(gomega.BeIdenticalTo(created))
	})

	ginkgo.It("returns the mapped error when the create fails", func() {
		client.EXPECT().Get(gomock.Any(), "rg", "share").Return(nil, notFound)
		client.EXPECT().CreateOrUpdate(gomock.Any(), "rg", "share", gomock.Any()).
			Return(nil, newTestARMError(http.StatusConflict, "-2131750909", "Maximum number of FileShare resources in a subscription has been exceeded."))

		_, err := provider.ensureMFSFileShare(context.Background(), client, id, opts, volName)
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.ResourceExhausted,
			"Maximum number of FileShare resources in a subscription has been exceeded. File share "+id.String()+". Delete file shares that are not used, or use another subscription.")))
	})

	// The PUT succeeded, so the file share exists; the result is not an error, and the caller checks the properties.
	ginkgo.DescribeTable("returns a file share that the PUT created, and that has no properties, without an error",
		func(result *armfileshares.FileShare) {
			client.EXPECT().Get(gomock.Any(), "rg", "share").Return(nil, notFound)
			client.EXPECT().CreateOrUpdate(gomock.Any(), "rg", "share", gomock.Any()).Return(result, nil)

			share, err := provider.ensureMFSFileShare(context.Background(), client, id, opts, volName)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(share).To(gomega.BeIdenticalTo(result))
		},
		ginkgo.Entry("a nil result", nil),
		ginkgo.Entry("a result with no properties", &armfileshares.FileShare{}),
	)

	ginkgo.DescribeTable("uses an existing file share without a create",
		func(modify func(*armfileshares.FileShare)) {
			found := existing(modify)
			client.EXPECT().Get(gomock.Any(), "rg", "share").Return(found, nil)

			share, err := provider.ensureMFSFileShare(context.Background(), client, id, opts, volName)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(share).To(gomega.BeIdenticalTo(found))
		},
		ginkgo.Entry("tag name in another case", func(share *armfileshares.FileShare) {
			share.Tags = map[string]*string{"K8S-AZURE-CSI-VOLUME-NAME": to.Ptr(volName)}
		}),
		ginkgo.Entry("larger than the request", func(share *armfileshares.FileShare) {
			share.Properties.ProvisionedStorageGiB = to.Ptr(int32(100))
		}),
		ginkgo.Entry("subnet IDs in another case, and more subnets than the request", func(share *armfileshares.FileShare) {
			share.Properties.PublicAccessProperties = allowed(strings.ToUpper(subnets[0]), subnets[1],
				"/subscriptions/sub/resourceGroups/rg/providers/Microsoft.Network/virtualNetworks/vnet/subnets/extra")
		}),
		ginkgo.Entry("unset optional access settings accept server-defaulted values", func(share *armfileshares.FileShare) {
			share.Properties.PublicNetworkAccess = to.Ptr(armfileshares.PublicNetworkAccessEnabled)
			share.Properties.NfsProtocolProperties.RootSquash = to.Ptr(armfileshares.ShareRootSquashNoRootSquash)
		}),
	)

	ginkgo.It("reuses an existing share when explicit access settings match case-insensitively", func() {
		opts.EncryptInTransit = false
		opts.PublicNetworkAccess = to.Ptr(armfileshares.PublicNetworkAccessDisabled)
		opts.RootSquash = to.Ptr(armfileshares.ShareRootSquashAllSquash)
		found := existing(func(share *armfileshares.FileShare) {
			share.Properties.PublicNetworkAccess = to.Ptr(armfileshares.PublicNetworkAccess("disabled"))
			share.Properties.NfsProtocolProperties = &armfileshares.NfsProtocolProperties{
				EncryptionInTransitRequired: to.Ptr(armfileshares.EncryptionInTransitRequired("disabled")),
				RootSquash:                  to.Ptr(armfileshares.ShareRootSquash("allsquash")),
			}
		})
		client.EXPECT().Get(gomock.Any(), "rg", "share").Return(found, nil)

		share, err := provider.ensureMFSFileShare(context.Background(), client, id, opts, volName)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(share).To(gomega.BeIdenticalTo(found))
	})

	// The GET of an existing file share can return no properties. Classic returns an error for it, and the driver does not
	// send a PUT over a file share that it cannot check. The mocks have no PUT.
	ginkgo.It("returns Internal for an existing file share with no properties, without a PUT", func() {
		client.EXPECT().Get(gomock.Any(), "rg", "share").Return(&armfileshares.FileShare{}, nil)

		_, err := provider.ensureMFSFileShare(context.Background(), client, id, opts, volName)
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.Internal, "file share "+id.String()+" has no properties")))
	})

	ginkgo.DescribeTable("returns AlreadyExists for an existing file share that the request cannot use, without a create",
		func(modify func(*armfileshares.FileShare), expectedMessage string) {
			client.EXPECT().Get(gomock.Any(), "rg", "share").Return(existing(modify), nil)

			_, err := provider.ensureMFSFileShare(context.Background(), client, id, opts, volName)
			gomega.Expect(status.Code(err)).To(gomega.Equal(codes.AlreadyExists))
			gomega.Expect(status.Convert(err).Message()).To(gomega.ContainSubstring(id.String()))
			gomega.Expect(status.Convert(err).Message()).To(gomega.ContainSubstring(expectedMessage))
		},
		// The file share is failed, so a check that runs after the retry decision would create it over the other volume's.
		// The whole message is the one of the functional spec, with its remediation.
		ginkgo.Entry("owned by another volume whose name differs only in case, and failed", func(share *armfileshares.FileShare) {
			share.Tags[mfsVolumeNameTag] = to.Ptr(strings.ToUpper(volName))
			share.Properties.ProvisioningState = to.Ptr(armfileshares.FileShareProvisioningStateFailed)
		}, "already exists and belongs to another volume: Microsoft.FileShares supports one volume for each file share, use a different shareName, or include ${pvc.metadata.name} in shareName"),
		ginkgo.Entry("no ownership tag", func(share *armfileshares.FileShare) {
			share.Tags = nil
		}, "already exists and belongs to another volume: Microsoft.FileShares supports one volume for each file share, use a different shareName, or include ${pvc.metadata.name} in shareName"),
		ginkgo.Entry("smaller than the request", func(share *armfileshares.FileShare) {
			share.Properties.ProvisionedStorageGiB = to.Ptr(int32(10))
		}, "capacity 10 GiB is smaller than 32 GiB"),
		ginkgo.Entry("another media tier", func(share *armfileshares.FileShare) {
			share.Properties.MediaTier = to.Ptr(armfileshares.MediaTier("HDD"))
		}, `mediaTier "HDD"`),
		ginkgo.Entry("another redundancy", func(share *armfileshares.FileShare) {
			share.Properties.Redundancy = to.Ptr(armfileshares.RedundancyZone)
		}, `redundancy "Zone"`),
		ginkgo.Entry("another protocol", func(share *armfileshares.FileShare) {
			share.Properties.Protocol = to.Ptr(armfileshares.Protocol("SMB"))
		}, `protocol "SMB"`),
		ginkgo.Entry("only some of the requested subnets", func(share *armfileshares.FileShare) {
			share.Properties.PublicAccessProperties = allowed(subnets[0])
		}, "allowed subnets do not include "+subnets[1]),
		ginkgo.Entry("no allowed subnets", func(share *armfileshares.FileShare) {
			share.Properties.PublicAccessProperties = nil
		}, "allowed subnets do not include "+subnets[0]),
	)

	// Regression for P1 #5: a retried CreateVolume must reject an existing share with weaker or mismatched
	// access settings instead of silently adopting it.
	ginkgo.DescribeTable("returns AlreadyExists when an existing ready share has mismatched access settings",
		func(setOpts func(*mfsCreateOptions), modify func(*armfileshares.FileShare), expectedMessage string) {
			if setOpts != nil {
				setOpts(opts)
			}
			client.EXPECT().Get(gomock.Any(), "rg", "share").Return(existing(modify), nil)

			_, err := provider.ensureMFSFileShare(context.Background(), client, id, opts, volName)
			gomega.Expect(status.Code(err)).To(gomega.Equal(codes.AlreadyExists))
			gomega.Expect(status.Convert(err).Message()).To(gomega.ContainSubstring(id.String()))
			gomega.Expect(status.Convert(err).Message()).To(gomega.ContainSubstring(expectedMessage))
		},
		ginkgo.Entry("encryptionInTransit required but share is Disabled", nil, func(share *armfileshares.FileShare) {
			share.Properties.NfsProtocolProperties.EncryptionInTransitRequired = to.Ptr(armfileshares.EncryptionInTransitRequiredDisabled)
		}, `encryptionInTransitRequired "Disabled" is not "Enabled"`),
		ginkgo.Entry("encryptionInTransit disabled but share is Enabled", func(o *mfsCreateOptions) {
			o.EncryptInTransit = false
		}, func(share *armfileshares.FileShare) {
			share.Properties.NfsProtocolProperties.EncryptionInTransitRequired = to.Ptr(armfileshares.EncryptionInTransitRequiredEnabled)
		}, `encryptionInTransitRequired "Enabled" is not "Disabled"`),
		ginkgo.Entry("encryptionInTransit required but NfsProtocolProperties is nil", nil, func(share *armfileshares.FileShare) {
			share.Properties.NfsProtocolProperties = nil
		}, `encryptionInTransitRequired "" is not "Enabled"`),
		ginkgo.Entry("encryptionInTransit required but EncryptionInTransitRequired is nil", nil, func(share *armfileshares.FileShare) {
			share.Properties.NfsProtocolProperties.EncryptionInTransitRequired = nil
		}, `encryptionInTransitRequired "" is not "Enabled"`),
		ginkgo.Entry("publicNetworkAccess Disabled requested but share is Enabled", func(o *mfsCreateOptions) {
			o.PublicNetworkAccess = to.Ptr(armfileshares.PublicNetworkAccessDisabled)
		}, func(share *armfileshares.FileShare) {
			share.Properties.PublicNetworkAccess = to.Ptr(armfileshares.PublicNetworkAccessEnabled)
		}, `publicNetworkAccess "Enabled" is not "Disabled"`),
		ginkgo.Entry("publicNetworkAccess Disabled requested but share field is nil", func(o *mfsCreateOptions) {
			o.PublicNetworkAccess = to.Ptr(armfileshares.PublicNetworkAccessDisabled)
		}, func(share *armfileshares.FileShare) {
			share.Properties.PublicNetworkAccess = nil
		}, `publicNetworkAccess "" is not "Disabled"`),
		ginkgo.Entry("rootSquash AllSquash requested but share is NoRootSquash", func(o *mfsCreateOptions) {
			o.RootSquash = to.Ptr(armfileshares.ShareRootSquashAllSquash)
		}, func(share *armfileshares.FileShare) {
			share.Properties.NfsProtocolProperties.RootSquash = to.Ptr(armfileshares.ShareRootSquashNoRootSquash)
		}, `rootSquash "NoRootSquash" is not "AllSquash"`),
		ginkgo.Entry("rootSquash AllSquash requested but RootSquash is nil", func(o *mfsCreateOptions) {
			o.RootSquash = to.Ptr(armfileshares.ShareRootSquashAllSquash)
		}, func(share *armfileshares.FileShare) {
			share.Properties.NfsProtocolProperties.RootSquash = nil
		}, `rootSquash "" is not "AllSquash"`),
	)

	// The retry sends the request again: its tags and subnets, and not the tags and subnets that the failed file share has.
	ginkgo.DescribeTable("handles an owned file share that is not ready",
		func(state *armfileshares.FileShareProvisioningState, clearFields bool, repairs bool) {
			opts.Tags = map[string]string{"team": "new"}
			client.EXPECT().Get(gomock.Any(), "rg", "share").Return(existing(func(share *armfileshares.FileShare) {
				share.Tags["team"] = to.Ptr("old")
				share.Properties.ProvisioningState = state
				// A file share that is not ready is not checked for subnets. A new create sets them.
				share.Properties.PublicAccessProperties = nil
				if clearFields {
					share.Properties.MediaTier = nil
					share.Properties.Redundancy = nil
					share.Properties.Protocol = nil
					share.Properties.ProvisionedStorageGiB = nil
					share.Properties.NfsProtocolProperties = nil
					share.Properties.PublicNetworkAccess = to.Ptr(armfileshares.PublicNetworkAccessDisabled)
				}
			}), nil)
			created := existing(nil)
			if repairs {
				expectPut(armfileshares.FileShare{
					Location: to.Ptr("eastus2"),
					Tags: map[string]*string{
						"team":              to.Ptr("new"),
						consts.CreatedByTag: to.Ptr("azure"),
						mfsVolumeNameTag:    to.Ptr(volName),
					},
					Properties: &armfileshares.FileShareProperties{
						MediaTier:                      to.Ptr(armfileshares.MediaTierSSD),
						Redundancy:                     to.Ptr(armfileshares.RedundancyLocal),
						Protocol:                       to.Ptr(armfileshares.ProtocolNFS),
						ProvisionedStorageGiB:          to.Ptr(int32(32)),
						ProvisionedIOPerSec:            to.Ptr(int32(3000)),
						ProvisionedThroughputMiBPerSec: to.Ptr(int32(100)),
						NfsProtocolProperties: &armfileshares.NfsProtocolProperties{
							EncryptionInTransitRequired: to.Ptr(armfileshares.EncryptionInTransitRequiredEnabled),
						},
						PublicAccessProperties: &armfileshares.PublicAccessProperties{AllowedSubnets: []*string{to.Ptr(subnets[0]), to.Ptr(subnets[1])}},
					},
				}, created)
			}

			share, err := provider.ensureMFSFileShare(context.Background(), client, id, opts, volName)
			if repairs {
				gomega.Expect(err).NotTo(gomega.HaveOccurred())
				gomega.Expect(share).To(gomega.BeIdenticalTo(created))
				return
			}
			gomega.Expect(status.Code(err)).To(gomega.Equal(codes.Aborted))
			gomega.Expect(status.Convert(err).Message()).To(gomega.ContainSubstring("is being provisioned"))
		},
		ginkgo.Entry("still being provisioned", to.Ptr(armfileshares.FileShareProvisioningStateProvisioning), false, false),
		// The state can be empty, and the driver cannot tell that the operation ended, so the sidecar retries.
		ginkgo.Entry("no state", nil, false, false),
		ginkgo.Entry("failed", to.Ptr(armfileshares.FileShareProvisioningStateFailed), false, true),
		ginkgo.Entry("canceled", to.Ptr(armfileshares.FileShareProvisioningStateCanceled), false, true),
		ginkgo.Entry("failed with partial zeroed properties", to.Ptr(armfileshares.FileShareProvisioningStateFailed), true, true),
		ginkgo.Entry("canceled with partial zeroed properties", to.Ptr(armfileshares.FileShareProvisioningStateCanceled), true, true),
	)
})

var _ = ginkgo.Describe("DeleteVolume for Microsoft.FileShares", func() {
	// The handle has another subscription and resource group than the cloud config.
	const handle = "/subscriptions/other-sub/resourceGroups/other-rg/providers/Microsoft.FileShares/fileShares/pvc-1234"
	notFound := newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found.")
	notOwned := status.Error(codes.FailedPrecondition, "file share "+handle+" was not created by the driver for a PersistentVolume, so the driver does not delete it: set the reclaim policy of the PersistentVolume to Retain, or delete the file share")
	ownershipTags := func() map[string]*string {
		return map[string]*string{"team": to.Ptr("storage"), consts.CreatedByTag: to.Ptr("azure"), mfsVolumeNameTag: to.Ptr("pvc-1234")}
	}

	var ctrl *gomock.Controller
	var d *Driver
	var computeClientFactory *mock_azclient.MockClientFactory
	var networkClientFactory *mock_azclient.MockClientFactory
	var shareClient *mock_filesharesrpclient.MockInterface
	var snapshotClient *mock_filesharesrpsnapshotclient.MockInterface
	var endpointClient *mock_privateendpointclient.MockInterface

	// The names of the private endpoint of the share in the handle: the one of a name that the driver generated, and the
	// hashed one. The hashed name was computed outside the driver, from the lowercase resource ID of the file share.
	const (
		generatedEndpoint = "pvc-1234-pe"
		hashedEndpoint    = "pvc-1234-9bb13a5031e9e991-pe"
	)
	// endpointID is the resource ID of a private endpoint. The network subscription of the cloud config is cloud-sub.
	endpointID := func(subscription, resourceGroup, name string) string {
		return "/subscriptions/" + subscription + "/resourceGroups/" + resourceGroup + "/providers/Microsoft.Network/privateEndpoints/" + name
	}
	// shareWith returns a file share with the ownership tag and a connection to each private endpoint.
	shareWith := func(endpointIDs ...string) *armfileshares.FileShare {
		share := &armfileshares.FileShare{Tags: ownershipTags(), Properties: &armfileshares.FileShareProperties{}}
		for _, id := range endpointIDs {
			share.Properties.PrivateEndpointConnections = append(share.Properties.PrivateEndpointConnections,
				&armfileshares.PrivateEndpointConnection{Properties: &armfileshares.PrivateEndpointConnectionProperties{
					PrivateEndpoint: &armfileshares.PrivateEndpoint{ID: to.Ptr(id)},
				}})
		}
		return share
	}
	// ownedEndpoint returns a private endpoint that the driver created for the file share in the handle.
	ownedEndpoint := func() *armnetwork.PrivateEndpoint {
		return &armnetwork.PrivateEndpoint{
			Tags: map[string]*string{consts.CreatedByTag: to.Ptr("azure")},
			Properties: &armnetwork.PrivateEndpointProperties{PrivateLinkServiceConnections: []*armnetwork.PrivateLinkServiceConnection{
				{Properties: &armnetwork.PrivateLinkServiceConnectionProperties{PrivateLinkServiceID: to.Ptr(handle)}},
			}},
		}
	}

	// expectShareClient and expectSnapshotClient each expect one request for the client of the subscription in the
	// handle. A delete asks for both before it reads anything.
	expectShareClient := func() {
		computeClientFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(shareClient, nil)
	}
	expectSnapshotClient := func() {
		computeClientFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(snapshotClient, nil)
	}
	// expectClient is for a case that is not about snapshots. The file share has none, and the list can be called any
	// number of times, because a case that stops before the list does not call it. It is a list of the file share of the
	// handle only. A case about snapshots uses expectShareClient and expectSnapshotClient, with its own expectation.
	expectClient := func() {
		expectShareClient()
		expectSnapshotClient()
		snapshotClient.EXPECT().List(gomock.Any(), "other-rg", "pvc-1234").Return(nil, nil).AnyTimes()
	}
	// numberedSnapshots returns count snapshots in descending order of name: snap-199, snap-198, and so on.
	numberedSnapshots := func(count int) []*armfileshares.FileShareSnapshot {
		var snapshots []*armfileshares.FileShareSnapshot
		for i := count - 1; i >= 0; i-- {
			snapshots = append(snapshots, &armfileshares.FileShareSnapshot{Name: to.Ptr(fmt.Sprintf("snap-%03d", i))})
		}
		return snapshots
	}
	snapshotsOf := func(names ...string) []*armfileshares.FileShareSnapshot {
		var snapshots []*armfileshares.FileShareSnapshot
		for _, name := range names {
			snapshots = append(snapshots, &armfileshares.FileShareSnapshot{Name: to.Ptr(name)})
		}
		return snapshots
	}
	// expectEndpointClient expects one request for the private endpoint client. A call with no private endpoint to
	// look for fails the test, because the mock has no other expectation.
	expectEndpointClient := func() {
		networkClientFactory.EXPECT().GetPrivateEndpointClient().Return(endpointClient)
	}
	// The volume lock has the file share ID in lowercase as its key, because two spellings of one file share must take
	// the same lock. The cases write the key as a literal and not with the function of the driver.
	lockKey := strings.ToLower(handle)
	// expectHandleUnlocked fails when a call left the lock of the volume held, because a retry would then get Aborted.
	expectHandleUnlocked := func() {
		gomega.Expect(d.volumeLocks.TryAcquire(lockKey)).To(gomega.BeTrue())
		d.volumeLocks.Release(lockKey)
	}
	deleteVolume := func(ctx context.Context, volumeID string) (*csi.DeleteVolumeResponse, error) {
		return d.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: volumeID})
	}

	ginkgo.BeforeEach(func() {
		ctrl = gomock.NewController(ginkgo.GinkgoT())
		shareClient = mock_filesharesrpclient.NewMockInterface(ctrl)
		snapshotClient = mock_filesharesrpsnapshotclient.NewMockInterface(ctrl)
		endpointClient = mock_privateendpointclient.NewMockInterface(ctrl)
		computeClientFactory = mock_azclient.NewMockClientFactory(ctrl)
		networkClientFactory = mock_azclient.NewMockClientFactory(ctrl)
		d = NewFakeDriver()
		d.enableMicrosoftFileShares = true
		d.kubeconfig = noNeedKubeConfig
		d.cloud = &storage.AccountRepo{ComputeClientFactory: computeClientFactory, NetworkClientFactory: networkClientFactory}
		d.cloud.SubscriptionID = "cloud-sub"
		d.cloud.ResourceGroup = "cloud-rg"
		d.cloud.VnetResourceGroup = "vnet-rg"
	})
	ginkgo.AfterEach(func() {
		ctrl.Finish()
	})

	ginkgo.It("reads the file share that the handle names, and then deletes it", func(ctx context.Context) {
		expectClient()
		gomock.InOrder(
			shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(&armfileshares.FileShare{Tags: ownershipTags()}, nil),
			shareClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234").Return(nil),
		)

		resp, err := deleteVolume(ctx, handle)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(resp).To(gomega.Equal(&csi.DeleteVolumeResponse{}))
		expectHandleUnlocked()
	})

	// The check for snapshots comes after the read of the file share, which has the ownership tag, and before the first
	// call that changes anything: the private endpoint delete, and the file share delete. It uses the resource group and
	// the name of the handle, and the context of the request (catches: a check after a delete, a check before the read,
	// and a call with the values of the cloud config).
	ginkgo.It("lists the snapshots between the read of the file share and the first call that changes anything", func(ctx context.Context) {
		type ctxKey struct{}
		requestContext := gomock.Cond(func(c context.Context) bool { return c.Value(ctxKey{}) == "request" })
		expectShareClient()
		expectSnapshotClient()
		expectEndpointClient()
		gomock.InOrder(
			shareClient.EXPECT().Get(requestContext, "other-rg", "pvc-1234").Return(shareWith(endpointID("cloud-sub", "vnet-rg", generatedEndpoint)), nil),
			snapshotClient.EXPECT().List(requestContext, "other-rg", "pvc-1234").Return(nil, nil),
			endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", generatedEndpoint, nil).Return(ownedEndpoint(), nil),
			endpointClient.EXPECT().Delete(gomock.Any(), "vnet-rg", generatedEndpoint).Return(nil),
			shareClient.EXPECT().Delete(requestContext, "other-rg", "pvc-1234").Return(nil),
		)

		resp, err := deleteVolume(context.WithValue(ctx, ctxKey{}, "request"), handle)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(resp).To(gomega.Equal(&csi.DeleteVolumeResponse{}))
		expectHandleUnlocked()
	})

	// The mock has no expectation for the private endpoint client or for any delete, so a call to either fails the test.
	// The error has the whole text, and the names are sorted, so that the same snapshots always give the same message.
	ginkgo.DescribeTable("changes nothing when the file share has snapshots, and says which",
		func(ctx context.Context, snapshots []*armfileshares.FileShareSnapshot, listed string) {
			expectShareClient()
			expectSnapshotClient()
			shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(shareWith(endpointID("cloud-sub", "vnet-rg", generatedEndpoint)), nil)
			snapshotClient.EXPECT().List(gomock.Any(), "other-rg", "pvc-1234").Return(snapshots, nil)

			resp, err := deleteVolume(ctx, handle)
			gomega.Expect(resp).To(gomega.BeNil())
			gomega.Expect(err).To(gomega.Equal(status.Error(codes.FailedPrecondition, "file share "+handle+" has snapshots ("+listed+"), so the driver does not delete it: delete these snapshots in Azure, or delete their VolumeSnapshots if the deletion policy is Delete, and the delete is retried")))
			expectHandleUnlocked()
		},
		ginkgo.Entry("one snapshot", snapshotsOf("snapshot-1"), "snapshot-1"),
		ginkgo.Entry("three snapshots, sorted", snapshotsOf("snapshot-c", "snapshot-a", "snapshot-b"), "snapshot-a, snapshot-b, snapshot-c"),
		ginkgo.Entry("five snapshots, the first three by name", snapshotsOf("e", "b", "d", "a", "c"), "a, b, c and 2 more"),
		ginkgo.Entry("a snapshot that has no name", []*armfileshares.FileShareSnapshot{{}, {Name: to.Ptr("snapshot-1")}}, "snapshot-1 and 1 more"),
		ginkgo.Entry("an entry that is nil", []*armfileshares.FileShareSnapshot{nil, {Name: to.Ptr("snapshot-1")}}, "snapshot-1 and 1 more"),
		// An inventory with no name that can be shown still blocks the delete.
		ginkgo.Entry("one snapshot that has no name", []*armfileshares.FileShareSnapshot{{}}, "1 with no name"),
		ginkgo.Entry("one entry that is nil", []*armfileshares.FileShareSnapshot{nil}, "1 with no name"),
		ginkgo.Entry("two snapshots that have no name", []*armfileshares.FileShareSnapshot{{Name: to.Ptr("")}, {}}, "2 with no name"),
		// The service allows 200 snapshots for a file share.
		ginkgo.Entry("200 snapshots", numberedSnapshots(200), "snap-000, snap-001, snap-002 and 197 more"),
	)

	// The first call is refused, as the sidecar sees it, and the retry after the last snapshot is deleted finishes. The
	// first call leaves no lock, or the retry would get Aborted.
	ginkgo.It("deletes the file share on the retry after the snapshots are deleted", func(ctx context.Context) {
		computeClientFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(shareClient, nil).Times(2)
		computeClientFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(snapshotClient, nil).Times(2)
		gomock.InOrder(
			shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(&armfileshares.FileShare{Tags: ownershipTags()}, nil),
			snapshotClient.EXPECT().List(gomock.Any(), "other-rg", "pvc-1234").Return(snapshotsOf("snapshot-1"), nil),
			shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(&armfileshares.FileShare{Tags: ownershipTags()}, nil),
			snapshotClient.EXPECT().List(gomock.Any(), "other-rg", "pvc-1234").Return(nil, nil),
			shareClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234").Return(nil),
		)

		_, err := deleteVolume(ctx, handle)
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.FailedPrecondition))
		resp, err := deleteVolume(ctx, handle)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(resp).To(gomega.Equal(&csi.DeleteVolumeResponse{}))
		expectHandleUnlocked()
	})

	// A list that fails does not say that there are no snapshots, so nothing is deleted. A 404 that is a denial is not a
	// missing file share, as for every other call.
	ginkgo.DescribeTable("returns the mapped error and deletes nothing when the snapshots cannot be listed",
		func(ctx context.Context, listErr, wantErr error) {
			expectShareClient()
			expectSnapshotClient()
			shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(shareWith(endpointID("cloud-sub", "vnet-rg", generatedEndpoint)), nil)
			snapshotClient.EXPECT().List(gomock.Any(), "other-rg", "pvc-1234").Return(nil, listErr)

			resp, err := deleteVolume(ctx, handle)
			gomega.Expect(resp).To(gomega.BeNil())
			gomega.Expect(err).To(gomega.Equal(wantErr))
			expectHandleUnlocked()
		},
		ginkgo.Entry("a 403", newTestARMError(http.StatusForbidden, "AuthorizationFailed", "No access."),
			status.Error(codes.PermissionDenied, "No access. File share "+handle+". Assign a role that includes Microsoft.FileShares/fileShares/* on that scope.")),
		ginkgo.Entry("a 500", newTestARMError(http.StatusInternalServerError, "InternalServerError", "Try again."),
			status.Error(codes.Internal, "Try again. File share "+handle+".")),
		ginkgo.Entry("a 404 for a denial", newTestARMError(http.StatusNotFound, "AuthorizationFailed", "No access."),
			status.Error(codes.PermissionDenied, "No access. File share "+handle+". Assign a role that includes Microsoft.FileShares/fileShares/* on that scope.")),
	)

	// The list gets the context of the request, not only a value of it: an expired request ends the list, and the call
	// returns DeadlineExceeded and deletes nothing, so that the lock is released for the retry.
	ginkgo.It("returns DeadlineExceeded and deletes nothing when the request ends during the list", func(ctx context.Context) {
		expectShareClient()
		expectSnapshotClient()
		expired, cancel := context.WithDeadline(ctx, time.Now().Add(-time.Second))
		defer cancel()
		gomock.InOrder(
			shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(&armfileshares.FileShare{Tags: ownershipTags()}, nil),
			snapshotClient.EXPECT().List(gomock.Any(), "other-rg", "pvc-1234").DoAndReturn(func(callCtx context.Context, _, _ string) ([]*armfileshares.FileShareSnapshot, error) {
				return nil, callCtx.Err()
			}),
		)

		resp, err := deleteVolume(expired, handle)
		gomega.Expect(resp).To(gomega.BeNil())
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.DeadlineExceeded))
		expectHandleUnlocked()
	})

	// The list returns not found, and a second read of the file share confirms that it is gone. The file share that the
	// first read returned is gone, and a file share with its name can be another one now, so no file share delete follows
	// (the mock has no expectation for it). The private endpoint that the first read names is still looked for, and
	// deleted when the driver created it, as for a file share that is gone at the first read.
	ginkgo.DescribeTable("finishes with the private endpoint and sends no file share delete when the list returns not found and the file share is gone",
		func(ctx context.Context, listErr error) {
			expectShareClient()
			expectSnapshotClient()
			expectEndpointClient()
			gomock.InOrder(
				shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(shareWith(endpointID("cloud-sub", "vnet-rg", generatedEndpoint)), nil),
				snapshotClient.EXPECT().List(gomock.Any(), "other-rg", "pvc-1234").Return(nil, listErr),
				shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(nil, notFound),
				endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", generatedEndpoint, nil).Return(ownedEndpoint(), nil),
				endpointClient.EXPECT().Delete(gomock.Any(), "vnet-rg", generatedEndpoint).Return(nil),
			)

			resp, err := deleteVolume(ctx, handle)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(resp).To(gomega.Equal(&csi.DeleteVolumeResponse{}))
			expectHandleUnlocked()
		},
		ginkgo.Entry("the file share is gone", newTestARMError(http.StatusNotFound, "ParentResourceNotFound", "The parent was not found.")),
		ginkgo.Entry("the resource group is gone", newTestARMError(http.StatusNotFound, "ResourceGroupNotFound", "The resource group was not found.")),
	)

	// A 404 of a list names the URL that failed, and for a later page that is not the file share. Unless a read of the
	// file share says that it is gone, the file share can still have the snapshots that the first page listed, so
	// nothing is deleted. The mock has no expectation for a delete.
	ginkgo.DescribeTable("refuses the delete when the list returns not found and the file share is not confirmed missing",
		func(ctx context.Context, confirmShare *armfileshares.FileShare, confirmErr error, confirmation string) {
			expectShareClient()
			expectSnapshotClient()
			gomock.InOrder(
				shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(shareWith(endpointID("cloud-sub", "vnet-rg", generatedEndpoint)), nil),
				snapshotClient.EXPECT().List(gomock.Any(), "other-rg", "pvc-1234").Return(nil, newTestARMError(http.StatusNotFound, "ResourceNotFound", "The page was not found.")),
				shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(confirmShare, confirmErr),
			)

			_, err := deleteVolume(ctx, handle)
			gomega.Expect(err).To(gomega.Equal(status.Error(codes.Internal, "the list of the snapshots returned not found, and the file share was not confirmed missing ("+confirmation+"), so the driver does not delete it: The page was not found. File share "+handle+".")))
			expectHandleUnlocked()
		},
		ginkgo.Entry("the file share is there", &armfileshares.FileShare{Tags: ownershipTags()}, nil, "the file share still exists"),
		ginkgo.Entry("the read of the file share fails", nil, newTestARMError(http.StatusInternalServerError, "InternalServerError", "Try again."), "the read of the file share failed: Try again."),
		ginkgo.Entry("the read of the file share returns 404 for a denial", nil, newTestARMError(http.StatusNotFound, "AuthorizationFailed", "No access."), "the read of the file share failed: No access."),
		ginkgo.Entry("the read of the file share fails with an error that is not from ARM", nil, fmt.Errorf("connection reset"), "the read of the file share failed: connection reset"),
	)

	// The ownership tag is checked first, so a file share of a customer gets that error, and its snapshots are not read.
	// The mock has no expectation for the list.
	ginkgo.It("does not list the snapshots of a file share that has no ownership tag", func(ctx context.Context) {
		expectShareClient()
		expectSnapshotClient()
		shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(&armfileshares.FileShare{}, nil)

		_, err := deleteVolume(ctx, handle)
		gomega.Expect(err).To(gomega.Equal(notOwned))
		expectHandleUnlocked()
	})

	// A file share that is gone has no snapshots to look for. Only its private endpoint is looked for.
	ginkgo.It("does not list the snapshots of a file share that does not exist", func(ctx context.Context) {
		expectShareClient()
		expectSnapshotClient()
		expectEndpointClient()
		shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(nil, notFound)
		for _, candidate := range []string{generatedEndpoint, hashedEndpoint} {
			endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", candidate, nil).Return(nil, notFound)
		}

		resp, err := deleteVolume(ctx, handle)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(resp).To(gomega.Equal(&csi.DeleteVolumeResponse{}))
		expectHandleUnlocked()
	})

	// The error comes before any read of the file share.
	ginkgo.It("returns Internal and reads nothing when the client for snapshots cannot be had", func(ctx context.Context) {
		expectShareClient()
		computeClientFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(nil, fmt.Errorf("no client"))

		_, err := deleteVolume(ctx, handle)
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.Internal, "failed to get file share snapshot client for subscription other-sub: no client")))
		expectHandleUnlocked()
	})

	// CreateSnapshot of the volume runs at each step of the delete: the list, the delete of the private endpoint, and
	// the delete of the file share, as the sidecar of another snapshot can do. Each gets Aborted and calls nothing, so a
	// snapshot cannot appear between the check and the delete, and the delete holds the lock until it ends. The mocks
	// have no expectation for a call of that create, so a call to Azure fails the test.
	ginkgo.It("makes CreateSnapshot of the same volume return Aborted until the delete has finished", func(ctx context.Context) {
		var createErrs []error
		createDuringDelete := func() {
			_, err := d.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{SourceVolumeId: handle, Name: "snapshot-1"})
			createErrs = append(createErrs, err)
		}
		expectShareClient()
		expectSnapshotClient()
		expectEndpointClient()
		gomock.InOrder(
			shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(shareWith(endpointID("cloud-sub", "vnet-rg", generatedEndpoint)), nil),
			snapshotClient.EXPECT().List(gomock.Any(), "other-rg", "pvc-1234").DoAndReturn(func(context.Context, string, string) ([]*armfileshares.FileShareSnapshot, error) {
				createDuringDelete()
				return nil, nil
			}),
			endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", generatedEndpoint, nil).Return(ownedEndpoint(), nil),
			endpointClient.EXPECT().Delete(gomock.Any(), "vnet-rg", generatedEndpoint).DoAndReturn(func(context.Context, string, string) error {
				createDuringDelete()
				return nil
			}),
			shareClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234").DoAndReturn(func(context.Context, string, string) error {
				createDuringDelete()
				return nil
			}),
		)

		_, err := deleteVolume(ctx, handle)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		aborted := status.Errorf(codes.Aborted, volumeOperationAlreadyExistsFmt, handle)
		gomega.Expect(createErrs).To(gomega.Equal([]error{aborted, aborted, aborted}))
		expectHandleUnlocked()
	})

	// The private endpoint is in a resource group other than the default VNet resource group, and the file share
	// connects to it, so the connection finds it in either form of its name.
	ginkgo.DescribeTable("deletes the private endpoint that the file share connects to, and then the file share",
		func(ctx context.Context, name string) {
			expectClient()
			expectEndpointClient()
			gomock.InOrder(
				shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(shareWith(endpointID("cloud-sub", "other-vnet-rg", name)), nil),
				endpointClient.EXPECT().Get(gomock.Any(), "other-vnet-rg", name, nil).Return(ownedEndpoint(), nil),
				endpointClient.EXPECT().Delete(gomock.Any(), "other-vnet-rg", name).Return(nil),
				shareClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234").Return(nil),
			)

			resp, err := deleteVolume(ctx, handle)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(resp).To(gomega.Equal(&csi.DeleteVolumeResponse{}))
			expectHandleUnlocked()
		},
		ginkgo.Entry("with a name that the driver generated", generatedEndpoint),
		ginkgo.Entry("with a name that the StorageClass set", hashedEndpoint),
	)

	// The mock has no Delete expectation for the private endpoint, so a call to it fails the test. The service refuses
	// to delete a file share that a private endpoint connects to, and the customer must delete that private endpoint.
	ginkgo.DescribeTable("does not delete a private endpoint that the driver did not create, and still deletes the file share",
		func(ctx context.Context, endpoint *armnetwork.PrivateEndpoint, shareDeleteErr error, wantCode codes.Code) {
			expectClient()
			expectEndpointClient()
			shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(shareWith(endpointID("cloud-sub", "vnet-rg", generatedEndpoint)), nil)
			endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", generatedEndpoint, nil).Return(endpoint, nil)
			shareClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234").Return(shareDeleteErr)

			_, err := deleteVolume(ctx, handle)
			gomega.Expect(status.Code(err)).To(gomega.Equal(wantCode))
			expectHandleUnlocked()
		},
		ginkgo.Entry("it connects to another file share", func() *armnetwork.PrivateEndpoint {
			endpoint := ownedEndpoint()
			endpoint.Properties.PrivateLinkServiceConnections[0].Properties.PrivateLinkServiceID = to.Ptr(strings.Replace(handle, "pvc-1234", "other-share", 1))
			return endpoint
		}(), nil, codes.OK),
		ginkgo.Entry("it has no created-by tag, so a customer created it", func() *armnetwork.PrivateEndpoint {
			endpoint := ownedEndpoint()
			endpoint.Tags = nil
			return endpoint
		}(), newTestARMError(http.StatusConflict, "-2131750906", "Can be deleted only if there are no private endpoint connections in this file share."), codes.FailedPrecondition),
	)

	// The mock has no private endpoint call and no expectation for the private endpoint client, so a call fails the test.
	ginkgo.DescribeTable("makes no private endpoint call when no connection is a private endpoint of the driver, and deletes the file share",
		func(ctx context.Context, share *armfileshares.FileShare) {
			expectClient()
			shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)
			shareClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234").Return(nil)

			_, err := deleteVolume(ctx, handle)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			expectHandleUnlocked()
		},
		ginkgo.Entry("the file share has no connection, as one that an earlier release created", shareWith()),
		ginkgo.Entry("the connection names a private endpoint with another name", shareWith(endpointID("cloud-sub", "vnet-rg", "customer-endpoint"))),
		ginkgo.Entry("the private endpoint with the name of the driver is in another subscription", shareWith(endpointID("other-sub", "vnet-rg", generatedEndpoint))),
	)

	// The network subscription of the cloud config is not the one of the cluster, so the private endpoint of the driver is
	// in it, and a private endpoint with the same name in the subscription of the cluster is not the driver's.
	ginkgo.It("compares the subscription of a private endpoint with the network subscription of the cloud config", func(ctx context.Context) {
		d.cloud.NetworkResourceSubscriptionID = "network-sub"
		expectClient()
		expectEndpointClient()
		shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(shareWith(
			endpointID("cloud-sub", "vnet-rg", generatedEndpoint), endpointID("network-sub", "vnet-rg", hashedEndpoint)), nil)
		endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", hashedEndpoint, nil).Return(ownedEndpoint(), nil)
		endpointClient.EXPECT().Delete(gomock.Any(), "vnet-rg", hashedEndpoint).Return(nil)
		shareClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234").Return(nil)

		_, err := deleteVolume(ctx, handle)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		expectHandleUnlocked()
	})

	// The case of the subscription in the cloud config can differ from the case in the ID that ARM returns, and ARM can
	// change the case of a name. Neither is a reason to leave the private endpoint, and then fail to delete the file share.
	ginkgo.It("finds the private endpoint when the case of its resource ID differs from the cloud config and from its name", func(ctx context.Context) {
		d.cloud.SubscriptionID = "CLOUD-SUB"
		upperName := strings.ToUpper(generatedEndpoint)
		expectClient()
		expectEndpointClient()
		shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(shareWith(endpointID("cloud-sub", "vnet-rg", upperName)), nil)
		endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", upperName, nil).Return(ownedEndpoint(), nil)
		endpointClient.EXPECT().Delete(gomock.Any(), "vnet-rg", upperName).Return(nil)
		shareClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234").Return(nil)

		_, err := deleteVolume(ctx, handle)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		expectHandleUnlocked()
	})

	// The file share is not the driver's, so the driver changes nothing: the file share and any private endpoint stay.
	// The mock has no expectation for the private endpoint client, so a call to it fails the test.
	ginkgo.It("does not touch the private endpoint of a file share that has no ownership tag", func(ctx context.Context) {
		share := shareWith(endpointID("cloud-sub", "vnet-rg", generatedEndpoint))
		share.Tags = nil
		expectClient()
		shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)

		_, err := deleteVolume(ctx, handle)
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.FailedPrecondition))
		expectHandleUnlocked()
	})

	// A missing permission to read private endpoints is the likely cause. The file share stays, so a retry can finish. The
	// file share has a connection, so a private endpoint exists, and the denial must reach the caller. For a file share
	// that does not exist, see the next table.
	// The error code decides before the status does, so a 404 with AuthorizationFailed is a denial, and not a private
	// endpoint that is gone. The mock has no Delete for the file share, so a call to it fails the test.
	ginkgo.DescribeTable("returns the error and does not delete the file share when the private endpoint cannot be read",
		func(ctx context.Context, share *armfileshares.FileShare, httpStatus int) {
			expectClient()
			expectEndpointClient()
			shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)
			endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", generatedEndpoint, nil).Return(nil,
				newTestARMError(httpStatus, "AuthorizationFailed", "The client does not have authorization to read the private endpoint."))

			_, err := deleteVolume(ctx, handle)
			gomega.Expect(err).To(gomega.Equal(status.Error(codes.PermissionDenied,
				"could not get private endpoint "+generatedEndpoint+" in resource group vnet-rg: The client does not have authorization to read the private endpoint. File share "+handle+". "+permissionDeniedHint)))
			expectHandleUnlocked()
		},
		ginkgo.Entry("the file share has a connection", shareWith(endpointID("cloud-sub", "vnet-rg", generatedEndpoint)), http.StatusForbidden),
		ginkgo.Entry("the file share has a connection, and the read returns 404", shareWith(endpointID("cloud-sub", "vnet-rg", generatedEndpoint)), http.StatusNotFound),
	)

	// With no file share there are no connections, and nothing says that a private endpoint exists. A controller that
	// never created one can lack the permission to read private endpoints, because the create reads them first, and the
	// delete of a volume with a service endpoint would then fail on every retry, for example after a delete that ended
	// in Azure and timed out in the RPC. The call counts the denied read as nothing to delete. The mock has no Delete for
	// the private endpoint and none for the file share, so a call to either fails the test. Every candidate is in the
	// default VNet resource group, so the first denial ends the search and the mocks have no read for the second name.
	ginkgo.DescribeTable("finishes when the file share does not exist and the read of the private endpoint is denied",
		func(ctx context.Context, httpStatus int, code string) {
			expectClient()
			expectEndpointClient()
			shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(nil, notFound)
			endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", generatedEndpoint, nil).Return(nil,
				newTestARMError(httpStatus, code, "The client does not have authorization to read the private endpoint."))

			resp, err := deleteVolume(ctx, handle)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(resp).To(gomega.Equal(&csi.DeleteVolumeResponse{}))
			expectHandleUnlocked()
		},
		ginkgo.Entry("403 with the code of a missing permission", http.StatusForbidden, "AuthorizationFailed"),
		ginkgo.Entry("403 with another code", http.StatusForbidden, "Forbidden"),
		ginkgo.Entry("404 with the code of a missing permission", http.StatusNotFound, "AuthorizationFailed"),
	)

	// Only a denied read is tolerated. Any other error says nothing about whether a private endpoint exists, so the call
	// returns it, and a retry looks again. The first read stops the call, so the mocks have no second read.
	ginkgo.It("returns the error when the file share does not exist and the read of the private endpoint fails for another reason", func(ctx context.Context) {
		expectClient()
		expectEndpointClient()
		shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(nil, notFound)
		endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", generatedEndpoint, nil).Return(nil,
			newTestARMError(http.StatusInternalServerError, "InternalServerError", "Something went wrong."))

		_, err := deleteVolume(ctx, handle)
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.Internal,
			"could not get private endpoint "+generatedEndpoint+" in resource group vnet-rg: Something went wrong. File share "+handle+".")))
		expectHandleUnlocked()
	})

	// A policy denial has the status 403 too, and it is not a missing permission, so the call returns it with the hint for a
	// policy, and does not finish as for a denied read.
	ginkgo.It("returns the error when the file share does not exist and an Azure Policy denies the read of the private endpoint", func(ctx context.Context) {
		expectClient()
		expectEndpointClient()
		shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(nil, notFound)
		endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", generatedEndpoint, nil).Return(nil,
			newTestARMError(http.StatusForbidden, "RequestDisallowedByPolicy", "Resource was disallowed by policy."))

		_, err := deleteVolume(ctx, handle)
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.FailedPrecondition,
			"could not get private endpoint "+generatedEndpoint+" in resource group vnet-rg: Resource was disallowed by policy. File share "+handle+". "+mfsPolicyDeniedHint)))
		expectHandleUnlocked()
	})

	// The private endpoint was read, so it exists, and a denied delete is returned: the tolerance covers the read only.
	ginkgo.It("returns the error when the file share does not exist and the delete of the private endpoint is denied", func(ctx context.Context) {
		expectClient()
		expectEndpointClient()
		shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(nil, notFound)
		gomock.InOrder(
			endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", generatedEndpoint, nil).Return(ownedEndpoint(), nil),
			endpointClient.EXPECT().Delete(gomock.Any(), "vnet-rg", generatedEndpoint).Return(
				newTestARMError(http.StatusForbidden, "AuthorizationFailed", "The client does not have authorization to delete the private endpoint.")),
		)

		_, err := deleteVolume(ctx, handle)
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.PermissionDenied,
			"could not delete private endpoint "+generatedEndpoint+" in resource group vnet-rg: The client does not have authorization to delete the private endpoint. File share "+handle+". "+permissionDeniedHint)))
		expectHandleUnlocked()
	})

	// Legacy bare handles have no volume name, so any ownership tag value is accepted.
	ginkgo.DescribeTable("deletes a legacy bare-handle file share that has the ownership tag, with any value",
		func(ctx context.Context, tags map[string]*string) {
			expectClient()
			shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(&armfileshares.FileShare{Tags: tags}, nil)
			shareClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234").Return(nil)

			_, err := deleteVolume(ctx, handle)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			expectHandleUnlocked()
		},
		ginkgo.Entry("the tag name in another case", map[string]*string{"K8S-Azure-CSI-Volume-Name": to.Ptr("pvc-1234")}),
		ginkgo.Entry("the tag of another volume", map[string]*string{mfsVolumeNameTag: to.Ptr("pvc-other")}),
		ginkgo.Entry("an empty value", map[string]*string{mfsVolumeNameTag: to.Ptr("")}),
	)

	ginkgo.DescribeTable("deletes an owned-handle file share when the ownership tag matches",
		func(ctx context.Context, tags map[string]*string) {
			expectClient()
			shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(&armfileshares.FileShare{Tags: tags}, nil)
			shareClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234").Return(nil)

			_, err := deleteVolume(ctx, handle+"#pvc-1234")
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			expectHandleUnlocked()
		},
		ginkgo.Entry("exact tag name", map[string]*string{mfsVolumeNameTag: to.Ptr("pvc-1234")}),
		ginkgo.Entry("tag name in another case", map[string]*string{"K8S-Azure-CSI-Volume-Name": to.Ptr("pvc-1234")}),
	)

	// Regression for P1 #1: a retried DeleteVolume for an older PVC must not delete a replacement share
	// (or its private endpoint / snapshots) when the ownership tag names a different volume. Absent mock
	// expectations on endpointClient, snapshotClient, and shareClient.Delete assert none are called.
	ginkgo.DescribeTable("returns success without deleting when an owned handle does not match the share's ownership tag",
		func(ctx context.Context, tags map[string]*string) {
			expectClient()
			shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(&armfileshares.FileShare{
				Tags: tags,
				Properties: &armfileshares.FileShareProperties{
					PrivateEndpointConnections: []*armfileshares.PrivateEndpointConnection{
						{ID: to.Ptr(handle + "/privateEndpointConnections/pe1")},
					},
				},
			}, nil)

			resp, err := deleteVolume(ctx, handle+"#pvc-1234")
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(resp).To(gomega.Equal(&csi.DeleteVolumeResponse{}))
			expectHandleUnlocked()
		},
		ginkgo.Entry("another volume's tag", map[string]*string{mfsVolumeNameTag: to.Ptr("pvc-other")}),
		ginkgo.Entry("tag value in another case", map[string]*string{mfsVolumeNameTag: to.Ptr("PVC-1234")}),
		ginkgo.Entry("an empty tag value", map[string]*string{mfsVolumeNameTag: to.Ptr("")}),
	)

	ginkgo.It("returns FailedPrecondition when an owned handle's share has no ownership tag", func(ctx context.Context) {
		expectClient()
		shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(&armfileshares.FileShare{}, nil)

		_, err := deleteVolume(ctx, handle+"#pvc-1234")
		gomega.Expect(err).To(gomega.Equal(status.Errorf(codes.FailedPrecondition,
			"file share %s was not created by the driver for a PersistentVolume, so the driver does not delete it: set the reclaim policy of the PersistentVolume to Retain, or delete the file share", handle)))
		expectHandleUnlocked()
	})

	// The mock has no Delete expectation, so a call to it fails the test.
	ginkgo.DescribeTable("does not delete a file share that has no ownership tag",
		func(ctx context.Context, tags map[string]*string) {
			expectClient()
			shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(&armfileshares.FileShare{Tags: tags}, nil)

			_, err := deleteVolume(ctx, handle)
			gomega.Expect(err).To(gomega.Equal(notOwned))
			expectHandleUnlocked()
		},
		ginkgo.Entry("no tags", nil),
		ginkgo.Entry("only the tag that the driver sets on every file share", map[string]*string{consts.CreatedByTag: to.Ptr("azure")}),
		ginkgo.Entry("a tag name that starts with the name of the ownership tag", map[string]*string{mfsVolumeNameTag + "-2": to.Ptr("pvc-1234")}),
	)

	// The file share can have been deleted outside the driver, and its private endpoint is then still there. There are no
	// connections to read, so the driver looks for both names in the default VNet resource group. The mock has no
	// Delete expectation for the file share, so a call to it fails the test. The private endpoint of a customer can have
	// the other name. The driver does not delete it, and still deletes the private endpoint that it created.
	ginkgo.DescribeTable("deletes the private endpoint of the driver, when the file share does not exist",
		func(ctx context.Context, name string, customerEndpoint *armnetwork.PrivateEndpoint) {
			expectClient()
			expectEndpointClient()
			shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(nil, notFound)
			for _, candidate := range []string{generatedEndpoint, hashedEndpoint} {
				switch {
				case candidate == name:
					endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", candidate, nil).Return(ownedEndpoint(), nil)
					endpointClient.EXPECT().Delete(gomock.Any(), "vnet-rg", candidate).Return(nil)
				case customerEndpoint != nil:
					endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", candidate, nil).Return(customerEndpoint, nil)
				default:
					endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", candidate, nil).Return(nil, notFound)
				}
			}

			resp, err := deleteVolume(ctx, handle)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(resp).To(gomega.Equal(&csi.DeleteVolumeResponse{}))
			expectHandleUnlocked()
		},
		ginkgo.Entry("with a name that the driver generated", generatedEndpoint, nil),
		ginkgo.Entry("with a name that the StorageClass set", hashedEndpoint, nil),
		ginkgo.Entry("with a name that the StorageClass set, next to the private endpoint of a customer with the generated name", hashedEndpoint, func() *armnetwork.PrivateEndpoint {
			endpoint := ownedEndpoint()
			endpoint.Tags = nil
			return endpoint
		}()),
	)

	ginkgo.It("looks in the resource group of the cluster when the cloud config has no VNet resource group", func(ctx context.Context) {
		d.cloud.VnetResourceGroup = ""
		expectClient()
		expectEndpointClient()
		shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(nil, notFound)
		endpointClient.EXPECT().Get(gomock.Any(), "cloud-rg", generatedEndpoint, nil).Return(nil, notFound)
		endpointClient.EXPECT().Get(gomock.Any(), "cloud-rg", hashedEndpoint, nil).Return(nil, notFound)

		_, err := deleteVolume(ctx, handle)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		expectHandleUnlocked()
	})

	// The file share is not deleted while the private endpoint stays, so a retry has the connection to find it again.
	ginkgo.It("returns the error and does not delete the file share when the private endpoint delete fails, and a retry finishes", func(ctx context.Context) {
		name := generatedEndpoint
		share := shareWith(endpointID("cloud-sub", "vnet-rg", name))
		expectClient()
		expectEndpointClient()
		shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)
		endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", name, nil).Return(ownedEndpoint(), nil)
		endpointClient.EXPECT().Delete(gomock.Any(), "vnet-rg", name).Return(
			newTestARMError(http.StatusForbidden, "AuthorizationFailed", "The client does not have authorization to delete the private endpoint."))

		_, err := deleteVolume(ctx, handle)
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.PermissionDenied,
			"could not delete private endpoint "+name+" in resource group vnet-rg: The client does not have authorization to delete the private endpoint. File share "+handle+". "+permissionDeniedHint)))
		expectHandleUnlocked()

		expectClient()
		expectEndpointClient()
		shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)
		endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", name, nil).Return(ownedEndpoint(), nil)
		endpointClient.EXPECT().Delete(gomock.Any(), "vnet-rg", name).Return(nil)
		shareClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234").Return(nil)

		_, err = deleteVolume(ctx, handle)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		expectHandleUnlocked()
	})

	// The retry reads a file share that has no connection, because the private endpoint is gone. The service can still
	// report the connection for a short time after the private endpoint delete, and then refuses the file share delete,
	// which the driver maps to FailedPrecondition. The retry finishes once the connection is gone.
	ginkgo.It("returns the error when the file share delete fails after the private endpoint delete, and a retry finishes", func(ctx context.Context) {
		name := generatedEndpoint
		expectClient()
		expectEndpointClient()
		shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(shareWith(endpointID("cloud-sub", "vnet-rg", name)), nil)
		endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", name, nil).Return(ownedEndpoint(), nil)
		endpointClient.EXPECT().Delete(gomock.Any(), "vnet-rg", name).Return(nil)
		shareClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234").Return(
			newTestARMError(http.StatusConflict, "-2131750906", "Can be deleted only if there are no private endpoint connections in this file share."))

		_, err := deleteVolume(ctx, handle)
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.FailedPrecondition))
		expectHandleUnlocked()

		expectClient()
		shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(shareWith(), nil)
		shareClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234").Return(nil)

		_, err = deleteVolume(ctx, handle)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		expectHandleUnlocked()
	})

	// ARM can return 404 for the status poll of the delete, and the client returns it as the error of the delete, so it
	// does not show that the private endpoint is gone. A read of the private endpoint decides. The 404 of the delete has
	// another code than the 404 of a missing resource, so the driver must go by the HTTP status. The mock has no Delete
	// expectation for the file share when it must stay, so a call to it fails the test.
	pollNotFound := newTestARMError(http.StatusNotFound, "NotFound", "Operation op-123 was not found.")
	pollNotFoundError := func(name string) error {
		return status.Error(codes.Internal, "could not delete private endpoint "+name+" in resource group other-vnet-rg: Operation op-123 was not found. File share "+handle+".")
	}
	ginkgo.DescribeTable("reads the private endpoint again when its delete returns 404",
		func(ctx context.Context, confirm *armnetwork.PrivateEndpoint, confirmErr error, wantDeleted bool) {
			expectClient()
			expectEndpointClient()
			shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(shareWith(endpointID("cloud-sub", "other-vnet-rg", generatedEndpoint)), nil)
			gomock.InOrder(
				endpointClient.EXPECT().Get(gomock.Any(), "other-vnet-rg", generatedEndpoint, nil).Return(ownedEndpoint(), nil),
				endpointClient.EXPECT().Delete(gomock.Any(), "other-vnet-rg", generatedEndpoint).Return(pollNotFound),
				endpointClient.EXPECT().Get(gomock.Any(), "other-vnet-rg", generatedEndpoint, nil).Return(confirm, confirmErr),
			)
			if wantDeleted {
				shareClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234").Return(nil)
			}

			_, err := deleteVolume(ctx, handle)
			if wantDeleted {
				gomega.Expect(err).NotTo(gomega.HaveOccurred())
			} else {
				gomega.Expect(err).To(gomega.Equal(pollNotFoundError(generatedEndpoint)))
			}
			expectHandleUnlocked()
		},
		ginkgo.Entry("it is gone, so the file share delete follows in the same call", nil, notFound, true),
		ginkgo.Entry("the read fails, so it cannot be confirmed", nil,
			newTestARMError(http.StatusForbidden, "AuthorizationFailed", "The client does not have authorization to read the private endpoint."), false),
		// A denial with the status 404 is not a private endpoint that is gone.
		ginkgo.Entry("the read returns 404 with AuthorizationFailed, so it is not confirmed", nil,
			newTestARMError(http.StatusNotFound, "AuthorizationFailed", "The client does not have authorization to read the private endpoint."), false),
	)

	// The delete itself is denied with the status 404. That is the error of the delete, with no confirming read, and the
	// file share stays. The mock has no second read and no Delete expectation for the file share.
	ginkgo.It("returns the denial when the private endpoint delete returns 404 with AuthorizationFailed, without a confirming read", func(ctx context.Context) {
		expectClient()
		expectEndpointClient()
		shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(shareWith(endpointID("cloud-sub", "other-vnet-rg", generatedEndpoint)), nil)
		gomock.InOrder(
			endpointClient.EXPECT().Get(gomock.Any(), "other-vnet-rg", generatedEndpoint, nil).Return(ownedEndpoint(), nil),
			endpointClient.EXPECT().Delete(gomock.Any(), "other-vnet-rg", generatedEndpoint).Return(
				newTestARMError(http.StatusNotFound, "AuthorizationFailed", "The client does not have authorization to delete the private endpoint.")),
		)

		_, err := deleteVolume(ctx, handle)
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.PermissionDenied,
			"could not delete private endpoint "+generatedEndpoint+" in resource group other-vnet-rg: The client does not have authorization to delete the private endpoint. File share "+handle+". "+permissionDeniedHint)))
		expectHandleUnlocked()
	})

	// Each private endpoint has its own confirming read. A private endpoint that is gone does not show that the next one
	// is gone, and the read of the next one uses its own name.
	ginkgo.It("reads each private endpoint again by its own name, and keeps the file share when one still exists", func(ctx context.Context) {
		expectClient()
		expectEndpointClient()
		shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(shareWith(
			endpointID("cloud-sub", "other-vnet-rg", generatedEndpoint), endpointID("cloud-sub", "other-vnet-rg", hashedEndpoint)), nil)
		gomock.InOrder(
			endpointClient.EXPECT().Get(gomock.Any(), "other-vnet-rg", generatedEndpoint, nil).Return(ownedEndpoint(), nil),
			endpointClient.EXPECT().Delete(gomock.Any(), "other-vnet-rg", generatedEndpoint).Return(pollNotFound),
			endpointClient.EXPECT().Get(gomock.Any(), "other-vnet-rg", generatedEndpoint, nil).Return(nil, notFound),
			endpointClient.EXPECT().Get(gomock.Any(), "other-vnet-rg", hashedEndpoint, nil).Return(ownedEndpoint(), nil),
			endpointClient.EXPECT().Delete(gomock.Any(), "other-vnet-rg", hashedEndpoint).Return(pollNotFound),
			endpointClient.EXPECT().Get(gomock.Any(), "other-vnet-rg", hashedEndpoint, nil).Return(ownedEndpoint(), nil),
		)

		_, err := deleteVolume(ctx, handle)
		gomega.Expect(err).To(gomega.Equal(pollNotFoundError(hashedEndpoint)))
		expectHandleUnlocked()
	})

	// ARM returns 404 for a DELETE only when the resource group is gone. The service returns 204 for a file share that is gone.
	ginkgo.It("returns success when the resource group is gone before the delete", func(ctx context.Context) {
		expectClient()
		shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(&armfileshares.FileShare{Tags: ownershipTags()}, nil)
		shareClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234").Return(
			newTestARMError(http.StatusNotFound, "ResourceGroupNotFound", "Resource group 'other-rg' could not be found."))

		resp, err := deleteVolume(ctx, handle)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(resp).To(gomega.Equal(&csi.DeleteVolumeResponse{}))
		expectHandleUnlocked()
	})

	// The mock has no Delete expectation, so a call to it fails the test. The message is the ARM message, the file
	// share ID, and the hint of the code.
	ginkgo.It("returns the mapped error when the file share cannot be read, and deletes nothing", func(ctx context.Context) {
		expectClient()
		shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(nil, newTestARMError(http.StatusForbidden, "AuthorizationFailed", "The client does not have authorization."))

		_, err := deleteVolume(ctx, handle)
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.PermissionDenied,
			"The client does not have authorization. File share "+handle+". Assign a role that includes Microsoft.FileShares/fileShares/* on that scope.")))
		expectHandleUnlocked()
	})

	// A denial with the status 404 is not a file share that is gone, so the driver does not look for orphan private
	// endpoints, and does not return success. The mocks have no endpoint call and no Delete.
	ginkgo.It("returns the denial when the file share read returns 404 with AuthorizationFailed, and deletes nothing", func(ctx context.Context) {
		expectClient()
		shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(nil, newTestARMError(http.StatusNotFound, "AuthorizationFailed", "The client does not have authorization."))

		_, err := deleteVolume(ctx, handle)
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.PermissionDenied,
			"The client does not have authorization. File share "+handle+". Assign a role that includes Microsoft.FileShares/fileShares/* on that scope.")))
		expectHandleUnlocked()
	})

	// The file share delete is denied with the status 404, and that must not count as a file share that is gone.
	ginkgo.It("returns the denial when the file share delete returns 404 with AuthorizationFailed", func(ctx context.Context) {
		expectClient()
		shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(&armfileshares.FileShare{Tags: ownershipTags()}, nil)
		shareClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234").Return(newTestARMError(http.StatusNotFound, "AuthorizationFailed", "The client does not have authorization."))

		_, err := deleteVolume(ctx, handle)
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.PermissionDenied,
			"The client does not have authorization. File share "+handle+". Assign a role that includes Microsoft.FileShares/fileShares/* on that scope.")))
		expectHandleUnlocked()
	})

	// A lock with the status 404 is not a file share that is gone either, and the error is the one of a lock, with its hint.
	ginkgo.It("returns the lock error when the file share read returns 404 with ScopeLocked, and deletes nothing", func(ctx context.Context) {
		expectClient()
		shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(nil, newTestARMError(http.StatusNotFound, "ScopeLocked", "The scope is locked."))

		_, err := deleteVolume(ctx, handle)
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.FailedPrecondition, "The scope is locked. File share "+handle+". "+lockHint)))
		expectHandleUnlocked()
	})

	ginkgo.It("returns the policy error when the file share delete returns 404 with RequestDisallowedByPolicy", func(ctx context.Context) {
		expectClient()
		shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(&armfileshares.FileShare{Tags: ownershipTags()}, nil)
		shareClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234").Return(newTestARMError(http.StatusNotFound, "RequestDisallowedByPolicy", "Resource was disallowed by policy."))

		_, err := deleteVolume(ctx, handle)
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.FailedPrecondition, "Resource was disallowed by policy. File share "+handle+". "+policyHint)))
		expectHandleUnlocked()
	})

	ginkgo.It("returns the mapped error when the delete fails", func(ctx context.Context) {
		expectClient()
		shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(&armfileshares.FileShare{Tags: ownershipTags()}, nil)
		shareClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234").Return(
			newTestARMError(http.StatusConflict, "-2131750906", "Can be deleted only if there are no private endpoint connections in this file share."))

		_, err := deleteVolume(ctx, handle)
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.FailedPrecondition, "Can be deleted only if there are no private endpoint connections in this file share. File share "+
			handle+". Delete the private endpoints that connect to this file share. The driver deletes the file share on the next retry.")))
		expectHandleUnlocked()
	})

	// Classic returns success for a handle that it cannot parse. Success here would make Kubernetes forget a volume
	// and leave the file share in Azure. The mocks have no expectation, so a call to Azure fails the test.
	ginkgo.It("returns InvalidArgument for a handle of this provider that is not a file share, and calls nothing", func(ctx context.Context) {
		_, err := deleteVolume(ctx, handle+"#a#b")
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.InvalidArgument,
			"volume handle "+handle+"#a#b has a format that this driver version does not support: update the driver")))
		gomega.Expect(d.volumeLocks.TryAcquire(handle + "#a#b")).To(gomega.BeTrue())
		d.volumeLocks.Release(handle + "#a#b")
	})

	ginkgo.It("returns Aborted while another call deletes the same volume, and leaves its lock held", func(ctx context.Context) {
		gomega.Expect(d.volumeLocks.TryAcquire(lockKey)).To(gomega.BeTrue())
		defer d.volumeLocks.Release(lockKey)

		_, err := deleteVolume(ctx, handle)
		gomega.Expect(err).To(gomega.Equal(status.Errorf(codes.Aborted, volumeOperationAlreadyExistsFmt, handle)))
		// The call must not release the lock of the other call.
		gomega.Expect(d.volumeLocks.TryAcquire(lockKey)).To(gomega.BeFalse())
	})

	ginkgo.It("returns Aborted for an owned handle when the bare-handle lock is held", func(ctx context.Context) {
		gomega.Expect(d.volumeLocks.TryAcquire(lockKey)).To(gomega.BeTrue())
		defer d.volumeLocks.Release(lockKey)

		_, err := deleteVolume(ctx, handle+"#pvc-1234")
		gomega.Expect(err).To(gomega.Equal(status.Errorf(codes.Aborted, volumeOperationAlreadyExistsFmt, handle+"#pvc-1234")))
	})

	// Azure resource IDs are not case sensitive, so a static volume can name the file share of a dynamic volume with
	// another spelling, and it takes the same lock. The message has the handle of the request.
	ginkgo.DescribeTable("returns Aborted while another call holds the lock of the same file share under another spelling",
		func(ctx context.Context, spelling string) {
			gomega.Expect(d.volumeLocks.TryAcquire(lockKey)).To(gomega.BeTrue())
			defer d.volumeLocks.Release(lockKey)

			_, err := deleteVolume(ctx, spelling)
			gomega.Expect(err).To(gomega.Equal(status.Errorf(codes.Aborted, volumeOperationAlreadyExistsFmt, spelling)))
		},
		ginkgo.Entry("the provider and the type in another case", "/subscriptions/other-sub/resourceGroups/other-rg/providers/MICROSOFT.FILESHARES/FILESHARES/pvc-1234"),
		ginkgo.Entry("the subscription, the resource group, and the name in another case", "/subscriptions/Other-Sub/resourceGroups/Other-RG/providers/Microsoft.FileShares/fileShares/PVC-1234"),
	)

	// A handle that does not parse is rejected before the lock, so another call that holds the lock of the same string
	// does not turn the error into Aborted.
	ginkgo.It("rejects a handle that does not parse before it looks at the lock", func(ctx context.Context) {
		gomega.Expect(d.volumeLocks.TryAcquire(handle + "#a#b")).To(gomega.BeTrue())
		defer d.volumeLocks.Release(handle + "#a#b")

		_, err := deleteVolume(ctx, handle+"#a#b")
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.InvalidArgument))
	})

	// Regression for R2 #3: when share Get returns NotFound for an owned handle, DeleteVolume must only delete
	// a candidate private endpoint whose mfsVolumeNameTag matches OwnerVolumeName.
	ginkgo.DescribeTable("protects replacement or untagged private endpoints when share is NotFound for an owned handle",
		func(ctx context.Context, peTags map[string]*string, expectDelete bool) {
			expectShareClient()
			expectSnapshotClient()
			expectEndpointClient()
			shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(nil, notFound)
			endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", "pvc-1234-pe", nil).Return(&armnetwork.PrivateEndpoint{
				Tags: peTags,
				Properties: &armnetwork.PrivateEndpointProperties{
					PrivateLinkServiceConnections: []*armnetwork.PrivateLinkServiceConnection{
						{Properties: &armnetwork.PrivateLinkServiceConnectionProperties{PrivateLinkServiceID: to.Ptr(handle)}},
					},
				},
			}, nil)
			if expectDelete {
				endpointClient.EXPECT().Delete(gomock.Any(), "vnet-rg", "pvc-1234-pe").Return(nil)
			}
			endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", gomock.Not("pvc-1234-pe"), nil).Return(nil, notFound)

			_, err := deleteVolume(ctx, handle+"#pvc-1234")
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			expectHandleUnlocked()
		},
		ginkgo.Entry("replacement PVC tag skips delete", map[string]*string{consts.CreatedByTag: to.Ptr("azure"), mfsVolumeNameTag: to.Ptr("pvc-other")}, false),
		ginkgo.Entry("missing volume tag skips delete", map[string]*string{consts.CreatedByTag: to.Ptr("azure")}, false),
		ginkgo.Entry("matching volume tag deletes PE", map[string]*string{consts.CreatedByTag: to.Ptr("azure"), mfsVolumeNameTag: to.Ptr("pvc-1234")}, true),
	)

	ginkgo.It("rejects a driver without the create and delete capability, and calls nothing", func(ctx context.Context) {
		d.Cap = []*csi.ControllerServiceCapability{}

		_, err := deleteVolume(ctx, handle)
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.InvalidArgument))
		gomega.Expect(status.Convert(err).Message()).To(gomega.ContainSubstring("invalid delete volume request"))
		expectHandleUnlocked()
	})

	ginkgo.It("stops before the file share when there is no client for the subscription", func(ctx context.Context) {
		computeClientFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(nil, errors.New("no client"))

		_, err := deleteVolume(ctx, handle)
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.Internal, "failed to get file share client for subscription other-sub: no client")))
		expectHandleUnlocked()
	})
})

// The mocks have no expectation beyond the ones of a case, so a call to Azure that a case does not expect fails the test.
var _ = ginkgo.Describe("CreateSnapshot for Microsoft.FileShares", func() {
	// The ID has another subscription and resource group than the cloud config.
	const (
		shareID      = "/subscriptions/other-sub/resourceGroups/other-rg/providers/Microsoft.FileShares/fileShares/pvc-1234"
		snapshotName = "snapshot-3b1d6c1e-9a47-4f0e-8d55-2f3a1c7e9b10"
		snapshotID   = shareID + "/fileShareSnapshots/" + snapshotName
		// The service writes the snapshot time with seven digits, as it did in a live test.
		snapshotTime = "2026-11-21T16:18:00.0000000Z"
		// The text of the error for a volume handle that is of this provider and is not a file share ID.
		notShareIDFormat  = " is not a Microsoft.FileShares volume ID: expected /subscriptions/<subscription>/resourceGroups/<group>/providers/Microsoft.FileShares/fileShares/<name>"
		invalidNameFormat = " is not valid for a Microsoft.FileShares snapshot: use one name that is not \".\" or \"..\", has no \"/\" or \"#\", and has no spaces at either end"
		authorizationText = "The client does not have authorization. File share " + snapshotID + ". Assign a role that includes Microsoft.FileShares/fileShares/* on that scope."
	)
	creationTime := timestamppb.New(time.Date(2026, time.November, 21, 16, 18, 0, 0, time.UTC))
	missingSnapshot := newTestARMError(http.StatusNotFound, "-2134347772", "Resource not found.")
	existingSnapshot := &armfileshares.FileShareSnapshot{Properties: &armfileshares.FileShareSnapshotProperties{SnapshotTime: to.Ptr(snapshotTime)}}
	// The body of a live GET of a snapshot that was deleted: a plain error object, with the code of the service.
	liveMissingBody := fmt.Sprintf(`{"error":{"code":"-2134347772","message":"Resource '%s' not found.","target":"InvalidResource","details":null,"additionalInfo":[]}}`, snapshotID)

	type ctxKey struct{}
	var ctrl *gomock.Controller
	var d *Driver
	var computeClientFactory *mock_azclient.MockClientFactory
	var shareClient *mock_filesharesrpclient.MockInterface
	var snapshotClient *mock_filesharesrpsnapshotclient.MockInterface

	// Every call of a case gets the context of the request, and the mocks accept no other context.
	callContext := func(ctx context.Context) context.Context { return context.WithValue(ctx, ctxKey{}, "request") }
	requestContext := gomock.Cond(func(c context.Context) bool { return c.Value(ctxKey{}) == "request" })

	shareWithSize := func(gib *int32) *armfileshares.FileShare {
		return &armfileshares.FileShare{Properties: &armfileshares.FileShareProperties{ProvisionedStorageGiB: gib}}
	}
	// The calls of a request in the order of the driver: the client of the file share and the file share, then the client
	// of the snapshots and the snapshot. They return the calls, so that a case can check the order of the calls after them.
	expectShareClient := func() *gomock.Call {
		return computeClientFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(shareClient, nil)
	}
	expectShare := func(share *armfileshares.FileShare, err error) *gomock.Call {
		return shareClient.EXPECT().Get(requestContext, "other-rg", "pvc-1234").Return(share, err).Call
	}
	expectSnapshotClient := func() *gomock.Call {
		return computeClientFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(snapshotClient, nil)
	}
	expectSnapshot := func(snapshot *armfileshares.FileShareSnapshot, err error) *gomock.Call {
		return snapshotClient.EXPECT().Get(requestContext, "other-rg", "pvc-1234", snapshotName).Return(snapshot, err).Call
	}
	expectCreate := func(metadata map[string]*string, result *armfileshares.FileShareSnapshot, err error) *gomock.Call {
		return snapshotClient.EXPECT().BeginCreateOrUpdate(requestContext, "other-rg", "pvc-1234", snapshotName, armfileshares.FileShareSnapshot{
			Properties: &armfileshares.FileShareSnapshotProperties{InitiatorID: to.Ptr(shareID), Metadata: metadata},
		}).Return(result, "", err).Call
	}
	response := func(sourceVolumeID string, sizeBytes int64) *csi.CreateSnapshotResponse {
		return &csi.CreateSnapshotResponse{Snapshot: &csi.Snapshot{
			SizeBytes: sizeBytes, SnapshotId: snapshotID, SourceVolumeId: sourceVolumeID, CreationTime: creationTime, ReadyToUse: true,
		}}
	}
	request := func(parameters map[string]string) *csi.CreateSnapshotRequest {
		return &csi.CreateSnapshotRequest{SourceVolumeId: shareID, Name: snapshotName, Parameters: parameters}
	}
	createSnapshot := func(ctx context.Context, req *csi.CreateSnapshotRequest) (*csi.CreateSnapshotResponse, error) {
		return d.CreateSnapshot(callContext(ctx), req)
	}

	ginkgo.BeforeEach(func() {
		ctrl = gomock.NewController(ginkgo.GinkgoT())
		shareClient = mock_filesharesrpclient.NewMockInterface(ctrl)
		snapshotClient = mock_filesharesrpsnapshotclient.NewMockInterface(ctrl)
		computeClientFactory = mock_azclient.NewMockClientFactory(ctrl)
		d = NewFakeDriver()
		d.enableMicrosoftFileShares = true
		d.kubeconfig = noNeedKubeConfig
		d.cloud = &storage.AccountRepo{ComputeClientFactory: computeClientFactory}
		d.cloud.SubscriptionID = "cloud-sub"
		d.cloud.ResourceGroup = "cloud-rg"
	})
	ginkgo.AfterEach(func() {
		ctrl.Finish()
	})

	// A delete of the same volume holds the lock of the volume ID while it checks for snapshots, so the create calls
	// nothing, and returns the error that the sidecar retries.
	// The key is the file share ID in lowercase, written here as a literal. The source volume ID in another case takes
	// the same lock, and the message has the ID of the request.
	ginkgo.DescribeTable("returns Aborted and calls nothing while a delete of the volume holds the lock",
		func(ctx context.Context, sourceVolumeID string) {
			lockKey := strings.ToLower(shareID)
			gomega.Expect(d.volumeLocks.TryAcquire(lockKey)).To(gomega.BeTrue())
			defer d.volumeLocks.Release(lockKey)

			resp, err := createSnapshot(ctx, &csi.CreateSnapshotRequest{SourceVolumeId: sourceVolumeID, Name: snapshotName})
			gomega.Expect(resp).To(gomega.BeNil())
			gomega.Expect(err).To(gomega.Equal(status.Errorf(codes.Aborted, volumeOperationAlreadyExistsFmt, sourceVolumeID)))
			// The call must not release the lock of the delete.
			gomega.Expect(d.volumeLocks.TryAcquire(lockKey)).To(gomega.BeFalse())
		},
		ginkgo.Entry("the source volume ID of the delete", shareID),
		ginkgo.Entry("the same file share with the provider and the type in another case", "/subscriptions/other-sub/resourceGroups/other-rg/providers/MICROSOFT.FILESHARES/FILESHARES/pvc-1234"),
		ginkgo.Entry("the same file share with the subscription, the resource group, and the name in another case", "/subscriptions/Other-Sub/resourceGroups/Other-RG/providers/Microsoft.FileShares/fileShares/PVC-1234"),
	)

	// DeleteVolume of the volume runs while the create sends its PUT, the last step. It gets Aborted and calls nothing,
	// so the create holds the lock until it returns, and the delete cannot remove the file share under the new snapshot.
	// The mocks have no expectation for a call of that delete. Then the lock is free for the retry.
	ginkgo.It("makes DeleteVolume of the same volume return Aborted until the create has finished", func(ctx context.Context) {
		var deleteErr error
		gomock.InOrder(
			expectShareClient(),
			expectShare(shareWithSize(to.Ptr(int32(32))), nil),
			expectSnapshotClient(),
			expectSnapshot(nil, missingSnapshot),
			snapshotClient.EXPECT().BeginCreateOrUpdate(requestContext, "other-rg", "pvc-1234", snapshotName, gomock.Any()).DoAndReturn(
				func(callCtx context.Context, _, _, _ string, _ armfileshares.FileShareSnapshot) (*armfileshares.FileShareSnapshot, string, error) {
					_, deleteErr = d.DeleteVolume(callCtx, &csi.DeleteVolumeRequest{VolumeId: shareID})
					return existingSnapshot, "", nil
				}),
		)

		_, err := createSnapshot(ctx, request(nil))
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(deleteErr).To(gomega.Equal(status.Errorf(codes.Aborted, volumeOperationAlreadyExistsFmt, shareID)))
		gomega.Expect(d.volumeLocks.TryAcquire(strings.ToLower(shareID))).To(gomega.BeTrue())
		d.volumeLocks.Release(strings.ToLower(shareID))
	})

	// A call that fails leaves no lock, or the retry of the sidecar would get Aborted for ever.
	ginkgo.It("releases the lock of the volume after the call, also when it fails", func(ctx context.Context) {
		gomock.InOrder(
			expectShareClient(),
			expectShare(nil, newTestARMError(http.StatusInternalServerError, "InternalServerError", "Try again.")),
		)

		_, err := createSnapshot(ctx, request(nil))
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.Internal))
		gomega.Expect(d.volumeLocks.TryAcquire(strings.ToLower(shareID))).To(gomega.BeTrue())
		d.volumeLocks.Release(strings.ToLower(shareID))
	})

	// The calls come in this order, with the file share before the snapshot, and the create after the read (catches: a
	// create before the check, which would send a PUT for a snapshot that exists, and a call with the values of the cloud
	// config). The PUT has the volume handle as its initiator, and the metadata of the request and nothing else. The
	// response has the whole snapshot: the ID, the source volume ID as the request had it, the size of the file share,
	// and the time of the snapshot.
	ginkgo.DescribeTable("creates the snapshot when the file share has none, and returns it",
		func(ctx context.Context, req *csi.CreateSnapshotRequest, expectedMetadata map[string]*string) {
			gomock.InOrder(
				expectShareClient(),
				expectShare(shareWithSize(to.Ptr(int32(32))), nil),
				expectSnapshotClient(),
				expectSnapshot(nil, missingSnapshot),
				expectCreate(expectedMetadata, existingSnapshot, nil),
			)

			// The source volume ID of the request is read before the call, so that a call that changes the request cannot change the expected value.
			sourceVolumeID := req.GetSourceVolumeId()
			resp, err := createSnapshot(ctx, req)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(resp).To(gomega.Equal(response(sourceVolumeID, 34359738368)))
		},
		ginkgo.Entry("no parameters", request(nil), nil),
		ginkgo.Entry("an empty metadata parameter, which sends no metadata", request(map[string]string{"metadata": ""}), nil),
		ginkgo.Entry("metadata, with spaces around the keys and the values", request(map[string]string{"metadata": "team=storage, owner = me"}),
			map[string]*string{"team": to.Ptr("storage"), "owner": to.Ptr("me")}),
		ginkgo.Entry("the name of the metadata parameter in another case", request(map[string]string{"METADATA": "team=storage"}),
			map[string]*string{"team": to.Ptr("storage")}),
		// Classic reserves this key for the snapshot name. This provider does not write it, so it is a key like any other.
		ginkgo.Entry("the metadata key that classic reserves", request(map[string]string{"metadata": "initiator=me"}),
			map[string]*string{"initiator": to.Ptr("me")}),
		// Classic uses the data plane when the request has secrets. This provider ignores them.
		ginkgo.Entry("a request with secrets", &csi.CreateSnapshotRequest{SourceVolumeId: shareID, Name: snapshotName,
			Secrets: map[string]string{"accountName": "account", "accountKey": "key"}}, nil),
		// The initiator is the volume handle in its canonical form, and the response has the source volume ID of the request.
		ginkgo.Entry("a source volume ID with the provider and the type in another case", &csi.CreateSnapshotRequest{
			SourceVolumeId: "/subscriptions/other-sub/resourceGroups/other-rg/providers/microsoft.fileshares/FILESHARES/pvc-1234", Name: snapshotName}, nil),
	)

	// The snapshot that the file share has is returned as it is stored: its initiator and its metadata are not compared
	// with the request, and nothing is written (catches: a PUT for a snapshot that exists, which the service refuses when
	// the initiator differs). The source volume ID of the response is the one of the request, also on this path (catches: a
	// response that has the canonical ID only when the snapshot is new).
	ginkgo.DescribeTable("returns the snapshot that the file share has, and creates nothing",
		func(ctx context.Context, sourceVolumeID string, stored *armfileshares.FileShareSnapshot) {
			gomock.InOrder(
				expectShareClient(),
				expectShare(shareWithSize(to.Ptr(int32(32))), nil),
				expectSnapshotClient(),
				expectSnapshot(stored, nil),
			)

			resp, err := createSnapshot(ctx, &csi.CreateSnapshotRequest{SourceVolumeId: sourceVolumeID, Name: snapshotName,
				Parameters: map[string]string{"metadata": "team=storage"}})
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(resp).To(gomega.Equal(response(sourceVolumeID, 34359738368)))
		},
		ginkgo.Entry("a snapshot of the same request", shareID, existingSnapshot),
		ginkgo.Entry("a snapshot with another initiator and other metadata, and a source volume ID in another case",
			"/subscriptions/other-sub/resourceGroups/other-rg/providers/microsoft.fileshares/FILESHARES/pvc-1234",
			&armfileshares.FileShareSnapshot{Properties: &armfileshares.FileShareSnapshotProperties{
				InitiatorID:  to.Ptr("/subscriptions/other-sub/resourceGroups/other-rg/providers/Microsoft.ContainerService/managedClusters/cluster"),
				Metadata:     map[string]*string{"stored": to.Ptr("value")},
				SnapshotTime: to.Ptr(snapshotTime)}}),
	)

	// The size is the size of the file share when the call reads it, for a new snapshot and for one that exists (catches: a
	// size that is fixed or read on one path only, and the size of a request that has none). A size of 0 is "not known" in
	// the CSI spec, and it does not fail the call. A snapshot has no size of its own, so a retry after a resize returns the new size.
	ginkgo.DescribeTable("returns the size of the file share",
		func(ctx context.Context, gib *int32, viaCreate bool, expectedBytes int64) {
			expectShareClient()
			expectShare(shareWithSize(gib), nil)
			expectSnapshotClient()
			if viaCreate {
				expectSnapshot(nil, missingSnapshot)
				expectCreate(nil, existingSnapshot, nil)
			} else {
				expectSnapshot(existingSnapshot, nil)
			}

			resp, err := createSnapshot(ctx, request(nil))
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(resp).To(gomega.Equal(response(shareID, expectedBytes)))
		},
		ginkgo.Entry("100 GiB, for a snapshot that exists", to.Ptr(int32(100)), false, int64(107374182400)),
		ginkgo.Entry("100 GiB, for a new snapshot", to.Ptr(int32(100)), true, int64(107374182400)),
		ginkgo.Entry("a file share with no size, for a snapshot that exists", nil, false, int64(0)),
		ginkgo.Entry("a file share with no size, for a new snapshot", nil, true, int64(0)),
	)

	// The creation time is the snapshot time with its fractional seconds. The first value is the one of the live test, and
	// the second has digits that a time truncated to the second would lose (catches: a creation time without nanoseconds).
	ginkgo.DescribeTable("returns the time of the snapshot, with its fractional seconds",
		func(ctx context.Context, snapshotTimeText string, viaCreate bool, expected *timestamppb.Timestamp) {
			snapshot := &armfileshares.FileShareSnapshot{Properties: &armfileshares.FileShareSnapshotProperties{SnapshotTime: to.Ptr(snapshotTimeText)}}
			expectShareClient()
			expectShare(shareWithSize(to.Ptr(int32(32))), nil)
			expectSnapshotClient()
			if viaCreate {
				expectSnapshot(nil, missingSnapshot)
				expectCreate(nil, snapshot, nil)
			} else {
				expectSnapshot(snapshot, nil)
			}

			want := response(shareID, 34359738368)
			want.Snapshot.CreationTime = expected
			resp, err := createSnapshot(ctx, request(nil))
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(resp).To(gomega.Equal(want))
		},
		ginkgo.Entry("the time of the live test, for a snapshot that exists", snapshotTime, false, creationTime),
		ginkgo.Entry("the time of the live test, for a new snapshot", snapshotTime, true, creationTime),
		ginkgo.Entry("a time with 123456700 nanoseconds, for a snapshot that exists", "2026-11-21T16:18:00.1234567Z", false,
			timestamppb.New(time.Date(2026, time.November, 21, 16, 18, 0, 123456700, time.UTC))),
		ginkgo.Entry("a time with 123456700 nanoseconds, for a new snapshot", "2026-11-21T16:18:00.1234567Z", true,
			timestamppb.New(time.Date(2026, time.November, 21, 16, 18, 0, 123456700, time.UTC))),
	)

	// A snapshot with no usable time must not be returned with a made up time. The time 0000-01-01 is one that Go parses and
	// that a protobuf timestamp cannot hold. A snapshot that a create returned exists, and the next call returns it (the
	// case after this table shows it).
	ginkgo.DescribeTable("returns an error, and not a made up time, for a snapshot that has no usable time",
		func(ctx context.Context, snapshot *armfileshares.FileShareSnapshot, viaCreate bool, expectedMessage string) {
			expectShareClient()
			expectShare(shareWithSize(to.Ptr(int32(32))), nil)
			expectSnapshotClient()
			if viaCreate {
				expectSnapshot(nil, missingSnapshot)
				expectCreate(nil, snapshot, nil)
			} else {
				expectSnapshot(snapshot, nil)
			}

			resp, err := createSnapshot(ctx, request(nil))
			gomega.Expect(resp).To(gomega.BeNil())
			gomega.Expect(err).To(gomega.Equal(status.Error(codes.Internal, expectedMessage)))
		},
		ginkgo.Entry("a read that returns no snapshot and no error, which does not lead to a create", nil, false, "snapshot "+snapshotID+" has no snapshot time"),
		ginkgo.Entry("a snapshot that exists and has no properties", &armfileshares.FileShareSnapshot{}, false,
			"snapshot "+snapshotID+" has no snapshot time"),
		ginkgo.Entry("a snapshot that exists and has no snapshot time", &armfileshares.FileShareSnapshot{Properties: &armfileshares.FileShareSnapshotProperties{}}, false,
			"snapshot "+snapshotID+" has no snapshot time"),
		ginkgo.Entry("a snapshot that exists and has a time that is not valid",
			&armfileshares.FileShareSnapshot{Properties: &armfileshares.FileShareSnapshotProperties{SnapshotTime: to.Ptr("yesterday")}}, false,
			"snapshot "+snapshotID+` has a snapshot time that is not valid: parsing time "yesterday" as "2006-01-02T15:04:05.999999999Z07:00": cannot parse "yesterday" as "2006"`),
		ginkgo.Entry("a snapshot that exists and has the time 0000-01-01",
			&armfileshares.FileShareSnapshot{Properties: &armfileshares.FileShareSnapshotProperties{SnapshotTime: to.Ptr("0000-01-01T00:00:00.0000000Z")}}, false,
			"snapshot "+snapshotID+" has a snapshot time that is not valid: 0000-01-01T00:00:00.0000000Z is outside the range from 0001-01-01 to 9999-12-31"),
		ginkgo.Entry("a create that returns no snapshot", nil, true, "snapshot "+snapshotID+" has no snapshot time"),
		ginkgo.Entry("a create that returns a snapshot with no properties", &armfileshares.FileShareSnapshot{}, true, "snapshot "+snapshotID+" has no snapshot time"),
		ginkgo.Entry("a create that returns a snapshot with no snapshot time", &armfileshares.FileShareSnapshot{Properties: &armfileshares.FileShareSnapshotProperties{}}, true,
			"snapshot "+snapshotID+" has no snapshot time"),
		ginkgo.Entry("a create that returns a time that is not valid",
			&armfileshares.FileShareSnapshot{Properties: &armfileshares.FileShareSnapshotProperties{SnapshotTime: to.Ptr("yesterday")}}, true,
			"snapshot "+snapshotID+` has a snapshot time that is not valid: parsing time "yesterday" as "2006-01-02T15:04:05.999999999Z07:00": cannot parse "yesterday" as "2006"`),
		ginkgo.Entry("a create that returns the time 0000-01-01",
			&armfileshares.FileShareSnapshot{Properties: &armfileshares.FileShareSnapshotProperties{SnapshotTime: to.Ptr("0000-01-01T00:00:00.0000000Z")}}, true,
			"snapshot "+snapshotID+" has a snapshot time that is not valid: 0000-01-01T00:00:00.0000000Z is outside the range from 0001-01-01 to 9999-12-31"),
	)

	// The snapshot that the first call created exists, so the second call returns it, and sends no second PUT (catches: a
	// retry that creates again, and a snapshot that is lost after a response that cannot be used).
	ginkgo.It("returns the snapshot on the next call when the first create returned it with no snapshot time", func(ctx context.Context) {
		gomock.InOrder(
			expectShareClient(),
			expectShare(shareWithSize(to.Ptr(int32(32))), nil),
			expectSnapshotClient(),
			expectSnapshot(nil, missingSnapshot),
			expectCreate(nil, &armfileshares.FileShareSnapshot{}, nil),
			expectShareClient(),
			expectShare(shareWithSize(to.Ptr(int32(32))), nil),
			expectSnapshotClient(),
			expectSnapshot(existingSnapshot, nil),
		)

		resp, err := createSnapshot(ctx, request(nil))
		gomega.Expect(resp).To(gomega.BeNil())
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.Internal, "snapshot "+snapshotID+" has no snapshot time")))

		resp, err = createSnapshot(ctx, request(nil))
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(resp).To(gomega.Equal(response(shareID, 34359738368)))
	})

	// The resource group and the file share name keep their case in every call, in the initiator, and in the response, and
	// only the fixed words of the ID are written in the canonical case (catches: a lowercase resource value, which would
	// change the initiator that the service holds for the snapshot).
	ginkgo.It("keeps the case of the resource group and the file share name", func(ctx context.Context) {
		const mixedShareID = "/subscriptions/other-sub/resourceGroups/Other-RG/providers/Microsoft.FileShares/fileShares/PVC-1234"
		gomock.InOrder(
			computeClientFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(shareClient, nil),
			shareClient.EXPECT().Get(requestContext, "Other-RG", "PVC-1234").Return(shareWithSize(to.Ptr(int32(32))), nil).Call,
			computeClientFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(snapshotClient, nil),
			snapshotClient.EXPECT().Get(requestContext, "Other-RG", "PVC-1234", snapshotName).Return(nil, missingSnapshot).Call,
			snapshotClient.EXPECT().BeginCreateOrUpdate(requestContext, "Other-RG", "PVC-1234", snapshotName, armfileshares.FileShareSnapshot{
				Properties: &armfileshares.FileShareSnapshotProperties{InitiatorID: to.Ptr(mixedShareID)},
			}).Return(existingSnapshot, "", nil).Call,
		)

		resp, err := createSnapshot(ctx, &csi.CreateSnapshotRequest{SourceVolumeId: mixedShareID, Name: snapshotName})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(resp).To(gomega.Equal(&csi.CreateSnapshotResponse{Snapshot: &csi.Snapshot{
			SizeBytes: 34359738368, SnapshotId: mixedShareID + "/fileShareSnapshots/" + snapshotName, SourceVolumeId: mixedShareID, CreationTime: creationTime, ReadyToUse: true}}))
	})

	// The service accepts a snapshot name that makes a valid ID, and any metadata key: a live PUT accepted the name Bad_Name
	// and the keys my-key and 1key. The name of 128 bytes is the longest that csi-sanity sends (catches: a check of the name that
	// the service does not make, such as the pattern snapshot-<uuid> or a length limit, and a check of the metadata keys).
	ginkgo.DescribeTable("creates the snapshot with a name and metadata keys that the service accepts",
		func(ctx context.Context, name, metadataParameter string, expectedMetadata map[string]*string) {
			gomock.InOrder(
				expectShareClient(),
				expectShare(shareWithSize(to.Ptr(int32(32))), nil),
				expectSnapshotClient(),
				snapshotClient.EXPECT().Get(requestContext, "other-rg", "pvc-1234", name).Return(nil, missingSnapshot).Call,
				snapshotClient.EXPECT().BeginCreateOrUpdate(requestContext, "other-rg", "pvc-1234", name, armfileshares.FileShareSnapshot{
					Properties: &armfileshares.FileShareSnapshotProperties{InitiatorID: to.Ptr(shareID), Metadata: expectedMetadata},
				}).Return(existingSnapshot, "", nil).Call,
			)

			resp, err := createSnapshot(ctx, &csi.CreateSnapshotRequest{SourceVolumeId: shareID, Name: name, Parameters: map[string]string{"metadata": metadataParameter}})
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(resp).To(gomega.Equal(&csi.CreateSnapshotResponse{Snapshot: &csi.Snapshot{
				SizeBytes: 34359738368, SnapshotId: shareID + "/fileShareSnapshots/" + name, SourceVolumeId: shareID, CreationTime: creationTime, ReadyToUse: true}}))
		},
		ginkgo.Entry("an uppercase letter and an underscore, and keys with a dash and a digit first", "Bad_Name", "my-key=v, 1key=w",
			map[string]*string{"my-key": to.Ptr("v"), "1key": to.Ptr("w")}),
		ginkgo.Entry("128 bytes", strings.Repeat("a", 128), "", nil),
	)

	// The first row is the error object of a live GET of a snapshot that was deleted. The others show that the rule is a 404
	// that no rule of the mapper takes, and not the one code that was seen (catches: a read that sends no create for a 404 with
	// another code, and a read that needs the envelope of an operation).
	ginkgo.DescribeTable("creates the snapshot when the read returns a 404 that is a missing snapshot",
		func(ctx context.Context, missErr error) {
			gomock.InOrder(
				expectShareClient(),
				expectShare(shareWithSize(to.Ptr(int32(32))), nil),
				expectSnapshotClient(),
				expectSnapshot(nil, missErr),
				expectCreate(nil, existingSnapshot, nil),
			)

			resp, err := createSnapshot(ctx, request(nil))
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(resp).To(gomega.Equal(response(shareID, 34359738368)))
		},
		ginkgo.Entry("the error object of the live test", newTestRawARMError(http.StatusNotFound, liveMissingBody)),
		ginkgo.Entry("a 404 with the usual code", newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found.")),
		ginkgo.Entry("a 404 with no code", newTestARMError(http.StatusNotFound, "", "Not found.")),
	)

	// A file share that cannot be read is the source volume that cannot be used, and nothing else is called. A source
	// volume that does not exist is NotFound, by the design of this provider.
	ginkgo.DescribeTable("returns the error of the file share read, and calls nothing else",
		func(ctx context.Context, err error, expected error) {
			expectShareClient()
			expectShare(nil, err)

			resp, createErr := createSnapshot(ctx, request(nil))
			gomega.Expect(resp).To(gomega.BeNil())
			gomega.Expect(createErr).To(gomega.Equal(expected))
		},
		ginkgo.Entry("404", newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found."),
			status.Error(codes.NotFound, "The Resource was not found. File share "+shareID+".")),
		ginkgo.Entry("403", newTestARMError(http.StatusForbidden, "AuthorizationFailed", "The client does not have authorization."),
			status.Error(codes.PermissionDenied, "The client does not have authorization. File share "+shareID+". Assign a role that includes Microsoft.FileShares/fileShares/* on that scope.")),
		ginkgo.Entry("500", newTestARMError(http.StatusInternalServerError, "InternalServerError", "Something failed."),
			status.Error(codes.Internal, "Something failed. File share "+shareID+".")),
	)

	// A read that returns no file share and no error must not panic (catches: a dereference of the result).
	ginkgo.DescribeTable("returns Internal for a file share that has no properties, and calls nothing else",
		func(ctx context.Context, share *armfileshares.FileShare) {
			expectShareClient()
			expectShare(share, nil)

			resp, err := createSnapshot(ctx, request(nil))
			gomega.Expect(resp).To(gomega.BeNil())
			gomega.Expect(err).To(gomega.Equal(status.Error(codes.Internal, "file share "+shareID+" has no properties")))
		},
		ginkgo.Entry("a file share with no properties", &armfileshares.FileShare{}),
		ginkgo.Entry("no file share", nil),
	)

	// Only a missing snapshot leads to a create. A read that fails for another reason must not, because the snapshot can
	// exist (catches: a create after any error of the read). A 404 that is a denial, a policy, or a lock is not a missing snapshot.
	ginkgo.DescribeTable("returns the error of the snapshot read, and creates nothing",
		func(ctx context.Context, err error, expected error) {
			expectShareClient()
			expectShare(shareWithSize(to.Ptr(int32(32))), nil)
			expectSnapshotClient()
			expectSnapshot(nil, err)

			resp, createErr := createSnapshot(ctx, request(nil))
			gomega.Expect(resp).To(gomega.BeNil())
			gomega.Expect(createErr).To(gomega.Equal(expected))
		},
		ginkgo.Entry("403", newTestARMError(http.StatusForbidden, "AuthorizationFailed", "The client does not have authorization."),
			status.Error(codes.PermissionDenied, authorizationText)),
		ginkgo.Entry("404 for a missing permission", newTestARMError(http.StatusNotFound, "AuthorizationFailed", "The client does not have authorization."),
			status.Error(codes.PermissionDenied, authorizationText)),
		ginkgo.Entry("404 for a resource lock", newTestARMError(http.StatusNotFound, "ScopeLocked", "The scope is locked."),
			status.Error(codes.FailedPrecondition, "The scope is locked. File share "+snapshotID+". "+lockHint)),
		ginkgo.Entry("404 for an Azure Policy denial", newTestARMError(http.StatusNotFound, "RequestDisallowedByPolicy", "Resource was disallowed by policy."),
			status.Error(codes.FailedPrecondition, "Resource was disallowed by policy. File share "+snapshotID+". "+policyHint)),
		ginkgo.Entry("500", newTestARMError(http.StatusInternalServerError, "InternalServerError", "Something failed."),
			status.Error(codes.Internal, "Something failed. File share "+snapshotID+".")),
		// The error object that a GET returns, with no envelope of an operation (catches: a mapping that needs the envelope).
		ginkgo.Entry("403, as the error object of a GET", newTestRawARMError(http.StatusForbidden,
			`{"error":{"code":"AuthorizationFailed","message":"The client does not have authorization."}}`),
			status.Error(codes.PermissionDenied, authorizationText)),
	)

	// The message of the snapshot limit is the one that the service writes, and its code is the one of the service.
	ginkgo.DescribeTable("returns the error of the create",
		func(ctx context.Context, err error, expected error) {
			expectShareClient()
			expectShare(shareWithSize(to.Ptr(int32(32))), nil)
			expectSnapshotClient()
			expectSnapshot(nil, missingSnapshot)
			expectCreate(nil, nil, err)

			resp, createErr := createSnapshot(ctx, request(nil))
			gomega.Expect(resp).To(gomega.BeNil())
			gomega.Expect(createErr).To(gomega.Equal(expected))
		},
		ginkgo.Entry("the limit of snapshots of the file share", newTestARMError(http.StatusConflict, "-2131750908",
			"Maximum number of FileShareSnapshot resources for a File Share has been exceeded. Current count: 200, Limit: 200"),
			status.Error(codes.ResourceExhausted, "Maximum number of FileShareSnapshot resources for a File Share has been exceeded. Current count: 200, Limit: 200. File share "+
				snapshotID+". Delete snapshots of this file share that are not used.")),
		ginkgo.Entry("403", newTestARMError(http.StatusForbidden, "AuthorizationFailed", "The client does not have authorization."),
			status.Error(codes.PermissionDenied, authorizationText)),
		// The file share was deleted after the read.
		ginkgo.Entry("404", newTestARMError(http.StatusNotFound, "ParentResourceNotFound", "The parent resource could not be found."),
			status.Error(codes.NotFound, "The parent resource could not be found. File share "+snapshotID+".")),
		ginkgo.Entry("the throttling error of azclient", retryrepectthrottled.ErrTooManyRequest,
			status.Error(codes.Unavailable, "throttled due to too many requests. File share "+snapshotID+".")),
		// The failure of a live PUT for a snapshot that has another initiator: the operation ends Failed, and the error has the
		// status of the poll. The driver never sends another initiator for a snapshot, and the mapping must still be right.
		ginkgo.Entry("a property that the service refuses, as for an initiator that changed", newTestARMError(http.StatusOK, "-2134347775",
			"FileShareSnapshot resource property InitiatorId is immutable."),
			status.Error(codes.InvalidArgument, "FileShareSnapshot resource property InitiatorId is immutable. File share "+snapshotID+".")),
	)

	// The context of the request reaches the create: the mock returns the error of the context that it gets, so a create that
	// does not get a context that ends with the request (catches: a create that keeps going after the sidecar gave up, as
	// context.WithoutCancel would do) cannot end with the deadline error.
	ginkgo.It("passes the context of the request to the create, so that a deadline ends the wait", func(ctx context.Context) {
		expired, cancel := context.WithDeadline(ctx, time.Now().Add(-time.Second))
		defer cancel()
		expectShareClient()
		expectShare(shareWithSize(to.Ptr(int32(32))), nil)
		expectSnapshotClient()
		expectSnapshot(nil, missingSnapshot)
		snapshotClient.EXPECT().BeginCreateOrUpdate(requestContext, "other-rg", "pvc-1234", snapshotName, gomock.Any()).DoAndReturn(
			func(callCtx context.Context, _, _, _ string, _ armfileshares.FileShareSnapshot) (*armfileshares.FileShareSnapshot, string, error) {
				return nil, "", callCtx.Err()
			})

		resp, err := createSnapshot(expired, request(nil))
		gomega.Expect(resp).To(gomega.BeNil())
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.DeadlineExceeded, "context deadline exceeded. File share "+snapshotID+".")))
	})

	// The checks of the request come before any call. A bad request returns InvalidArgument with the whole message, and
	// the mocks have no expectation, so a call fails the test.
	ginkgo.DescribeTable("returns InvalidArgument for a request that is not valid, and calls nothing",
		func(ctx context.Context, req *csi.CreateSnapshotRequest, expectedMessage string) {
			resp, err := createSnapshot(ctx, req)
			gomega.Expect(resp).To(gomega.BeNil())
			gomega.Expect(err).To(gomega.Equal(status.Error(codes.InvalidArgument, expectedMessage)))
		},
		ginkgo.Entry("no name", &csi.CreateSnapshotRequest{SourceVolumeId: shareID}, "Snapshot name must be provided"),
		ginkgo.Entry("a volume handle with an unsupported suffix", &csi.CreateSnapshotRequest{SourceVolumeId: shareID + "#a#b", Name: snapshotName},
			"volume handle "+shareID+"#a#b has a format that this driver version does not support: update the driver"),
		ginkgo.Entry("a snapshot ID as the source volume", &csi.CreateSnapshotRequest{SourceVolumeId: snapshotID, Name: snapshotName},
			fmt.Sprintf("volume handle %q%s", snapshotID, notShareIDFormat)),
		ginkgo.Entry("a file share named ..", &csi.CreateSnapshotRequest{
			SourceVolumeId: "/subscriptions/other-sub/resourceGroups/other-rg/providers/Microsoft.FileShares/fileShares/..", Name: snapshotName},
			fmt.Sprintf("volume handle %q%s", "/subscriptions/other-sub/resourceGroups/other-rg/providers/Microsoft.FileShares/fileShares/..", notShareIDFormat)),
		// The service does not check the name, and a name of ".." would send the PUT to the file share itself.
		ginkgo.Entry("a name of ..", &csi.CreateSnapshotRequest{SourceVolumeId: shareID, Name: ".."}, fmt.Sprintf("snapshot name %q%s", "..", invalidNameFormat)),
		ginkgo.Entry("a name of .", &csi.CreateSnapshotRequest{SourceVolumeId: shareID, Name: "."}, fmt.Sprintf("snapshot name %q%s", ".", invalidNameFormat)),
		ginkgo.Entry("a name with a slash", &csi.CreateSnapshotRequest{SourceVolumeId: shareID, Name: "a/b"}, fmt.Sprintf("snapshot name %q%s", "a/b", invalidNameFormat)),
		ginkgo.Entry("a name with a hash", &csi.CreateSnapshotRequest{SourceVolumeId: shareID, Name: "a#b"}, fmt.Sprintf("snapshot name %q%s", "a#b", invalidNameFormat)),
		ginkgo.Entry("a name with a space at the start", &csi.CreateSnapshotRequest{SourceVolumeId: shareID, Name: " snapshot"}, fmt.Sprintf("snapshot name %q%s", " snapshot", invalidNameFormat)),
		ginkgo.Entry("a name with a space at the end", &csi.CreateSnapshotRequest{SourceVolumeId: shareID, Name: "snapshot "}, fmt.Sprintf("snapshot name %q%s", "snapshot ", invalidNameFormat)),
		ginkgo.Entry("useDataPlaneAPI", request(map[string]string{"useDataPlaneAPI": "true"}),
			`parameter "useDataPlaneAPI" is not supported for a Microsoft.FileShares volume: Microsoft.FileShares manages snapshots through Azure Resource Manager only, remove the parameter`),
		ginkgo.Entry("useDataPlaneAPI with another value and another case", request(map[string]string{"USEDATAPLANEAPI": "false"}),
			`parameter "USEDATAPLANEAPI" is not supported for a Microsoft.FileShares volume: Microsoft.FileShares manages snapshots through Azure Resource Manager only, remove the parameter`),
		ginkgo.Entry("useDataPlaneAPI with an empty value", request(map[string]string{"useDataPlaneAPI": ""}),
			`parameter "useDataPlaneAPI" is not supported for a Microsoft.FileShares volume: Microsoft.FileShares manages snapshots through Azure Resource Manager only, remove the parameter`),
		ginkgo.Entry("a parameter that no rule names", request(map[string]string{"foo": "bar"}), `invalid parameter "foo" in storage class`),
		ginkgo.Entry("metadata that is not valid", request(map[string]string{"metadata": "novalue"}),
			"invalid metadata in snapshot storage class: Tags 'novalue' are invalid, the format should like: 'key1=value1,key2=value2'"),
		// A map has no order, so the message names no key: which spelling a loop visits first must not decide the result.
		ginkgo.Entry("metadata in two spellings", request(map[string]string{"metadata": "team=a", "Metadata": "team=b"}),
			"the parameter metadata is set more than once, in different spellings: keep one"),
		// The checks run in this order: the name is set, the handle parses, the parameters are known, and then the name is valid.
		ginkgo.Entry("no name, and a handle with an unsupported suffix", &csi.CreateSnapshotRequest{SourceVolumeId: shareID + "#a#b"}, "Snapshot name must be provided"),
		ginkgo.Entry("a handle with an unsupported suffix, and a parameter that no rule names", &csi.CreateSnapshotRequest{SourceVolumeId: shareID + "#a#b", Name: snapshotName, Parameters: map[string]string{"foo": "bar"}},
			"volume handle "+shareID+"#a#b has a format that this driver version does not support: update the driver"),
		ginkgo.Entry("a name of .., and a handle with an unsupported suffix", &csi.CreateSnapshotRequest{SourceVolumeId: shareID + "#a#b", Name: ".."},
			"volume handle "+shareID+"#a#b has a format that this driver version does not support: update the driver"),
		ginkgo.Entry("a name of .., and a parameter that no rule names", &csi.CreateSnapshotRequest{SourceVolumeId: shareID, Name: "..", Parameters: map[string]string{"foo": "bar"}},
			`invalid parameter "foo" in storage class`),
	)

	ginkgo.It("creates a snapshot with a bare SnapshotId when SourceVolumeId carries an owner suffix", func(ctx context.Context) {
		expectShareClient()
		expectSnapshotClient()
		owned := shareWithSize(to.Ptr(int32(32)))
		owned.Tags = map[string]*string{mfsVolumeNameTag: to.Ptr("pvc-1234")}
		expectShare(owned, nil)
		expectSnapshot(nil, missingSnapshot)
		expectCreate(nil, existingSnapshot, nil)

		resp, err := createSnapshot(ctx, &csi.CreateSnapshotRequest{SourceVolumeId: shareID + "#pvc-1234", Name: snapshotName})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(resp).To(gomega.Equal(response(shareID+"#pvc-1234", 34359738368)))
		gomega.Expect(resp.Snapshot.SnapshotId).NotTo(gomega.ContainSubstring("#"))
	})

	ginkgo.DescribeTable("returns NotFound when SourceVolumeId carries an owner suffix that does not match the share",
		func(ctx context.Context, tags map[string]*string) {
			expectShareClient()
			share := shareWithSize(to.Ptr(int32(32)))
			share.Tags = tags
			expectShare(share, nil)

			resp, err := createSnapshot(ctx, &csi.CreateSnapshotRequest{SourceVolumeId: shareID + "#pvc-1234", Name: snapshotName})
			gomega.Expect(resp).To(gomega.BeNil())
			gomega.Expect(status.Code(err)).To(gomega.Equal(codes.NotFound))
			gomega.Expect(d.volumeLocks.TryAcquire(strings.ToLower(shareID))).To(gomega.BeTrue())
			d.volumeLocks.Release(strings.ToLower(shareID))
		},
		ginkgo.Entry("replacement PVC tag", map[string]*string{mfsVolumeNameTag: to.Ptr("pvc-other")}),
		ginkgo.Entry("tag value in another case", map[string]*string{mfsVolumeNameTag: to.Ptr("PVC-1234")}),
		ginkgo.Entry("missing ownership tag", nil),
	)

	ginkgo.It("stops before the file share read when there is no client for the subscription", func(ctx context.Context) {
		computeClientFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(nil, errors.New("no client"))

		resp, err := createSnapshot(ctx, request(nil))
		gomega.Expect(resp).To(gomega.BeNil())
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.Internal, "failed to get file share client for subscription other-sub: no client")))
	})

	ginkgo.It("stops before the snapshot read when there is no snapshot client for the subscription", func(ctx context.Context) {
		expectShareClient()
		expectShare(shareWithSize(to.Ptr(int32(32))), nil)
		computeClientFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(nil, errors.New("no client"))

		resp, err := createSnapshot(ctx, request(nil))
		gomega.Expect(resp).To(gomega.BeNil())
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.Internal, "failed to get file share snapshot client for subscription other-sub: no client")))
	})
})

// The mocks have no expectation beyond the ones of a case, so a call to Azure that a case does not expect fails the test.
var _ = ginkgo.Describe("DeleteSnapshot for Microsoft.FileShares", func() {
	// The ID has another subscription and resource group than the cloud config.
	const (
		shareID    = "/subscriptions/other-sub/resourceGroups/other-rg/providers/Microsoft.FileShares/fileShares/pvc-1234"
		snapshotID = shareID + "/fileShareSnapshots/snapshot-1"
		// The text of the error for an ID of this provider that is not a snapshot ID.
		notSnapshotIDFormat = " is not a Microsoft.FileShares snapshot ID: expected /subscriptions/<subscription>/resourceGroups/<group>/providers/Microsoft.FileShares/fileShares/<name>/fileShareSnapshots/<snapshot>"
		authorizationText   = "The client does not have authorization. File share " + snapshotID + ". Assign a role that includes Microsoft.FileShares/fileShares/* on that scope."
	)

	var ctrl *gomock.Controller
	var d *Driver
	var computeClientFactory *mock_azclient.MockClientFactory
	var snapshotClient *mock_filesharesrpsnapshotclient.MockInterface

	// expectClient expects one request for the snapshot client of the subscription in the ID.
	expectClient := func() {
		computeClientFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(snapshotClient, nil)
	}
	// expectDelete expects one delete of the snapshot in the ID, and returns the error of the delete.
	expectDelete := func(err error) {
		expectClient()
		snapshotClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234", "snapshot-1").Return(err)
	}

	ginkgo.BeforeEach(func() {
		ctrl = gomock.NewController(ginkgo.GinkgoT())
		snapshotClient = mock_filesharesrpsnapshotclient.NewMockInterface(ctrl)
		computeClientFactory = mock_azclient.NewMockClientFactory(ctrl)
		d = NewFakeDriver()
		d.enableMicrosoftFileShares = true
		d.kubeconfig = noNeedKubeConfig
		d.cloud = &storage.AccountRepo{ComputeClientFactory: computeClientFactory}
		d.cloud.SubscriptionID = "cloud-sub"
		d.cloud.ResourceGroup = "cloud-rg"
	})
	ginkgo.AfterEach(func() {
		ctrl.Finish()
	})

	// The first row is the plain call. The others check that the request of the call, and not another source, decides
	// the subscription, the resource group, and the names, whatever the case of the provider and the type is, and
	// that the secrets of the request change nothing.
	ginkgo.DescribeTable("deletes the snapshot that the ID names, and returns success",
		func(ctx context.Context, req *csi.DeleteSnapshotRequest) {
			expectDelete(nil)

			resp, err := d.DeleteSnapshot(ctx, req)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(resp).To(gomega.Equal(&csi.DeleteSnapshotResponse{}))
		},
		ginkgo.Entry("the ID", &csi.DeleteSnapshotRequest{SnapshotId: snapshotID}),
		ginkgo.Entry("an ID with the provider and the types in another case", &csi.DeleteSnapshotRequest{
			SnapshotId: "/subscriptions/other-sub/resourceGroups/other-rg/providers/microsoft.fileshares/FILESHARES/pvc-1234/FileShareSnapshots/snapshot-1"}),
		ginkgo.Entry("a request with secrets", &csi.DeleteSnapshotRequest{
			SnapshotId: snapshotID, Secrets: map[string]string{"accountName": "account", "accountKey": "key"}}),
	)

	// The service ends the delete of a snapshot that does not exist with success, so this 404 is a file share or a
	// resource group that is gone, and the snapshot is gone with it. A 404 with another code is success too: only the
	// codes of a denial, a policy, and a lock are not.
	ginkgo.DescribeTable("returns success when the delete returns 404",
		func(ctx context.Context, err error) {
			expectDelete(err)

			resp, deleteErr := d.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: snapshotID})
			gomega.Expect(deleteErr).NotTo(gomega.HaveOccurred())
			gomega.Expect(resp).To(gomega.Equal(&csi.DeleteSnapshotResponse{}))
		},
		// The first two are the codes that a live DELETE returned.
		ginkgo.Entry("the file share does not exist", newTestARMError(http.StatusNotFound, "ParentResourceNotFound",
			"Failed to perform 'delete' on resource(s) of type 'fileShares/fileShareSnapshots', because the parent resource could not be found.")),
		ginkgo.Entry("the resource group does not exist", newTestARMError(http.StatusNotFound, "ResourceGroupNotFound",
			"Resource group 'other-rg' could not be found.")),
		// This is the code that a live GET of a deleted snapshot returned, and the delete may return it too.
		ginkgo.Entry("the service code of a resource that is not found", newTestARMError(http.StatusNotFound, "-2134347772",
			"Resource not found.")),
		ginkgo.Entry("a code that no rule names", newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found.")),
	)

	// A failed delete must not be success. Kubernetes would drop the VolumeSnapshotContent, and the snapshot would stay in Azure, billed.
	ginkgo.DescribeTable("returns the error of a delete that fails, and not success",
		func(ctx context.Context, err error, expected error) {
			expectDelete(err)

			resp, deleteErr := d.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: snapshotID})
			gomega.Expect(resp).To(gomega.BeNil())
			gomega.Expect(deleteErr).To(gomega.Equal(expected))
		},
		ginkgo.Entry("403 for a missing permission", newTestARMError(http.StatusForbidden, "AuthorizationFailed", "The client does not have authorization."),
			status.Error(codes.PermissionDenied, authorizationText)),
		// This 404 is a denial, and it must not count as a snapshot that is gone.
		ginkgo.Entry("404 for a missing permission", newTestARMError(http.StatusNotFound, "AuthorizationFailed", "The client does not have authorization."),
			status.Error(codes.PermissionDenied, authorizationText)),
		ginkgo.Entry("404 for a resource lock", newTestARMError(http.StatusNotFound, "ScopeLocked", "The scope is locked."),
			status.Error(codes.FailedPrecondition, "The scope is locked. File share "+snapshotID+". "+lockHint)),
		ginkgo.Entry("404 for an Azure Policy denial", newTestARMError(http.StatusNotFound, "RequestDisallowedByPolicy", "Resource was disallowed by policy."),
			status.Error(codes.FailedPrecondition, "Resource was disallowed by policy. File share "+snapshotID+". "+policyHint)),
		ginkgo.Entry("429 for throttling", newTestARMError(http.StatusTooManyRequests, "TooManyRequests", "Too many requests."),
			status.Error(codes.Unavailable, "Too many requests. File share "+snapshotID+".")),
		// azclient turns a 429 into this error, which is not a ResponseError, also on a status poll.
		ginkgo.Entry("the throttling error of azclient", retryrepectthrottled.ErrTooManyRequest,
			status.Error(codes.Unavailable, "throttled due to too many requests. File share "+snapshotID+".")),
		ginkgo.Entry("500", newTestARMError(http.StatusInternalServerError, "InternalServerError", "Something failed."),
			status.Error(codes.Internal, "Something failed. File share "+snapshotID+".")),
	)

	// The mock returns the error of the context that the delete receives, so a delete that does not get the context of
	// the call cannot end with a deadline error.
	ginkgo.It("passes the context of the call to the delete, so that a deadline ends the wait", func(ctx context.Context) {
		expired, cancel := context.WithDeadline(ctx, time.Now().Add(-time.Second))
		defer cancel()
		expectClient()
		snapshotClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234", "snapshot-1").DoAndReturn(
			func(callCtx context.Context, _, _, _ string) error { return callCtx.Err() })

		resp, err := d.DeleteSnapshot(expired, &csi.DeleteSnapshotRequest{SnapshotId: snapshotID})
		gomega.Expect(resp).To(gomega.BeNil())
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.DeadlineExceeded, "context deadline exceeded. File share "+snapshotID+".")))
	})

	// Classic returns success for an ID that it cannot parse. Success would make Kubernetes forget the snapshot and leave it in Azure.
	// An ID with a segment of ".." must not get a client: the ARM client cleans the path, so a snapshot named ".." would
	// make it send a delete of the file share, which has no ownership check on this path.
	ginkgo.DescribeTable("returns InvalidArgument for an ID of this provider that is not a snapshot ID, and calls nothing",
		func(ctx context.Context, id string, expectedMessage string) {
			resp, err := d.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: id})
			gomega.Expect(resp).To(gomega.BeNil())
			gomega.Expect(err).To(gomega.Equal(status.Error(codes.InvalidArgument, expectedMessage)))
		},
		ginkgo.Entry("an ID with a suffix", snapshotID+"#suffix",
			"snapshot ID "+snapshotID+"#suffix has a format that this driver version does not support: update the driver"),
		ginkgo.Entry("the ID of a file share", shareID, fmt.Sprintf("snapshot ID %q%s", shareID, notSnapshotIDFormat)),
		ginkgo.Entry("an ID that names the provider and no resource",
			"/subscriptions/other-sub/providers/Microsoft.FileShares/garbage",
			fmt.Sprintf("snapshot ID %q%s", "/subscriptions/other-sub/providers/Microsoft.FileShares/garbage", notSnapshotIDFormat)),
		ginkgo.Entry("an ID of a snapshot with a child resource", snapshotID+"/children/x", fmt.Sprintf("snapshot ID %q%s", snapshotID+"/children/x", notSnapshotIDFormat)),
		ginkgo.Entry("a snapshot named ..", shareID+"/fileShareSnapshots/..", fmt.Sprintf("snapshot ID %q%s", shareID+"/fileShareSnapshots/..", notSnapshotIDFormat)),
		ginkgo.Entry("a file share named ..",
			"/subscriptions/other-sub/resourceGroups/other-rg/providers/Microsoft.FileShares/fileShares/../fileShareSnapshots/snapshot-1",
			fmt.Sprintf("snapshot ID %q%s", "/subscriptions/other-sub/resourceGroups/other-rg/providers/Microsoft.FileShares/fileShares/../fileShareSnapshots/snapshot-1", notSnapshotIDFormat)),
	)

	ginkgo.It("stops before the delete when there is no snapshot client for the subscription", func(ctx context.Context) {
		computeClientFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(nil, errors.New("no client"))

		resp, err := d.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: snapshotID})
		gomega.Expect(resp).To(gomega.BeNil())
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.Internal, "failed to get file share snapshot client for subscription other-sub: no client")))
	})
})

var _ = ginkgo.Describe("ControllerExpandVolume for Microsoft.FileShares", func() {
	// The handle has another subscription and resource group than the cloud config.
	const (
		handle = "/subscriptions/other-sub/resourceGroups/other-rg/providers/Microsoft.FileShares/fileShares/pvc-1234"
		gib    = int64(1024 * 1024 * 1024)
	)
	notFound := newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found.")

	var ctrl *gomock.Controller
	var d *Driver
	var computeClientFactory *mock_azclient.MockClientFactory
	var shareClient *mock_filesharesrpclient.MockInterface

	// expectClient expects one request for the client of the subscription in the handle.
	expectClient := func() {
		computeClientFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(shareClient, nil)
	}
	shareOf := func(sizeGiB *int32) *armfileshares.FileShare {
		return &armfileshares.FileShare{Properties: &armfileshares.FileShareProperties{ProvisionedStorageGiB: sizeGiB}}
	}
	// sizeUpdate is the whole update that the driver sends. It has only the size, so that the IOPS and the throughput stay.
	sizeUpdate := func(sizeGiB int32) armfileshares.FileShareUpdate {
		return armfileshares.FileShareUpdate{Properties: &armfileshares.FileShareUpdateProperties{ProvisionedStorageGiB: to.Ptr(sizeGiB)}}
	}
	// expectRead expects the client and one read of a file share of the given size. It returns the call, for an order.
	expectRead := func(currentGiB int32) any {
		expectClient()
		return shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(shareOf(to.Ptr(currentGiB)), nil)
	}
	// expectExpand expects the read of the file share, and then the update to the new size, with the given result.
	expectExpand := func(currentGiB, newGiB int32, result *armfileshares.FileShare) {
		read := expectRead(currentGiB)
		gomock.InOrder(read, shareClient.EXPECT().Update(gomock.Any(), "other-rg", "pvc-1234", sizeUpdate(newGiB)).Return(result, nil))
	}
	expandRequest := func(requiredBytes int64) *csi.ControllerExpandVolumeRequest {
		return &csi.ControllerExpandVolumeRequest{VolumeId: handle, CapacityRange: &csi.CapacityRange{RequiredBytes: requiredBytes}}
	}

	ginkgo.BeforeEach(func() {
		ctrl = gomock.NewController(ginkgo.GinkgoT())
		shareClient = mock_filesharesrpclient.NewMockInterface(ctrl)
		computeClientFactory = mock_azclient.NewMockClientFactory(ctrl)
		d = NewFakeDriver()
		d.enableMicrosoftFileShares = true
		d.cloud = &storage.AccountRepo{ComputeClientFactory: computeClientFactory}
		d.cloud.SubscriptionID = "cloud-sub"
		d.cloud.ResourceGroup = "cloud-rg"
	})
	ginkgo.AfterEach(func() {
		ctrl.Finish()
	})

	// The response has the size of the file share that the update returns, and not the size of the request.
	ginkgo.It("reads the file share that the handle names, and then grows it", func(ctx context.Context) {
		expectExpand(32, 33, shareOf(to.Ptr(int32(40))))

		resp, err := d.ControllerExpandVolume(ctx, expandRequest(32*gib+1))
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(resp).To(gomega.Equal(&csi.ControllerExpandVolumeResponse{CapacityBytes: 40 * gib, NodeExpansionRequired: false}))
	})

	// The mock that the update expects takes the whole body, so a PATCH with another value or another field fails the test.
	ginkgo.DescribeTable("sends the size of the request rounded up to a GiB",
		func(ctx context.Context, requestBytes int64, expectedGiB int32) {
			expectExpand(32, expectedGiB, nil)

			resp, err := d.ControllerExpandVolume(ctx, expandRequest(requestBytes))
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(resp.CapacityBytes).To(gomega.Equal(int64(expectedGiB) * gib))
		},
		ginkgo.Entry("a whole number of GiB", 40*gib, int32(40)),
		ginkgo.Entry("the largest size that fits an int32", int64(math.MaxInt32)*gib, int32(math.MaxInt32)),
	)

	// The service accepts a decrease, and carries it out after a waiting time of 24 hours. The mock has no update, so a call fails the test.
	ginkgo.DescribeTable("sends no update when the file share has the size of the request or more, and returns the size that it has",
		func(ctx context.Context, requestBytes int64) {
			expectRead(64)

			resp, err := d.ControllerExpandVolume(ctx, expandRequest(requestBytes))
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(resp).To(gomega.Equal(&csi.ControllerExpandVolumeResponse{CapacityBytes: 64 * gib}))
		},
		ginkgo.Entry("a smaller request", 40*gib),
		ginkgo.Entry("a request of the same size", 64*gib),
	)

	// The mock has no update, so a call to it fails the test.
	ginkgo.It("returns the mapped error when the file share cannot be read, and updates nothing", func(ctx context.Context) {
		expectClient()
		shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(nil, notFound)

		_, err := d.ControllerExpandVolume(ctx, expandRequest(40*gib))
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.NotFound, "The Resource was not found. File share "+handle+".")))
	})

	// The response body of a live test, for a size above the maximum.
	ginkgo.It("returns the mapped error when the update fails", func(ctx context.Context) {
		expectClient()
		gomock.InOrder(
			shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(shareOf(to.Ptr(int32(32))), nil),
			shareClient.EXPECT().Update(gomock.Any(), "other-rg", "pvc-1234", sizeUpdate(262145)).Return(nil,
				newTestARMError(http.StatusBadRequest, "-2134347775", "Resource property 'ProvisionedStorageGiB' has invalid value. Details: Maximum value is 262144")),
		)

		_, err := d.ControllerExpandVolume(ctx, expandRequest(262145*gib))
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.InvalidArgument,
			"Resource property 'ProvisionedStorageGiB' has invalid value. Details: Maximum value is 262144. File share "+handle+".")))
	})

	// The mocks have no expectation, so a call to Azure fails the test. Classic checks the size, and then the capability.
	// The driver has the capability to create and delete, and not the one to expand, so that the test also shows which
	// capability the driver checks.
	withoutExpandCapability := func(d *Driver) {
		d.Cap = []*csi.ControllerServiceCapability{{
			Type: &csi.ControllerServiceCapability_Rpc{Rpc: &csi.ControllerServiceCapability_RPC{Type: csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME}},
		}}
	}
	ginkgo.DescribeTable("rejects a request that has no usable size, and calls nothing",
		func(ctx context.Context, modify func(d *Driver, req *csi.ControllerExpandVolumeRequest), expectedMessage string) {
			req := expandRequest(40 * gib)
			modify(d, req)

			_, err := d.ControllerExpandVolume(ctx, req)
			gomega.Expect(err).To(gomega.Equal(status.Error(codes.InvalidArgument, expectedMessage)))
		},
		ginkgo.Entry("no capacity range", func(_ *Driver, req *csi.ControllerExpandVolumeRequest) {
			req.CapacityRange = nil
		}, "volume capacity range missing in request"),
		ginkgo.Entry("no capacity range, for a driver without the expand capability", func(d *Driver, req *csi.ControllerExpandVolumeRequest) {
			withoutExpandCapability(d)
			req.CapacityRange = nil
		}, "volume capacity range missing in request"),
		ginkgo.Entry("a size that does not fit an int32", func(_ *Driver, req *csi.ControllerExpandVolumeRequest) {
			req.CapacityRange.RequiredBytes = (int64(math.MaxInt32) + 1) * gib
		}, "volume size 2147483648 GiB is too large"),
	)

	// The message has the request, and the text of a request is not stable, so the test checks the start and the handle.
	ginkgo.It("rejects a driver without the expand capability, and calls nothing", func(ctx context.Context) {
		withoutExpandCapability(d)

		_, err := d.ControllerExpandVolume(ctx, expandRequest(40*gib))
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.InvalidArgument))
		gomega.Expect(status.Convert(err).Message()).To(gomega.HavePrefix("invalid expand volume request: "))
		gomega.Expect(status.Convert(err).Message()).To(gomega.ContainSubstring(handle))
	})

	// Classic returns an error for a handle that it cannot parse, as here. The mocks have no expectation, so a call to Azure fails the test.
	ginkgo.It("returns InvalidArgument for a handle of this provider that is not a file share, and calls nothing", func(ctx context.Context) {
		_, err := d.ControllerExpandVolume(ctx, &csi.ControllerExpandVolumeRequest{VolumeId: handle + "#a#b", CapacityRange: &csi.CapacityRange{RequiredBytes: 40 * gib}})
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.InvalidArgument,
			"volume handle "+handle+"#a#b has a format that this driver version does not support: update the driver")))
	})

	ginkgo.It("stops before the file share when there is no client for the subscription", func(ctx context.Context) {
		computeClientFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(nil, errors.New("no client"))

		_, err := d.ControllerExpandVolume(ctx, expandRequest(40*gib))
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.Internal, "failed to get file share client for subscription other-sub: no client")))
	})

	ginkgo.DescribeTable("returns NotFound when an owned handle does not match the share's ownership tag",
		func(ctx context.Context, currentGiB int32, tags map[string]*string) {
			expectClient()
			share := shareOf(to.Ptr(currentGiB))
			share.Tags = tags
			shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)

			resp, err := d.ControllerExpandVolume(ctx, &csi.ControllerExpandVolumeRequest{
				VolumeId:      handle + "#pvc-1234",
				CapacityRange: &csi.CapacityRange{RequiredBytes: 40 * gib},
			})
			gomega.Expect(resp).To(gomega.BeNil())
			gomega.Expect(status.Code(err)).To(gomega.Equal(codes.NotFound))
		},
		ginkgo.Entry("replacement PVC tag", int32(32), map[string]*string{mfsVolumeNameTag: to.Ptr("pvc-other")}),
		ginkgo.Entry("tag value in another case", int32(32), map[string]*string{mfsVolumeNameTag: to.Ptr("PVC-1234")}),
		ginkgo.Entry("missing ownership tag", int32(32), nil),
		ginkgo.Entry("replacement PVC already larger than request", int32(64), map[string]*string{mfsVolumeNameTag: to.Ptr("pvc-other")}),
	)

	ginkgo.It("expands an owned handle when the ownership tag matches", func(ctx context.Context) {
		expectClient()
		share := shareOf(to.Ptr(int32(32)))
		share.Tags = map[string]*string{mfsVolumeNameTag: to.Ptr("pvc-1234")}
		gomock.InOrder(
			shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil),
			shareClient.EXPECT().Update(gomock.Any(), "other-rg", "pvc-1234", gomock.Any()).Return(shareOf(to.Ptr(int32(40))), nil),
		)

		resp, err := d.ControllerExpandVolume(ctx, &csi.ControllerExpandVolumeRequest{
			VolumeId:      handle + "#pvc-1234",
			CapacityRange: &csi.CapacityRange{RequiredBytes: 40 * gib},
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(resp.CapacityBytes).To(gomega.Equal(40 * gib))
	})
})

var _ = ginkgo.Describe("ControllerModifyVolume for Microsoft.FileShares", func() {
	// The handle has another subscription and resource group than the cloud config.
	const handle = "/subscriptions/other-sub/resourceGroups/other-rg/providers/Microsoft.FileShares/fileShares/pvc-1234"
	// Most times are far in the future, so that the tests do not depend on the clock. The first time has an offset, and the
	// errors show it in UTC. The last two times are one hour from now, to test the limit of the window.
	future1 := time.Date(2099, 1, 2, 5, 4, 5, 0, time.FixedZone("UTC+2", 2*60*60))
	future2 := time.Date(2099, 1, 3, 4, 5, 6, 0, time.UTC)
	justPast := time.Now().Add(-time.Hour)
	soon := time.Now().Add(time.Hour).UTC().Truncate(time.Second)
	notFound := newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found.")
	// The errors of live decreases that are too soon. A failed long-running operation has the HTTP status of the status poll.
	iopsTooSoon := newTestARMError(http.StatusOK, "-2134347744", "File Share property ProvisionedOpsPerSec cannot be downgraded at this time. Please, consult with NextAllowedProvisionedIopsDowngradeTime.")
	bandwidthTooSoon := newTestARMError(http.StatusOK, "-2134347744", "File Share property ProvisionedThroughputMiBPerSec cannot be downgraded at this time. Please, consult with NextAllowedProvisionedThroughputDowngradeTime.")
	const (
		iopsTooSoonMessage      = "File Share property ProvisionedOpsPerSec cannot be downgraded at this time. Please, consult with NextAllowedProvisionedIopsDowngradeTime. File share " + handle + ". "
		bandwidthTooSoonMessage = "File Share property ProvisionedThroughputMiBPerSec cannot be downgraded at this time. Please, consult with NextAllowedProvisionedThroughputDowngradeTime. File share " + handle + ". "
		noTime                  = "Try again after the next allowed time."
	)

	var ctrl *gomock.Controller
	var d *Driver
	var computeClientFactory *mock_azclient.MockClientFactory
	var shareClient *mock_filesharesrpclient.MockInterface

	// expectClient expects one request for the client of the subscription in the handle.
	expectClient := func() {
		computeClientFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(shareClient, nil)
	}
	// valuesUpdate is the whole update that the driver sends. It has only the values that the request sets.
	valuesUpdate := func(iops, bandwidth *int32) armfileshares.FileShareUpdate {
		return armfileshares.FileShareUpdate{Properties: &armfileshares.FileShareUpdateProperties{
			ProvisionedIOPerSec:            iops,
			ProvisionedThroughputMiBPerSec: bandwidth,
		}}
	}
	shareWith := func(iops, bandwidth *int32, iopsAt, bandwidthAt *time.Time) *armfileshares.FileShare {
		return &armfileshares.FileShare{Properties: &armfileshares.FileShareProperties{
			ProvisionedIOPerSec:                       iops,
			ProvisionedThroughputMiBPerSec:            bandwidth,
			ProvisionedIOPerSecNextAllowedDowngrade:   iopsAt,
			ProvisionedThroughputNextAllowedDowngrade: bandwidthAt,
		}}
	}
	modifyRequest := func(volumeID string, params map[string]string) *csi.ControllerModifyVolumeRequest {
		return &csi.ControllerModifyVolumeRequest{VolumeId: volumeID, MutableParameters: params}
	}

	ginkgo.BeforeEach(func() {
		ctrl = gomock.NewController(ginkgo.GinkgoT())
		shareClient = mock_filesharesrpclient.NewMockInterface(ctrl)
		computeClientFactory = mock_azclient.NewMockClientFactory(ctrl)
		d = NewFakeDriver()
		d.AddControllerServiceCapabilities([]csi.ControllerServiceCapability_RPC_Type{csi.ControllerServiceCapability_RPC_MODIFY_VOLUME})
		d.enableMicrosoftFileShares = true
		d.cloud = &storage.AccountRepo{ComputeClientFactory: computeClientFactory}
		d.cloud.SubscriptionID = "cloud-sub"
		d.cloud.ResourceGroup = "cloud-rg"
	})
	ginkgo.AfterEach(func() {
		ctrl.Finish()
	})

	// The mock that the update expects takes the whole body, and the mock has no read, so a call to it fails the test.
	ginkgo.DescribeTable("sends the values of the request and nothing else, and reads nothing",
		func(ctx context.Context, params map[string]string, expectedIops, expectedBandwidth *int32) {
			expectClient()
			shareClient.EXPECT().Update(gomock.Any(), "other-rg", "pvc-1234", valuesUpdate(expectedIops, expectedBandwidth)).Return(&armfileshares.FileShare{}, nil)

			resp, err := d.ControllerModifyVolume(ctx, modifyRequest(handle, params))
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(resp).To(gomega.Equal(&csi.ControllerModifyVolumeResponse{}))
		},
		ginkgo.Entry("only IOPS", map[string]string{"provisionedIOPS": "5000"}, to.Ptr(int32(5000)), nil),
		ginkgo.Entry("only bandwidth", map[string]string{"provisionedBandwidth": "200"}, nil, to.Ptr(int32(200))),
	)

	// The service names one property in its message, and the update fails as a whole. The error has the time at which every
	// property that the request lowers is allowed to decrease. The update comes before the read of the file share.
	ginkgo.DescribeTable("returns the time of the next decrease when a decrease is too soon",
		func(ctx context.Context, params map[string]string, updateErr error, share *armfileshares.FileShare, getErr error, expectedMessage string) {
			expectClient()
			gomock.InOrder(
				shareClient.EXPECT().Update(gomock.Any(), "other-rg", "pvc-1234", gomock.Any()).Return(nil, updateErr),
				shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, getErr),
			)

			_, err := d.ControllerModifyVolume(ctx, modifyRequest(handle, params))
			gomega.Expect(err).To(gomega.Equal(status.Error(codes.FailedPrecondition, expectedMessage)))
		},
		ginkgo.Entry("IOPS, with a later time for the throughput that the request does not set",
			map[string]string{"provisionedIOPS": "3500"}, iopsTooSoon,
			shareWith(to.Ptr(int32(4500)), to.Ptr(int32(250)), to.Ptr(future1), to.Ptr(future2)), nil,
			iopsTooSoonMessage+"Try again after 2099-01-02T03:04:05Z."),
		ginkgo.Entry("both, with the throughput later, and the service names the IOPS",
			map[string]string{"provisionedIOPS": "3500", "provisionedBandwidth": "150"}, iopsTooSoon,
			shareWith(to.Ptr(int32(4500)), to.Ptr(int32(250)), to.Ptr(future1), to.Ptr(future2)), nil,
			iopsTooSoonMessage+"Try again after 2099-01-03T04:05:06Z."),
		ginkgo.Entry("both, with the IOPS later",
			map[string]string{"provisionedIOPS": "3500", "provisionedBandwidth": "150"}, iopsTooSoon,
			shareWith(to.Ptr(int32(4500)), to.Ptr(int32(250)), to.Ptr(future2), to.Ptr(future1)), nil,
			iopsTooSoonMessage+"Try again after 2099-01-03T04:05:06Z."),
		// A raise of one value is not blocked, also when its time is later.
		ginkgo.Entry("an increase of the IOPS and a decrease of the throughput, and only the decrease counts",
			map[string]string{"provisionedIOPS": "5000", "provisionedBandwidth": "150"}, bandwidthTooSoon,
			shareWith(to.Ptr(int32(4500)), to.Ptr(int32(250)), to.Ptr(future2), to.Ptr(future1)), nil,
			bandwidthTooSoonMessage+"Try again after 2099-01-02T03:04:05Z."),
		// The file share cannot give a time, so the error is the one of the update, as the mapper makes it.
		ginkgo.Entry("the file share cannot be read",
			map[string]string{"provisionedIOPS": "3500"}, iopsTooSoon, nil, notFound,
			iopsTooSoonMessage+noTime),
		ginkgo.Entry("the file share has no times",
			map[string]string{"provisionedIOPS": "3500"}, iopsTooSoon,
			shareWith(to.Ptr(int32(4500)), to.Ptr(int32(250)), nil, nil), nil,
			iopsTooSoonMessage+noTime),
		ginkgo.Entry("the time ended one hour ago",
			map[string]string{"provisionedIOPS": "3500"}, iopsTooSoon,
			shareWith(to.Ptr(int32(4500)), to.Ptr(int32(250)), to.Ptr(justPast), nil), nil,
			iopsTooSoonMessage+noTime),
		ginkgo.Entry("the time ends in one hour",
			map[string]string{"provisionedIOPS": "3500"}, iopsTooSoon,
			shareWith(to.Ptr(int32(4500)), to.Ptr(int32(250)), to.Ptr(soon), nil), nil,
			iopsTooSoonMessage+"Try again after "+soon.Format(time.RFC3339)+"."),
		ginkgo.Entry("the request does not lower the value",
			map[string]string{"provisionedIOPS": "4500"}, iopsTooSoon,
			shareWith(to.Ptr(int32(4500)), to.Ptr(int32(250)), to.Ptr(future1), to.Ptr(future1)), nil,
			iopsTooSoonMessage+noTime),
		ginkgo.Entry("a time for a value that the request does not set",
			map[string]string{"provisionedIOPS": "3500"}, iopsTooSoon,
			shareWith(to.Ptr(int32(4500)), to.Ptr(int32(250)), nil, to.Ptr(future2)), nil,
			iopsTooSoonMessage+noTime),
	)

	// The mock has no read, so a call to it fails the test. The response body of a live test, for IOPS below the minimum.
	ginkgo.It("returns the mapped error for any other error of the update, and reads nothing", func(ctx context.Context) {
		expectClient()
		shareClient.EXPECT().Update(gomock.Any(), "other-rg", "pvc-1234", valuesUpdate(to.Ptr(int32(2000)), nil)).Return(nil,
			newTestARMError(http.StatusBadRequest, "-2134347775", "Resource property 'ProvisionedOpsPerSec' has invalid value. Details: Minimal value is 3000"))

		_, err := d.ControllerModifyVolume(ctx, modifyRequest(handle, map[string]string{"provisionedIOPS": "2000"}))
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.InvalidArgument,
			"Resource property 'ProvisionedOpsPerSec' has invalid value. Details: Minimal value is 3000. File share "+handle+".")))
	})

	// The mocks have no expectation, so a call to Azure fails the test. The driver has the capabilities to create, delete and
	// expand, so the test also shows which capability the driver checks.
	ginkgo.It("rejects a driver without the modify capability, and calls nothing", func(ctx context.Context) {
		d.Cap = []*csi.ControllerServiceCapability{
			{Type: &csi.ControllerServiceCapability_Rpc{Rpc: &csi.ControllerServiceCapability_RPC{Type: csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME}}},
			{Type: &csi.ControllerServiceCapability_Rpc{Rpc: &csi.ControllerServiceCapability_RPC{Type: csi.ControllerServiceCapability_RPC_EXPAND_VOLUME}}},
		}

		_, err := d.ControllerModifyVolume(ctx, modifyRequest(handle, map[string]string{"provisionedIOPS": "5000"}))
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.InvalidArgument, "MODIFY_VOLUME")))
	})

	// Classic returns success for a request with no mutable parameters, after it has parsed the handle.
	ginkgo.It("returns success for a request with no mutable parameters, and calls nothing", func(ctx context.Context) {
		resp, err := d.ControllerModifyVolume(ctx, modifyRequest(handle, nil))
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(resp).To(gomega.Equal(&csi.ControllerModifyVolumeResponse{}))
	})

	// The mocks have no expectation, so a call to Azure fails the test.
	ginkgo.It("returns InvalidArgument for a handle of this provider that is not a file share, and calls nothing", func(ctx context.Context) {
		_, err := d.ControllerModifyVolume(ctx, modifyRequest(handle+"#a#b", map[string]string{"provisionedIOPS": "5000"}))
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.InvalidArgument,
			"volume handle "+handle+"#a#b has a format that this driver version does not support: update the driver")))
	})

	// The mocks have no expectation, so a call to Azure fails the test.
	ginkgo.It("returns the error of the parameters as it is, and calls nothing", func(ctx context.Context) {
		_, err := d.ControllerModifyVolume(ctx, modifyRequest(handle, map[string]string{"provisionediops": "invalid"}))
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.InvalidArgument, "invalid provisionediops: invalid")))
	})

	ginkgo.It("stops before the file share when there is no client for the subscription", func(ctx context.Context) {
		computeClientFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(nil, errors.New("no client"))

		_, err := d.ControllerModifyVolume(ctx, modifyRequest(handle, map[string]string{"provisionedIOPS": "5000"}))
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.Internal, "failed to get file share client for subscription other-sub: no client")))
	})

	ginkgo.DescribeTable("returns NotFound when an owned handle does not match the share's ownership tag",
		func(ctx context.Context, tags map[string]*string) {
			expectClient()
			shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(&armfileshares.FileShare{Tags: tags}, nil)

			resp, err := d.ControllerModifyVolume(ctx, modifyRequest(handle+"#pvc-1234", map[string]string{"provisionedIOPS": "5000"}))
			gomega.Expect(resp).To(gomega.BeNil())
			gomega.Expect(status.Code(err)).To(gomega.Equal(codes.NotFound))
		},
		ginkgo.Entry("replacement PVC tag", map[string]*string{mfsVolumeNameTag: to.Ptr("pvc-other")}),
		ginkgo.Entry("tag value in another case", map[string]*string{mfsVolumeNameTag: to.Ptr("PVC-1234")}),
		ginkgo.Entry("missing ownership tag", nil),
	)

	ginkgo.It("returns mapped error and skips Update when pre-modify Get fails for an owned handle", func(ctx context.Context) {
		expectClient()
		shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").
			Return(nil, newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found."))

		_, err := d.ControllerModifyVolume(ctx, modifyRequest(handle+"#pvc-1234", map[string]string{"provisionedIOPS": "5000"}))
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.NotFound))
	})

	ginkgo.It("reads owner and updates when an owned handle matches the share's ownership tag", func(ctx context.Context) {
		expectClient()
		gomock.InOrder(
			shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(&armfileshares.FileShare{
				Tags: map[string]*string{mfsVolumeNameTag: to.Ptr("pvc-1234")},
			}, nil),
			shareClient.EXPECT().Update(gomock.Any(), "other-rg", "pvc-1234", gomock.Any()).Return(&armfileshares.FileShare{}, nil),
		)

		resp, err := d.ControllerModifyVolume(ctx, modifyRequest(handle+"#pvc-1234", map[string]string{"provisionedIOPS": "5000"}))
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(resp).To(gomega.Equal(&csi.ControllerModifyVolumeResponse{}))
	})
})

var _ = ginkgo.Describe("ValidateVolumeCapabilities for Microsoft.FileShares", func() {
	// The handle has another subscription and resource group than the cloud config.
	const handle = "/subscriptions/other-sub/resourceGroups/other-rg/providers/Microsoft.FileShares/fileShares/pvc-1234"
	const missingCapabilities = "Volume capabilities not provided"
	notFound := newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found.")
	// The mount fields are set, so that a response that builds new capabilities and drops them fails the test.
	mountCap := func(mode csi.VolumeCapability_AccessMode_Mode) *csi.VolumeCapability {
		return &csi.VolumeCapability{
			AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{FsType: "nfs", MountFlags: []string{"nconnect=4"}}},
			AccessMode: &csi.VolumeCapability_AccessMode{Mode: mode},
		}
	}
	blockCap := &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Block{Block: &csi.VolumeCapability_BlockVolume{}},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
	}
	// Each call makes new capabilities, so that a request and an expected response do not share them.
	supportedCaps := func() []*csi.VolumeCapability {
		return []*csi.VolumeCapability{
			mountCap(csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER),
			mountCap(csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER),
		}
	}

	var ctrl *gomock.Controller
	var d *Driver
	var computeClientFactory *mock_azclient.MockClientFactory
	var shareClient *mock_filesharesrpclient.MockInterface

	// expectClient expects one request for the client of the subscription in the handle.
	expectClient := func() {
		computeClientFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(shareClient, nil)
	}
	// expectRead expects the one read of the file share that the handle names.
	expectRead := func(share *armfileshares.FileShare, err error) {
		shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, err)
	}
	// validateRequest fills the fields that MFS does not use, so that a use of one of them fails the test. Classic uses the volume context and the secrets to find the account.
	validateRequest := func(volumeID string, caps []*csi.VolumeCapability) *csi.ValidateVolumeCapabilitiesRequest {
		return &csi.ValidateVolumeCapabilitiesRequest{
			VolumeId:           volumeID,
			VolumeCapabilities: caps,
			VolumeContext:      map[string]string{"shareName": "other"},
			Parameters:         map[string]string{"skuName": "Premium_LRS"},
			MutableParameters:  map[string]string{"provisionedIOPS": "5000"},
			Secrets:            map[string]string{"azurestorageaccountname": "other"},
		}
	}

	ginkgo.BeforeEach(func() {
		ctrl = gomock.NewController(ginkgo.GinkgoT())
		shareClient = mock_filesharesrpclient.NewMockInterface(ctrl)
		computeClientFactory = mock_azclient.NewMockClientFactory(ctrl)
		d = NewFakeDriver()
		d.enableMicrosoftFileShares = true
		d.cloud = &storage.AccountRepo{ComputeClientFactory: computeClientFactory}
		d.cloud.SubscriptionID = "cloud-sub"
		d.cloud.ResourceGroup = "cloud-rg"
	})
	ginkgo.AfterEach(func() {
		ctrl.Finish()
	})

	// The mock has the one read and no other call, so a call that the driver must not make fails the test. The response has
	// the capabilities of the request, and nothing of the volume context, the parameters or the mutable parameters. The
	// expected capabilities are made apart from the request, so a change of a capability in place fails the test.
	ginkgo.DescribeTable("confirms the requested capabilities of a file share that exists, whatever its state",
		func(ctx context.Context, share *armfileshares.FileShare) {
			expectClient()
			expectRead(share, nil)

			resp, err := d.ValidateVolumeCapabilities(ctx, validateRequest(handle, supportedCaps()))
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(resp).To(gomega.Equal(&csi.ValidateVolumeCapabilitiesResponse{
				Confirmed: &csi.ValidateVolumeCapabilitiesResponse_Confirmed{VolumeCapabilities: supportedCaps()},
			}))
		},
		ginkgo.Entry("a file share that is ready", &armfileshares.FileShare{Properties: &armfileshares.FileShareProperties{
			ProvisioningState: to.Ptr(armfileshares.FileShareProvisioningStateSucceeded),
		}}),
		ginkgo.Entry("a file share in the Failed state", &armfileshares.FileShare{Properties: &armfileshares.FileShareProperties{
			ProvisioningState: to.Ptr(armfileshares.FileShareProvisioningStateFailed),
		}}),
	)

	// The response confirms all the capabilities or none of them, and it gives the reason. The reasons are the ones of CreateVolume.
	// The mock expects the read, so a check of the capabilities before the read fails the test.
	ginkgo.DescribeTable("does not confirm any capability when one of them is not supported",
		func(ctx context.Context, caps []*csi.VolumeCapability, expectedMessage string) {
			expectClient()
			expectRead(&armfileshares.FileShare{}, nil)

			resp, err := d.ValidateVolumeCapabilities(ctx, validateRequest(handle, caps))
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(resp).To(gomega.Equal(&csi.ValidateVolumeCapabilitiesResponse{Message: expectedMessage}))
		},
		ginkgo.Entry("block access", []*csi.VolumeCapability{blockCap}, "driver does not support block volumes"),
		ginkgo.Entry("a capability that is supported, and then one that is not",
			[]*csi.VolumeCapability{mountCap(csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER), blockCap}, "driver does not support block volumes"),
	)

	ginkgo.It("returns the mapped error for an error of the read", func(ctx context.Context) {
		expectClient()
		expectRead(nil, notFound)

		_, err := d.ValidateVolumeCapabilities(ctx, validateRequest(handle, supportedCaps()))
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.NotFound, "The Resource was not found. File share "+handle+".")))
	})

	// Classic checks the list of capabilities before it parses the handle. The mocks have no expectation, so a call to Azure fails the test.
	ginkgo.DescribeTable("returns InvalidArgument for a request that is not valid, and calls nothing",
		func(ctx context.Context, volumeID string, caps []*csi.VolumeCapability, expectedMessage string) {
			_, err := d.ValidateVolumeCapabilities(ctx, validateRequest(volumeID, caps))
			gomega.Expect(err).To(gomega.Equal(status.Error(codes.InvalidArgument, expectedMessage)))
		},
		ginkgo.Entry("no capabilities", handle, []*csi.VolumeCapability(nil), missingCapabilities),
		ginkgo.Entry("a handle with an unsupported suffix for a later driver version", handle+"#a#b", supportedCaps(),
			"volume handle "+handle+"#a#b has a format that this driver version does not support: update the driver"),
	)

	ginkgo.It("stops before the file share when there is no client for the subscription", func(ctx context.Context) {
		computeClientFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(nil, errors.New("no client"))

		_, err := d.ValidateVolumeCapabilities(ctx, validateRequest(handle, supportedCaps()))
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.Internal, "failed to get file share client for subscription other-sub: no client")))
	})

	ginkgo.DescribeTable("returns NotFound when an owned handle does not match the share's ownership tag",
		func(ctx context.Context, tags map[string]*string) {
			expectClient()
			expectRead(&armfileshares.FileShare{Tags: tags}, nil)

			resp, err := d.ValidateVolumeCapabilities(ctx, validateRequest(handle+"#pvc-1234", supportedCaps()))
			gomega.Expect(resp).To(gomega.BeNil())
			gomega.Expect(status.Code(err)).To(gomega.Equal(codes.NotFound))
		},
		ginkgo.Entry("replacement PVC tag", map[string]*string{mfsVolumeNameTag: to.Ptr("pvc-other")}),
		ginkgo.Entry("tag value in another case", map[string]*string{mfsVolumeNameTag: to.Ptr("PVC-1234")}),
		ginkgo.Entry("missing ownership tag", nil),
	)

	ginkgo.It("confirms capabilities for an owned handle when the ownership tag matches", func(ctx context.Context) {
		expectClient()
		expectRead(&armfileshares.FileShare{Tags: map[string]*string{mfsVolumeNameTag: to.Ptr("pvc-1234")}}, nil)

		resp, err := d.ValidateVolumeCapabilities(ctx, validateRequest(handle+"#pvc-1234", supportedCaps()))
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(resp).To(gomega.Equal(&csi.ValidateVolumeCapabilitiesResponse{
			Confirmed: &csi.ValidateVolumeCapabilitiesResponse_Confirmed{VolumeCapabilities: supportedCaps()},
		}))
	})
})

var _ = ginkgo.Describe("CreateVolume for Microsoft.FileShares", func() {
	const volName = "pvc-1234"
	notFound := newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found.")
	volCaps := []*csi.VolumeCapability{{
		AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER},
	}}

	var ctrl *gomock.Controller
	var d *Driver
	var computeClientFactory *mock_azclient.MockClientFactory
	var networkClientFactory *mock_azclient.MockClientFactory
	var shareClient *mock_filesharesrpclient.MockInterface
	var subnetClient *mock_subnetclient.MockInterface
	var vnetClient *mock_virtualnetworkclient.MockInterface

	// expectNameUnlocked fails when a call left the lock of the volume name held, because a retry would then get Aborted.
	expectNameUnlocked := func() {
		gomega.Expect(d.volumeLocks.TryAcquire(volName)).To(gomega.BeTrue())
		d.volumeLocks.Release(volName)
	}

	ginkgo.BeforeEach(func() {
		ctrl = gomock.NewController(ginkgo.GinkgoT())
		shareClient = mock_filesharesrpclient.NewMockInterface(ctrl)
		subnetClient = mock_subnetclient.NewMockInterface(ctrl)
		vnetClient = mock_virtualnetworkclient.NewMockInterface(ctrl)
		computeClientFactory = mock_azclient.NewMockClientFactory(ctrl)
		networkClientFactory = mock_azclient.NewMockClientFactory(ctrl)
		networkClientFactory.EXPECT().GetSubnetClient().Return(subnetClient).AnyTimes()
		networkClientFactory.EXPECT().GetVirtualNetworkClient().Return(vnetClient).AnyTimes()
		d = NewFakeDriver()
		d.enableMicrosoftFileShares = true
		d.cloud = &storage.AccountRepo{ComputeClientFactory: computeClientFactory, NetworkClientFactory: networkClientFactory}
		d.cloud.SubscriptionID = "cloud-sub"
		d.cloud.ResourceGroup = "cloud-rg"
		d.cloud.Location = "eastus2"
		d.cloud.VnetName = "vnet"
		d.cloud.VnetResourceGroup = "vnet-rg"
	})
	ginkgo.AfterEach(func() {
		ctrl.Finish()
	})

	ginkgo.Describe("with a service endpoint", func() {
		const (
			// The file share name of an NFS volume has "pvcn" in place of "pvc", as in classic.
			shareName = "pvcn-1234"
			gib       = int64(1024 * 1024 * 1024)
		)
		// The subnet IDs have the subscription of the cloud config.
		subnets := []string{
			"/subscriptions/cloud-sub/resourceGroups/vnet-rg/providers/Microsoft.Network/virtualNetworks/vnet/subnets/aks",
			"/subscriptions/cloud-sub/resourceGroups/vnet-rg/providers/Microsoft.Network/virtualNetworks/vnet/subnets/gpu",
		}

		newRequest := func(name string, parameters map[string]string) *csi.CreateVolumeRequest {
			params := map[string]string{"resourceProvider": "Microsoft.FileShares", "subnetName": "aks,gpu"}
			for k, v := range parameters {
				params[k] = v
			}
			return &csi.CreateVolumeRequest{
				Name:               name,
				VolumeCapabilities: volCaps,
				Parameters:         params,
				CapacityRange:      &csi.CapacityRange{RequiredBytes: 5 * 1024 * 1024 * 1024},
			}
		}

		// expectClient expects the client of the subscription. expectSubnets expects one read of each subnet, which already
		// have the service endpoint, and no update.
		expectClient := func(subscriptionID string) {
			computeClientFactory.EXPECT().GetFileSharesRPClientForSub(subscriptionID).Return(shareClient, nil).AnyTimes()
		}
		expectSubnets := func() {
			for _, name := range []string{"aks", "gpu"} {
				subnetClient.EXPECT().Get(gomock.Any(), "vnet-rg", "vnet", name, gomock.Any()).Return(&armnetwork.Subnet{
					Name: to.Ptr(name),
					Properties: &armnetwork.SubnetPropertiesFormat{
						ServiceEndpoints: []*armnetwork.ServiceEndpointPropertiesFormat{{Service: to.Ptr("Microsoft.Storage")}},
					},
				}, nil).Times(1)
			}
		}
		// created is the file share that the PUT returns when it is done.
		created := func(sizeGiB int32) *armfileshares.FileShare {
			return &armfileshares.FileShare{Properties: &armfileshares.FileShareProperties{
				ProvisionedStorageGiB: to.Ptr(sizeGiB),
				HostName:              to.Ptr("fs-abc.z22.file.storage.azure.net"),
				MountName:             to.Ptr("mount1"),
			}}
		}

		// The file share is in another subscription and resource group than the cluster, and every other value of the request is set.
		// The volume attributes class overrides the IOPS with the key in another case, and the throughput with the same key.
		ginkgo.It("creates the file share and returns the volume", func(ctx context.Context) {
			expectClient("other-sub")
			expectSubnets()
			shareClient.EXPECT().Get(gomock.Any(), "other-rg", shareName).Return(nil, notFound)
			var body armfileshares.FileShare
			shareClient.EXPECT().CreateOrUpdate(gomock.Any(), "other-rg", shareName, gomock.Any()).DoAndReturn(
				func(_ context.Context, _, _ string, put armfileshares.FileShare) (*armfileshares.FileShare, error) {
					body = put
					return created(64), nil
				})
			req := newRequest(volName, map[string]string{
				"subscriptionID":              "other-sub",
				"resourceGroup":               "other-rg",
				"provisionedIops":             "1000",
				"provisionedBandwidth":        "100",
				"tags":                        "team=storage",
				"folderName":                  "/data/${pvc.metadata.name}/",
				"csi.storage.k8s.io/pvc/name": "claim",
			})
			req.MutableParameters = map[string]string{"provisionediops": "2000", "provisionedBandwidth": "150"}
			parameters, mutableParameters := maps.Clone(req.Parameters), maps.Clone(req.MutableParameters)

			resp, err := d.CreateVolume(ctx, req)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())

			gomega.Expect(withSortedSubnets(body)).To(gomega.Equal(armfileshares.FileShare{
				Location: to.Ptr("eastus2"),
				Tags: map[string]*string{
					"team":              to.Ptr("storage"),
					consts.CreatedByTag: to.Ptr("azure"),
					mfsVolumeNameTag:    to.Ptr(volName),
				},
				Properties: &armfileshares.FileShareProperties{
					MediaTier:                      to.Ptr(armfileshares.MediaTierSSD),
					Redundancy:                     to.Ptr(armfileshares.RedundancyLocal),
					Protocol:                       to.Ptr(armfileshares.ProtocolNFS),
					ProvisionedStorageGiB:          to.Ptr(int32(32)),
					ProvisionedIOPerSec:            to.Ptr(int32(2000)),
					ProvisionedThroughputMiBPerSec: to.Ptr(int32(150)),
					NfsProtocolProperties: &armfileshares.NfsProtocolProperties{
						EncryptionInTransitRequired: to.Ptr(armfileshares.EncryptionInTransitRequiredEnabled),
					},
					PublicAccessProperties: &armfileshares.PublicAccessProperties{AllowedSubnets: []*string{to.Ptr(subnets[0]), to.Ptr(subnets[1])}},
				},
			}))
			gomega.Expect(resp.Volume.VolumeId).To(gomega.Equal("/subscriptions/other-sub/resourceGroups/other-rg/providers/Microsoft.FileShares/fileShares/pvcn-1234#" + volName))
			// The size of the file share, and not the size of the request
			gomega.Expect(resp.Volume.CapacityBytes).To(gomega.Equal(64 * gib))
			gomega.Expect(resp.Volume.VolumeContext).To(gomega.Equal(map[string]string{
				"resourceProvider":            "Microsoft.FileShares",
				"subscriptionID":              "other-sub",
				"resourceGroup":               "other-rg",
				"subnetName":                  "aks,gpu",
				"provisionediops":             "2000",
				"provisionedBandwidth":        "150",
				"tags":                        "team=storage",
				"foldername":                  "data/claim",
				"csi.storage.k8s.io/pvc/name": "claim",
				"server":                      "fs-abc.z22.file.storage.azure.net",
				"sharename":                   "mount1",
				"storageaccount":              "fs-abc",
				"protocol":                    "nfs",
				"encryptintransit":            "true",
			}))
			// The call did not change the request, and it released the lock of the volume name.
			gomega.Expect(req.Parameters).To(gomega.Equal(parameters))
			gomega.Expect(req.MutableParameters).To(gomega.Equal(mutableParameters))
			expectNameUnlocked()
		})

		ginkgo.DescribeTable("creates a file share with the size of the request rounded up to a GiB",
			func(ctx context.Context, capacity *csi.CapacityRange, expectedGiB int32) {
				expectClient("cloud-sub")
				expectSubnets()
				shareClient.EXPECT().Get(gomock.Any(), "cloud-rg", shareName).Return(nil, notFound)
				var size int32
				shareClient.EXPECT().CreateOrUpdate(gomock.Any(), "cloud-rg", shareName, gomock.Any()).DoAndReturn(
					func(_ context.Context, _, _ string, put armfileshares.FileShare) (*armfileshares.FileShare, error) {
						size = *put.Properties.ProvisionedStorageGiB
						return created(size), nil
					})
				req := newRequest(volName, nil)
				req.CapacityRange = capacity

				_, err := d.CreateVolume(ctx, req)
				gomega.Expect(err).NotTo(gomega.HaveOccurred())
				gomega.Expect(size).To(gomega.Equal(expectedGiB))
			},
			ginkgo.Entry("no size gives the default", nil, int32(100)),
			ginkgo.Entry("a whole number of GiB", &csi.CapacityRange{RequiredBytes: 40 * gib}, int32(40)),
			ginkgo.Entry("one byte above a whole number of GiB", &csi.CapacityRange{RequiredBytes: 40*gib + 1}, int32(41)),
		)

		// The file share reports its size, and the response has it. A file share that reports none has the size of the
		// request, which is the minimum size of 32 GiB for a request of 5 GiB, and not 0 and not 5 GiB.
		ginkgo.It("returns the size of the request when the file share reports no size", func(ctx context.Context) {
			expectClient("cloud-sub")
			expectSubnets()
			shareClient.EXPECT().Get(gomock.Any(), "cloud-rg", shareName).Return(nil, notFound)
			noSize := created(0)
			noSize.Properties.ProvisionedStorageGiB = nil
			shareClient.EXPECT().CreateOrUpdate(gomock.Any(), "cloud-rg", shareName, gomock.Any()).Return(noSize, nil)

			resp, err := d.CreateVolume(ctx, newRequest(volName, nil))
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(resp.Volume.CapacityBytes).To(gomega.Equal(32 * gib))
		})

		// A failure after the file share exists leaves the share for retry/reconciliation (P1 #2).
		ginkgo.DescribeTable("fails when the file share has no host name or mount name, without deleting the share",
			func(ctx context.Context, modify func(*armfileshares.FileShareProperties), parameters map[string]string, name string) {
				expectClient("cloud-sub")
				expectSubnets()
				shareClient.EXPECT().Get(gomock.Any(), "cloud-rg", name).Return(nil, notFound)
				done := created(32)
				modify(done.Properties)
				shareClient.EXPECT().CreateOrUpdate(gomock.Any(), "cloud-rg", name, gomock.Any()).Return(done, nil)

				_, err := d.CreateVolume(ctx, newRequest(volName, parameters))
				gomega.Expect(err).To(gomega.Equal(status.Error(codes.Internal,
					"file share /subscriptions/cloud-sub/resourceGroups/cloud-rg/providers/Microsoft.FileShares/fileShares/"+name+" has no hostName or mountName")))
				expectNameUnlocked()
			},
			ginkgo.Entry("no host name", func(properties *armfileshares.FileShareProperties) { properties.HostName = nil }, nil, shareName),
			ginkgo.Entry("no mount name", func(properties *armfileshares.FileShareProperties) { properties.MountName = to.Ptr("") }, nil, shareName),
			ginkgo.Entry("no host name, and the StorageClass sets the name", func(properties *armfileshares.FileShareProperties) { properties.HostName = nil },
				map[string]string{"shareName": "my-share"}, "my-share"),
		)

		// The mocks have no expectation, so a call to Azure fails the test. When the lock of the volume name is held, a
		// check after the lock would return Aborted.
		ginkgo.DescribeTable("rejects a content source before it takes the lock, and creates nothing",
			func(ctx context.Context, source *csi.VolumeContentSource, lockHeld bool) {
				if lockHeld {
					gomega.Expect(d.volumeLocks.TryAcquire(volName)).To(gomega.BeTrue())
					defer d.volumeLocks.Release(volName)
				}
				req := newRequest(volName, nil)
				req.VolumeContentSource = source

				_, err := d.CreateVolume(ctx, req)
				gomega.Expect(err).To(gomega.Equal(status.Error(codes.InvalidArgument,
					"restore from a snapshot and volume clone are not supported for Microsoft.FileShares volumes yet: create an empty volume and copy the data from a pod that mounts both volumes")))
			},
			ginkgo.Entry("a volume clone", &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: "vol"}}}, false),
			ginkgo.Entry("a snapshot, with the name lock held", &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Snapshot{Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: "snap"}}}, true),
		)

		ginkgo.It("stops before the file share when the service endpoint cannot be set", func(ctx context.Context) {
			subnetClient.EXPECT().Get(gomock.Any(), "vnet-rg", "vnet", "aks", gomock.Any()).Return(nil, errors.New("the subnet does not exist"))

			_, err := d.CreateVolume(ctx, newRequest(volName, map[string]string{"subnetName": "aks"}))
			gomega.Expect(err).To(gomega.Equal(status.Error(codes.Internal,
				"update service endpoints failed with error: failed to get the subnet aks under rg vnet-rg vnet vnet: the subnet does not exist")))
			expectNameUnlocked()
		})

		// The chart lets the controller start with no cloud config, and then the driver has no network client factory.
		// A panic would stop the controller, so the second call shows that the driver still serves.
		ginkgo.It("returns an error, and keeps serving, when the driver has no network client factory", func(ctx context.Context) {
			d.cloud.NetworkClientFactory = nil

			for range 2 {
				_, err := d.CreateVolume(ctx, newRequest(volName, nil))
				gomega.Expect(err).To(gomega.Equal(status.Error(codes.Internal,
					"update service endpoints failed with error: NetworkClientFactory is nil, check the cloud config of the driver")))
				expectNameUnlocked()
			}
		})

		ginkgo.It("stops before the file share when there is no client for the subscription", func(ctx context.Context) {
			expectSubnets()
			computeClientFactory.EXPECT().GetFileSharesRPClientForSub("cloud-sub").Return(nil, errors.New("no client"))

			_, err := d.CreateVolume(ctx, newRequest(volName, nil))
			gomega.Expect(err).To(gomega.Equal(status.Error(codes.Internal, "failed to get file share client for subscription cloud-sub: no client")))
			expectNameUnlocked()
		})

		ginkgo.It("returns Aborted while another call creates the same volume", func(ctx context.Context) {
			gomega.Expect(d.volumeLocks.TryAcquire(volName)).To(gomega.BeTrue())
			defer d.volumeLocks.Release(volName)

			_, err := d.CreateVolume(ctx, newRequest(volName, nil))
			gomega.Expect(err).To(gomega.Equal(status.Errorf(codes.Aborted, volumeOperationAlreadyExistsFmt, volName)))
		})

		// The key is a literal, so that a lock on the volume name, or a key that is not lower case, fails the test. The
		// mocks run while the call holds the lock, so a call that takes the lock after the read, or releases it before the
		// PUT, fails the test. TryAcquire takes a lock that is free, so the check releases it again.
		ginkgo.It("holds the lock of the file share ID from the read to the PUT, and releases it afterwards", func(ctx context.Context) {
			const lockKey = "/subscriptions/cloud-sub/resourcegroups/cloud-rg/providers/microsoft.fileshares/fileshares/pvcn-1234"
			held := func() bool {
				if d.volumeLocks.TryAcquire(lockKey) {
					d.volumeLocks.Release(lockKey)
					return false
				}
				return true
			}
			expectClient("cloud-sub")
			expectSubnets()
			heldAtRead, heldAtPut := false, false
			gomock.InOrder(
				shareClient.EXPECT().Get(gomock.Any(), "cloud-rg", shareName).DoAndReturn(
					func(context.Context, string, string) (*armfileshares.FileShare, error) {
						heldAtRead = held()
						return nil, notFound
					}),
				shareClient.EXPECT().CreateOrUpdate(gomock.Any(), "cloud-rg", shareName, gomock.Any()).DoAndReturn(
					func(context.Context, string, string, armfileshares.FileShare) (*armfileshares.FileShare, error) {
						heldAtPut = held()
						return created(32), nil
					}),
			)

			_, err := d.CreateVolume(ctx, newRequest(volName, nil))
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(heldAtRead).To(gomega.BeTrue())
			gomega.Expect(heldAtPut).To(gomega.BeTrue())
			gomega.Expect(held()).To(gomega.BeFalse())
		})

		// Two volumes with the same fixed shareName have different names. The second returns Aborted at once, with no call
		// to Azure, and the lock of its volume name is free for the retry. A DeleteVolume and a CreateSnapshot of the file
		// share take the same lock, so they exclude the create in the same way.
		ginkgo.It("returns Aborted while another call holds the lock of the same file share", func(ctx context.Context) {
			const otherName = "pvc-5678"
			const lockKey = "/subscriptions/cloud-sub/resourcegroups/cloud-rg/providers/microsoft.fileshares/fileshares/my-share"
			gomega.Expect(d.volumeLocks.TryAcquire(lockKey)).To(gomega.BeTrue())
			defer d.volumeLocks.Release(lockKey)

			_, err := d.CreateVolume(ctx, newRequest(otherName, map[string]string{"shareName": "my-share"}))
			gomega.Expect(err).To(gomega.Equal(status.Errorf(codes.Aborted, volumeOperationAlreadyExistsFmt,
				"/subscriptions/cloud-sub/resourceGroups/cloud-rg/providers/Microsoft.FileShares/fileShares/my-share")))
			gomega.Expect(d.volumeLocks.TryAcquire(otherName)).To(gomega.BeTrue())
			d.volumeLocks.Release(otherName)
		})

		ginkgo.DescribeTable("rejects a request that has no valid name or capability",
			func(ctx context.Context, modify func(d *Driver, req *csi.CreateVolumeRequest), expected error) {
				req := newRequest(volName, nil)
				modify(d, req)

				_, err := d.CreateVolume(ctx, req)
				gomega.Expect(err).To(gomega.Equal(expected))
			},
			ginkgo.Entry("no name", func(_ *Driver, req *csi.CreateVolumeRequest) {
				req.Name = ""
			}, status.Error(codes.InvalidArgument, "CreateVolume Name must be provided")),
			ginkgo.Entry("name containing #", func(_ *Driver, req *csi.CreateVolumeRequest) {
				req.Name = "pvc#1"
			}, status.Error(codes.InvalidArgument, `CreateVolume Name "pvc#1" must not contain '#'`)),
			ginkgo.Entry("no volume capabilities", func(_ *Driver, req *csi.CreateVolumeRequest) {
				req.VolumeCapabilities = nil
			}, status.Error(codes.InvalidArgument, "CreateVolume Volume capabilities not valid: CreateVolume Volume capabilities must be provided")),
			ginkgo.Entry("a block volume", func(_ *Driver, req *csi.CreateVolumeRequest) {
				req.VolumeCapabilities = []*csi.VolumeCapability{{
					AccessType: &csi.VolumeCapability_Block{Block: &csi.VolumeCapability_BlockVolume{}},
					AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER},
				}}
			}, status.Error(codes.InvalidArgument, "CreateVolume Volume capabilities not valid: driver does not support block volumes")),
			ginkgo.Entry("a driver without the create and delete capability", func(d *Driver, _ *csi.CreateVolumeRequest) {
				d.Cap = []*csi.ControllerServiceCapability{}
			}, status.Errorf(codes.InvalidArgument, "CREATE_DELETE_VOLUME")),
		)

		// Regression for P1 #4: VolumeAttributesClass must only allow provisionedIOPS and provisionedBandwidth,
		// rejected before acquiring locks (volumeLocks pre-held) or calling Azure (strict mocks have no expectations).
		ginkgo.DescribeTable("rejects disallowed MutableParameters before taking the lock",
			func(ctx context.Context, scParams, mutableParams map[string]string, expectedKey string) {
				gomega.Expect(d.volumeLocks.TryAcquire(volName)).To(gomega.BeTrue())
				defer d.volumeLocks.Release(volName)

				req := newRequest(volName, scParams)
				req.MutableParameters = mutableParams
				_, err := d.CreateVolume(ctx, req)
				gomega.Expect(err).To(gomega.Equal(status.Errorf(codes.InvalidArgument,
					"mutable parameter %q is not supported for Microsoft.FileShares: only provisionedIOPS and provisionedBandwidth are mutable", expectedKey)))
			},
			ginkgo.Entry("publicNetworkAccess override of StorageClass",
				map[string]string{"publicNetworkAccess": "Disabled"}, map[string]string{"publicNetworkAccess": "Enabled"}, "publicNetworkAccess"),
			ginkgo.Entry("encryptInTransit", nil, map[string]string{"encryptInTransit": "false"}, "encryptInTransit"),
			ginkgo.Entry("rootSquashType", nil, map[string]string{"rootSquashType": "NoRootSquash"}, "rootSquashType"),
			ginkgo.Entry("shareName", nil, map[string]string{"shareName": "other"}, "shareName"),
			ginkgo.Entry("mixed-case disallowed key", nil, map[string]string{"PUBLICNETWORKACCESS": "Enabled"}, "PUBLICNETWORKACCESS"),
			ginkgo.Entry("disallowed key with empty value", nil, map[string]string{"publicNetworkAccess": ""}, "publicNetworkAccess"),
			ginkgo.Entry("whitespace-padded allowed key", nil, map[string]string{" provisionedIOPS": "4000"}, " provisionedIOPS"),
			ginkgo.Entry("unknown key", nil, map[string]string{"unsupportedParam": "1"}, "unsupportedParam"),
			ginkgo.Entry("allowed and disallowed keys mixed", nil, map[string]string{"provisionedIOPS": "4000", "encryptInTransit": "false"}, "encryptInTransit"),
		)

		ginkgo.It("reports disallowed MutableParameters deterministically across sorted keys", func(ctx context.Context) {
			req := newRequest(volName, nil)
			req.MutableParameters = map[string]string{"shareName": "x", "encryptInTransit": "false"}
			_, firstErr := d.CreateVolume(ctx, req)
			gomega.Expect(status.Code(firstErr)).To(gomega.Equal(codes.InvalidArgument))
			gomega.Expect(status.Convert(firstErr).Message()).To(gomega.ContainSubstring("encryptInTransit"))
			for range 20 {
				_, err := d.CreateVolume(ctx, req)
				gomega.Expect(err).To(gomega.Equal(firstErr))
			}
		})

		ginkgo.It("accepts uppercase allowed MutableParameters", func(ctx context.Context) {
			expectClient("cloud-sub")
			expectSubnets()
			shareClient.EXPECT().Get(gomock.Any(), "cloud-rg", shareName).Return(nil, notFound)
			var body armfileshares.FileShare
			shareClient.EXPECT().CreateOrUpdate(gomock.Any(), "cloud-rg", shareName, gomock.Any()).DoAndReturn(
				func(_ context.Context, _, _ string, put armfileshares.FileShare) (*armfileshares.FileShare, error) {
					body = put
					return created(32), nil
				})
			req := newRequest(volName, nil)
			req.MutableParameters = map[string]string{"PROVISIONEDIOPS": "4000", "PROVISIONEDBANDWIDTH": "200"}

			_, err := d.CreateVolume(ctx, req)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(ptr.Deref(body.Properties.ProvisionedIOPerSec, 0)).To(gomega.Equal(int32(4000)))
			gomega.Expect(ptr.Deref(body.Properties.ProvisionedThroughputMiBPerSec, 0)).To(gomega.Equal(int32(200)))
		})
	})

	ginkgo.Describe("with a private endpoint", func() {
		const (
			generatedName = "pvcn-1234"
			fixedName     = "my-share"
			zoneName      = "privatelink.file.core.windows.net"
			linkName      = "vnet-vnetlink"
			otherTarget   = "/subscriptions/cloud-sub/resourceGroups/cloud-rg/providers/Microsoft.Storage/storageAccounts/other"
		)
		forbidden := newTestARMError(http.StatusForbidden, "AuthorizationFailed", "The client does not have authorization to perform the action.")

		var zoneClient *mock_privatezoneclient.MockInterface
		var linkClient *mock_virtualnetworklinkclient.MockInterface
		var endpointClient *mock_privateendpointclient.MockInterface
		var groupClient *mock_privatednszonegroupclient.MockInterface

		// The VNet, its resource group, and the location come from the cloud config. The request names the one subnet of the
		// private endpoint.
		newRequest := func(parameters map[string]string) *csi.CreateVolumeRequest {
			params := map[string]string{"resourceProvider": "Microsoft.FileShares", "networkEndpointType": "privateEndpoint", "subnetName": "aks"}
			for k, v := range parameters {
				params[k] = v
			}
			return &csi.CreateVolumeRequest{
				Name:               volName,
				VolumeCapabilities: volCaps,
				Parameters:         params,
				CapacityRange:      &csi.CapacityRange{RequiredBytes: 5 * 1024 * 1024 * 1024},
			}
		}
		shareID := func(name string) string {
			return MFSVolumeID{SubscriptionID: "cloud-sub", ResourceGroup: "cloud-rg", Name: name}.String()
		}
		// endpointOf is the name of the private endpoint of a file share, for a generated name or a name of the StorageClass.
		// The names are written out, and the hash of the name of the StorageClass was computed apart from the driver: the
		// first 16 hexadecimal characters of the SHA-256 of the lowercase file share ID.
		endpointNames := map[string]string{generatedName: "pvcn-1234-pe", fixedName: "my-share-046c75716590cb0f-pe"}
		endpointOf := func(name string) string {
			return endpointNames[name]
		}
		ownedEndpoint := func(name string) *armnetwork.PrivateEndpoint {
			return &armnetwork.PrivateEndpoint{
				Tags: map[string]*string{consts.CreatedByTag: to.Ptr("azure"), mfsVolumeNameTag: to.Ptr(volName)},
				Properties: &armnetwork.PrivateEndpointProperties{
					ProvisioningState: to.Ptr(armnetwork.ProvisioningStateSucceeded),
					PrivateLinkServiceConnections: []*armnetwork.PrivateLinkServiceConnection{
						{Properties: &armnetwork.PrivateLinkServiceConnectionProperties{PrivateLinkServiceID: to.Ptr(shareID(name))}},
					},
				},
			}
		}
		// created is the file share that the PUT returns, and existing is the file share that a later read returns: ready,
		// owned by the volume, and with a connection to its private endpoint when there is one.
		created := func() *armfileshares.FileShare {
			return &armfileshares.FileShare{Properties: &armfileshares.FileShareProperties{
				ProvisionedStorageGiB: to.Ptr(int32(32)),
				HostName:              to.Ptr("fs-abc.z22.file.storage.azure.net"),
				MountName:             to.Ptr("mount1"),
			}}
		}
		existing := func(name string, connected bool) *armfileshares.FileShare {
			share := created()
			share.Tags = map[string]*string{consts.CreatedByTag: to.Ptr("azure"), mfsVolumeNameTag: to.Ptr(volName)}
			share.Properties.MediaTier = to.Ptr(armfileshares.MediaTierSSD)
			share.Properties.Redundancy = to.Ptr(armfileshares.RedundancyLocal)
			share.Properties.Protocol = to.Ptr(armfileshares.ProtocolNFS)
			share.Properties.ProvisioningState = to.Ptr(armfileshares.FileShareProvisioningStateSucceeded)
			share.Properties.NfsProtocolProperties = &armfileshares.NfsProtocolProperties{EncryptionInTransitRequired: to.Ptr(armfileshares.EncryptionInTransitRequiredEnabled)}
			if connected {
				endpointID := "/subscriptions/cloud-sub/resourceGroups/vnet-rg/providers/Microsoft.Network/privateEndpoints/" + endpointOf(name)
				share.Properties.PrivateEndpointConnections = []*armfileshares.PrivateEndpointConnection{
					{Properties: &armfileshares.PrivateEndpointConnectionProperties{PrivateEndpoint: &armfileshares.PrivateEndpoint{ID: to.Ptr(endpointID)}}},
				}
			}
			return share
		}
		matchingLink := &armprivatedns.VirtualNetworkLink{
			Properties: &armprivatedns.VirtualNetworkLinkProperties{
				VirtualNetwork: &armprivatedns.SubResource{
					ID: to.Ptr("/subscriptions/cloud-sub/resourceGroups/vnet-rg/providers/Microsoft.Network/virtualNetworks/vnet"),
				},
			},
		}
		// expectDNSExists expects the private DNS zone and the VNet link to exist, and to be read once for each call of
		// CreateVolume. There is no expectation for a delete of either, so a delete fails the test.
		expectDNSExists := func(calls int) {
			zoneClient.EXPECT().Get(gomock.Any(), "vnet-rg", zoneName).Return(&armprivatedns.PrivateZone{}, nil).Times(calls)
			linkClient.EXPECT().Get(gomock.Any(), "vnet-rg", zoneName, linkName).Return(matchingLink, nil).Times(calls)
		}
		// expectSubnet expects the subnet of the private endpoint to be read the given number of times: once for each call
		// that creates the private endpoint. The VNet of the cloud config is not read, because the cloud config has the
		// location. The subnet sets its policies, so it is not written. The mock has no expectation for a VNet read, a list,
		// or an update, so a read of the VNet or a service endpoint step fails the test.
		expectSubnet := func(reads int) {
			subnetClient.EXPECT().Get(gomock.Any(), "vnet-rg", "vnet", "aks", gomock.Any()).Return(&armnetwork.Subnet{
				Name:       to.Ptr("aks"),
				Properties: &armnetwork.SubnetPropertiesFormat{PrivateEndpointNetworkPolicies: to.Ptr(armnetwork.VirtualNetworkPrivateEndpointNetworkPoliciesDisabled)},
			}, nil).Times(reads)
		}
		ginkgo.BeforeEach(func() {
			zoneClient = mock_privatezoneclient.NewMockInterface(ctrl)
			linkClient = mock_virtualnetworklinkclient.NewMockInterface(ctrl)
			endpointClient = mock_privateendpointclient.NewMockInterface(ctrl)
			groupClient = mock_privatednszonegroupclient.NewMockInterface(ctrl)
			computeClientFactory.EXPECT().GetFileSharesRPClientForSub("cloud-sub").Return(shareClient, nil).AnyTimes()
			networkClientFactory.EXPECT().GetPrivateZoneClient().Return(zoneClient).AnyTimes()
			networkClientFactory.EXPECT().GetVirtualNetworkLinkClient().Return(linkClient).AnyTimes()
			networkClientFactory.EXPECT().GetPrivateEndpointClient().Return(endpointClient).AnyTimes()
			networkClientFactory.EXPECT().GetPrivateDNSZoneGroupClient().Return(groupClient).AnyTimes()
		})

		// The private DNS zone and the VNet link come first, and then the file share, and then the private endpoint and
		// its DNS zone group. The subnet client has no update, so the request makes no service endpoint call.
		ginkgo.It("creates the zone and the link, then the file share, then the private endpoint and its DNS zone group", func(ctx context.Context) {
			expectSubnet(1)
			var body armfileshares.FileShare
			var endpointBody armnetwork.PrivateEndpoint
			gomock.InOrder(
				zoneClient.EXPECT().Get(gomock.Any(), "vnet-rg", zoneName).Return(nil, notFound),
				zoneClient.EXPECT().Create(gomock.Any(), "vnet-rg", zoneName, gomock.Any()).Return(nil, nil),
				linkClient.EXPECT().Get(gomock.Any(), "vnet-rg", zoneName, linkName).Return(nil, notFound),
				linkClient.EXPECT().Create(gomock.Any(), "vnet-rg", zoneName, linkName, gomock.Any()).Return(nil, nil),
				shareClient.EXPECT().Get(gomock.Any(), "cloud-rg", generatedName).Return(nil, notFound),
				shareClient.EXPECT().CreateOrUpdate(gomock.Any(), "cloud-rg", generatedName, gomock.Any()).DoAndReturn(
					func(_ context.Context, _, _ string, put armfileshares.FileShare) (*armfileshares.FileShare, error) {
						body = put
						return created(), nil
					}),
				endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", "pvcn-1234-pe", nil).Return(nil, notFound),
				endpointClient.EXPECT().CreateOrUpdate(gomock.Any(), "vnet-rg", "pvcn-1234-pe", gomock.Any()).DoAndReturn(
					func(_ context.Context, _, _ string, put armnetwork.PrivateEndpoint) (*armnetwork.PrivateEndpoint, error) {
						endpointBody = put
						return nil, nil
					}),
				groupClient.EXPECT().CreateOrUpdate(gomock.Any(), "vnet-rg", "pvcn-1234-pe", "default", gomock.Any()).Return(nil, nil),
			)

			resp, err := d.CreateVolume(ctx, newRequest(map[string]string{"publicNetworkAccess": "Disabled"}))
			gomega.Expect(err).NotTo(gomega.HaveOccurred())

			gomega.Expect(resp.Volume.VolumeId).To(gomega.Equal(shareID(generatedName) + "#" + volName))
			// A private endpoint request has no allowed subnets. The file share is reached through the private endpoint, and
			// the request turns off the public network access.
			gomega.Expect(body.Properties.PublicAccessProperties).To(gomega.BeNil())
			gomega.Expect(ptr.Deref(body.Properties.PublicNetworkAccess, "")).To(gomega.Equal(armfileshares.PublicNetworkAccessDisabled))
			// The private endpoint connects to the file share that this call created and carries its owner tag.
			gomega.Expect(endpointBody.Tags).To(gomega.Equal(map[string]*string{
				consts.CreatedByTag: to.Ptr("azure"),
				mfsVolumeNameTag:    to.Ptr(volName),
			}))
			gomega.Expect(endpointBody.Properties.PrivateLinkServiceConnections).To(gomega.HaveLen(1))
			gomega.Expect(ptr.Deref(endpointBody.Properties.PrivateLinkServiceConnections[0].Properties.PrivateLinkServiceID, "")).To(gomega.Equal(shareID(generatedName)))
			gomega.Expect(resp.Volume.VolumeContext["server"]).To(gomega.Equal("fs-abc.z22.file.storage.azure.net"))
			expectNameUnlocked()
		})

		// The file share is in another region than the cluster. The file share has the region of the StorageClass, and the
		// private endpoint has the region of the VNet, because Network rejects a private endpoint in another region than its VNet.
		ginkgo.It("puts the private endpoint in the region of the VNet when the file share is in another region", func(ctx context.Context) {
			expectDNSExists(1)
			expectSubnet(1)
			var body armfileshares.FileShare
			var endpointBody armnetwork.PrivateEndpoint
			gomock.InOrder(
				shareClient.EXPECT().Get(gomock.Any(), "cloud-rg", generatedName).Return(nil, notFound),
				shareClient.EXPECT().CreateOrUpdate(gomock.Any(), "cloud-rg", generatedName, gomock.Any()).DoAndReturn(
					func(_ context.Context, _, _ string, put armfileshares.FileShare) (*armfileshares.FileShare, error) {
						body = put
						return created(), nil
					}),
				endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", "pvcn-1234-pe", nil).Return(nil, notFound),
				endpointClient.EXPECT().CreateOrUpdate(gomock.Any(), "vnet-rg", "pvcn-1234-pe", gomock.Any()).DoAndReturn(
					func(_ context.Context, _, _ string, put armnetwork.PrivateEndpoint) (*armnetwork.PrivateEndpoint, error) {
						endpointBody = put
						return nil, nil
					}),
				groupClient.EXPECT().CreateOrUpdate(gomock.Any(), "vnet-rg", "pvcn-1234-pe", "default", gomock.Any()).Return(nil, nil),
			)

			_, err := d.CreateVolume(ctx, newRequest(map[string]string{"location": "centralus"}))
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(ptr.Deref(body.Location, "")).To(gomega.Equal("centralus"))
			gomega.Expect(ptr.Deref(endpointBody.Location, "")).To(gomega.Equal("eastus2"))
			expectNameUnlocked()
		})

		// The file share is billed, so a missing permission on the DNS resource group must fail the call before the PUT.
		// The mock of the file share client has no expectation, so a call to it fails the test.
		ginkgo.It("stops at the VNet link, before the file share", func(ctx context.Context) {
			zoneClient.EXPECT().Get(gomock.Any(), "vnet-rg", zoneName).Return(&armprivatedns.PrivateZone{}, nil)
			gomock.InOrder(
				linkClient.EXPECT().Get(gomock.Any(), "vnet-rg", zoneName, linkName).Return(nil, notFound),
				linkClient.EXPECT().Create(gomock.Any(), "vnet-rg", zoneName, linkName, gomock.Any()).Return(nil, forbidden),
				linkClient.EXPECT().Get(gomock.Any(), "vnet-rg", zoneName, linkName).Return(nil, notFound),
			)

			_, err := d.CreateVolume(ctx, newRequest(nil))
			gomega.Expect(err).To(gomega.Equal(status.Error(codes.PermissionDenied,
				"could not create virtual network link "+linkName+" of the private DNS zone "+zoneName+" in resource group vnet-rg: The client does not have authorization to perform the action. File share "+
					shareID(generatedName)+". "+permissionDeniedHint)))
			expectNameUnlocked()
		})

		ginkgo.It("stops with FailedPrecondition when an existing VNet link points to another VNet, before the file share", func(ctx context.Context) {
			zoneClient.EXPECT().Get(gomock.Any(), "vnet-rg", zoneName).Return(&armprivatedns.PrivateZone{}, nil)
			linkClient.EXPECT().Get(gomock.Any(), "vnet-rg", zoneName, linkName).Return(&armprivatedns.VirtualNetworkLink{
				Properties: &armprivatedns.VirtualNetworkLinkProperties{
					VirtualNetwork: &armprivatedns.SubResource{
						ID: to.Ptr("/subscriptions/cloud-sub/resourceGroups/other-rg/providers/Microsoft.Network/virtualNetworks/vnet"),
					},
				},
			}, nil)

			_, err := d.CreateVolume(ctx, newRequest(nil))
			gomega.Expect(status.Code(err)).To(gomega.Equal(codes.FailedPrecondition))
			gomega.Expect(status.Convert(err).Message()).To(gomega.ContainSubstring("other-rg"))
			gomega.Expect(status.Convert(err).Message()).To(gomega.ContainSubstring("vnetLinkName"))
			expectNameUnlocked()
		})

		// The check comes before any call to Azure, and the mocks have no expectation. It comes after the lock of the volume
		// name, as the other checks of the parameters do, and a request that finds the lock held gets Aborted and is retried.
		ginkgo.DescribeTable("rejects a subnet that a private endpoint cannot use, before any call",
			func(ctx context.Context, subnetName string, configured string, message string) {
				d.cloud.SubnetName = configured
				_, err := d.CreateVolume(ctx, newRequest(map[string]string{"subnetName": subnetName}))
				gomega.Expect(err).To(gomega.Equal(status.Error(codes.InvalidArgument, message)))
				expectNameUnlocked()
			},
			ginkgo.Entry("a list in the StorageClass", "aks,gpu", "",
				"subnetName(aks,gpu) can only contain one subnet for private endpoint: set subnetName in the StorageClass to the subnet of the private endpoint"),
			ginkgo.Entry("a list in the cloud config", "", "aks,gpu",
				"subnetName(aks,gpu) can only contain one subnet for private endpoint: set subnetName in the StorageClass to the subnet of the private endpoint"),
			ginkgo.Entry("no subnet", "", "", "a private endpoint needs a subnet: set subnetName in the StorageClass, or subnetName in the cloud config"),
			ginkgo.Entry("only spaces in the StorageClass", "  ", "aks",
				`subnetName("  ") cannot contain white space: set subnetName in the StorageClass, or in the cloud config, to the name of one subnet`),
		)

		// A request that finds the lock of the volume name held gets Aborted, and the sidecar retries it, as for every other
		// check of the parameters. The mocks have no expectation, so a call to Azure fails the test.
		ginkgo.It("returns Aborted for an invalid subnet while another call for the same volume name runs", func(ctx context.Context) {
			gomega.Expect(d.volumeLocks.TryAcquire(volName)).To(gomega.BeTrue())
			defer d.volumeLocks.Release(volName)

			_, err := d.CreateVolume(ctx, newRequest(map[string]string{"subnetName": "aks,gpu"}))
			gomega.Expect(status.Code(err)).To(gomega.Equal(codes.Aborted))
		})

		// An operation of an earlier attempt is still running on the file share, so the file share is not this call's. The
		// mocks have no PUT and no delete, and the private endpoint client has no call, so any of them fails the test.
		ginkgo.It("returns Aborted for a file share that is being provisioned, and does not clean it up", func(ctx context.Context) {
			expectDNSExists(1)
			share := existing(generatedName, false)
			share.Properties.ProvisioningState = to.Ptr(armfileshares.FileShareProvisioningStateProvisioning)
			shareClient.EXPECT().Get(gomock.Any(), "cloud-rg", generatedName).Return(share, nil)

			_, err := d.CreateVolume(ctx, newRequest(nil))
			gomega.Expect(err).To(gomega.Equal(status.Errorf(codes.Aborted, "file share %s is being provisioned", shareID(generatedName))))
			expectNameUnlocked()
		})

		// The private endpoint with the name connects to another resource, so the driver does not change it, and fails with
		// FailedPrecondition without deleting the file share.
		ginkgo.DescribeTable("does not change a private endpoint of another resource, and leaves the file share",
			func(ctx context.Context, parameters map[string]string, name string) {
				expectDNSExists(1)
				gomock.InOrder(
					shareClient.EXPECT().Get(gomock.Any(), "cloud-rg", name).Return(nil, notFound),
					shareClient.EXPECT().CreateOrUpdate(gomock.Any(), "cloud-rg", name, gomock.Any()).Return(created(), nil),
				)
				conflicting := ownedEndpoint(name)
				conflicting.Properties.PrivateLinkServiceConnections[0].Properties.PrivateLinkServiceID = to.Ptr(otherTarget)
				endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", endpointOf(name), nil).Return(conflicting, nil)

				_, err := d.CreateVolume(ctx, newRequest(parameters))
				gomega.Expect(status.Code(err)).To(gomega.Equal(codes.FailedPrecondition))
				gomega.Expect(status.Convert(err).Message()).To(gomega.Equal(
					"private endpoint " + endpointOf(name) + " in resource group vnet-rg connects to " + otherTarget + ", not to file share " + shareID(name) +
						": the driver did not change it, delete or rename that private endpoint"))
				expectNameUnlocked()
			},
			ginkgo.Entry("a generated name", nil, generatedName),
			ginkgo.Entry("a name of the StorageClass", map[string]string{"shareName": fixedName}, fixedName),
		)

		// networkFailure is the error of a step that failed with the forbidden error, for the file share of name.
		networkFailure := func(what, name string) error {
			return status.Error(codes.PermissionDenied, "could not create "+what+": The client does not have authorization to perform the action. File share "+shareID(name)+". "+permissionDeniedHint)
		}
		endpointFailure := func(name string) error {
			return networkFailure("private endpoint "+endpointOf(name)+" in resource group vnet-rg", name)
		}
		groupFailure := func(name string) error {
			return networkFailure("DNS zone group default of private endpoint "+endpointOf(name)+" in resource group vnet-rg", name)
		}

		// Each case fails once at the private endpoint or at its DNS zone group, and the same request is sent again. All the
		// calls of both attempts are in one ordered list across the clients, so a retry that writes a child before its
		// parent, or that does not read the zone, the link, or the subnet again, fails the test. The cleanup has no
		// expectation for a delete of the zone or the link, so a delete of either fails the test. The first attempt returns
		// the error of the step that failed, and not the error of the cleanup.
		dnsReads := func() []any {
			return []any{
				zoneClient.EXPECT().Get(gomock.Any(), "vnet-rg", zoneName).Return(&armprivatedns.PrivateZone{}, nil),
				linkClient.EXPECT().Get(gomock.Any(), "vnet-rg", zoneName, linkName).Return(matchingLink, nil),
			}
		}
		subnetRead := func() any {
			return subnetClient.EXPECT().Get(gomock.Any(), "vnet-rg", "vnet", "aks", gomock.Any()).Return(&armnetwork.Subnet{
				Name:       to.Ptr("aks"),
				Properties: &armnetwork.SubnetPropertiesFormat{PrivateEndpointNetworkPolicies: to.Ptr(armnetwork.VirtualNetworkPrivateEndpointNetworkPoliciesDisabled)},
			}, nil)
		}
		// newShare is an attempt that finds no file share: the zone and the link, the PUT of the file share, and the read of
		// the missing private endpoint and of the subnet that come before the PUT of the private endpoint.
		newShare := func(name string) []any {
			return append(dnsReads(),
				shareClient.EXPECT().Get(gomock.Any(), "cloud-rg", name).Return(nil, notFound),
				shareClient.EXPECT().CreateOrUpdate(gomock.Any(), "cloud-rg", name, gomock.Any()).Return(created(), nil),
				endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", endpointOf(name), nil).Return(nil, notFound),
				subnetRead(),
			)
		}
		// oldShare is an attempt that finds the file share, ready, with or without the connection to its private endpoint.
		oldShare := func(name string, connected bool) []any {
			return append(dnsReads(), shareClient.EXPECT().Get(gomock.Any(), "cloud-rg", name).Return(existing(name, connected), nil))
		}
		putEndpoint := func(name string, err error) any {
			return endpointClient.EXPECT().CreateOrUpdate(gomock.Any(), "vnet-rg", endpointOf(name), gomock.Any()).Return(nil, err)
		}
		putGroup := func(name string, err error) any {
			return groupClient.EXPECT().CreateOrUpdate(gomock.Any(), "vnet-rg", endpointOf(name), "default", gomock.Any()).Return(nil, err)
		}
		readEndpoint := func(name string, found *armnetwork.PrivateEndpoint) any {
			if found == nil {
				return endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", endpointOf(name), nil).Return(nil, notFound)
			}
			return endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", endpointOf(name), nil).Return(found, nil)
		}
		// finish sends the request twice, and expects the error of the first, and the volume from the second.
		finish := func(ctx, firstCtx context.Context, parameters map[string]string, name string, firstErr error) {
			_, err := d.CreateVolume(firstCtx, newRequest(parameters))
			gomega.Expect(err).To(gomega.Equal(firstErr))
			expectNameUnlocked()

			resp, err := d.CreateVolume(ctx, newRequest(parameters))
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(resp.Volume.VolumeId).To(gomega.Equal(shareID(name) + "#" + volName))
			expectNameUnlocked()
		}

		ginkgo.It("a generated name, and the private endpoint fails: no cleanup, and the retry finishes the network steps", func(ctx context.Context) {
			gomock.InOrder(slices.Concat(
				newShare(generatedName), []any{putEndpoint(generatedName, forbidden)},
				oldShare(generatedName, false), []any{readEndpoint(generatedName, nil), subnetRead(), putEndpoint(generatedName, nil), putGroup(generatedName, nil)},
			)...)

			finish(ctx, ctx, nil, generatedName, endpointFailure(generatedName))
		})

		ginkgo.It("a name of the StorageClass, and the private endpoint fails: no cleanup, and the retry finishes the network steps", func(ctx context.Context) {
			parameters := map[string]string{"shareName": fixedName}
			gomock.InOrder(slices.Concat(
				newShare(fixedName), []any{putEndpoint(fixedName, forbidden)},
				oldShare(fixedName, false), []any{readEndpoint(fixedName, nil), subnetRead(), putEndpoint(fixedName, nil), putGroup(fixedName, nil)},
			)...)

			finish(ctx, ctx, parameters, fixedName, endpointFailure(fixedName))
		})

		ginkgo.It("a name of the StorageClass, and the DNS zone group fails: no cleanup, and the retry writes the group", func(ctx context.Context) {
			parameters := map[string]string{"shareName": fixedName}
			gomock.InOrder(slices.Concat(
				newShare(fixedName), []any{putEndpoint(fixedName, nil), putGroup(fixedName, forbidden)},
				oldShare(fixedName, true), []any{readEndpoint(fixedName, ownedEndpoint(fixedName)), putGroup(fixedName, nil)},
			)...)

			finish(ctx, ctx, parameters, fixedName, groupFailure(fixedName))
		})

		ginkgo.It("a generated name, and the DNS zone group fails: no cleanup, and the retry writes the group", func(ctx context.Context) {
			gomock.InOrder(slices.Concat(
				newShare(generatedName), []any{putEndpoint(generatedName, nil), putGroup(generatedName, forbidden)},
				oldShare(generatedName, true), []any{readEndpoint(generatedName, ownedEndpoint(generatedName)), putGroup(generatedName, nil)},
			)...)

			finish(ctx, ctx, nil, generatedName, groupFailure(generatedName))
		})

		// The lock of the file share covers the network steps and is released on failure.
		ginkgo.It("a generated name, and the DNS zone group fails: the lock of the file share is held through the group PUT and released", func(ctx context.Context) {
			const lockKey = "/subscriptions/cloud-sub/resourcegroups/cloud-rg/providers/microsoft.fileshares/fileshares/pvcn-1234"
			held := func() bool {
				if d.volumeLocks.TryAcquire(lockKey) {
					d.volumeLocks.Release(lockKey)
					return false
				}
				return true
			}
			heldAtGroup := false
			failGroup := groupClient.EXPECT().CreateOrUpdate(gomock.Any(), "vnet-rg", endpointOf(generatedName), "default", gomock.Any()).DoAndReturn(
				func(context.Context, string, string, string, armnetwork.PrivateDNSZoneGroup) (*armnetwork.PrivateDNSZoneGroup, error) {
					heldAtGroup = held()
					return nil, forbidden
				})
			gomock.InOrder(slices.Concat(
				newShare(generatedName), []any{putEndpoint(generatedName, nil), failGroup},
			)...)

			_, err := d.CreateVolume(ctx, newRequest(nil))
			gomega.Expect(err).To(gomega.Equal(groupFailure(generatedName)))
			gomega.Expect(heldAtGroup).To(gomega.BeTrue())
			gomega.Expect(held()).To(gomega.BeFalse())
		})

		// The request is canceled while the DNS zone group is written. The provisioner sends the request again, and a PVC has
		// one file share, so the driver keeps the file share and the private endpoint, and the retry finds both. The mocks
		// have no delete, and no read for a cleanup, so a cleanup after the cancellation fails the test.
		ginkgo.It("a generated name, a canceled request, and the DNS zone group fails: no cleanup, and the retry uses what exists", func(ctx context.Context) {
			attemptCtx, cancelAttempt := context.WithCancel(ctx)
			defer cancelAttempt()
			cancelThenFail := groupClient.EXPECT().CreateOrUpdate(gomock.Any(), "vnet-rg", endpointOf(generatedName), "default", gomock.Any()).DoAndReturn(
				func(context.Context, string, string, string, armnetwork.PrivateDNSZoneGroup) (*armnetwork.PrivateDNSZoneGroup, error) {
					cancelAttempt()
					return nil, forbidden
				})
			gomock.InOrder(slices.Concat(
				newShare(generatedName), []any{putEndpoint(generatedName, nil), cancelThenFail},
				oldShare(generatedName, true), []any{readEndpoint(generatedName, ownedEndpoint(generatedName)), putGroup(generatedName, nil)},
			)...)

			finish(ctx, attemptCtx, nil, generatedName, groupFailure(generatedName))
		})

		// The provisioner can send the request of a volume again after the volume exists, for example when it lost the
		// response. A failure in that call must not delete the file share, because a pod can use the volume. The mocks have
		// no Delete expectation, so a delete fails the test.
		ginkgo.It("does not delete a volume that an earlier call returned, when the same request fails at the DNS zone group", func(ctx context.Context) {
			expectDNSExists(2)
			expectSubnet(1)
			endpoint := endpointOf(generatedName)
			gomock.InOrder(
				shareClient.EXPECT().Get(gomock.Any(), "cloud-rg", generatedName).Return(nil, notFound),
				shareClient.EXPECT().CreateOrUpdate(gomock.Any(), "cloud-rg", generatedName, gomock.Any()).Return(created(), nil),
				shareClient.EXPECT().Get(gomock.Any(), "cloud-rg", generatedName).Return(existing(generatedName, true), nil),
			)
			gomock.InOrder(
				endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", endpoint, nil).Return(nil, notFound),
				endpointClient.EXPECT().CreateOrUpdate(gomock.Any(), "vnet-rg", endpoint, gomock.Any()).Return(nil, nil),
				endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", endpoint, nil).Return(ownedEndpoint(generatedName), nil),
			)
			gomock.InOrder(
				groupClient.EXPECT().CreateOrUpdate(gomock.Any(), "vnet-rg", endpoint, "default", gomock.Any()).Return(nil, nil),
				groupClient.EXPECT().CreateOrUpdate(gomock.Any(), "vnet-rg", endpoint, "default", gomock.Any()).Return(nil, forbidden),
			)

			resp, err := d.CreateVolume(ctx, newRequest(nil))
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(resp.Volume.VolumeId).To(gomega.Equal(shareID(generatedName) + "#" + volName))

			_, err = d.CreateVolume(ctx, newRequest(nil))
			gomega.Expect(err).To(gomega.Equal(groupFailure(generatedName)))
			expectNameUnlocked()
		})

		// A file share can be in the Failed state after the driver returned it, for example after a failed delete. The
		// retry writes it again, and a failure after that must not delete it, because the driver cannot tell that no
		// earlier call returned it. The mocks have no Delete expectation and no read for a cleanup, so a cleanup fails
		// the test.
		ginkgo.It("does not delete a volume that an earlier call returned and that is Failed now, when the repair is followed by a failure at the DNS zone group", func(ctx context.Context) {
			expectDNSExists(2)
			expectSubnet(1)
			endpoint := endpointOf(generatedName)
			failed := existing(generatedName, true)
			failed.Properties.ProvisioningState = to.Ptr(armfileshares.FileShareProvisioningStateFailed)
			gomock.InOrder(
				shareClient.EXPECT().Get(gomock.Any(), "cloud-rg", generatedName).Return(nil, notFound),
				shareClient.EXPECT().CreateOrUpdate(gomock.Any(), "cloud-rg", generatedName, gomock.Any()).Return(created(), nil),
				shareClient.EXPECT().Get(gomock.Any(), "cloud-rg", generatedName).Return(failed, nil),
				shareClient.EXPECT().CreateOrUpdate(gomock.Any(), "cloud-rg", generatedName, gomock.Any()).Return(created(), nil),
			)
			gomock.InOrder(
				endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", endpoint, nil).Return(nil, notFound),
				endpointClient.EXPECT().CreateOrUpdate(gomock.Any(), "vnet-rg", endpoint, gomock.Any()).Return(nil, nil),
				endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", endpoint, nil).Return(ownedEndpoint(generatedName), nil),
			)
			gomock.InOrder(
				groupClient.EXPECT().CreateOrUpdate(gomock.Any(), "vnet-rg", endpoint, "default", gomock.Any()).Return(nil, nil),
				groupClient.EXPECT().CreateOrUpdate(gomock.Any(), "vnet-rg", endpoint, "default", gomock.Any()).Return(nil, forbidden),
			)

			resp, err := d.CreateVolume(ctx, newRequest(nil))
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(resp.Volume.VolumeId).To(gomega.Equal(shareID(generatedName) + "#" + volName))

			_, err = d.CreateVolume(ctx, newRequest(nil))
			gomega.Expect(err).To(gomega.Equal(groupFailure(generatedName)))
			expectNameUnlocked()
		})

		// The file share was ready before this call, so an earlier call can have returned it as a volume, and a failure at the
		// private endpoint must not delete it, also when the name is a generated one. The mocks have no Delete expectation,
		// and no read for a cleanup.
		ginkgo.It("a ready file share with a generated name, and the private endpoint fails: no cleanup, because this call did not create the file share", func(ctx context.Context) {
			expectDNSExists(1)
			expectSubnet(1)
			shareClient.EXPECT().Get(gomock.Any(), "cloud-rg", generatedName).Return(existing(generatedName, false), nil)
			gomock.InOrder(
				endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", endpointOf(generatedName), nil).Return(nil, notFound),
				endpointClient.EXPECT().CreateOrUpdate(gomock.Any(), "vnet-rg", endpointOf(generatedName), gomock.Any()).Return(nil, forbidden),
			)

			_, err := d.CreateVolume(ctx, newRequest(nil))
			gomega.Expect(err).To(gomega.Equal(endpointFailure(generatedName)))
			expectNameUnlocked()
		})

		// A name of the StorageClass is never cleaned up, and the file share was ready, so the read of the private endpoint
		// fails and nothing is deleted. The error is the one of the read, with the code of the missing permission.
		ginkgo.It("a ready file share with a name of the StorageClass, and the read of the private endpoint fails: no cleanup", func(ctx context.Context) {
			expectDNSExists(1)
			shareClient.EXPECT().Get(gomock.Any(), "cloud-rg", fixedName).Return(existing(fixedName, false), nil)
			endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", endpointOf(fixedName), nil).Return(nil, forbidden)

			_, err := d.CreateVolume(ctx, newRequest(map[string]string{"shareName": fixedName}))
			gomega.Expect(err).To(gomega.Equal(status.Error(codes.PermissionDenied,
				"could not get private endpoint "+endpointOf(fixedName)+" in resource group vnet-rg: The client does not have authorization to perform the action. File share "+
					shareID(fixedName)+". "+permissionDeniedHint)))
			expectNameUnlocked()
		})

		// The PUT of the file share fails, and the driver cannot tell whether it made a file share, so it reads it. These specs
		// use a file share with a generated name that this call looked for and did not find. The error that the call returns
		// is always the one of the PUT, whatever the cleanup does.
		ginkgo.Describe("when the PUT of the file share fails", func() {
			putError := func(name string) error {
				return status.Error(codes.PermissionDenied,
					"The client does not have authorization to perform the action. File share "+shareID(name)+
						". Assign a role that includes Microsoft.FileShares/fileShares/* on that scope.")
			}

			// Regression for P1 #2: a failed PUT must not read or delete the share afterward, even for a generated name.
			ginkgo.It("does not read or delete the file share after a failed PUT, even for a generated name", func(ctx context.Context) {
				expectDNSExists(1)
				gomock.InOrder(
					shareClient.EXPECT().Get(gomock.Any(), "cloud-rg", generatedName).Return(nil, notFound),
					shareClient.EXPECT().CreateOrUpdate(gomock.Any(), "cloud-rg", generatedName, gomock.Any()).Return(nil, forbidden),
				)

				_, err := d.CreateVolume(ctx, newRequest(nil))
				gomega.Expect(err).To(gomega.Equal(putError(generatedName)))
				expectNameUnlocked()
			})

			// The first read found a Failed file share, so an earlier call can have returned it as a volume, and the Failed
			// state can come from a later operation. The repair that fails must not delete it.
			ginkgo.It("does not delete a Failed file share that the first read found, when the PUT that repairs it fails", func(ctx context.Context) {
				expectDNSExists(1)
				failed := existing(generatedName, false)
				failed.Properties.ProvisioningState = to.Ptr(armfileshares.FileShareProvisioningStateFailed)
				gomock.InOrder(
					shareClient.EXPECT().Get(gomock.Any(), "cloud-rg", generatedName).Return(failed, nil),
					shareClient.EXPECT().CreateOrUpdate(gomock.Any(), "cloud-rg", generatedName, gomock.Any()).Return(nil, forbidden),
				)

				_, err := d.CreateVolume(ctx, newRequest(nil))
				gomega.Expect(err).To(gomega.Equal(putError(generatedName)))
				expectNameUnlocked()
			})
		})

		// The StorageClass names no subnet and no VNet, so they come from the cloud config, and the subnet is not there. The
		// error is FailedPrecondition and keeps the hint for the cloud config without deleting the file share.
		ginkgo.It("returns FailedPrecondition for a subnet of the cloud config that does not exist, without deleting the file share", func(ctx context.Context) {
			d.cloud.SubnetName = "aks"
			expectDNSExists(1)
			gomock.InOrder(
				shareClient.EXPECT().Get(gomock.Any(), "cloud-rg", generatedName).Return(nil, notFound),
				shareClient.EXPECT().CreateOrUpdate(gomock.Any(), "cloud-rg", generatedName, gomock.Any()).Return(created(), nil),
				endpointClient.EXPECT().Get(gomock.Any(), "vnet-rg", endpointOf(generatedName), nil).Return(nil, notFound),
				subnetClient.EXPECT().Get(gomock.Any(), "vnet-rg", "vnet", "aks", gomock.Any()).Return(nil, notFound),
			)

			_, err := d.CreateVolume(ctx, newRequest(map[string]string{"subnetName": ""}))
			gomega.Expect(err).To(gomega.Equal(status.Error(codes.FailedPrecondition,
				"could not get subnet aks of VNet vnet in resource group vnet-rg: The Resource was not found. File share "+shareID(generatedName)+
					". The StorageClass names no subnet and no VNet, so they come from the cloud config: fix the cloud config, or set subnetName, vnetName, and vnetResourceGroup in the StorageClass.")))
			expectNameUnlocked()
		})

		// A PUT that succeeded and returned no properties leaves the share without deleting it.
		ginkgo.DescribeTable("returns Internal without deleting when the PUT returns no properties",
			func(ctx context.Context, parameters map[string]string, name string, result *armfileshares.FileShare) {
				expectDNSExists(1)
				gomock.InOrder(
					shareClient.EXPECT().Get(gomock.Any(), "cloud-rg", name).Return(nil, notFound),
					shareClient.EXPECT().CreateOrUpdate(gomock.Any(), "cloud-rg", name, gomock.Any()).Return(result, nil),
				)

				_, err := d.CreateVolume(ctx, newRequest(parameters))
				gomega.Expect(status.Code(err)).To(gomega.Equal(codes.Internal))
				gomega.Expect(status.Convert(err).Message()).To(gomega.ContainSubstring(shareID(name)))
				gomega.Expect(status.Convert(err).Message()).To(gomega.ContainSubstring("has no properties"))
				expectNameUnlocked()
			},
			ginkgo.Entry("a generated name and a result with no properties", nil, generatedName, &armfileshares.FileShare{}),
			ginkgo.Entry("a generated name and a nil result", nil, generatedName, nil),
			ginkgo.Entry("a name of the StorageClass", map[string]string{"shareName": fixedName}, fixedName, &armfileshares.FileShare{}),
		)
	})
})
