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
	"net/http"
	"sort"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/to"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/fileshares/armfileshares"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/filesharesrpclient/mock_filesharesrpclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/mock_azclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/policy/retryrepectthrottled"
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
	ginkgo.Entry("file share client that the factory cannot give", func(factory *mock_azclient.MockClientFactory) {
		factory.EXPECT().GetFileSharesRPClientForSub("sub").Return(nil, errors.New("no client"))
	}, func(p *fileSharesResourceProvider) error {
		_, err := p.getFileSharesRPClientForSub("sub")
		return err
	}, "failed to get file share client for subscription sub: no client"),
)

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
		sortSubnets := func(share *armfileshares.FileShare) {
			if share.Properties != nil && share.Properties.PublicAccessProperties != nil {
				subnets := share.Properties.PublicAccessProperties.AllowedSubnets
				sort.Slice(subnets, func(i, j int) bool { return *subnets[i] < *subnets[j] })
			}
		}
		client.EXPECT().CreateOrUpdate(gomock.Any(), "rg", "share", gomock.Any()).DoAndReturn(
			func(_ context.Context, _, _ string, body armfileshares.FileShare) (*armfileshares.FileShare, error) {
				sortSubnets(&body)
				sortSubnets(&expected)
				gomega.Expect(body).To(gomega.Equal(expected))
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
	)

	ginkgo.It("returns the mapped error when the create fails", func() {
		client.EXPECT().Get(gomock.Any(), "rg", "share").Return(nil, notFound)
		client.EXPECT().CreateOrUpdate(gomock.Any(), "rg", "share", gomock.Any()).
			Return(nil, newTestARMError(http.StatusConflict, "-2131750909", "Maximum number of FileShare resources in a subscription has been exceeded."))

		_, err := provider.ensureMFSFileShare(context.Background(), client, id, opts, volName)
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.ResourceExhausted,
			"Maximum number of FileShare resources in a subscription has been exceeded. File share "+id.String()+". Delete file shares that are not used, or use another subscription.")))
	})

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
	)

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

	// The retry sends the request again: its tags and subnets, and not the tags and subnets that the failed file share has.
	ginkgo.DescribeTable("handles an owned file share that is not ready",
		func(state *armfileshares.FileShareProvisioningState, expectCreate bool) {
			opts.Tags = map[string]string{"team": "new"}
			client.EXPECT().Get(gomock.Any(), "rg", "share").Return(existing(func(share *armfileshares.FileShare) {
				share.Tags["team"] = to.Ptr("old")
				share.Properties.ProvisioningState = state
				// A file share that is not ready is not checked for subnets. A new create sets them.
				share.Properties.PublicAccessProperties = nil
			}), nil)
			created := existing(nil)
			if expectCreate {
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
			if expectCreate {
				gomega.Expect(err).NotTo(gomega.HaveOccurred())
				gomega.Expect(share).To(gomega.BeIdenticalTo(created))
				return
			}
			gomega.Expect(status.Code(err)).To(gomega.Equal(codes.Aborted))
			gomega.Expect(status.Convert(err).Message()).To(gomega.ContainSubstring("is being provisioned"))
		},
		ginkgo.Entry("still being provisioned", to.Ptr(armfileshares.FileShareProvisioningStateProvisioning), false),
		// The state can be empty, and the driver cannot tell that the operation ended, so the sidecar retries.
		ginkgo.Entry("no state", nil, false),
		ginkgo.Entry("failed", to.Ptr(armfileshares.FileShareProvisioningStateFailed), true),
		ginkgo.Entry("canceled", to.Ptr(armfileshares.FileShareProvisioningStateCanceled), true),
	)
})
