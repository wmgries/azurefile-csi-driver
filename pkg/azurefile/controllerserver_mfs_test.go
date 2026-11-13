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
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/to"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/fileshares/armfileshares"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/filesharesrpclient/mock_filesharesrpclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/policy/retryrepectthrottled"
	"sigs.k8s.io/cloud-provider-azure/pkg/consts"
)

var _ = ginkgo.DescribeTable("Microsoft.FileShares client helpers without a client factory",
	func(get func(p *fileSharesResourceProvider) error) {
		// NewFakeDriver has no ComputeClientFactory. The helpers must return an error and not panic.
		gomega.Expect(get(&fileSharesResourceProvider{NewFakeDriver()})).To(gomega.MatchError("cloud or ComputeClientFactory is nil"))
	},
	ginkgo.Entry("file share client", func(p *fileSharesResourceProvider) error {
		_, err := p.getFileSharesRPClientForSub("sub")
		return err
	}),
	ginkgo.Entry("snapshot client", func(p *fileSharesResourceProvider) error {
		_, err := p.getFileSharesRPSnapshotClientForSub("sub")
		return err
	}),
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
	ginkgo.DescribeTable("returns the error and does not create when the GET fails with an error other than not found",
		func(getErr error, expectedCode codes.Code) {
			client.EXPECT().Get(gomock.Any(), "rg", "share").Return(nil, getErr)

			_, err := provider.ensureMFSFileShare(context.Background(), client, id, opts, volName)
			gomega.Expect(status.Code(err)).To(gomega.Equal(expectedCode))
			gomega.Expect(status.Convert(err).Message()).To(gomega.ContainSubstring(id.String()))
		},
		ginkgo.Entry("an ARM error", newTestARMError(http.StatusForbidden, "AuthorizationFailed", "The client does not have authorization."), codes.PermissionDenied),
		ginkgo.Entry("the throttling error of the client", fmt.Errorf("get failed: %w", retryrepectthrottled.ErrTooManyRequest), codes.Unavailable),
	)

	ginkgo.It("returns the mapped error when the create fails", func() {
		client.EXPECT().Get(gomock.Any(), "rg", "share").Return(nil, notFound)
		client.EXPECT().CreateOrUpdate(gomock.Any(), "rg", "share", gomock.Any()).
			Return(nil, newTestARMError(http.StatusConflict, "-2131750909", "Maximum number of FileShare resources in a subscription has been exceeded."))

		_, err := provider.ensureMFSFileShare(context.Background(), client, id, opts, volName)
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.ResourceExhausted))
		gomega.Expect(status.Convert(err).Message()).To(gomega.ContainSubstring(id.String()))
	})

	// The key is a literal, so that a lock on the volume name, or a key that is not lower case, fails the test.
	ginkgo.It("does not read the file share until the lock of the file share ID is free", func() {
		lockKey := "/subscriptions/sub/resourcegroups/rg/providers/microsoft.fileshares/fileshares/share"
		provider.volLockMap.LockEntry(lockKey)
		read := make(chan struct{})
		client.EXPECT().Get(gomock.Any(), "rg", "share").DoAndReturn(
			func(context.Context, string, string) (*armfileshares.FileShare, error) {
				close(read)
				return existing(nil), nil
			})
		done := make(chan error, 1)
		go func() {
			defer ginkgo.GinkgoRecover()
			_, err := provider.ensureMFSFileShare(context.Background(), client, id, opts, volName)
			done <- err
		}()

		gomega.Consistently(read, 500*time.Millisecond).ShouldNot(gomega.BeClosed())
		provider.volLockMap.UnlockEntry(lockKey)
		gomega.Eventually(read).Should(gomega.BeClosed())
		gomega.Eventually(done).Should(gomega.Receive(gomega.BeNil()))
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

	ginkgo.DescribeTable("returns AlreadyExists for an existing file share that the request cannot use, without a create",
		func(modify func(*armfileshares.FileShare), expectedMessage string) {
			client.EXPECT().Get(gomock.Any(), "rg", "share").Return(existing(modify), nil)

			_, err := provider.ensureMFSFileShare(context.Background(), client, id, opts, volName)
			gomega.Expect(status.Code(err)).To(gomega.Equal(codes.AlreadyExists))
			gomega.Expect(status.Convert(err).Message()).To(gomega.ContainSubstring(expectedMessage))
		},
		// The file share is failed, so a check that runs after the retry decision would create it over the other volume's.
		ginkgo.Entry("owned by another volume whose name differs only in case, and failed", func(share *armfileshares.FileShare) {
			share.Tags[mfsVolumeNameTag] = to.Ptr(strings.ToUpper(volName))
			share.Properties.ProvisioningState = to.Ptr(armfileshares.FileShareProvisioningStateFailed)
		}, "belongs to another volume"),
		ginkgo.Entry("no ownership tag", func(share *armfileshares.FileShare) {
			share.Tags = nil
		}, "belongs to another volume"),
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
		ginkgo.Entry("failed", to.Ptr(armfileshares.FileShareProvisioningStateFailed), true),
		ginkgo.Entry("canceled", to.Ptr(armfileshares.FileShareProvisioningStateCanceled), true),
	)
})
