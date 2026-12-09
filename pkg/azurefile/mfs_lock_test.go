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
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/to"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/fileshares/armfileshares"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"github.com/stretchr/testify/assert"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/filesharesrpclient/mock_filesharesrpclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/filesharesrpsnapshotclient/mock_filesharesrpsnapshotclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/mock_azclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/consts"
	storage "sigs.k8s.io/cloud-provider-azure/pkg/provider/storage"
)

func TestMFSShareLeaseName(t *testing.T) {
	dnsLabel := regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)

	longRG := strings.Repeat("r", 90)
	longShare := strings.Repeat("s", 63)
	base := MFSVolumeID{
		SubscriptionID: "11111111-2222-3333-4444-555555555555",
		ResourceGroup:  longRG,
		Name:           longShare,
	}
	mixedOwned := MFSVolumeID{
		SubscriptionID:  "11111111-2222-3333-4444-555555555555",
		ResourceGroup:   strings.ToUpper(longRG),
		Name:            strings.ToUpper(longShare),
		OwnerVolumeName: "pvc-1234",
	}
	otherShare := MFSVolumeID{
		SubscriptionID: "11111111-2222-3333-4444-555555555555",
		ResourceGroup:  longRG,
		Name:           strings.Repeat("s", 62) + "x",
	}

	name1 := mfsShareLeaseName(base)
	name2 := mfsShareLeaseName(mixedOwned)
	nameOther := mfsShareLeaseName(otherShare)

	assert.LessOrEqual(t, len(name1), 63)
	assert.Regexp(t, dnsLabel, name1)
	assert.Equal(t, name1, name2, "case and owner suffix must map to the same Lease name")
	assert.NotEqual(t, name1, nameOther, "distinct shares must not collide")
}

func TestIsMFSLeaseExpired(t *testing.T) {
	now := time.Now().UTC()
	ttl := int32(60)
	zeroTTL := int32(0)

	assert.True(t, isMFSLeaseExpired(nil, now))
	assert.True(t, isMFSLeaseExpired(&coordinationv1.Lease{Spec: coordinationv1.LeaseSpec{LeaseDurationSeconds: &zeroTTL}}, now))
	assert.True(t, isMFSLeaseExpired(&coordinationv1.Lease{}, now))

	// RenewTime takes precedence over AcquireTime.
	renewed := &coordinationv1.Lease{
		Spec: coordinationv1.LeaseSpec{
			LeaseDurationSeconds: &ttl,
			AcquireTime:          ptr.To(metav1.NewMicroTime(now.Add(-10 * time.Minute))),
			RenewTime:            ptr.To(metav1.NewMicroTime(now.Add(-5 * time.Second))),
		},
	}
	assert.False(t, isMFSLeaseExpired(renewed, now))

	// Boundary: exactly at expiry (!After) is expired.
	atBoundary := &coordinationv1.Lease{
		Spec: coordinationv1.LeaseSpec{
			LeaseDurationSeconds: &ttl,
			RenewTime:            ptr.To(metav1.NewMicroTime(now.Add(-60 * time.Second))),
		},
	}
	assert.True(t, isMFSLeaseExpired(atBoundary, now))

	// Falls back to AcquireTime when RenewTime is nil.
	acquireOnly := &coordinationv1.Lease{
		Spec: coordinationv1.LeaseSpec{
			LeaseDurationSeconds: &ttl,
			AcquireTime:          ptr.To(metav1.NewMicroTime(now.Add(-10 * time.Second))),
		},
	}
	assert.False(t, isMFSLeaseExpired(acquireOnly, now))
}

func TestAcquireMFSShareLock_NilKubeClientFallback(t *testing.T) {
	d := NewFakeDriver()
	d.kubeClient = nil
	rp := &fileSharesResourceProvider{Driver: d}
	id := MFSVolumeID{SubscriptionID: "sub", ResourceGroup: "rg", Name: "share"}

	release, err := rp.acquireMFSShareLock(context.Background(), id, id.String())
	assert.NoError(t, err)

	_, err = rp.acquireMFSShareLock(context.Background(), id, id.String())
	assert.Equal(t, codes.Aborted, status.Code(err))

	release()

	release2, err := rp.acquireMFSShareLock(context.Background(), id, id.String())
	assert.NoError(t, err)
	release2()
}

func TestAcquireMFSShareLock_ConflictAndReleaseSafety(t *testing.T) {
	ctx := context.Background()
	kubeClient := fake.NewSimpleClientset()
	d := NewFakeDriver()
	d.kubeClient = kubeClient
	rp := &fileSharesResourceProvider{Driver: d}
	id := MFSVolumeID{SubscriptionID: "sub", ResourceGroup: "rg", Name: "share"}
	leaseName := mfsShareLeaseName(id)
	ns := mfsLeaseNamespace(d)

	// Seed an expired lease held by another pod.
	expired := metav1.NewMicroTime(time.Now().UTC().Add(-2 * time.Minute))
	ttl := int32(60)
	_, err := kubeClient.CoordinationV1().Leases(ns).Create(ctx, &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: leaseName},
		Spec: coordinationv1.LeaseSpec{
			HolderIdentity:       ptr.To("other-pod"),
			LeaseDurationSeconds: &ttl,
			AcquireTime:          &expired,
			RenewTime:            &expired,
		},
	}, metav1.CreateOptions{})
	assert.NoError(t, err)

	// Simulate 409 Conflict on Update (another replica won the takeover).
	kubeClient.PrependReactor("update", "leases", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewConflict(coordinationv1.Resource("leases"), leaseName, nil)
	})
	_, err = rp.acquireMFSShareLock(ctx, id, id.String())
	assert.Equal(t, codes.Aborted, status.Code(err))

	// Local volumeLocks must not leak after 409 Conflict: deleting the lease allows re-acquire.
	kubeClient.ReactionChain = kubeClient.ReactionChain[1:]
	assert.NoError(t, kubeClient.CoordinationV1().Leases(ns).Delete(ctx, leaseName, metav1.DeleteOptions{}))
	release, err := rp.acquireMFSShareLock(ctx, id, id.String())
	assert.NoError(t, err)

	// releaseMFSLease with a wrong holderID must not delete the active lease.
	releaseMFSLease(kubeClient.CoordinationV1().Leases(ns), leaseName, "stale-holder")
	stillThere, err := kubeClient.CoordinationV1().Leases(ns).Get(ctx, leaseName, metav1.GetOptions{})
	assert.NoError(t, err)
	assert.NotNil(t, stillThere)

	release()
	_, err = kubeClient.CoordinationV1().Leases(ns).Get(ctx, leaseName, metav1.GetOptions{})
	assert.True(t, apierrors.IsNotFound(err))
}

var _ = ginkgo.Describe("Cross-replica MFS share lock", func() {
	const (
		shareHandle = "/subscriptions/other-sub/resourceGroups/other-rg/providers/Microsoft.FileShares/fileShares/pvc-1234"
		mixedHandle = "/subscriptions/Other-Sub/resourceGroups/Other-RG/providers/MICROSOFT.FILESHARES/FILESHARES/PVC-1234#pvc-1234"
	)

	type driverHarness struct {
		driver         *Driver
		shareClient    *mock_filesharesrpclient.MockInterface
		snapshotClient *mock_filesharesrpsnapshotclient.MockInterface
		computeFactory *mock_azclient.MockClientFactory
	}

	var (
		ctrl       *gomock.Controller
		kubeClient *fake.Clientset
		driverA    driverHarness
		driverB    driverHarness
	)

	newHarness := func() driverHarness {
		sc := mock_filesharesrpclient.NewMockInterface(ctrl)
		ssc := mock_filesharesrpsnapshotclient.NewMockInterface(ctrl)
		cf := mock_azclient.NewMockClientFactory(ctrl)
		nf := mock_azclient.NewMockClientFactory(ctrl)
		d := NewFakeDriver()
		d.enableMicrosoftFileShares = true
		d.kubeClient = kubeClient
		d.cloud = &storage.AccountRepo{
			ComputeClientFactory: cf,
			NetworkClientFactory: nf,
		}
		d.cloud.SubscriptionID = "cloud-sub"
		d.cloud.ResourceGroup = "cloud-rg"
		return driverHarness{driver: d, shareClient: sc, snapshotClient: ssc, computeFactory: cf}
	}

	leaseID := MFSVolumeID{SubscriptionID: "other-sub", ResourceGroup: "other-rg", Name: "pvc-1234"}
	leaseName := mfsShareLeaseName(leaseID)
	leaseNS := mfsLeaseNamespace(nil)

	ginkgo.BeforeEach(func() {
		ctrl = gomock.NewController(ginkgo.GinkgoT())
		kubeClient = fake.NewSimpleClientset()
		driverA = newHarness()
		driverB = newHarness()
	})
	ginkgo.AfterEach(func() {
		ctrl.Finish()
	})

	ginkgo.It("serializes DeleteVolume on driverA and CreateSnapshot on driverB across independent drivers", func(ctx context.Context) {
		share := &armfileshares.FileShare{
			Tags: map[string]*string{consts.CreatedByTag: to.Ptr("azure"), mfsVolumeNameTag: to.Ptr("pvc-1234")},
			Properties: &armfileshares.FileShareProperties{
				ProvisionedStorageGiB: to.Ptr(int32(32)),
			},
		}

		// driverB has zero Azure expectations during contention; any Azure call fails the test.
		var contendedErrA, contendedErrB error
		driverA.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverA.shareClient, nil)
		driverA.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverA.snapshotClient, nil)
		gomock.InOrder(
			driverA.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil),
			driverA.snapshotClient.EXPECT().List(gomock.Any(), "other-rg", "pvc-1234").DoAndReturn(
				func(callCtx context.Context, _, _ string) ([]*armfileshares.FileShareSnapshot, error) {
					_, contendedErrA = driverB.driver.CreateSnapshot(callCtx, &csi.CreateSnapshotRequest{
						SourceVolumeId: mixedHandle,
						Name:           "snap-1",
					})
					return nil, nil
				}),
			driverA.shareClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234").DoAndReturn(
				func(callCtx context.Context, _, _ string) error {
					_, contendedErrB = driverB.driver.CreateSnapshot(callCtx, &csi.CreateSnapshotRequest{
						SourceVolumeId: shareHandle,
						Name:           "snap-1",
					})
					return nil
				}),
		)

		_, err := driverA.driver.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: shareHandle + "#pvc-1234"})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(status.Code(contendedErrA)).To(gomega.Equal(codes.Aborted))
		gomega.Expect(status.Code(contendedErrB)).To(gomega.Equal(codes.Aborted))

		// Lease must be deleted across all namespaces after driverA releases it.
		allLeases, listErr := kubeClient.CoordinationV1().Leases(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
		gomega.Expect(listErr).NotTo(gomega.HaveOccurred())
		gomega.Expect(allLeases.Items).To(gomega.BeEmpty())

		// Now driverB can acquire the lease and create the snapshot using mixedHandle.
		driverB.computeFactory.EXPECT().GetFileSharesRPClientForSub("Other-Sub").Return(driverB.shareClient, nil)
		driverB.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("Other-Sub").Return(driverB.snapshotClient, nil)
		driverB.shareClient.EXPECT().Get(gomock.Any(), "Other-RG", "PVC-1234").Return(share, nil)
		driverB.snapshotClient.EXPECT().Get(gomock.Any(), "Other-RG", "PVC-1234", "snap-1").
			Return(nil, newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found."))
		driverB.snapshotClient.EXPECT().CreateOrUpdate(gomock.Any(), "Other-RG", "PVC-1234", "snap-1", gomock.Any()).
			Return(&armfileshares.FileShareSnapshot{
				Properties: &armfileshares.FileShareSnapshotProperties{SnapshotTime: to.Ptr("2026-12-09T00:00:00Z")},
			}, nil)

		snapResp, err := driverB.driver.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
			SourceVolumeId: mixedHandle,
			Name:           "snap-1",
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(snapResp.Snapshot.ReadyToUse).To(gomega.BeTrue())

		allLeases, listErr = kubeClient.CoordinationV1().Leases(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
		gomega.Expect(listErr).NotTo(gomega.HaveOccurred())
		gomega.Expect(allLeases.Items).To(gomega.BeEmpty())
	})

	ginkgo.It("blocks DeleteVolume on driverB while CreateSnapshot runs on driverA and releases on error", func(ctx context.Context) {
		share := &armfileshares.FileShare{
			Tags: map[string]*string{consts.CreatedByTag: to.Ptr("azure"), mfsVolumeNameTag: to.Ptr("pvc-1234")},
			Properties: &armfileshares.FileShareProperties{
				ProvisionedStorageGiB: to.Ptr(int32(32)),
			},
		}

		var contendedDeleteErr error
		driverA.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverA.shareClient, nil)
		driverA.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverA.snapshotClient, nil)
		driverA.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)
		driverA.snapshotClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234", "snap-1").
			Return(nil, newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found."))
		driverA.snapshotClient.EXPECT().CreateOrUpdate(gomock.Any(), "other-rg", "pvc-1234", "snap-1", gomock.Any()).
			DoAndReturn(func(callCtx context.Context, _, _, _ string, _ armfileshares.FileShareSnapshot) (*armfileshares.FileShareSnapshot, error) {
				_, contendedDeleteErr = driverB.driver.DeleteVolume(callCtx, &csi.DeleteVolumeRequest{VolumeId: shareHandle + "#pvc-1234"})
				return nil, newTestARMError(http.StatusInternalServerError, "InternalServerError", "boom")
			})

		_, err := driverA.driver.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
			SourceVolumeId: shareHandle + "#pvc-1234",
			Name:           "snap-1",
		})
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.Internal))
		gomega.Expect(status.Code(contendedDeleteErr)).To(gomega.Equal(codes.Aborted))

		// Lease is released even after CreateSnapshot fails, so driverB's retry succeeds.
		driverB.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverB.shareClient, nil)
		driverB.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverB.snapshotClient, nil)
		driverB.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)
		driverB.snapshotClient.EXPECT().List(gomock.Any(), "other-rg", "pvc-1234").Return(nil, nil)
		driverB.shareClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234").Return(nil)

		_, err = driverB.driver.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: shareHandle + "#pvc-1234"})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
	})

	ginkgo.DescribeTable("respects active leases and takes over expired leases",
		func(ctx context.Context, acquireAge, renewAge time.Duration, expectSuccess bool) {
			acquire := metav1.NewMicroTime(time.Now().UTC().Add(-acquireAge))
			renew := metav1.NewMicroTime(time.Now().UTC().Add(-renewAge))
			ttl := int32(60)
			_, err := kubeClient.CoordinationV1().Leases(leaseNS).Create(ctx, &coordinationv1.Lease{
				ObjectMeta: metav1.ObjectMeta{Name: leaseName},
				Spec: coordinationv1.LeaseSpec{
					HolderIdentity:       to.Ptr("other-pod-abc"),
					LeaseDurationSeconds: &ttl,
					AcquireTime:          &acquire,
					RenewTime:            &renew,
				},
			}, metav1.CreateOptions{})
			gomega.Expect(err).NotTo(gomega.HaveOccurred())

			if expectSuccess {
				share := &armfileshares.FileShare{
					Tags: map[string]*string{consts.CreatedByTag: to.Ptr("azure"), mfsVolumeNameTag: to.Ptr("pvc-1234")},
				}
				driverB.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverB.shareClient, nil)
				driverB.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverB.snapshotClient, nil)
				driverB.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)
				driverB.snapshotClient.EXPECT().List(gomock.Any(), "other-rg", "pvc-1234").Return(nil, nil)
				driverB.shareClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234").Return(nil)
			}

			_, err = driverB.driver.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: shareHandle + "#pvc-1234"})
			if expectSuccess {
				gomega.Expect(err).NotTo(gomega.HaveOccurred())
				allLeases, listErr := kubeClient.CoordinationV1().Leases(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
				gomega.Expect(listErr).NotTo(gomega.HaveOccurred())
				gomega.Expect(allLeases.Items).To(gomega.BeEmpty())
				return
			}
			gomega.Expect(status.Code(err)).To(gomega.Equal(codes.Aborted))
			existing, getErr := kubeClient.CoordinationV1().Leases(leaseNS).Get(ctx, leaseName, metav1.GetOptions{})
			gomega.Expect(getErr).NotTo(gomega.HaveOccurred())
			gomega.Expect(existing.Spec.HolderIdentity).To(gomega.Equal(to.Ptr("other-pod-abc")))
		},
		ginkgo.Entry("expired lease is taken over", 2*time.Minute, 2*time.Minute, true),
		ginkgo.Entry("active lease blocks with Aborted and is preserved", 5*time.Second, 5*time.Second, false),
		ginkgo.Entry("old AcquireTime with fresh RenewTime is still active", 10*time.Minute, 5*time.Second, false),
	)
})
