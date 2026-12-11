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
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/to"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/fileshares/armfileshares"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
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

	// Fail closed when kubeClient is nil and kubeconfig is not noNeedKubeConfig.
	_, err := rp.acquireMFSShareLock(context.Background(), id, id.String())
	assert.Equal(t, codes.FailedPrecondition, status.Code(err))
	assert.True(t, d.volumeLocks.TryAcquire(mfsVolumeLockKey(id)), "local lock must not leak on fail-closed")
	d.volumeLocks.Release(mfsVolumeLockKey(id))

	// Sanity-test opt-in: noNeedKubeConfig allows in-process locking and passes ctx through unchanged.
	d.kubeconfig = noNeedKubeConfig
	parentCtx, cancelParent := context.WithCancel(context.Background())
	defer cancelParent()
	lock, err := rp.acquireMFSShareLock(parentCtx, id, id.String())
	require.NoError(t, err)
	assert.Equal(t, parentCtx, lock.Ctx())

	_, err = rp.acquireMFSShareLock(parentCtx, id, id.String())
	assert.Equal(t, codes.Aborted, status.Code(err))

	lock.Release()

	lock2, err := rp.acquireMFSShareLock(parentCtx, id, id.String())
	require.NoError(t, err)
	lock2.Release()
}

func TestAcquireMFSShareLock_TransientRenewAndTTLExpiry(t *testing.T) {
	origInterval := mfsShareLeaseRenewInterval
	origTTL := mfsShareLeaseTTLSeconds
	origNow := mfsLockNow
	t.Cleanup(func() {
		mfsShareLeaseRenewInterval = origInterval
		mfsShareLeaseTTLSeconds = origTTL
		mfsLockNow = origNow
	})

	mfsShareLeaseRenewInterval = 10 * time.Millisecond
	mfsShareLeaseTTLSeconds = 60

	var currentNow atomic.Pointer[time.Time]
	start := time.Date(2026, 12, 9, 20, 0, 0, 0, time.UTC)
	currentNow.Store(&start)
	mfsLockNow = func() time.Time { return *currentNow.Load() }

	ctx := context.Background()
	kubeClient := fake.NewSimpleClientset()
	d := NewFakeDriver()
	d.kubeClient = kubeClient
	rp := &fileSharesResourceProvider{Driver: d}
	id := MFSVolumeID{SubscriptionID: "sub", ResourceGroup: "rg", Name: "share"}
	leaseName := mfsShareLeaseName(id)
	ns := mfsLeaseNamespace(d)

	// 1. Transient 500 on update recovers on subsequent Get+Update before TTL and advances deadline.
	var failUpdates atomic.Bool
	var failedUpdateCount atomic.Int32
	failUpdates.Store(true)
	kubeClient.PrependReactor("update", "leases", func(k8stesting.Action) (bool, runtime.Object, error) {
		if failUpdates.Load() {
			failedUpdateCount.Add(1)
			return true, nil, apierrors.NewInternalError(assert.AnError)
		}
		return false, nil, nil
	})

	lock, err := rp.acquireMFSShareLock(ctx, id, id.String())
	require.NoError(t, err)
	lockCtx := lock.Ctx()

	require.Eventually(t, func() bool {
		return failedUpdateCount.Load() >= 1
	}, 2*time.Second, 5*time.Millisecond)
	assert.NoError(t, lockCtx.Err())

	t2 := start.Add(25 * time.Second)
	currentNow.Store(&t2)
	failUpdates.Store(false)
	require.Eventually(t, func() bool {
		cur, getErr := kubeClient.CoordinationV1().Leases(ns).Get(ctx, leaseName, metav1.GetOptions{})
		return getErr == nil && cur.Spec.RenewTime != nil && !cur.Spec.RenewTime.Time.Before(t2)
	}, 2*time.Second, 5*time.Millisecond)
	assert.NoError(t, lockCtx.Err())

	// Deadline must advance with renewal: at +55s (past initial 40s local deadline, within 25s+40s=65s), lockCtx stays alive.
	t3 := start.Add(55 * time.Second)
	currentNow.Store(&t3)
	require.Eventually(t, func() bool {
		cur, getErr := kubeClient.CoordinationV1().Leases(ns).Get(ctx, leaseName, metav1.GetOptions{})
		return getErr == nil && cur.Spec.RenewTime != nil && !cur.Spec.RenewTime.Time.Before(t3)
	}, 2*time.Second, 5*time.Millisecond)
	assert.NoError(t, lockCtx.Err())
	lock.Release()

	// 2. Repeated transient 500s past local TTL cancel lockCtx.
	failUpdates.Store(true)
	currentNow.Store(&start)
	lock2, err := rp.acquireMFSShareLock(ctx, id, id.String())
	require.NoError(t, err)
	lockCtx2 := lock2.Ctx()

	expiredNow := start.Add(45 * time.Second)
	currentNow.Store(&expiredNow)
	select {
	case <-lockCtx2.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("expected lockCtx2 to cancel after local TTL expired")
	}
	assert.ErrorIs(t, context.Cause(lockCtx2), errMFSLeaseLost)
	assert.Contains(t, context.Cause(lockCtx2).Error(), "local TTL expired")
	lock2.Release()
}

func TestMFSShareLock_SafetyMarginBeforeTakeover(t *testing.T) {
	origNow := mfsLockNow
	origTTL := mfsShareLeaseTTLSeconds
	origMargin := mfsShareLeaseSafetyMargin
	origInterval := mfsShareLeaseRenewInterval
	t.Cleanup(func() {
		mfsLockNow = origNow
		mfsShareLeaseTTLSeconds = origTTL
		mfsShareLeaseSafetyMargin = origMargin
		mfsShareLeaseRenewInterval = origInterval
	})
	mfsShareLeaseTTLSeconds = 60
	mfsShareLeaseSafetyMargin = 20 * time.Second
	mfsShareLeaseRenewInterval = time.Hour

	var currentNow atomic.Pointer[time.Time]
	start := time.Date(2026, 12, 10, 22, 0, 0, 0, time.UTC)
	currentNow.Store(&start)
	mfsLockNow = func() time.Time { return *currentNow.Load() }

	ctx := context.Background()
	kubeClient := fake.NewSimpleClientset()
	dA := NewFakeDriver()
	dA.kubeClient = kubeClient
	rpA := &fileSharesResourceProvider{Driver: dA}

	dB := NewFakeDriver()
	dB.kubeClient = kubeClient
	rpB := &fileSharesResourceProvider{Driver: dB}

	id := MFSVolumeID{SubscriptionID: "sub", ResourceGroup: "rg", Name: "share"}

	lockA, err := rpA.acquireMFSShareLock(ctx, id, id.String())
	require.NoError(t, err)
	defer lockA.Release()

	// At +39s (before 40s local safety-margin deadline), A still holds and B cannot take over.
	t39 := start.Add(39 * time.Second)
	currentNow.Store(&t39)
	require.NoError(t, lockA.VerifyHeld(ctx, id.String()))
	_, err = rpB.acquireMFSShareLock(ctx, id, id.String())
	assert.Equal(t, codes.Aborted, status.Code(err))

	// At +40s (exact TTL - safetyMargin), A self-aborts, while B is STILL blocked until +60s.
	t40 := start.Add(40 * time.Second)
	currentNow.Store(&t40)
	err = lockA.VerifyHeld(ctx, id.String())
	assert.Equal(t, codes.Aborted, status.Code(err))
	assert.ErrorIs(t, context.Cause(lockA.Ctx()), errMFSLeaseLost)

	_, err = rpB.acquireMFSShareLock(ctx, id, id.String())
	assert.Equal(t, codes.Aborted, status.Code(err))

	// At +60s (full TTL), B can finally take over.
	t60 := start.Add(60 * time.Second)
	currentNow.Store(&t60)
	lockB, err := rpB.acquireMFSShareLock(ctx, id, id.String())
	require.NoError(t, err)
	lockB.Release()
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
	lock, err := rp.acquireMFSShareLock(ctx, id, id.String())
	assert.NoError(t, err)

	// releaseMFSLease with a wrong holderID must not delete the active lease.
	releaseMFSLease(kubeClient.CoordinationV1().Leases(ns), leaseName, "stale-holder", nil, false)
	stillThere, err := kubeClient.CoordinationV1().Leases(ns).Get(ctx, leaseName, metav1.GetOptions{})
	assert.NoError(t, err)
	assert.NotNil(t, stillThere)

	lock.Release()
	_, err = kubeClient.CoordinationV1().Leases(ns).Get(ctx, leaseName, metav1.GetOptions{})
	assert.True(t, apierrors.IsNotFound(err))
}

func TestSnapshotLROErrorClassification(t *testing.T) {
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	// BeginCreateOrUpdate: timeouts, cancellations, 408/429, 5xx, and transport errors are NOT definitive submit failures.
	assert.False(t, isDefinitiveSnapshotSubmitError(context.Background(), context.DeadlineExceeded))
	assert.False(t, isDefinitiveSnapshotSubmitError(context.Background(), context.Canceled))
	assert.False(t, isDefinitiveSnapshotSubmitError(canceledCtx, newTestARMError(http.StatusBadRequest, "BadRequest", "bad")))
	assert.False(t, isDefinitiveSnapshotSubmitError(context.Background(), errors.New("connection reset")))
	assert.False(t, isDefinitiveSnapshotSubmitError(context.Background(), newTestARMError(http.StatusRequestTimeout, "RequestTimeout", "timeout")))
	assert.False(t, isDefinitiveSnapshotSubmitError(context.Background(), newTestARMError(http.StatusTooManyRequests, "TooManyRequests", "throttled")))
	assert.False(t, isDefinitiveSnapshotSubmitError(context.Background(), newTestARMError(http.StatusInternalServerError, "InternalServerError", "boom")))
	assert.False(t, isDefinitiveSnapshotSubmitError(context.Background(), newTestARMError(http.StatusGatewayTimeout, "GatewayTimeout", "timeout")))

	// BeginCreateOrUpdate: synchronous 4xx (excluding 408/429) with live ctx is definitive.
	assert.True(t, isDefinitiveSnapshotSubmitError(context.Background(), newTestARMError(http.StatusBadRequest, "BadRequest", "bad")))
	assert.True(t, isDefinitiveSnapshotSubmitError(context.Background(), newTestARMError(http.StatusForbidden, "AuthorizationFailed", "denied")))
	assert.True(t, isDefinitiveSnapshotSubmitError(context.Background(), newTestARMError(http.StatusNotFound, "ResourceNotFound", "missing")))
	assert.True(t, isDefinitiveSnapshotSubmitError(context.Background(), newTestARMError(http.StatusConflict, "Conflict", "conflict")))

	// ResumeCreateOrUpdate: only 2xx ResponseError (terminal LRO Failed/Canceled) is terminal.
	assert.True(t, isTerminalSnapshotLROFailure(newTestARMError(http.StatusOK, "OperationFailed", "failed")))
	assert.True(t, isTerminalSnapshotLROFailure(newTestARMError(http.StatusAccepted, "Canceled", "canceled")))
	assert.False(t, isTerminalSnapshotLROFailure(newTestARMError(http.StatusForbidden, "AuthorizationFailed", "poll denied")))
	assert.False(t, isTerminalSnapshotLROFailure(newTestARMError(http.StatusNotFound, "NotFound", "poll 404")))
	assert.False(t, isTerminalSnapshotLROFailure(newTestARMError(http.StatusInternalServerError, "InternalServerError", "poll 500")))
	assert.False(t, isTerminalSnapshotLROFailure(context.DeadlineExceeded))

	// isExpiredOrMissingResumeTokenError: only 400, 404, and 410 are expired/missing; 403/409/429/5xx/2xx/non-ResponseError are false.
	assert.True(t, isExpiredOrMissingResumeTokenError(newTestARMError(http.StatusBadRequest, "BadRequest", "bad token")))
	assert.True(t, isExpiredOrMissingResumeTokenError(newTestARMError(http.StatusNotFound, "NotFound", "op missing")))
	assert.True(t, isExpiredOrMissingResumeTokenError(newTestARMError(http.StatusGone, "Gone", "op expired")))
	assert.False(t, isExpiredOrMissingResumeTokenError(newTestARMError(http.StatusForbidden, "AuthorizationFailed", "poll denied")))
	assert.False(t, isExpiredOrMissingResumeTokenError(newTestARMError(http.StatusConflict, "Conflict", "conflict")))
	assert.False(t, isExpiredOrMissingResumeTokenError(newTestARMError(http.StatusTooManyRequests, "TooManyRequests", "throttled")))
	assert.False(t, isExpiredOrMissingResumeTokenError(newTestARMError(http.StatusInternalServerError, "InternalServerError", "poll 500")))
	assert.False(t, isExpiredOrMissingResumeTokenError(newTestARMError(http.StatusOK, "OperationFailed", "failed")))
	assert.False(t, isExpiredOrMissingResumeTokenError(context.DeadlineExceeded))
	assert.False(t, isExpiredOrMissingResumeTokenError(nil))
}

func TestReleaseMFSLease_UnparseableAnnotationAndConflictRetry(t *testing.T) {
	ctx := context.Background()
	kubeClient := fake.NewSimpleClientset()
	ns := "kube-system"
	leaseName := "mfs-lock-test"
	holder := "holder-1"

	// 1. Unparseable annotation with dirty == false preserves Lease and holder.
	_, err := kubeClient.CoordinationV1().Leases(ns).Create(ctx, &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{
			Name:        leaseName,
			Annotations: map[string]string{mfsPendingSnapshotsAnnotation: "{not-json"},
		},
		Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To(holder)},
	}, metav1.CreateOptions{})
	require.NoError(t, err)

	releaseMFSLease(kubeClient.CoordinationV1().Leases(ns), leaseName, holder, nil, false)
	cur, err := kubeClient.CoordinationV1().Leases(ns).Get(ctx, leaseName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, holder, ptr.Deref(cur.Spec.HolderIdentity, ""))
	assert.Equal(t, "{not-json", cur.Annotations[mfsPendingSnapshotsAnnotation])

	// 2. Conflict on Delete retries and succeeds on second attempt.
	require.NoError(t, kubeClient.CoordinationV1().Leases(ns).Delete(ctx, leaseName, metav1.DeleteOptions{}))
	_, err = kubeClient.CoordinationV1().Leases(ns).Create(ctx, &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: leaseName},
		Spec:       coordinationv1.LeaseSpec{HolderIdentity: ptr.To(holder)},
	}, metav1.CreateOptions{})
	require.NoError(t, err)

	var deleteAttempts atomic.Int32
	kubeClient.PrependReactor("delete", "leases", func(k8stesting.Action) (bool, runtime.Object, error) {
		if deleteAttempts.Add(1) == 1 {
			return true, nil, apierrors.NewConflict(coordinationv1.Resource("leases"), leaseName, nil)
		}
		return false, nil, nil
	})
	releaseMFSLease(kubeClient.CoordinationV1().Leases(ns), leaseName, holder, nil, false)
	assert.Equal(t, int32(2), deleteAttempts.Load())
	_, err = kubeClient.CoordinationV1().Leases(ns).Get(ctx, leaseName, metav1.GetOptions{})
	assert.True(t, apierrors.IsNotFound(err))
}

func TestMFSShareLock_PendingCapFailClosed(t *testing.T) {
	lock := &mfsShareLock{}
	base := time.Date(2026, 12, 9, 20, 0, 0, 0, time.UTC)
	for i := 0; i < mfsMaxPendingSnapshots; i++ {
		require.NoError(t, lock.SetPendingSnapshot(string(rune('a'+i/26))+string(rune('a'+i%26)), mfsPendingSnapshot{RecordedAt: base.Add(time.Duration(i) * time.Second)}))
	}
	err := lock.SetPendingSnapshot("zz", mfsPendingSnapshot{RecordedAt: base.Add(time.Hour)})
	assert.Equal(t, codes.ResourceExhausted, status.Code(err))

	pending := lock.PendingSnapshots()
	assert.Len(t, pending, mfsMaxPendingSnapshots)
	_, hasOldest := pending["aa"]
	assert.True(t, hasOldest, "oldest pending snapshot must not be evicted at cap")
	_, hasRejected := pending["zz"]
	assert.False(t, hasRejected)

	// Re-recording an already-pending snapshot at cap must succeed.
	updated := mfsPendingSnapshot{RecordedAt: base.Add(2 * time.Hour), ResumeToken: "tok-aa"}
	require.NoError(t, lock.SetPendingSnapshot("aa", updated))
	assert.Len(t, lock.PendingSnapshots(), mfsMaxPendingSnapshots)
	assert.Equal(t, updated, lock.PendingSnapshots()["aa"])
}

func TestParseMFSPendingSnapshots_LegacyAndTokenFormats(t *testing.T) {
	parsed, err := parseMFSPendingSnapshots(map[string]string{
		mfsPendingSnapshotsAnnotation: `{"legacy":"2026-12-10T20:00:00Z","withToken":{"recordedAt":"2026-12-10T20:01:00Z","resumeToken":"tok-1"}}`,
	})
	require.NoError(t, err)
	assert.Equal(t, mfsPendingSnapshot{RecordedAt: time.Date(2026, 12, 10, 20, 0, 0, 0, time.UTC)}, parsed["legacy"])
	assert.Equal(t, mfsPendingSnapshot{RecordedAt: time.Date(2026, 12, 10, 20, 1, 0, 0, time.UTC), ResumeToken: "tok-1"}, parsed["withToken"])

	for _, bad := range []string{
		`{"bad":{"resumeToken":"tok-only"}}`,
		`{"bad":{"recordedAt":"0001-01-01T00:00:00Z","resumeToken":"zero-time"}}`,
		`{"bad":null}`,
		`{"bad":123}`,
		`{"bad":"not-a-time"}`,
	} {
		_, parseErr := parseMFSPendingSnapshots(map[string]string{mfsPendingSnapshotsAnnotation: bad})
		assert.Error(t, parseErr, "expected parse error for %s", bad)
	}
}

func TestPersistClearPendingSnapshot(t *testing.T) {
	ctx := context.Background()
	kubeClient := fake.NewSimpleClientset()
	d := NewFakeDriver()
	d.kubeClient = kubeClient
	rp := &fileSharesResourceProvider{Driver: d}
	id := MFSVolumeID{SubscriptionID: "sub", ResourceGroup: "rg", Name: "share"}
	leaseName := mfsShareLeaseName(id)
	ns := mfsLeaseNamespace(d)

	lock, err := rp.acquireMFSShareLock(ctx, id, id.String())
	require.NoError(t, err)
	defer lock.Release()

	now := time.Date(2026, 12, 10, 20, 0, 0, 0, time.UTC)
	require.NoError(t, lock.PersistPendingSnapshot(ctx, "snap-1", mfsPendingSnapshot{RecordedAt: now}, id.String()))
	require.NoError(t, lock.PersistPendingSnapshot(ctx, "snap-2", mfsPendingSnapshot{RecordedAt: now, ResumeToken: "tok-2"}, id.String()))

	// Clearing a non-pending name must issue zero Lease updates.
	var updates atomic.Int32
	kubeClient.PrependReactor("update", "leases", func(k8stesting.Action) (bool, runtime.Object, error) {
		updates.Add(1)
		return false, nil, nil
	})
	require.NoError(t, lock.PersistClearPendingSnapshot(ctx, "snap-other", id.String()))
	assert.Equal(t, int32(0), updates.Load())

	// Clearing snap-1 must preserve snap-2.
	require.NoError(t, lock.PersistClearPendingSnapshot(ctx, "snap-1", id.String()))
	assert.Equal(t, int32(1), updates.Load())
	cur, err := kubeClient.CoordinationV1().Leases(ns).Get(ctx, leaseName, metav1.GetOptions{})
	require.NoError(t, err)
	parsed, err := parseMFSPendingSnapshots(cur.Annotations)
	require.NoError(t, err)
	assert.NotContains(t, parsed, "snap-1")
	assert.Contains(t, parsed, "snap-2")
}

func TestMFSShareLock_ConcurrentRenewAndPersistPendingSnapshot(t *testing.T) {
	origInterval := mfsShareLeaseRenewInterval
	origTTL := mfsShareLeaseTTLSeconds
	t.Cleanup(func() {
		mfsShareLeaseRenewInterval = origInterval
		mfsShareLeaseTTLSeconds = origTTL
	})
	mfsShareLeaseRenewInterval = 5 * time.Millisecond
	mfsShareLeaseTTLSeconds = 60

	ctx := context.Background()
	kubeClient := fake.NewSimpleClientset()

	// Enforce ResourceVersion optimistic concurrency on create/update.
	var rvSeq atomic.Int64
	var rvMu sync.Mutex
	kubeClient.PrependReactor("create", "leases", func(action k8stesting.Action) (bool, runtime.Object, error) {
		lease := action.(k8stesting.CreateAction).GetObject().(*coordinationv1.Lease).DeepCopy()
		lease.ResourceVersion = strconv.FormatInt(rvSeq.Add(1), 10)
		rvMu.Lock()
		defer rvMu.Unlock()
		err := kubeClient.Tracker().Create(coordinationv1.SchemeGroupVersion.WithResource("leases"), lease, action.GetNamespace())
		return true, lease, err
	})
	kubeClient.PrependReactor("update", "leases", func(action k8stesting.Action) (bool, runtime.Object, error) {
		upd := action.(k8stesting.UpdateAction)
		incoming := upd.GetObject().(*coordinationv1.Lease).DeepCopy()
		rvMu.Lock()
		defer rvMu.Unlock()
		stored, getErr := kubeClient.Tracker().Get(coordinationv1.SchemeGroupVersion.WithResource("leases"), upd.GetNamespace(), incoming.Name)
		if getErr != nil {
			return true, nil, getErr
		}
		cur := stored.(*coordinationv1.Lease)
		if cur.ResourceVersion != incoming.ResourceVersion {
			return true, nil, apierrors.NewConflict(coordinationv1.Resource("leases"), incoming.Name, nil)
		}
		incoming.ResourceVersion = strconv.FormatInt(rvSeq.Add(1), 10)
		if err := kubeClient.Tracker().Update(coordinationv1.SchemeGroupVersion.WithResource("leases"), incoming, upd.GetNamespace()); err != nil {
			return true, nil, err
		}
		return true, incoming, nil
	})

	d := NewFakeDriver()
	d.kubeClient = kubeClient
	rp := &fileSharesResourceProvider{Driver: d}
	id := MFSVolumeID{SubscriptionID: "sub", ResourceGroup: "rg", Name: "share"}
	leaseName := mfsShareLeaseName(id)
	ns := mfsLeaseNamespace(d)

	lock, err := rp.acquireMFSShareLock(ctx, id, id.String())
	require.NoError(t, err)
	defer lock.Release()

	for i := 0; i < 10; i++ {
		snapName := "snap-" + strconv.Itoa(i)
		require.NoError(t, lock.PersistPendingSnapshot(ctx, snapName, mfsPendingSnapshot{RecordedAt: time.Now().UTC().Add(time.Minute)}, id.String()))
	}

	// Wait for at least one renewal after the last PersistPendingSnapshot to verify annotations are preserved and no 409 occurred.
	initialCur, err := kubeClient.CoordinationV1().Leases(ns).Get(ctx, leaseName, metav1.GetOptions{})
	require.NoError(t, err)
	initialRV := initialCur.ResourceVersion
	require.Eventually(t, func() bool {
		cur, getErr := kubeClient.CoordinationV1().Leases(ns).Get(ctx, leaseName, metav1.GetOptions{})
		return getErr == nil && cur.ResourceVersion != initialRV
	}, 2*time.Second, 5*time.Millisecond)
	assert.NoError(t, lock.Ctx().Err())

	cur, err := kubeClient.CoordinationV1().Leases(ns).Get(ctx, leaseName, metav1.GetOptions{})
	require.NoError(t, err)
	for i := 0; i < 10; i++ {
		assert.Contains(t, cur.Annotations[mfsPendingSnapshotsAnnotation], `"snap-`+strconv.Itoa(i)+`"`)
	}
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
		driverB.snapshotClient.EXPECT().BeginCreateOrUpdate(gomock.Any(), "Other-RG", "PVC-1234", "snap-1", gomock.Any()).
			Return(&armfileshares.FileShareSnapshot{
				Properties: &armfileshares.FileShareSnapshotProperties{SnapshotTime: to.Ptr("2026-12-09T00:00:00Z")},
			}, "", nil)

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
		driverA.snapshotClient.EXPECT().BeginCreateOrUpdate(gomock.Any(), "other-rg", "pvc-1234", "snap-1", gomock.Any()).
			DoAndReturn(func(callCtx context.Context, _, _, _ string, _ armfileshares.FileShareSnapshot) (*armfileshares.FileShareSnapshot, string, error) {
				_, contendedDeleteErr = driverB.driver.DeleteVolume(callCtx, &csi.DeleteVolumeRequest{VolumeId: shareHandle + "#pvc-1234"})
				return nil, "", newTestARMError(http.StatusForbidden, "AuthorizationFailed", "denied")
			})

		_, err := driverA.driver.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
			SourceVolumeId: shareHandle + "#pvc-1234",
			Name:           "snap-1",
		})
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.PermissionDenied))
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

	// Decisive two-driver lease-loss test: driverA lists empty snapshots, loses the Lease to driverB
	// before the background renewer fires (production 15s interval), and VerifyHeld synchronously aborts
	// before deleteMFSPrivateEndpoint or shareClient.Delete is called (no waiting on <-callCtx.Done()).
	ginkgo.It("aborts driverA DeleteVolume synchronously after empty snapshot list when lease transfers to driverB before renewal fires", func(ctx context.Context) {
		origInterval := mfsShareLeaseRenewInterval
		mfsShareLeaseRenewInterval = time.Hour
		ginkgo.DeferCleanup(func() {
			mfsShareLeaseRenewInterval = origInterval
		})
		// Enforce holder conflict on Lease Update (since fake.Clientset ignores ResourceVersion).
		kubeClient.PrependReactor("update", "leases", func(action k8stesting.Action) (bool, runtime.Object, error) {
			upd := action.(k8stesting.UpdateAction)
			incoming := upd.GetObject().(*coordinationv1.Lease)
			stored, getErr := kubeClient.Tracker().Get(coordinationv1.SchemeGroupVersion.WithResource("leases"), upd.GetNamespace(), incoming.Name)
			if getErr != nil {
				return false, nil, nil
			}
			cur := stored.(*coordinationv1.Lease)
			if ptr.Deref(cur.Spec.HolderIdentity, "") != "" &&
				!isMFSLeaseExpired(cur, mfsLockNow()) &&
				ptr.Deref(cur.Spec.HolderIdentity, "") != ptr.Deref(incoming.Spec.HolderIdentity, "") {
				return true, nil, apierrors.NewConflict(coordinationv1.Resource("leases"), incoming.Name, nil)
			}
			return false, nil, nil
		})

		share := &armfileshares.FileShare{
			Tags: map[string]*string{consts.CreatedByTag: to.Ptr("azure"), mfsVolumeNameTag: to.Ptr("pvc-1234")},
			Properties: &armfileshares.FileShareProperties{
				ProvisionedStorageGiB: to.Ptr(int32(32)),
				PrivateEndpointConnections: []*armfileshares.PrivateEndpointConnection{
					{Properties: &armfileshares.PrivateEndpointConnectionProperties{
						PrivateEndpoint: &armfileshares.PrivateEndpoint{ID: to.Ptr("/subscriptions/other-sub/resourceGroups/vnet-rg/providers/Microsoft.Network/privateEndpoints/pe1")},
					}},
				},
			},
		}

		// driverA has zero expectations on shareClient.Delete or private endpoint deletion.
		var capturedLockCtx context.Context
		driverA.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverA.shareClient, nil)
		driverA.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverA.snapshotClient, nil)
		gomock.InOrder(
			driverA.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil),
			driverA.snapshotClient.EXPECT().List(gomock.Any(), "other-rg", "pvc-1234").DoAndReturn(
				func(callCtx context.Context, _, _ string) ([]*armfileshares.FileShareSnapshot, error) {
					capturedLockCtx = callCtx
					// Transfer Lease to driverB and return immediately without waiting for background cancellation.
					gomega.Expect(kubeClient.CoordinationV1().Leases(leaseNS).Delete(ctx, leaseName, metav1.DeleteOptions{})).To(gomega.Succeed())
					_, err := kubeClient.CoordinationV1().Leases(leaseNS).Create(ctx, &coordinationv1.Lease{
						ObjectMeta: metav1.ObjectMeta{Name: leaseName},
						Spec: coordinationv1.LeaseSpec{
							HolderIdentity:       ptr.To("driver-b-holder"),
							LeaseDurationSeconds: ptr.To(int32(60)),
							AcquireTime:          ptr.To(metav1.NewMicroTime(mfsLockNow())),
							RenewTime:            ptr.To(metav1.NewMicroTime(mfsLockNow())),
						},
					}, metav1.CreateOptions{})
					gomega.Expect(err).NotTo(gomega.HaveOccurred())
					return nil, nil
				}),
		)

		_, err := driverA.driver.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: shareHandle + "#pvc-1234"})
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.Aborted))
		gomega.Expect(capturedLockCtx.Err()).To(gomega.HaveOccurred())
		gomega.Expect(errors.Is(context.Cause(capturedLockCtx), errMFSLeaseLost)).To(gomega.BeTrue())
		gomega.Expect(context.Cause(capturedLockCtx).Error()).To(gomega.ContainSubstring("ownership transferred to driver-b-holder"))

		// driverB's Lease must remain intact, and driverA's local lock must be released.
		cur, getErr := kubeClient.CoordinationV1().Leases(leaseNS).Get(ctx, leaseName, metav1.GetOptions{})
		gomega.Expect(getErr).NotTo(gomega.HaveOccurred())
		gomega.Expect(ptr.Deref(cur.Spec.HolderIdentity, "")).To(gomega.Equal("driver-b-holder"))
		gomega.Expect(driverA.driver.volumeLocks.TryAcquire(mfsVolumeLockKey(leaseID))).To(gomega.BeTrue())
		driverA.driver.volumeLocks.Release(mfsVolumeLockKey(leaseID))
	})

	ginkgo.It("maps in-flight CreateSnapshot context cancellation after Lease loss to Aborted", func(ctx context.Context) {
		origInterval := mfsShareLeaseRenewInterval
		mfsShareLeaseRenewInterval = 10 * time.Millisecond
		ginkgo.DeferCleanup(func() {
			mfsShareLeaseRenewInterval = origInterval
		})

		share := &armfileshares.FileShare{
			Tags: map[string]*string{consts.CreatedByTag: to.Ptr("azure"), mfsVolumeNameTag: to.Ptr("pvc-1234")},
			Properties: &armfileshares.FileShareProperties{
				ProvisionedStorageGiB: to.Ptr(int32(32)),
			},
		}

		driverA.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverA.shareClient, nil)
		driverA.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverA.snapshotClient, nil)
		driverA.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)
		driverA.snapshotClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234", "snap-1").
			Return(nil, newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found."))
		driverA.snapshotClient.EXPECT().BeginCreateOrUpdate(gomock.Any(), "other-rg", "pvc-1234", "snap-1", gomock.Any()).
			DoAndReturn(func(callCtx context.Context, _, _, _ string, _ armfileshares.FileShareSnapshot) (*armfileshares.FileShareSnapshot, string, error) {
				gomega.Expect(kubeClient.CoordinationV1().Leases(leaseNS).Delete(ctx, leaseName, metav1.DeleteOptions{})).To(gomega.Succeed())
				select {
				case <-callCtx.Done():
				case <-time.After(2 * time.Second):
					ginkgo.Fail("expected CreateSnapshot lockCtx to cancel after Lease deletion")
				}
				return nil, "", callCtx.Err()
			})

		_, err := driverA.driver.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
			SourceVolumeId: shareHandle + "#pvc-1234",
			Name:           "snap-1",
		})
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.Aborted))
	})

	ginkgo.DescribeTable("preserves Lease with pending snapshot and clears holder when CreateSnapshot times out or is canceled",
		func(ctx context.Context, createErr error, expectedCode codes.Code) {
			share := &armfileshares.FileShare{
				Tags: map[string]*string{consts.CreatedByTag: to.Ptr("azure"), mfsVolumeNameTag: to.Ptr("pvc-1234")},
				Properties: &armfileshares.FileShareProperties{
					ProvisionedStorageGiB: to.Ptr(int32(32)),
				},
			}
			driverA.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverA.shareClient, nil)
			driverA.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverA.snapshotClient, nil)
			driverA.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)
			driverA.snapshotClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234", "snap-1").
				Return(nil, newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found."))
			driverA.snapshotClient.EXPECT().BeginCreateOrUpdate(gomock.Any(), "other-rg", "pvc-1234", "snap-1", gomock.Any()).
				Return(nil, "", createErr)

			_, err := driverA.driver.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
				SourceVolumeId: shareHandle + "#pvc-1234",
				Name:           "snap-1",
			})
			gomega.Expect(err).To(gomega.HaveOccurred())
			if expectedCode != codes.OK {
				gomega.Expect(status.Code(err)).To(gomega.Equal(expectedCode))
			}

			lease, getErr := kubeClient.CoordinationV1().Leases(leaseNS).Get(ctx, leaseName, metav1.GetOptions{})
			gomega.Expect(getErr).NotTo(gomega.HaveOccurred())
			gomega.Expect(ptr.Deref(lease.Spec.HolderIdentity, "")).To(gomega.BeEmpty())
			gomega.Expect(lease.Annotations[mfsPendingSnapshotsAnnotation]).To(gomega.ContainSubstring(`"snap-1"`))

			// Another snapshot on driverB is not blocked and preserves snap-1 in the annotation.
			driverB.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverB.shareClient, nil)
			driverB.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverB.snapshotClient, nil)
			driverB.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)
			driverB.snapshotClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234", "snap-2").
				Return(nil, newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found."))
			driverB.snapshotClient.EXPECT().BeginCreateOrUpdate(gomock.Any(), "other-rg", "pvc-1234", "snap-2", gomock.Any()).
				Return(&armfileshares.FileShareSnapshot{
					Properties: &armfileshares.FileShareSnapshotProperties{SnapshotTime: to.Ptr("2026-12-09T00:00:00Z")},
				}, "", nil)

			_, err = driverB.driver.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
				SourceVolumeId: shareHandle + "#pvc-1234",
				Name:           "snap-2",
			})
			gomega.Expect(err).NotTo(gomega.HaveOccurred())

			leaseAfter, getErr := kubeClient.CoordinationV1().Leases(leaseNS).Get(ctx, leaseName, metav1.GetOptions{})
			gomega.Expect(getErr).NotTo(gomega.HaveOccurred())
			gomega.Expect(ptr.Deref(leaseAfter.Spec.HolderIdentity, "")).To(gomega.BeEmpty())
			gomega.Expect(leaseAfter.Annotations[mfsPendingSnapshotsAnnotation]).To(gomega.ContainSubstring(`"snap-1"`))
		},
		ginkgo.Entry("DeadlineExceeded", context.DeadlineExceeded, codes.DeadlineExceeded),
		ginkgo.Entry("Canceled", context.Canceled, codes.OK),
	)

	ginkgo.It("reconciles pending snapshot in DeleteVolume: never clears 404 on TTL, resolves only via DeleteSnapshot", func(ctx context.Context) {
		origNow := mfsLockNow
		ginkgo.DeferCleanup(func() {
			mfsLockNow = origNow
		})
		now := time.Date(2026, 12, 9, 20, 0, 0, 0, time.UTC)
		mfsLockNow = func() time.Time { return now }

		share := &armfileshares.FileShare{
			Tags: map[string]*string{consts.CreatedByTag: to.Ptr("azure"), mfsVolumeNameTag: to.Ptr("pvc-1234")},
			Properties: &armfileshares.FileShareProperties{
				ProvisionedStorageGiB: to.Ptr(int32(32)),
			},
		}
		driverA.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverA.shareClient, nil)
		driverA.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverA.snapshotClient, nil)
		driverA.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)
		driverA.snapshotClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234", "snap-1").
			Return(nil, newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found."))
		driverA.snapshotClient.EXPECT().BeginCreateOrUpdate(gomock.Any(), "other-rg", "pvc-1234", "snap-1", gomock.Any()).
			Return(nil, "", context.DeadlineExceeded)

		_, err := driverA.driver.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
			SourceVolumeId: shareHandle + "#pvc-1234",
			Name:           "snap-1",
		})
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.DeadlineExceeded))

		// 1. Transient Get 500 preserves pending snapshot and refuses delete.
		driverB.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverB.shareClient, nil)
		driverB.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverB.snapshotClient, nil)
		driverB.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)
		driverB.snapshotClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234", "snap-1").
			Return(nil, newTestARMError(http.StatusInternalServerError, "InternalServerError", "boom"))
		_, err = driverB.driver.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: shareHandle + "#pvc-1234"})
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.Internal))

		// 2. Get 404 after advancing clock well past Lease TTL STILL refuses DeleteVolume (no auto-clear on elapsed time).
		now = now.Add(1 * time.Hour)
		driverB.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverB.shareClient, nil)
		driverB.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverB.snapshotClient, nil)
		driverB.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)
		driverB.snapshotClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234", "snap-1").
			Return(nil, newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found."))
		_, err = driverB.driver.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: shareHandle + "#pvc-1234"})
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.FailedPrecondition))

		lease, getErr := kubeClient.CoordinationV1().Leases(leaseNS).Get(ctx, leaseName, metav1.GetOptions{})
		gomega.Expect(getErr).NotTo(gomega.HaveOccurred())
		gomega.Expect(lease.Annotations[mfsPendingSnapshotsAnnotation]).To(gomega.ContainSubstring(`"snap-1"`))

		// 3. Get finds snapshot -> FailedPrecondition.
		driverB.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverB.shareClient, nil)
		driverB.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverB.snapshotClient, nil)
		driverB.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)
		driverB.snapshotClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234", "snap-1").
			Return(&armfileshares.FileShareSnapshot{}, nil)
		_, err = driverB.driver.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: shareHandle + "#pvc-1234"})
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.FailedPrecondition))

		// 4. DeleteSnapshot failing with 500 preserves snap-1; DeleteSnapshot returning 404 without a resume token
		// while the share still exists returns Aborted and STILL preserves snap-1 (R4 #2); DeleteSnapshot returning nil clears snap-1 and unblocks DeleteVolume.
		driverB.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverB.snapshotClient, nil)
		driverB.snapshotClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234", "snap-1").
			Return(newTestARMError(http.StatusInternalServerError, "InternalServerError", "boom"))
		_, err = driverB.driver.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{
			SnapshotId: shareHandle + "/fileShareSnapshots/snap-1",
		})
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.Internal))
		lease, getErr = kubeClient.CoordinationV1().Leases(leaseNS).Get(ctx, leaseName, metav1.GetOptions{})
		gomega.Expect(getErr).NotTo(gomega.HaveOccurred())
		gomega.Expect(lease.Annotations[mfsPendingSnapshotsAnnotation]).To(gomega.ContainSubstring(`"snap-1"`))

		driverB.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverB.snapshotClient, nil)
		driverB.snapshotClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234", "snap-1").
			Return(newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found."))
		driverB.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverB.shareClient, nil)
		driverB.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)
		_, err = driverB.driver.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{
			SnapshotId: shareHandle + "/fileShareSnapshots/snap-1",
		})
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.Aborted))
		lease, getErr = kubeClient.CoordinationV1().Leases(leaseNS).Get(ctx, leaseName, metav1.GetOptions{})
		gomega.Expect(getErr).NotTo(gomega.HaveOccurred())
		gomega.Expect(lease.Annotations[mfsPendingSnapshotsAnnotation]).To(gomega.ContainSubstring(`"snap-1"`))

		driverB.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverB.snapshotClient, nil)
		driverB.snapshotClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234", "snap-1").
			Return(nil)
		_, err = driverB.driver.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{
			SnapshotId: shareHandle + "/fileShareSnapshots/snap-1",
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		driverB.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverB.shareClient, nil)
		driverB.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverB.snapshotClient, nil)
		gomock.InOrder(
			driverB.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil),
			driverB.snapshotClient.EXPECT().List(gomock.Any(), "other-rg", "pvc-1234").Return(nil, nil),
			driverB.shareClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234").Return(nil),
		)
		_, err = driverB.driver.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: shareHandle + "#pvc-1234"})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		allLeases, listErr := kubeClient.CoordinationV1().Leases(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
		gomega.Expect(listErr).NotTo(gomega.HaveOccurred())
		gomega.Expect(allLeases.Items).To(gomega.BeEmpty())
	})

	ginkgo.It("blocks DeleteSnapshot on driverB while CreateSnapshot holds the Lease on driverA, and clears marker on nil Delete", func(ctx context.Context) {
		share := &armfileshares.FileShare{
			Tags: map[string]*string{consts.CreatedByTag: to.Ptr("azure"), mfsVolumeNameTag: to.Ptr("pvc-1234")},
			Properties: &armfileshares.FileShareProperties{
				ProvisionedStorageGiB: to.Ptr(int32(32)),
			},
		}
		var contendedDeleteSnapErr error
		driverA.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverA.shareClient, nil)
		driverA.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverA.snapshotClient, nil)
		driverA.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)
		driverA.snapshotClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234", "snap-1").
			Return(nil, newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found."))
		driverA.snapshotClient.EXPECT().BeginCreateOrUpdate(gomock.Any(), "other-rg", "pvc-1234", "snap-1", gomock.Any()).
			DoAndReturn(func(callCtx context.Context, _, _, _ string, _ armfileshares.FileShareSnapshot) (*armfileshares.FileShareSnapshot, string, error) {
				_, contendedDeleteSnapErr = driverB.driver.DeleteSnapshot(callCtx, &csi.DeleteSnapshotRequest{
					SnapshotId: shareHandle + "/fileShareSnapshots/snap-1",
				})
				return nil, "", context.DeadlineExceeded
			})

		_, err := driverA.driver.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
			SourceVolumeId: shareHandle + "#pvc-1234",
			Name:           "snap-1",
		})
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.DeadlineExceeded))
		gomega.Expect(status.Code(contendedDeleteSnapErr)).To(gomega.Equal(codes.Aborted))

		// Successful (nil) DeleteSnapshot clears snap-1 and deletes the Lease.
		driverB.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverB.snapshotClient, nil)
		driverB.snapshotClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234", "snap-1").Return(nil)
		_, err = driverB.driver.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{
			SnapshotId: shareHandle + "/fileShareSnapshots/snap-1",
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		allLeases, listErr := kubeClient.CoordinationV1().Leases(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
		gomega.Expect(listErr).NotTo(gomega.HaveOccurred())
		gomega.Expect(allLeases.Items).To(gomega.BeEmpty())
	})

	ginkgo.It("fails closed at mfsMaxPendingSnapshots without evicting or calling Azure BeginCreateOrUpdate", func(ctx context.Context) {
		pending := make(map[string]mfsPendingSnapshot, mfsMaxPendingSnapshots)
		t0 := time.Date(2026, 12, 10, 20, 0, 0, 0, time.UTC)
		for i := 0; i < mfsMaxPendingSnapshots; i++ {
			pending["snap-"+strconv.Itoa(i)] = mfsPendingSnapshot{RecordedAt: t0.Add(time.Duration(i) * time.Second)}
		}
		_, err := kubeClient.CoordinationV1().Leases(leaseNS).Create(ctx, &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{
				Name:        leaseName,
				Annotations: map[string]string{mfsPendingSnapshotsAnnotation: encodeMFSPendingSnapshots(pending)},
			},
		}, metav1.CreateOptions{})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		share := &armfileshares.FileShare{
			Tags: map[string]*string{consts.CreatedByTag: to.Ptr("azure"), mfsVolumeNameTag: to.Ptr("pvc-1234")},
			Properties: &armfileshares.FileShareProperties{
				ProvisionedStorageGiB: to.Ptr(int32(32)),
			},
		}
		driverA.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverA.shareClient, nil)
		driverA.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverA.snapshotClient, nil)
		driverA.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)
		driverA.snapshotClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234", "snap-new").
			Return(nil, newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found."))

		_, err = driverA.driver.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
			SourceVolumeId: shareHandle + "#pvc-1234",
			Name:           "snap-new",
		})
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.ResourceExhausted))

		lease, getErr := kubeClient.CoordinationV1().Leases(leaseNS).Get(ctx, leaseName, metav1.GetOptions{})
		gomega.Expect(getErr).NotTo(gomega.HaveOccurred())
		parsed, parseErr := parseMFSPendingSnapshots(lease.Annotations)
		gomega.Expect(parseErr).NotTo(gomega.HaveOccurred())
		gomega.Expect(parsed).To(gomega.HaveLen(mfsMaxPendingSnapshots))
		gomega.Expect(parsed).To(gomega.HaveKey("snap-0"))
		gomega.Expect(parsed).NotTo(gomega.HaveKey("snap-new"))
	})

	// Decisive R3 #1 crash test: intent is persisted on the Lease BEFORE CreateOrUpdate runs,
	// so even if driverA crashes without running Release(), driverB reconciles it after Lease expiry.
	ginkgo.It("persists pending snapshot before Azure PUT and blocks DeleteVolume after controllerA crash", func(ctx context.Context) {
		origNow := mfsLockNow
		origInterval := mfsShareLeaseRenewInterval
		ginkgo.DeferCleanup(func() {
			mfsLockNow = origNow
			mfsShareLeaseRenewInterval = origInterval
		})
		var now atomic.Pointer[time.Time]
		t0 := time.Date(2026, 12, 10, 20, 0, 0, 0, time.UTC)
		now.Store(&t0)
		mfsLockNow = func() time.Time { return *now.Load() }
		mfsShareLeaseRenewInterval = 10 * time.Millisecond

		share := &armfileshares.FileShare{
			Tags: map[string]*string{consts.CreatedByTag: to.Ptr("azure"), mfsVolumeNameTag: to.Ptr("pvc-1234")},
			Properties: &armfileshares.FileShareProperties{
				ProvisionedStorageGiB: to.Ptr(int32(32)),
			},
		}

		// Prevent driverA's renewer from renewing once crash time advances.
		var crashed atomic.Bool
		kubeClient.PrependReactor("update", "leases", func(k8stesting.Action) (bool, runtime.Object, error) {
			if crashed.Load() {
				return true, nil, apierrors.NewInternalError(errors.New("driverA crashed"))
			}
			return false, nil, nil
		})

		driverA.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverA.shareClient, nil)
		driverA.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverA.snapshotClient, nil)
		driverA.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)
		driverA.snapshotClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234", "snap-1").
			Return(nil, newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found."))
		driverA.snapshotClient.EXPECT().BeginCreateOrUpdate(gomock.Any(), "other-rg", "pvc-1234", "snap-1", gomock.Any()).
			DoAndReturn(func(callCtx context.Context, _, _, _ string, _ armfileshares.FileShareSnapshot) (*armfileshares.FileShareSnapshot, string, error) {
				// Lease MUST already hold snap-1 before BeginCreateOrUpdate executes.
				lease, getErr := kubeClient.CoordinationV1().Leases(leaseNS).Get(ctx, leaseName, metav1.GetOptions{})
				gomega.Expect(getErr).NotTo(gomega.HaveOccurred())
				gomega.Expect(ptr.Deref(lease.Spec.HolderIdentity, "")).NotTo(gomega.BeEmpty())
				gomega.Expect(lease.Annotations[mfsPendingSnapshotsAnnotation]).To(gomega.ContainSubstring(`"snap-1"`))

				// Simulate driverA crashing: stop renewals and advance clock past Lease TTL so lockCtx cancels (releaseMFSLease skipped).
				crashed.Store(true)
				expired := t0.Add(2 * time.Minute)
				now.Store(&expired)
				select {
				case <-callCtx.Done():
				case <-time.After(2 * time.Second):
					ginkgo.Fail("expected driverA lockCtx to cancel after simulated crash TTL expiry")
				}
				return nil, "", callCtx.Err()
			})

		_, err := driverA.driver.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
			SourceVolumeId: shareHandle + "#pvc-1234",
			Name:           "snap-1",
		})
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.Aborted))

		// driverB takes over the expired Lease, sees snap-1, reconciles via Get, and refuses DeleteVolume.
		crashed.Store(false)
		driverB.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverB.shareClient, nil)
		driverB.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverB.snapshotClient, nil)
		driverB.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)
		driverB.snapshotClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234", "snap-1").
			Return(&armfileshares.FileShareSnapshot{}, nil)

		_, err = driverB.driver.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: shareHandle + "#pvc-1234"})
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.FailedPrecondition))
	})

	ginkgo.DescribeTable("aborts CreateSnapshot before Azure PUT when persisting pending snapshot fails",
		func(ctx context.Context, updateErr error, expectedCode codes.Code, clearReactor bool) {
			share := &armfileshares.FileShare{
				Tags: map[string]*string{consts.CreatedByTag: to.Ptr("azure"), mfsVolumeNameTag: to.Ptr("pvc-1234")},
				Properties: &armfileshares.FileShareProperties{
					ProvisionedStorageGiB: to.Ptr(int32(32)),
				},
			}
			kubeClient.PrependReactor("update", "leases", func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, updateErr
			})

			// Zero expectations on snapshotClient.CreateOrUpdate: must not be called.
			driverA.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverA.shareClient, nil)
			driverA.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverA.snapshotClient, nil)
			driverA.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)
			driverA.snapshotClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234", "snap-1").
				Return(nil, newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found."))

			_, err := driverA.driver.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
				SourceVolumeId: shareHandle + "#pvc-1234",
				Name:           "snap-1",
			})
			gomega.Expect(status.Code(err)).To(gomega.Equal(expectedCode))
			gomega.Expect(driverA.driver.volumeLocks.TryAcquire(mfsVolumeLockKey(leaseID))).To(gomega.BeTrue())
			driverA.driver.volumeLocks.Release(mfsVolumeLockKey(leaseID))
			if clearReactor {
				kubeClient.ReactionChain = kubeClient.ReactionChain[1:]
				allLeases, listErr := kubeClient.CoordinationV1().Leases(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
				gomega.Expect(listErr).NotTo(gomega.HaveOccurred())
				gomega.Expect(allLeases.Items).To(gomega.BeEmpty())
			}
		},
		ginkgo.Entry("transient 500 returns Unavailable", apierrors.NewInternalError(errors.New("etcd down")), codes.Unavailable, true),
		ginkgo.Entry("409 Conflict returns Aborted", apierrors.NewConflict(coordinationv1.Resource("leases"), leaseName, nil), codes.Aborted, false),
	)

	ginkgo.It("clears persisted pending snapshot and deletes Lease on definitive 4xx BeginCreateOrUpdate error", func(ctx context.Context) {
		share := &armfileshares.FileShare{
			Tags: map[string]*string{consts.CreatedByTag: to.Ptr("azure"), mfsVolumeNameTag: to.Ptr("pvc-1234")},
			Properties: &armfileshares.FileShareProperties{
				ProvisionedStorageGiB: to.Ptr(int32(32)),
			},
		}
		driverA.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverA.shareClient, nil)
		driverA.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverA.snapshotClient, nil)
		driverA.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)
		driverA.snapshotClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234", "snap-1").
			Return(nil, newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found."))
		driverA.snapshotClient.EXPECT().BeginCreateOrUpdate(gomock.Any(), "other-rg", "pvc-1234", "snap-1", gomock.Any()).
			DoAndReturn(func(context.Context, string, string, string, armfileshares.FileShareSnapshot) (*armfileshares.FileShareSnapshot, string, error) {
				lease, getErr := kubeClient.CoordinationV1().Leases(leaseNS).Get(ctx, leaseName, metav1.GetOptions{})
				gomega.Expect(getErr).NotTo(gomega.HaveOccurred())
				gomega.Expect(lease.Annotations[mfsPendingSnapshotsAnnotation]).To(gomega.ContainSubstring(`"snap-1"`))
				return nil, "", newTestARMError(http.StatusForbidden, "AuthorizationFailed", "denied")
			})

		_, err := driverA.driver.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
			SourceVolumeId: shareHandle + "#pvc-1234",
			Name:           "snap-1",
		})
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.PermissionDenied))

		allLeases, listErr := kubeClient.CoordinationV1().Leases(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
		gomega.Expect(listErr).NotTo(gomega.HaveOccurred())
		gomega.Expect(allLeases.Items).To(gomega.BeEmpty())
	})

	ginkgo.It("completes CreateSnapshot inline LRO on 202 + ResumeCreateOrUpdate success and clears on terminal 2xx failure", func(ctx context.Context) {
		share := &armfileshares.FileShare{
			Tags: map[string]*string{consts.CreatedByTag: to.Ptr("azure"), mfsVolumeNameTag: to.Ptr("pvc-1234")},
			Properties: &armfileshares.FileShareProperties{
				ProvisionedStorageGiB: to.Ptr(int32(32)),
			},
		}
		// 1. Inline 202 + ResumeCreateOrUpdate success returns Resume's snapshot and deletes Lease.
		driverA.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverA.shareClient, nil)
		driverA.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverA.snapshotClient, nil)
		gomock.InOrder(
			driverA.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil),
			driverA.snapshotClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234", "snap-1").
				Return(nil, newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found.")),
			driverA.snapshotClient.EXPECT().BeginCreateOrUpdate(gomock.Any(), "other-rg", "pvc-1234", "snap-1", gomock.Any()).
				Return(nil, "inline-tok-1", nil),
			driverA.snapshotClient.EXPECT().ResumeCreateOrUpdate(gomock.Any(), "other-rg", "inline-tok-1").
				DoAndReturn(func(context.Context, string, string) (*armfileshares.FileShareSnapshot, error) {
					lease, getErr := kubeClient.CoordinationV1().Leases(leaseNS).Get(ctx, leaseName, metav1.GetOptions{})
					gomega.Expect(getErr).NotTo(gomega.HaveOccurred())
					gomega.Expect(lease.Annotations[mfsPendingSnapshotsAnnotation]).To(gomega.ContainSubstring(`"inline-tok-1"`))
					return &armfileshares.FileShareSnapshot{
						Properties: &armfileshares.FileShareSnapshotProperties{SnapshotTime: to.Ptr("2026-12-11T01:02:03Z")},
					}, nil
				}),
		)
		resp, err := driverA.driver.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
			SourceVolumeId: shareHandle + "#pvc-1234",
			Name:           "snap-1",
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(resp.Snapshot.ReadyToUse).To(gomega.BeTrue())
		gomega.Expect(resp.Snapshot.CreationTime.AsTime()).To(gomega.Equal(time.Date(2026, 12, 11, 1, 2, 3, 0, time.UTC)))

		allLeases, listErr := kubeClient.CoordinationV1().Leases(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
		gomega.Expect(listErr).NotTo(gomega.HaveOccurred())
		gomega.Expect(allLeases.Items).To(gomega.BeEmpty())

		// 2. Inline 202 + ResumeCreateOrUpdate 200 OperationFailed clears Lease and returns error.
		driverB.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverB.shareClient, nil)
		driverB.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverB.snapshotClient, nil)
		gomock.InOrder(
			driverB.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil),
			driverB.snapshotClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234", "snap-2").
				Return(nil, newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found.")),
			driverB.snapshotClient.EXPECT().BeginCreateOrUpdate(gomock.Any(), "other-rg", "pvc-1234", "snap-2", gomock.Any()).
				Return(nil, "inline-tok-2", nil),
			driverB.snapshotClient.EXPECT().ResumeCreateOrUpdate(gomock.Any(), "other-rg", "inline-tok-2").
				Return(nil, newTestARMError(http.StatusOK, "OperationFailed", "create failed")),
		)
		_, err = driverB.driver.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
			SourceVolumeId: shareHandle + "#pvc-1234",
			Name:           "snap-2",
		})
		gomega.Expect(err).To(gomega.HaveOccurred())

		allLeases, listErr = kubeClient.CoordinationV1().Leases(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
		gomega.Expect(listErr).NotTo(gomega.HaveOccurred())
		gomega.Expect(allLeases.Items).To(gomega.BeEmpty())
	})

	ginkgo.It("persists LRO resume token on 202, preserves intent on poll 403, and resumes on retry without re-submitting PUT", func(ctx context.Context) {
		share := &armfileshares.FileShare{
			Tags: map[string]*string{consts.CreatedByTag: to.Ptr("azure"), mfsVolumeNameTag: to.Ptr("pvc-1234")},
			Properties: &armfileshares.FileShareProperties{
				ProvisionedStorageGiB: to.Ptr(int32(32)),
			},
		}
		driverA.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverA.shareClient, nil)
		driverA.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverA.snapshotClient, nil)
		driverA.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)
		driverA.snapshotClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234", "snap-1").
			Return(nil, newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found."))
		driverA.snapshotClient.EXPECT().BeginCreateOrUpdate(gomock.Any(), "other-rg", "pvc-1234", "snap-1", gomock.Any()).
			Return(nil, "resume-tok-1", nil)
		driverA.snapshotClient.EXPECT().ResumeCreateOrUpdate(gomock.Any(), "other-rg", "resume-tok-1").
			DoAndReturn(func(context.Context, string, string) (*armfileshares.FileShareSnapshot, error) {
				lease, getErr := kubeClient.CoordinationV1().Leases(leaseNS).Get(ctx, leaseName, metav1.GetOptions{})
				gomega.Expect(getErr).NotTo(gomega.HaveOccurred())
				gomega.Expect(lease.Annotations[mfsPendingSnapshotsAnnotation]).To(gomega.ContainSubstring(`"resume-tok-1"`))
				return nil, newTestARMError(http.StatusForbidden, "AuthorizationFailed", "poll denied")
			})

		_, err := driverA.driver.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
			SourceVolumeId: shareHandle + "#pvc-1234",
			Name:           "snap-1",
		})
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.PermissionDenied))

		// Pending entry + resume token MUST survive poll 403.
		lease, getErr := kubeClient.CoordinationV1().Leases(leaseNS).Get(ctx, leaseName, metav1.GetOptions{})
		gomega.Expect(getErr).NotTo(gomega.HaveOccurred())
		gomega.Expect(lease.Annotations[mfsPendingSnapshotsAnnotation]).To(gomega.ContainSubstring(`"resume-tok-1"`))

		// Stored-token retry hitting poll 403 keeps token; stored-token retry hitting 200 OperationFailed clears Lease.
		driverA.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverA.shareClient, nil)
		driverA.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverA.snapshotClient, nil)
		driverA.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)
		driverA.snapshotClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234", "snap-1").
			Return(nil, newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found."))
		driverA.snapshotClient.EXPECT().ResumeCreateOrUpdate(gomock.Any(), "other-rg", "resume-tok-1").
			Return(nil, newTestARMError(http.StatusForbidden, "AuthorizationFailed", "poll still denied"))
		_, err = driverA.driver.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
			SourceVolumeId: shareHandle + "#pvc-1234",
			Name:           "snap-1",
		})
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.PermissionDenied))
		lease, getErr = kubeClient.CoordinationV1().Leases(leaseNS).Get(ctx, leaseName, metav1.GetOptions{})
		gomega.Expect(getErr).NotTo(gomega.HaveOccurred())
		gomega.Expect(lease.Annotations[mfsPendingSnapshotsAnnotation]).To(gomega.ContainSubstring(`"resume-tok-1"`))

		// Retry on driverB resumes directly via ResumeCreateOrUpdate (zero BeginCreateOrUpdate calls) and clears Lease.
		driverB.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverB.shareClient, nil)
		driverB.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverB.snapshotClient, nil)
		driverB.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)
		driverB.snapshotClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234", "snap-1").
			Return(nil, newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found."))
		driverB.snapshotClient.EXPECT().ResumeCreateOrUpdate(gomock.Any(), "other-rg", "resume-tok-1").
			Return(&armfileshares.FileShareSnapshot{
				Properties: &armfileshares.FileShareSnapshotProperties{SnapshotTime: to.Ptr("2026-12-11T00:00:00Z")},
			}, nil)

		resp, err := driverB.driver.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
			SourceVolumeId: shareHandle + "#pvc-1234",
			Name:           "snap-1",
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(resp.Snapshot.ReadyToUse).To(gomega.BeTrue())

		allLeases, listErr := kubeClient.CoordinationV1().Leases(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
		gomega.Expect(listErr).NotTo(gomega.HaveOccurred())
		gomega.Expect(allLeases.Items).To(gomega.BeEmpty())

		// Stored-token terminal 200 OperationFailed clears Lease.
		_, err = kubeClient.CoordinationV1().Leases(leaseNS).Create(ctx, &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{
				Name: leaseName,
				Annotations: map[string]string{
					mfsPendingSnapshotsAnnotation: encodeMFSPendingSnapshots(map[string]mfsPendingSnapshot{
						"snap-term": {RecordedAt: time.Now().UTC(), ResumeToken: "tok-term"},
					}),
				},
			},
		}, metav1.CreateOptions{})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		driverB.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverB.shareClient, nil)
		driverB.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverB.snapshotClient, nil)
		driverB.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)
		driverB.snapshotClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234", "snap-term").
			Return(nil, newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found."))
		driverB.snapshotClient.EXPECT().ResumeCreateOrUpdate(gomock.Any(), "other-rg", "tok-term").
			Return(nil, newTestARMError(http.StatusOK, "OperationFailed", "create failed"))
		_, err = driverB.driver.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
			SourceVolumeId: shareHandle + "#pvc-1234",
			Name:           "snap-term",
		})
		gomega.Expect(err).To(gomega.HaveOccurred())
		allLeases, listErr = kubeClient.CoordinationV1().Leases(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
		gomega.Expect(listErr).NotTo(gomega.HaveOccurred())
		gomega.Expect(allLeases.Items).To(gomega.BeEmpty())
	})

	ginkgo.DescribeTable("preserves pre-existing pending intent when CreateSnapshot retry hits 4xx on BeginCreateOrUpdate",
		func(ctx context.Context, retryErr error) {
			origNow := mfsLockNow
			ginkgo.DeferCleanup(func() { mfsLockNow = origNow })
			t0 := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
			mfsLockNow = func() time.Time { return t0 }

			share := &armfileshares.FileShare{
				Tags: map[string]*string{consts.CreatedByTag: to.Ptr("azure"), mfsVolumeNameTag: to.Ptr("pvc-1234")},
				Properties: &armfileshares.FileShareProperties{
					ProvisionedStorageGiB: to.Ptr(int32(32)),
				},
			}
			// First attempt times out without a resume token, leaving snap-1 pending.
			driverA.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverA.shareClient, nil)
			driverA.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverA.snapshotClient, nil)
			driverA.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)
			driverA.snapshotClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234", "snap-1").
				Return(nil, newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found."))
			driverA.snapshotClient.EXPECT().BeginCreateOrUpdate(gomock.Any(), "other-rg", "pvc-1234", "snap-1", gomock.Any()).
				Return(nil, "", context.DeadlineExceeded)
			_, err := driverA.driver.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
				SourceVolumeId: shareHandle + "#pvc-1234",
				Name:           "snap-1",
			})
			gomega.Expect(status.Code(err)).To(gomega.Equal(codes.DeadlineExceeded))

			// Second attempt hits 4xx on BeginCreateOrUpdate: must NOT clear snap-1.
			driverB.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverB.shareClient, nil)
			driverB.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverB.snapshotClient, nil)
			driverB.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)
			driverB.snapshotClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234", "snap-1").
				Return(nil, newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found."))
			driverB.snapshotClient.EXPECT().BeginCreateOrUpdate(gomock.Any(), "other-rg", "pvc-1234", "snap-1", gomock.Any()).
				Return(nil, "", retryErr)
			_, err = driverB.driver.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
				SourceVolumeId: shareHandle + "#pvc-1234",
				Name:           "snap-1",
			})
			gomega.Expect(err).To(gomega.HaveOccurred())

			lease, getErr := kubeClient.CoordinationV1().Leases(leaseNS).Get(ctx, leaseName, metav1.GetOptions{})
			gomega.Expect(getErr).NotTo(gomega.HaveOccurred())
			gomega.Expect(lease.Annotations[mfsPendingSnapshotsAnnotation]).To(gomega.ContainSubstring(`"snap-1"`))
		},
		ginkgo.Entry("409 Conflict", newTestARMError(http.StatusConflict, "Conflict", "provisioning in progress")),
		ginkgo.Entry("403 Forbidden", newTestARMError(http.StatusForbidden, "AuthorizationFailed", "denied")),
		ginkgo.Entry("400 BadRequest", newTestARMError(http.StatusBadRequest, "BadRequest", "bad")),
	)

	ginkgo.It("preserves original RecordedAt when retry of token-less pending snapshot receives a 202 resume token", func(ctx context.Context) {
		origNow := mfsLockNow
		ginkgo.DeferCleanup(func() { mfsLockNow = origNow })
		t0 := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
		t1 := t0.Add(5 * time.Minute)
		now := t0
		mfsLockNow = func() time.Time { return now }

		share := &armfileshares.FileShare{
			Tags: map[string]*string{consts.CreatedByTag: to.Ptr("azure"), mfsVolumeNameTag: to.Ptr("pvc-1234")},
			Properties: &armfileshares.FileShareProperties{
				ProvisionedStorageGiB: to.Ptr(int32(32)),
			},
		}
		_, err := kubeClient.CoordinationV1().Leases(leaseNS).Create(ctx, &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{
				Name: leaseName,
				Annotations: map[string]string{
					mfsPendingSnapshotsAnnotation: encodeMFSPendingSnapshots(map[string]mfsPendingSnapshot{
						"snap-1": {RecordedAt: t0},
					}),
				},
			},
		}, metav1.CreateOptions{})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		now = t1
		driverA.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverA.shareClient, nil)
		driverA.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverA.snapshotClient, nil)
		driverA.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)
		driverA.snapshotClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234", "snap-1").
			Return(nil, newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found."))
		driverA.snapshotClient.EXPECT().BeginCreateOrUpdate(gomock.Any(), "other-rg", "pvc-1234", "snap-1", gomock.Any()).
			Return(nil, "tok-retry", nil)
		driverA.snapshotClient.EXPECT().ResumeCreateOrUpdate(gomock.Any(), "other-rg", "tok-retry").
			DoAndReturn(func(context.Context, string, string) (*armfileshares.FileShareSnapshot, error) {
				lease, getErr := kubeClient.CoordinationV1().Leases(leaseNS).Get(ctx, leaseName, metav1.GetOptions{})
				gomega.Expect(getErr).NotTo(gomega.HaveOccurred())
				parsed, parseErr := parseMFSPendingSnapshots(lease.Annotations)
				gomega.Expect(parseErr).NotTo(gomega.HaveOccurred())
				gomega.Expect(parsed["snap-1"].RecordedAt).To(gomega.Equal(t0))
				gomega.Expect(parsed["snap-1"].ResumeToken).To(gomega.Equal("tok-retry"))
				return nil, newTestARMError(http.StatusForbidden, "AuthorizationFailed", "poll denied")
			})

		_, err = driverA.driver.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
			SourceVolumeId: shareHandle + "#pvc-1234",
			Name:           "snap-1",
		})
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.PermissionDenied))
	})

	ginkgo.It("reconciles pending LRO token in DeleteVolume and DeleteSnapshot", func(ctx context.Context) {
		share := &armfileshares.FileShare{
			Tags: map[string]*string{consts.CreatedByTag: to.Ptr("azure"), mfsVolumeNameTag: to.Ptr("pvc-1234")},
			Properties: &armfileshares.FileShareProperties{
				ProvisionedStorageGiB: to.Ptr(int32(32)),
			},
		}
		_, err := kubeClient.CoordinationV1().Leases(leaseNS).Create(ctx, &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{
				Name: leaseName,
				Annotations: map[string]string{
					mfsPendingSnapshotsAnnotation: encodeMFSPendingSnapshots(map[string]mfsPendingSnapshot{
						"snap-1": {RecordedAt: time.Now().UTC(), ResumeToken: "resume-tok-1"},
					}),
				},
			},
		}, metav1.CreateOptions{})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		// 1. DeleteVolume: Get returns 404, ResumeCreateOrUpdate (with bounded deadline) returns poll 403 -> FailedPrecondition, token preserved.
		driverA.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverA.shareClient, nil)
		driverA.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverA.snapshotClient, nil)
		driverA.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)
		driverA.snapshotClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234", "snap-1").
			Return(nil, newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found."))
		driverA.snapshotClient.EXPECT().ResumeCreateOrUpdate(gomock.Any(), "other-rg", "resume-tok-1").
			DoAndReturn(func(pollCtx context.Context, _, _ string) (*armfileshares.FileShareSnapshot, error) {
				deadline, ok := pollCtx.Deadline()
				gomega.Expect(ok).To(gomega.BeTrue())
				gomega.Expect(time.Until(deadline)).To(gomega.BeNumerically("<=", mfsPendingSnapshotResumeTimeout+time.Second))
				return nil, newTestARMError(http.StatusForbidden, "AuthorizationFailed", "poll denied")
			})
		_, err = driverA.driver.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: shareHandle + "#pvc-1234"})
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.FailedPrecondition))
		gomega.Expect(err.Error()).To(gomega.ContainSubstring("unresolved create outcome"))
		lease, getErr := kubeClient.CoordinationV1().Leases(leaseNS).Get(ctx, leaseName, metav1.GetOptions{})
		gomega.Expect(getErr).NotTo(gomega.HaveOccurred())
		gomega.Expect(lease.Annotations[mfsPendingSnapshotsAnnotation]).To(gomega.ContainSubstring(`"resume-tok-1"`))

		// 1b. DeleteVolume: Get returns 404, ResumeCreateOrUpdate returns 410 Gone (expired) -> FailedPrecondition ("unresolved create outcome").
		driverA.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverA.shareClient, nil)
		driverA.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverA.snapshotClient, nil)
		driverA.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)
		driverA.snapshotClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234", "snap-1").
			Return(nil, newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found."))
		driverA.snapshotClient.EXPECT().ResumeCreateOrUpdate(gomock.Any(), "other-rg", "resume-tok-1").
			Return(nil, newTestARMError(http.StatusGone, "Gone", "op expired"))
		_, err = driverA.driver.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: shareHandle + "#pvc-1234"})
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.FailedPrecondition))
		gomega.Expect(err.Error()).To(gomega.ContainSubstring("unresolved create outcome"))

		// 1c. DeleteVolume: Get returns 404, ResumeCreateOrUpdate succeeds -> FailedPrecondition ("has snapshot").
		driverA.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverA.shareClient, nil)
		driverA.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverA.snapshotClient, nil)
		driverA.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil)
		driverA.snapshotClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234", "snap-1").
			Return(nil, newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found."))
		driverA.snapshotClient.EXPECT().ResumeCreateOrUpdate(gomock.Any(), "other-rg", "resume-tok-1").
			Return(&armfileshares.FileShareSnapshot{}, nil)
		_, err = driverA.driver.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: shareHandle + "#pvc-1234"})
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.FailedPrecondition))
		gomega.Expect(err.Error()).To(gomega.ContainSubstring("because it has snapshot"))

		// 2. DeleteSnapshot: ResumeCreateOrUpdate returns poll 403 -> fails closed without calling Delete or clearing token.
		driverA.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverA.snapshotClient, nil)
		driverA.snapshotClient.EXPECT().ResumeCreateOrUpdate(gomock.Any(), "other-rg", "resume-tok-1").
			Return(nil, newTestARMError(http.StatusForbidden, "AuthorizationFailed", "poll denied"))
		_, err = driverA.driver.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{
			SnapshotId: shareHandle + "/fileShareSnapshots/snap-1",
		})
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.PermissionDenied))
		lease, getErr = kubeClient.CoordinationV1().Leases(leaseNS).Get(ctx, leaseName, metav1.GetOptions{})
		gomega.Expect(getErr).NotTo(gomega.HaveOccurred())
		gomega.Expect(lease.Annotations[mfsPendingSnapshotsAnnotation]).To(gomega.ContainSubstring(`"resume-tok-1"`))

		// 3. DeleteVolume: Get returns 404, ResumeCreateOrUpdate returns terminal 200 OperationFailed -> clears snap-1 and deletes share.
		driverB.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverB.shareClient, nil)
		driverB.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverB.snapshotClient, nil)
		gomock.InOrder(
			driverB.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil),
			driverB.snapshotClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234", "snap-1").
				Return(nil, newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found.")),
			driverB.snapshotClient.EXPECT().ResumeCreateOrUpdate(gomock.Any(), "other-rg", "resume-tok-1").
				Return(nil, newTestARMError(http.StatusOK, "OperationFailed", "create failed")),
			driverB.snapshotClient.EXPECT().List(gomock.Any(), "other-rg", "pvc-1234").Return(nil, nil),
			driverB.shareClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234").Return(nil),
		)
		_, err = driverB.driver.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: shareHandle + "#pvc-1234"})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		allLeases, listErr := kubeClient.CoordinationV1().Leases(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
		gomega.Expect(listErr).NotTo(gomega.HaveOccurred())
		gomega.Expect(allLeases.Items).To(gomega.BeEmpty())
	})

	ginkgo.It("falls back on expired 404/410 resume token and clears token-less pending snapshot when share is 404", func(ctx context.Context) {
		share := &armfileshares.FileShare{
			Tags: map[string]*string{consts.CreatedByTag: to.Ptr("azure"), mfsVolumeNameTag: to.Ptr("pvc-1234")},
			Properties: &armfileshares.FileShareProperties{
				ProvisionedStorageGiB: to.Ptr(int32(32)),
			},
		}
		_, err := kubeClient.CoordinationV1().Leases(leaseNS).Create(ctx, &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{
				Name: leaseName,
				Annotations: map[string]string{
					mfsPendingSnapshotsAnnotation: encodeMFSPendingSnapshots(map[string]mfsPendingSnapshot{
						"snap-1": {RecordedAt: time.Now().UTC(), ResumeToken: "expired-tok"},
					}),
				},
			},
		}, metav1.CreateOptions{})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		// 1. CreateSnapshot sees expired 410 on ResumeCreateOrUpdate -> falls back to BeginCreateOrUpdate and succeeds.
		driverA.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverA.shareClient, nil)
		driverA.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverA.snapshotClient, nil)
		gomock.InOrder(
			driverA.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").Return(share, nil),
			driverA.snapshotClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234", "snap-1").
				Return(nil, newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found.")),
			driverA.snapshotClient.EXPECT().ResumeCreateOrUpdate(gomock.Any(), "other-rg", "expired-tok").
				Return(nil, newTestARMError(http.StatusGone, "Gone", "operation expired")),
			driverA.snapshotClient.EXPECT().BeginCreateOrUpdate(gomock.Any(), "other-rg", "pvc-1234", "snap-1", gomock.Any()).
				Return(&armfileshares.FileShareSnapshot{
					Properties: &armfileshares.FileShareSnapshotProperties{SnapshotTime: to.Ptr("2026-12-11T00:00:00Z")},
				}, "", nil),
		)
		resp, err := driverA.driver.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
			SourceVolumeId: shareHandle + "#pvc-1234",
			Name:           "snap-1",
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(resp.Snapshot.ReadyToUse).To(gomega.BeTrue())

		// 2. DeleteSnapshot with expired 404 token and missing share (404 on shareClient.Get) clears marker and succeeds.
		_, err = kubeClient.CoordinationV1().Leases(leaseNS).Create(ctx, &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{
				Name: leaseName,
				Annotations: map[string]string{
					mfsPendingSnapshotsAnnotation: encodeMFSPendingSnapshots(map[string]mfsPendingSnapshot{
						"snap-1": {RecordedAt: time.Now().UTC(), ResumeToken: "expired-tok"},
					}),
				},
			},
		}, metav1.CreateOptions{})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		driverB.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverB.snapshotClient, nil)
		driverB.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverB.shareClient, nil)
		gomock.InOrder(
			driverB.snapshotClient.EXPECT().ResumeCreateOrUpdate(gomock.Any(), "other-rg", "expired-tok").
				Return(nil, newTestARMError(http.StatusNotFound, "NotFound", "operation not found")),
			driverB.snapshotClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234", "snap-1").
				Return(newTestARMError(http.StatusNotFound, "ResourceNotFound", "share gone")),
			driverB.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").
				Return(nil, newTestARMError(http.StatusNotFound, "ResourceNotFound", "share gone")),
		)
		_, err = driverB.driver.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{
			SnapshotId: shareHandle + "/fileShareSnapshots/snap-1",
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		allLeases, listErr := kubeClient.CoordinationV1().Leases(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
		gomega.Expect(listErr).NotTo(gomega.HaveOccurred())
		gomega.Expect(allLeases.Items).To(gomega.BeEmpty())

		// 3. DeleteSnapshot with token-less pending snapshot: Delete 404 + shareClient.Get 500 stays Aborted and preserves marker.
		_, err = kubeClient.CoordinationV1().Leases(leaseNS).Create(ctx, &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{
				Name: leaseName,
				Annotations: map[string]string{
					mfsPendingSnapshotsAnnotation: encodeMFSPendingSnapshots(map[string]mfsPendingSnapshot{
						"snap-err": {RecordedAt: time.Now().UTC()},
					}),
				},
			},
		}, metav1.CreateOptions{})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		driverB.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverB.snapshotClient, nil)
		driverB.computeFactory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(driverB.shareClient, nil)
		gomock.InOrder(
			driverB.snapshotClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234", "snap-err").
				Return(newTestARMError(http.StatusNotFound, "ResourceNotFound", "not found")),
			driverB.shareClient.EXPECT().Get(gomock.Any(), "other-rg", "pvc-1234").
				Return(nil, newTestARMError(http.StatusInternalServerError, "InternalServerError", "boom")),
		)
		_, err = driverB.driver.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{
			SnapshotId: shareHandle + "/fileShareSnapshots/snap-err",
		})
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.Aborted))
		lease, getErr := kubeClient.CoordinationV1().Leases(leaseNS).Get(ctx, leaseName, metav1.GetOptions{})
		gomega.Expect(getErr).NotTo(gomega.HaveOccurred())
		gomega.Expect(lease.Annotations[mfsPendingSnapshotsAnnotation]).To(gomega.ContainSubstring(`"snap-err"`))

		// 4. DeleteSnapshot with lroFailed (Resume returns 200 OperationFailed) + Delete 404 succeeds without consulting shareClient.Get.
		_, err = kubeClient.CoordinationV1().Leases(leaseNS).Update(ctx, &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{
				Name:            leaseName,
				ResourceVersion: lease.ResourceVersion,
				Annotations: map[string]string{
					mfsPendingSnapshotsAnnotation: encodeMFSPendingSnapshots(map[string]mfsPendingSnapshot{
						"snap-lro-fail": {RecordedAt: time.Now().UTC(), ResumeToken: "tok-lro-fail"},
					}),
				},
			},
		}, metav1.UpdateOptions{})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		driverB.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverB.snapshotClient, nil)
		gomock.InOrder(
			driverB.snapshotClient.EXPECT().ResumeCreateOrUpdate(gomock.Any(), "other-rg", "tok-lro-fail").
				Return(nil, newTestARMError(http.StatusOK, "OperationFailed", "create failed")),
			driverB.snapshotClient.EXPECT().Delete(gomock.Any(), "other-rg", "pvc-1234", "snap-lro-fail").
				Return(newTestARMError(http.StatusNotFound, "ResourceNotFound", "not found")),
		)
		_, err = driverB.driver.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{
			SnapshotId: shareHandle + "/fileShareSnapshots/snap-lro-fail",
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		allLeases, listErr = kubeClient.CoordinationV1().Leases(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
		gomega.Expect(listErr).NotTo(gomega.HaveOccurred())
		gomega.Expect(allLeases.Items).To(gomega.BeEmpty())
	})

	// Non-waiting R4 #3 takeover test: VerifyHeld aborts DeleteSnapshot synchronously before client.Delete
	// when another controller steals the Lease while ResumeCreateOrUpdate is in flight.
	ginkgo.It("aborts DeleteSnapshot synchronously via VerifyHeld before Azure Delete when Lease ownership transfers", func(ctx context.Context) {
		origInterval := mfsShareLeaseRenewInterval
		ginkgo.DeferCleanup(func() {
			mfsShareLeaseRenewInterval = origInterval
		})
		// Disable background renewal so lockCtx stays live until VerifyHeld detects the takeover.
		mfsShareLeaseRenewInterval = time.Hour

		var stolen atomic.Bool
		kubeClient.PrependReactor("update", "leases", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if !stolen.Load() {
				return false, nil, nil
			}
			upd, ok := action.(k8stesting.UpdateAction)
			if !ok {
				return false, nil, nil
			}
			incoming, ok := upd.GetObject().(*coordinationv1.Lease)
			if !ok {
				return false, nil, nil
			}
			if ptr.Deref(incoming.Spec.HolderIdentity, "") != "driver-b-holder" {
				return true, nil, apierrors.NewConflict(coordinationv1.Resource("leases"), incoming.Name, errors.New("holder changed"))
			}
			return false, nil, nil
		})

		_, err := kubeClient.CoordinationV1().Leases(leaseNS).Create(ctx, &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{
				Name: leaseName,
				Annotations: map[string]string{
					mfsPendingSnapshotsAnnotation: encodeMFSPendingSnapshots(map[string]mfsPendingSnapshot{
						"snap-1": {RecordedAt: time.Now().UTC(), ResumeToken: "tok-takeover"},
					}),
				},
			},
		}, metav1.CreateOptions{})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		var capturedLockCtx context.Context
		driverA.computeFactory.EXPECT().GetFileSharesRPSnapshotClientForSub("other-sub").Return(driverA.snapshotClient, nil)
		driverA.snapshotClient.EXPECT().ResumeCreateOrUpdate(gomock.Any(), "other-rg", "tok-takeover").
			DoAndReturn(func(callCtx context.Context, _, _ string) (*armfileshares.FileShareSnapshot, error) {
				capturedLockCtx = callCtx
				gomega.Expect(kubeClient.CoordinationV1().Leases(leaseNS).Delete(ctx, leaseName, metav1.DeleteOptions{})).To(gomega.Succeed())
				nowMicro := metav1.NowMicro()
				_, createErr := kubeClient.CoordinationV1().Leases(leaseNS).Create(ctx, &coordinationv1.Lease{
					ObjectMeta: metav1.ObjectMeta{
						Name: leaseName,
						Annotations: map[string]string{
							mfsPendingSnapshotsAnnotation: encodeMFSPendingSnapshots(map[string]mfsPendingSnapshot{
								"snap-1": {RecordedAt: time.Now().UTC(), ResumeToken: "tok-takeover"},
							}),
						},
					},
					Spec: coordinationv1.LeaseSpec{
						HolderIdentity:       to.Ptr("driver-b-holder"),
						LeaseDurationSeconds: to.Ptr(int32(60)),
						AcquireTime:          &nowMicro,
						RenewTime:            &nowMicro,
					},
				}, metav1.CreateOptions{})
				gomega.Expect(createErr).NotTo(gomega.HaveOccurred())
				stolen.Store(true)
				return &armfileshares.FileShareSnapshot{}, nil
			})

		// Zero expectations on driverA.snapshotClient.Delete: VerifyHeld must abort before Azure Delete.
		_, err = driverA.driver.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{
			SnapshotId: shareHandle + "/fileShareSnapshots/snap-1",
		})
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.Aborted))
		gomega.Expect(capturedLockCtx).NotTo(gomega.BeNil())
		gomega.Expect(capturedLockCtx.Err()).To(gomega.HaveOccurred())
		gomega.Expect(errors.Is(context.Cause(capturedLockCtx), errMFSLeaseLost)).To(gomega.BeTrue())
		gomega.Expect(context.Cause(capturedLockCtx).Error()).To(gomega.ContainSubstring("ownership transferred to driver-b-holder"))

		lease, getErr := kubeClient.CoordinationV1().Leases(leaseNS).Get(ctx, leaseName, metav1.GetOptions{})
		gomega.Expect(getErr).NotTo(gomega.HaveOccurred())
		gomega.Expect(ptr.Deref(lease.Spec.HolderIdentity, "")).To(gomega.Equal("driver-b-holder"))
		gomega.Expect(lease.Annotations[mfsPendingSnapshotsAnnotation]).To(gomega.ContainSubstring(`"snap-1"`))
		gomega.Expect(driverA.driver.volumeLocks.TryAcquire(mfsVolumeLockKey(leaseID))).To(gomega.BeTrue())
		driverA.driver.volumeLocks.Release(mfsVolumeLockKey(leaseID))
	})
})
