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
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	coordinationclientv1 "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"
)

const (
	mfsShareLeaseReleaseTimeout   = 5 * time.Second
	mfsShareLeaseAcquireRetries   = 3
	mfsServiceAccountNSPath       = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"
	mfsPendingSnapshotsAnnotation = "file.csi.azure.com/pending-snapshots"
	mfsMaxPendingSnapshots        = 64
)

var (
	mfsShareLeaseTTLSeconds    int32 = 60
	mfsShareLeaseSafetyMargin        = 20 * time.Second
	mfsShareLeaseRenewInterval       = 15 * time.Second
	mfsLockNow                       = func() time.Time { return time.Now().UTC() }
	errMFSLeaseLost                  = errors.New("MFS share lock lease lost")
)

// mfsLocalLeaseDuration returns the local self-cancellation horizon for a Lease TTL,
// leaving mfsShareLeaseSafetyMargin before any peer can consider the Lease expired.
func mfsLocalLeaseDuration(ttl int32) time.Duration {
	ttlDuration := time.Duration(ttl) * time.Second
	if mfsShareLeaseSafetyMargin > 0 && ttlDuration > mfsShareLeaseSafetyMargin {
		return ttlDuration - mfsShareLeaseSafetyMargin
	}
	if ttlDuration > 0 {
		return ttlDuration / 2
	}
	return 0
}

func checkMFSLockContext(ctx context.Context, errTarget string) error {
	if cause := context.Cause(ctx); errors.Is(cause, errMFSLeaseLost) {
		return status.Errorf(codes.Aborted, "lost lock lease for %s: %v", errTarget, cause)
	}
	return nil
}

// mfsShareLeaseName returns a deterministic, DNS-1123-compliant Lease name (41 chars)
// for a Microsoft.FileShares file share, ignoring case and any #<owner> handle suffix.
func mfsShareLeaseName(id MFSVolumeID) string {
	sum := sha256.Sum256([]byte(mfsVolumeLockKey(id)))
	return "mfs-lock-" + hex.EncodeToString(sum[:16])
}

func mfsLeaseNamespace(d *Driver) string {
	if ns := strings.TrimSpace(os.Getenv("POD_NAMESPACE")); ns != "" {
		return ns
	}
	if data, err := os.ReadFile(mfsServiceAccountNSPath); err == nil {
		if ns := strings.TrimSpace(string(data)); ns != "" {
			return ns
		}
	}
	if d != nil && strings.TrimSpace(d.cloudConfigSecretNamespace) != "" {
		return strings.TrimSpace(d.cloudConfigSecretNamespace)
	}
	return "kube-system"
}

func newMFSLockHolderID() string {
	host, _ := os.Hostname()
	if host == "" {
		host = "controller"
	}
	var suffix [8]byte
	_, _ = rand.Read(suffix[:])
	return fmt.Sprintf("%s-%s", host, hex.EncodeToString(suffix[:]))
}

func isMFSLeaseExpired(lease *coordinationv1.Lease, now time.Time) bool {
	if lease == nil {
		return true
	}
	ttl := ptr.Deref(lease.Spec.LeaseDurationSeconds, mfsShareLeaseTTLSeconds)
	if ttl <= 0 {
		return true
	}
	var ref time.Time
	switch {
	case lease.Spec.RenewTime != nil:
		ref = lease.Spec.RenewTime.Time
	case lease.Spec.AcquireTime != nil:
		ref = lease.Spec.AcquireTime.Time
	case !lease.CreationTimestamp.IsZero():
		ref = lease.CreationTimestamp.Time
	default:
		return true
	}
	return !ref.Add(time.Duration(ttl) * time.Second).After(now)
}

// mfsPendingSnapshot records an unresolved CreateSnapshot intent and optional ARM LRO resume token.
type mfsPendingSnapshot struct {
	RecordedAt  time.Time `json:"recordedAt"`
	ResumeToken string    `json:"resumeToken,omitempty"`
}

// mfsShareLock represents an acquired per-share lock and pending-snapshot state
// synchronized with the Kubernetes Lease via leaseMu.
type mfsShareLock struct {
	ctx       context.Context
	releaseFn func()
	mu        sync.Mutex
	pending   map[string]mfsPendingSnapshot
	dirty     bool

	leaseMu      sync.Mutex
	leaseClient  coordinationclientv1.LeaseInterface
	leaseName    string
	holderID     string
	cancelLock   context.CancelCauseFunc
	current      *coordinationv1.Lease
	needsRefetch bool
	deadline     time.Time
}

func (l *mfsShareLock) Ctx() context.Context {
	return l.ctx
}

func (l *mfsShareLock) Release() {
	if l != nil && l.releaseFn != nil {
		l.releaseFn()
	}
}

func (l *mfsShareLock) PendingSnapshots() map[string]mfsPendingSnapshot {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.pending) == 0 {
		return nil
	}
	return maps.Clone(l.pending)
}

func (l *mfsShareLock) PendingSnapshot(name string) (mfsPendingSnapshot, bool) {
	if l == nil || name == "" {
		return mfsPendingSnapshot{}, false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	entry, ok := l.pending[name]
	return entry, ok
}

func insertMFSPendingSnapshot(pending map[string]mfsPendingSnapshot, name string, entry mfsPendingSnapshot) error {
	if _, exists := pending[name]; !exists && len(pending) >= mfsMaxPendingSnapshots {
		return status.Errorf(codes.ResourceExhausted, "share has reached the maximum of %d unresolved pending snapshots", mfsMaxPendingSnapshots)
	}
	entry.RecordedAt = entry.RecordedAt.UTC()
	pending[name] = entry
	return nil
}

func (l *mfsShareLock) SetPendingSnapshot(name string, entry mfsPendingSnapshot) error {
	if l == nil || name == "" {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.pending == nil {
		l.pending = make(map[string]mfsPendingSnapshot)
	}
	if err := insertMFSPendingSnapshot(l.pending, name, entry); err != nil {
		return err
	}
	l.dirty = true
	return nil
}

func (l *mfsShareLock) ClearPendingSnapshot(name string) {
	if l == nil || name == "" {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, exists := l.pending[name]; exists {
		delete(l.pending, name)
		l.dirty = true
	}
}

// VerifyHeld synchronously confirms that the caller still holds the Kubernetes Lease
// and has not crossed its local safety-margin deadline.
func (l *mfsShareLock) VerifyHeld(ctx context.Context, errTarget string) error {
	if l == nil {
		return nil
	}
	if lockErr := checkMFSLockContext(l.ctx, errTarget); lockErr != nil {
		return lockErr
	}
	if l.leaseClient == nil {
		return nil
	}

	l.leaseMu.Lock()
	deadline := l.deadline
	leaseName := l.leaseName
	l.leaseMu.Unlock()

	remaining := deadline.Sub(mfsLockNow())
	if remaining <= 0 {
		l.cancelLock(fmt.Errorf("%w: local TTL expired", errMFSLeaseLost))
		return status.Errorf(codes.Aborted, "lost lock lease for %s: local TTL expired", errTarget)
	}

	getCtx, cancelGet := context.WithTimeout(ctx, remaining)
	defer cancelGet()
	cur, err := l.leaseClient.Get(getCtx, leaseName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			l.cancelLock(fmt.Errorf("%w: %v", errMFSLeaseLost, err))
			return status.Errorf(codes.Aborted, "lost lock lease for %s: %v", errTarget, err)
		}
		if lockErr := checkMFSLockContext(l.ctx, errTarget); lockErr != nil {
			return lockErr
		}
		if !mfsLockNow().Before(deadline) {
			l.cancelLock(fmt.Errorf("%w: local TTL expired", errMFSLeaseLost))
			return status.Errorf(codes.Aborted, "lost lock lease for %s: local TTL expired", errTarget)
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return status.FromContextError(ctxErr).Err()
		}
		return status.Errorf(codes.Unavailable, "failed to verify lock lease %s for %s: %v", leaseName, errTarget, err)
	}

	if actualHolder := ptr.Deref(cur.Spec.HolderIdentity, ""); actualHolder != l.holderID {
		l.cancelLock(fmt.Errorf("%w: ownership transferred to %s", errMFSLeaseLost, actualHolder))
		return status.Errorf(codes.Aborted, "lost lock lease for %s: ownership transferred to %s", errTarget, actualHolder)
	}

	l.leaseMu.Lock()
	currentDeadline := l.deadline
	l.leaseMu.Unlock()
	now := mfsLockNow()
	if !now.Before(currentDeadline) || isMFSLeaseExpired(cur, now) {
		l.cancelLock(fmt.Errorf("%w: local TTL expired", errMFSLeaseLost))
		return status.Errorf(codes.Aborted, "lost lock lease for %s: local TTL expired", errTarget)
	}
	return nil
}

// PersistPendingSnapshot writes snapshot intent to the Lease before calling Azure.
// It fails closed at mfsMaxPendingSnapshots and serializes with renewMFSShareLease via leaseMu.
func (l *mfsShareLock) PersistPendingSnapshot(ctx context.Context, name string, entry mfsPendingSnapshot, errTarget string) error {
	if l == nil || name == "" {
		return nil
	}
	if l.leaseClient == nil {
		return l.SetPendingSnapshot(name, entry)
	}

	candidate := l.PendingSnapshots()
	if candidate == nil {
		candidate = make(map[string]mfsPendingSnapshot)
	}
	if err := insertMFSPendingSnapshot(candidate, name, entry); err != nil {
		return err
	}
	return l.persistPendingMap(ctx, candidate, fmt.Sprintf("persist pending snapshot %q", name), errTarget)
}

// PersistClearPendingSnapshot durably removes name from the Lease's pending-snapshots annotation
// before DeleteSnapshot returns success. It is a no-op when name is not pending.
func (l *mfsShareLock) PersistClearPendingSnapshot(ctx context.Context, name, errTarget string) error {
	if l == nil || name == "" {
		return nil
	}
	candidate := l.PendingSnapshots()
	if _, exists := candidate[name]; !exists {
		return nil
	}
	if l.leaseClient == nil {
		l.ClearPendingSnapshot(name)
		return nil
	}
	delete(candidate, name)
	return l.persistPendingMap(ctx, candidate, fmt.Sprintf("clear pending snapshot %q", name), errTarget)
}

func (l *mfsShareLock) persistPendingMap(ctx context.Context, candidate map[string]mfsPendingSnapshot, action, errTarget string) error {
	l.leaseMu.Lock()
	defer l.leaseMu.Unlock()

	if !mfsLockNow().Before(l.deadline) {
		l.cancelLock(fmt.Errorf("%w: local TTL expired", errMFSLeaseLost))
		return status.Errorf(codes.Aborted, "lost lock lease for %s: local TTL expired", errTarget)
	}

	attemptCtx, cancelAttempt := context.WithDeadline(ctx, l.deadline)
	defer cancelAttempt()

	if l.needsRefetch {
		cur, getErr := l.leaseClient.Get(attemptCtx, l.current.Name, metav1.GetOptions{})
		if getErr != nil {
			if apierrors.IsNotFound(getErr) {
				l.cancelLock(fmt.Errorf("%w: %v", errMFSLeaseLost, getErr))
				return status.Errorf(codes.Aborted, "lost lock lease for %s: %v", errTarget, getErr)
			}
			if lockErr := checkMFSLockContext(ctx, errTarget); lockErr != nil {
				return lockErr
			}
			if ctxErr := ctx.Err(); ctxErr != nil {
				return status.FromContextError(ctxErr).Err()
			}
			return status.Errorf(codes.Unavailable, "failed to read lock lease %s for %s: %v", l.current.Name, errTarget, getErr)
		}
		if actualHolder := ptr.Deref(cur.Spec.HolderIdentity, ""); actualHolder != l.holderID {
			l.cancelLock(fmt.Errorf("%w: ownership transferred to %s", errMFSLeaseLost, actualHolder))
			return status.Errorf(codes.Aborted, "lost lock lease for %s: ownership transferred to %s", errTarget, actualHolder)
		}
		l.current = cur
		l.needsRefetch = false
	}

	next := l.current.DeepCopy()
	if len(candidate) == 0 {
		delete(next.Annotations, mfsPendingSnapshotsAnnotation)
	} else {
		if next.Annotations == nil {
			next.Annotations = make(map[string]string)
		}
		next.Annotations[mfsPendingSnapshotsAnnotation] = encodeMFSPendingSnapshots(candidate)
	}
	updated, err := l.leaseClient.Update(attemptCtx, next, metav1.UpdateOptions{})
	if err != nil {
		if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
			l.cancelLock(fmt.Errorf("%w: %v", errMFSLeaseLost, err))
			return status.Errorf(codes.Aborted, "lost lock lease for %s: %v", errTarget, err)
		}
		if lockErr := checkMFSLockContext(ctx, errTarget); lockErr != nil {
			return lockErr
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return status.FromContextError(ctxErr).Err()
		}
		l.needsRefetch = true
		return status.Errorf(codes.Unavailable, "failed to %s on lock lease %s: %v", action, l.current.Name, err)
	}
	l.current = updated
	l.mu.Lock()
	l.pending = candidate
	l.dirty = false
	l.mu.Unlock()
	return nil
}

func (l *mfsShareLock) snapshotPending() (map[string]mfsPendingSnapshot, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return maps.Clone(l.pending), l.dirty
}

func parseMFSPendingSnapshots(annotations map[string]string) (map[string]mfsPendingSnapshot, error) {
	raw, ok := annotations[mfsPendingSnapshotsAnnotation]
	if !ok || strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	var rawMap map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &rawMap); err != nil {
		return nil, fmt.Errorf("invalid %s annotation: %w", mfsPendingSnapshotsAnnotation, err)
	}
	parsed := make(map[string]mfsPendingSnapshot, len(rawMap))
	for k, v := range rawMap {
		trimmed := strings.TrimSpace(string(v))
		if strings.HasPrefix(trimmed, `"`) {
			var ts time.Time
			if err := json.Unmarshal(v, &ts); err != nil {
				return nil, fmt.Errorf("invalid %s timestamp for %q: %w", mfsPendingSnapshotsAnnotation, k, err)
			}
			parsed[k] = mfsPendingSnapshot{RecordedAt: ts.UTC()}
			continue
		}
		var entry mfsPendingSnapshot
		if err := json.Unmarshal(v, &entry); err != nil || entry.RecordedAt.IsZero() {
			return nil, fmt.Errorf("invalid %s entry for %q", mfsPendingSnapshotsAnnotation, k)
		}
		entry.RecordedAt = entry.RecordedAt.UTC()
		parsed[k] = entry
	}
	return parsed, nil
}

func encodeMFSPendingSnapshots(pending map[string]mfsPendingSnapshot) string {
	if len(pending) == 0 {
		return ""
	}
	ordered := make(map[string]mfsPendingSnapshot, len(pending))
	for _, k := range slices.Sorted(maps.Keys(pending)) {
		entry := pending[k]
		entry.RecordedAt = entry.RecordedAt.UTC()
		ordered[k] = entry
	}
	data, _ := json.Marshal(ordered)
	return string(data)
}

// acquireMFSShareLock serializes DeleteVolume and CreateSnapshot for the same file share
// within the process via d.volumeLocks and across controller Pods via a Kubernetes Lease.
// It fails closed when d.kubeClient is nil unless kubeconfig == noNeedKubeConfig, and
// returns a lock handle whose Ctx() is canceled if Lease renewal fails or the local TTL expires.
func (d *fileSharesResourceProvider) acquireMFSShareLock(ctx context.Context, id MFSVolumeID, errTarget string) (*mfsShareLock, error) {
	if d.kubeClient == nil && d.kubeconfig != noNeedKubeConfig {
		return nil, status.Errorf(codes.FailedPrecondition, "cannot lock file share %s across controller replicas: kubeClient is nil", errTarget)
	}

	lockKey := mfsVolumeLockKey(id)
	if acquired := d.volumeLocks.TryAcquire(lockKey); !acquired {
		return nil, status.Errorf(codes.Aborted, volumeOperationAlreadyExistsFmt, errTarget)
	}
	if d.kubeClient == nil {
		klog.Warningf("kubeClient is nil (%s), locking file share(%s) in-process only", noNeedKubeConfig, id)
		var once sync.Once
		return &mfsShareLock{
			ctx:       ctx,
			releaseFn: func() { once.Do(func() { d.volumeLocks.Release(lockKey) }) },
		}, nil
	}

	releaseLocal := true
	defer func() {
		if releaseLocal {
			d.volumeLocks.Release(lockKey)
		}
	}()

	leaseClient := d.kubeClient.CoordinationV1().Leases(mfsLeaseNamespace(d.Driver))
	leaseName := mfsShareLeaseName(id)
	holderID := newMFSLockHolderID()
	ttl := mfsShareLeaseTTLSeconds

	var held *coordinationv1.Lease
	var lastRenewTime time.Time
	for attempt := 0; attempt < mfsShareLeaseAcquireRetries; attempt++ {
		attemptTime := mfsLockNow()
		now := metav1.NewMicroTime(attemptTime)
		desired := &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{Name: leaseName},
			Spec: coordinationv1.LeaseSpec{
				HolderIdentity:       ptr.To(holderID),
				LeaseDurationSeconds: ptr.To(ttl),
				AcquireTime:          &now,
				RenewTime:            &now,
				LeaseTransitions:     ptr.To[int32](0),
			},
		}
		created, err := leaseClient.Create(ctx, desired, metav1.CreateOptions{})
		if err == nil {
			held = created
			lastRenewTime = attemptTime
			break
		}
		if !apierrors.IsAlreadyExists(err) {
			return nil, mfsLeaseError(ctx, leaseName, errTarget, err)
		}

		existing, getErr := leaseClient.Get(ctx, leaseName, metav1.GetOptions{})
		if apierrors.IsNotFound(getErr) {
			continue
		}
		if getErr != nil {
			return nil, mfsLeaseError(ctx, leaseName, errTarget, getErr)
		}

		holder := ptr.Deref(existing.Spec.HolderIdentity, "")
		if holder != "" && !isMFSLeaseExpired(existing, mfsLockNow()) {
			return nil, status.Errorf(codes.Aborted, volumeOperationAlreadyExistsFmt, errTarget)
		}

		if _, parseErr := parseMFSPendingSnapshots(existing.Annotations); parseErr != nil {
			return nil, status.Errorf(codes.Internal, "failed to parse lock lease %s for %s: %v", leaseName, errTarget, parseErr)
		}

		attemptTime = mfsLockNow()
		now = metav1.NewMicroTime(attemptTime)
		next := existing.DeepCopy()
		next.Spec.HolderIdentity = ptr.To(holderID)
		next.Spec.LeaseDurationSeconds = ptr.To(ttl)
		next.Spec.AcquireTime = &now
		next.Spec.RenewTime = &now
		transitions := ptr.Deref(existing.Spec.LeaseTransitions, 0) + 1
		next.Spec.LeaseTransitions = ptr.To(transitions)

		updated, updErr := leaseClient.Update(ctx, next, metav1.UpdateOptions{})
		if updErr == nil {
			held = updated
			lastRenewTime = attemptTime
			break
		}
		if apierrors.IsConflict(updErr) {
			return nil, status.Errorf(codes.Aborted, volumeOperationAlreadyExistsFmt, errTarget)
		}
		if apierrors.IsNotFound(updErr) {
			continue
		}
		return nil, mfsLeaseError(ctx, leaseName, errTarget, updErr)
	}

	if held == nil {
		return nil, status.Errorf(codes.Aborted, volumeOperationAlreadyExistsFmt, errTarget)
	}

	pending, parseErr := parseMFSPendingSnapshots(held.Annotations)
	if parseErr != nil {
		return nil, status.Errorf(codes.Internal, "failed to parse lock lease %s for %s: %v", leaseName, errTarget, parseErr)
	}

	releaseLocal = false
	lockCtx, cancelLock := context.WithCancelCause(ctx)
	renewCtx, stopRenew := context.WithCancel(context.Background())
	renewDone := make(chan struct{})
	lock := &mfsShareLock{
		ctx:         lockCtx,
		pending:     pending,
		leaseClient: leaseClient,
		leaseName:   leaseName,
		holderID:    holderID,
		cancelLock:  cancelLock,
		current:     held,
		deadline:    lastRenewTime.Add(mfsLocalLeaseDuration(ttl)),
	}
	go renewMFSShareLease(renewCtx, lock, ttl, renewDone)

	var once sync.Once
	lock.releaseFn = func() {
		once.Do(func() {
			stopRenew()
			<-renewDone
			lost := errors.Is(context.Cause(lockCtx), errMFSLeaseLost)
			cancelLock(nil)
			if !lost {
				stagedPending, dirty := lock.snapshotPending()
				releaseMFSLease(leaseClient, leaseName, holderID, stagedPending, dirty)
			}
			d.volumeLocks.Release(lockKey)
		})
	}
	return lock, nil
}

func mfsLeaseError(ctx context.Context, leaseName, errTarget string, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return status.FromContextError(ctxErr).Err()
	}
	return status.Errorf(codes.Unavailable, "failed to acquire lock lease %s for %s: %v", leaseName, errTarget, err)
}

func renewMFSShareLease(
	ctx context.Context,
	lock *mfsShareLock,
	ttl int32,
	done chan<- struct{},
) {
	defer close(done)
	ticker := time.NewTicker(mfsShareLeaseRenewInterval)
	defer ticker.Stop()

	localTTL := mfsLocalLeaseDuration(ttl)
	lock.leaseMu.Lock()
	deadline := lock.deadline
	leaseName := lock.current.Name
	lock.leaseMu.Unlock()
	expiryTimer := time.NewTimer(deadline.Sub(mfsLockNow()))
	defer expiryTimer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-expiryTimer.C:
			klog.Warningf("lock lease %s held by %s exceeded local TTL, canceling operation", leaseName, lock.holderID)
			lock.cancelLock(fmt.Errorf("%w: local TTL expired", errMFSLeaseLost))
			return
		case <-ticker.C:
			lock.leaseMu.Lock()
			if !mfsLockNow().Before(lock.deadline) {
				lock.leaseMu.Unlock()
				klog.Warningf("lock lease %s held by %s exceeded local TTL, canceling operation", leaseName, lock.holderID)
				lock.cancelLock(fmt.Errorf("%w: local TTL expired", errMFSLeaseLost))
				return
			}
			if lock.needsRefetch {
				attemptCtx, cancelAttempt := context.WithDeadline(ctx, lock.deadline)
				cur, getErr := lock.leaseClient.Get(attemptCtx, leaseName, metav1.GetOptions{})
				cancelAttempt()
				if getErr != nil {
					lock.leaseMu.Unlock()
					if apierrors.IsNotFound(getErr) {
						klog.Warningf("lock lease %s deleted while held by %s, canceling operation", leaseName, lock.holderID)
						lock.cancelLock(fmt.Errorf("%w: %v", errMFSLeaseLost, getErr))
						return
					}
					klog.V(4).Infof("transient error reading lock lease %s held by %s: %v", leaseName, lock.holderID, getErr)
					continue
				}
				if actualHolder := ptr.Deref(cur.Spec.HolderIdentity, ""); actualHolder != lock.holderID {
					lock.leaseMu.Unlock()
					klog.Warningf("lock lease %s transferred from %s to %s, canceling operation", leaseName, lock.holderID, actualHolder)
					lock.cancelLock(fmt.Errorf("%w: ownership transferred to %s", errMFSLeaseLost, actualHolder))
					return
				}
				lock.current = cur
				lock.needsRefetch = false
			}
			attemptTime := mfsLockNow()
			next := lock.current.DeepCopy()
			now := metav1.NewMicroTime(attemptTime)
			next.Spec.RenewTime = &now
			attemptCtx, cancelAttempt := context.WithDeadline(ctx, lock.deadline)
			updated, err := lock.leaseClient.Update(attemptCtx, next, metav1.UpdateOptions{})
			cancelAttempt()
			if err != nil {
				if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
					lock.leaseMu.Unlock()
					klog.Warningf("lost lock lease %s held by %s (%v), canceling operation", leaseName, lock.holderID, err)
					lock.cancelLock(fmt.Errorf("%w: %v", errMFSLeaseLost, err))
					return
				}
				lock.needsRefetch = true
				lock.leaseMu.Unlock()
				klog.V(4).Infof("transient error renewing lock lease %s held by %s: %v", leaseName, lock.holderID, err)
				continue
			}
			lock.current = updated
			lock.deadline = attemptTime.Add(localTTL)
			newDeadline := lock.deadline
			lock.leaseMu.Unlock()
			if !expiryTimer.Stop() {
				select {
				case <-expiryTimer.C:
				default:
				}
			}
			expiryTimer.Reset(newDeadline.Sub(mfsLockNow()))
		}
	}
}

func releaseMFSLease(leaseClient coordinationclientv1.LeaseInterface, leaseName, holderID string, stagedPending map[string]mfsPendingSnapshot, dirty bool) {
	ctx, cancel := context.WithTimeout(context.Background(), mfsShareLeaseReleaseTimeout)
	defer cancel()

	for attempt := 0; attempt < mfsShareLeaseAcquireRetries; attempt++ {
		cur, err := leaseClient.Get(ctx, leaseName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return
			}
			if attempt+1 < mfsShareLeaseAcquireRetries && ctx.Err() == nil {
				continue
			}
			klog.Warningf("failed to read lock lease %s for release: %v", leaseName, err)
			return
		}
		if ptr.Deref(cur.Spec.HolderIdentity, "") != holderID {
			return
		}

		effectivePending := stagedPending
		if !dirty {
			parsed, parseErr := parseMFSPendingSnapshots(cur.Annotations)
			if parseErr != nil {
				// Fail closed: preserve the Lease rather than deleting unknown state.
				klog.Warningf("preserving lock lease %s due to unparseable %s annotation: %v", leaseName, mfsPendingSnapshotsAnnotation, parseErr)
				return
			}
			effectivePending = parsed
		}

		if len(effectivePending) > 0 {
			next := cur.DeepCopy()
			if next.Annotations == nil {
				next.Annotations = make(map[string]string)
			}
			next.Annotations[mfsPendingSnapshotsAnnotation] = encodeMFSPendingSnapshots(effectivePending)
			next.Spec.HolderIdentity = ptr.To("")
			next.Spec.AcquireTime = nil
			next.Spec.RenewTime = nil
			if _, err := leaseClient.Update(ctx, next, metav1.UpdateOptions{}); err != nil {
				if apierrors.IsNotFound(err) {
					return
				}
				if attempt+1 < mfsShareLeaseAcquireRetries && ctx.Err() == nil {
					continue
				}
				klog.Warningf("failed to preserve pending snapshots on lock lease %s (leaving held until TTL): %v", leaseName, err)
			}
			return
		}

		delOpts := metav1.DeleteOptions{
			Preconditions: &metav1.Preconditions{ResourceVersion: &cur.ResourceVersion},
		}
		if err := leaseClient.Delete(ctx, leaseName, delOpts); err != nil {
			if apierrors.IsNotFound(err) {
				return
			}
			if apierrors.IsConflict(err) && attempt+1 < mfsShareLeaseAcquireRetries && ctx.Err() == nil {
				continue
			}
			klog.Warningf("failed to delete lock lease %s held by %s: %v", leaseName, holderID, err)
		}
		return
	}
}
