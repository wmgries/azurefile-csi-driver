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
	"errors"
	"fmt"
	"os"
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
	mfsShareLeaseReleaseTimeout = 5 * time.Second
	mfsShareLeaseAcquireRetries = 3
	mfsServiceAccountNSPath     = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"
)

var (
	mfsShareLeaseTTLSeconds    int32 = 60
	mfsShareLeaseRenewInterval       = 20 * time.Second
	mfsLockNow                       = func() time.Time { return time.Now().UTC() }
	errMFSLeaseLost                  = errors.New("MFS share lock lease lost")
)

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

// acquireMFSShareLock serializes DeleteVolume and CreateSnapshot for the same file share
// within the process via d.volumeLocks and across controller Pods via a Kubernetes Lease.
// It fails closed when d.kubeClient is nil unless kubeconfig == noNeedKubeConfig, and
// returns a lockCtx that is canceled if Lease renewal fails or the local TTL expires.
func (d *fileSharesResourceProvider) acquireMFSShareLock(ctx context.Context, id MFSVolumeID, errTarget string) (context.Context, func(), error) {
	if d.kubeClient == nil && d.kubeconfig != noNeedKubeConfig {
		return nil, nil, status.Errorf(codes.FailedPrecondition, "cannot lock file share %s across controller replicas: kubeClient is nil", errTarget)
	}

	lockKey := mfsVolumeLockKey(id)
	if acquired := d.volumeLocks.TryAcquire(lockKey); !acquired {
		return nil, nil, status.Errorf(codes.Aborted, volumeOperationAlreadyExistsFmt, errTarget)
	}
	if d.kubeClient == nil {
		klog.Warningf("kubeClient is nil (%s), locking file share(%s) in-process only", noNeedKubeConfig, id)
		var once sync.Once
		return ctx, func() {
			once.Do(func() { d.volumeLocks.Release(lockKey) })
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
			return nil, nil, mfsLeaseError(ctx, leaseName, errTarget, err)
		}

		existing, getErr := leaseClient.Get(ctx, leaseName, metav1.GetOptions{})
		if apierrors.IsNotFound(getErr) {
			continue
		}
		if getErr != nil {
			return nil, nil, mfsLeaseError(ctx, leaseName, errTarget, getErr)
		}

		holder := ptr.Deref(existing.Spec.HolderIdentity, "")
		if holder != "" && !isMFSLeaseExpired(existing, mfsLockNow()) {
			return nil, nil, status.Errorf(codes.Aborted, volumeOperationAlreadyExistsFmt, errTarget)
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
			return nil, nil, status.Errorf(codes.Aborted, volumeOperationAlreadyExistsFmt, errTarget)
		}
		if apierrors.IsNotFound(updErr) {
			continue
		}
		return nil, nil, mfsLeaseError(ctx, leaseName, errTarget, updErr)
	}

	if held == nil {
		return nil, nil, status.Errorf(codes.Aborted, volumeOperationAlreadyExistsFmt, errTarget)
	}

	releaseLocal = false
	lockCtx, cancelLock := context.WithCancelCause(ctx)
	renewCtx, stopRenew := context.WithCancel(context.Background())
	renewDone := make(chan struct{})
	go renewMFSShareLease(renewCtx, cancelLock, leaseClient, held, holderID, ttl, lastRenewTime, renewDone)

	var once sync.Once
	release := func() {
		once.Do(func() {
			stopRenew()
			<-renewDone
			lost := errors.Is(context.Cause(lockCtx), errMFSLeaseLost)
			cancelLock(nil)
			if !lost {
				releaseMFSLease(leaseClient, leaseName, holderID)
			}
			d.volumeLocks.Release(lockKey)
		})
	}
	return lockCtx, release, nil
}

func mfsLeaseError(ctx context.Context, leaseName, errTarget string, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return status.FromContextError(ctxErr).Err()
	}
	return status.Errorf(codes.Unavailable, "failed to acquire lock lease %s for %s: %v", leaseName, errTarget, err)
}

func renewMFSShareLease(
	ctx context.Context,
	cancelLock context.CancelCauseFunc,
	leaseClient coordinationclientv1.LeaseInterface,
	current *coordinationv1.Lease,
	holderID string,
	ttl int32,
	lastRenewTime time.Time,
	done chan<- struct{},
) {
	defer close(done)
	ticker := time.NewTicker(mfsShareLeaseRenewInterval)
	defer ticker.Stop()

	ttlDuration := time.Duration(ttl) * time.Second
	deadline := lastRenewTime.Add(ttlDuration)
	expiryTimer := time.NewTimer(deadline.Sub(mfsLockNow()))
	defer expiryTimer.Stop()

	needsRefetch := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-expiryTimer.C:
			klog.Warningf("lock lease %s held by %s exceeded local TTL, canceling operation", current.Name, holderID)
			cancelLock(fmt.Errorf("%w: local TTL expired", errMFSLeaseLost))
			return
		case <-ticker.C:
			if !mfsLockNow().Before(deadline) {
				klog.Warningf("lock lease %s held by %s exceeded local TTL, canceling operation", current.Name, holderID)
				cancelLock(fmt.Errorf("%w: local TTL expired", errMFSLeaseLost))
				return
			}
			if needsRefetch {
				attemptCtx, cancelAttempt := context.WithDeadline(ctx, deadline)
				cur, getErr := leaseClient.Get(attemptCtx, current.Name, metav1.GetOptions{})
				cancelAttempt()
				if getErr != nil {
					if apierrors.IsNotFound(getErr) {
						klog.Warningf("lock lease %s deleted while held by %s, canceling operation", current.Name, holderID)
						cancelLock(fmt.Errorf("%w: %v", errMFSLeaseLost, getErr))
						return
					}
					klog.V(4).Infof("transient error reading lock lease %s held by %s: %v", current.Name, holderID, getErr)
					continue
				}
				if actualHolder := ptr.Deref(cur.Spec.HolderIdentity, ""); actualHolder != holderID {
					klog.Warningf("lock lease %s transferred from %s to %s, canceling operation", current.Name, holderID, actualHolder)
					cancelLock(fmt.Errorf("%w: ownership transferred to %s", errMFSLeaseLost, actualHolder))
					return
				}
				current = cur
				needsRefetch = false
			}
			attemptTime := mfsLockNow()
			next := current.DeepCopy()
			now := metav1.NewMicroTime(attemptTime)
			next.Spec.RenewTime = &now
			attemptCtx, cancelAttempt := context.WithDeadline(ctx, deadline)
			updated, err := leaseClient.Update(attemptCtx, next, metav1.UpdateOptions{})
			cancelAttempt()
			if err != nil {
				if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
					klog.Warningf("lost lock lease %s held by %s (%v), canceling operation", current.Name, holderID, err)
					cancelLock(fmt.Errorf("%w: %v", errMFSLeaseLost, err))
					return
				}
				klog.V(4).Infof("transient error renewing lock lease %s held by %s: %v", current.Name, holderID, err)
				needsRefetch = true
				continue
			}
			current = updated
			lastRenewTime = attemptTime
			deadline = lastRenewTime.Add(ttlDuration)
			if !expiryTimer.Stop() {
				select {
				case <-expiryTimer.C:
				default:
				}
			}
			expiryTimer.Reset(deadline.Sub(mfsLockNow()))
		}
	}
}

func releaseMFSLease(leaseClient coordinationclientv1.LeaseInterface, leaseName, holderID string) {
	ctx, cancel := context.WithTimeout(context.Background(), mfsShareLeaseReleaseTimeout)
	defer cancel()

	cur, err := leaseClient.Get(ctx, leaseName, metav1.GetOptions{})
	if err != nil {
		if !apierrors.IsNotFound(err) {
			klog.Warningf("failed to read lock lease %s for release: %v", leaseName, err)
		}
		return
	}
	if ptr.Deref(cur.Spec.HolderIdentity, "") != holderID {
		return
	}
	delOpts := metav1.DeleteOptions{
		Preconditions: &metav1.Preconditions{ResourceVersion: &cur.ResourceVersion},
	}
	if err := leaseClient.Delete(ctx, leaseName, delOpts); err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
		klog.Warningf("failed to delete lock lease %s held by %s: %v", leaseName, holderID, err)
	}
}
