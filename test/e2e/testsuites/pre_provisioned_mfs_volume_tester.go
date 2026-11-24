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

package testsuites

import (
	"context"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	v1 "k8s.io/api/core/v1"
	clientset "k8s.io/client-go/kubernetes"
	"k8s.io/kubernetes/test/e2e/framework"

	"sigs.k8s.io/azurefile-csi-driver/test/e2e/driver"
	"sigs.k8s.io/azurefile-csi-driver/test/utils/azure"
)

// PreProvisionedMFSVolumeTest mounts a file share of Microsoft.FileShares through a static PV. The driver creates the
// file share, for a claim with the reclaim policy Delete, so that a failure before the test has the handle still
// deletes the file share with the claim. Then the test sets the reclaim policy of the PV to Retain, and deletes the
// claim and the PV, which keeps the file share. It mounts the file share with a new PV that has the handle and the
// attributes of StaticVolume, and deletes the file share at the end.
// A test does not create the file share with the Azure API, because a file share that is created with the default
// network settings has no allowed subnet, and the service refuses the mount of a node ("access denied by server").
// Only the driver knows the subnets of the cluster.
type PreProvisionedMFSVolumeTest struct {
	CSIDriver driver.PVTestDriver
	// Pod has one volume. Its ClaimSize and VolumeMount apply to the dynamic claim and to the static PV. Its Cmd is
	// not used.
	Pod                    PodDetails
	StorageClassParameters map[string]string
	AzureClient            *azure.Client
	// StaticVolume returns the volume attributes of the static PV and the command of the pod, for the file share that
	// the driver created. It runs after the claim and the first PV are gone.
	StaticVolume func(ctx context.Context, volumeHandle string) (volumeAttributes map[string]string, cmd string)
}

func (t *PreProvisionedMFSVolumeTest) Run(ctx context.Context, client clientset.Interface, namespace *v1.Namespace) {
	volume := t.Pod.Volumes[0]
	gomega.Expect(volume.ReclaimPolicy).To(gomega.BeNil(), "the test sets the reclaim policy itself")

	tpvc, cleanup := volume.SetupDynamicPersistentVolumeClaim(ctx, client, namespace, t.CSIDriver, t.StorageClassParameters)
	volumeHandle := tpvc.VolumeHandle()
	// The calls run in reverse order: the claim and the StorageClass, then the PV, and the file share last. The driver
	// does not delete a file share with the reclaim policy Retain, and the delete of a file share that is gone is no error.
	defer func() {
		ginkgo.By("deleting the file share " + volumeHandle)
		framework.ExpectNoError(t.AzureClient.DeleteMFSFileShare(ctx, volumeHandle))
	}()
	defer tpvc.DeleteBoundPersistentVolume(ctx)
	for i := range cleanup {
		defer cleanup[i](ctx)
	}

	ginkgo.By("releasing the file share from Kubernetes")
	tpvc.RetainVolume(ctx)
	tpvc.DeleteClaim(ctx)
	tpvc.WaitForPersistentVolumePhase(ctx, v1.VolumeReleased)
	tpvc.DeleteBoundPersistentVolume(ctx)

	volumeAttributes, cmd := t.StaticVolume(ctx, volumeHandle)
	staticVolume := volume
	staticVolume.VolumeID = volumeHandle
	staticVolume.VolumeAttributes = volumeAttributes
	pod := t.Pod
	pod.Cmd = cmd
	pod.Volumes = []VolumeDetails{staticVolume}

	tpod, podCleanup := pod.SetupWithPreProvisionedVolumes(ctx, client, namespace, t.CSIDriver)
	for i := range podCleanup {
		defer podCleanup[i](ctx)
	}
	// The static claim does not name its PV, so it could bind to another PV of the same size.
	gomega.Expect(tpod.CSIVolumeHandles(ctx)).To(gomega.Equal([]string{volumeHandle}), "the static claim is not bound to the PV of the test")
	ginkgo.By("deploying the pod")
	tpod.Create(ctx)
	defer tpod.Cleanup(ctx)
	ginkgo.By("checking that the pods command exits with no error")
	tpod.WaitForSuccess(ctx)
}
