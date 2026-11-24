/*
Copyright 2020 The Kubernetes Authors.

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
	"strconv"
	"time"

	"sigs.k8s.io/azurefile-csi-driver/test/e2e/driver"

	snapshotv1 "github.com/kubernetes-csi/external-snapshotter/client/v4/apis/volumesnapshot/v1"
	"github.com/onsi/ginkgo/v2"
	v1 "k8s.io/api/core/v1"
	clientset "k8s.io/client-go/kubernetes"
	restclientset "k8s.io/client-go/rest"
	"k8s.io/kubernetes/test/e2e/framework"
	e2epod "k8s.io/kubernetes/test/e2e/framework/pod"
)

// DynamicallyProvisionedVolumeSnapshotTest will provision required StorageClass(es),VolumeSnapshotClass(es), PVC(s) and Pod(s)
// Waiting for the PV provisioner to create a new PV
// Testing if the Pod(s) can write and read to mounted volumes
// Create a snapshot, validate whether it is ready to use.
// This test only supports a single volume
type DynamicallyProvisionedVolumeSnapshotTest struct {
	CSIDriver                      driver.PVTestDriver
	Pod                            PodDetails
	ShouldOverwrite                bool
	ShouldRestore                  bool
	PodOverwrite                   PodDetails
	PodWithSnapshot                PodDetails
	StorageClassParameters         map[string]string
	SnapshotStorageClassParameters map[string]string
	VolumeSnapshotClassParameters  map[string]string
	// AfterSnapshotReady is optional. It runs for each snapshot that is ready to use, with the handle of the volume
	// and the snapshot handle of the VolumeSnapshotContent.
	AfterSnapshotReady func(ctx context.Context, volumeHandle, snapshotHandle string)
	// WhileSourceDeleted is optional. When it is set, the test deletes the pod and the source claim after the last
	// snapshot is ready, and waits until the PV is Released and the provisioner has reported a failed delete with a
	// message that has FailedDeleteMessage. Then it calls WhileSourceDeleted, with the snapshot handles, while the
	// snapshots still exist, and checks that the PV is still Released. Then it deletes the snapshots and waits for the
	// provisioner to delete the PV, with no workaround for its finalizers, so that a driver that cannot delete a volume
	// that has snapshots deletes it on a retry. The StorageClass must have the reclaim policy Delete. It does not work
	// with ShouldOverwrite.
	WhileSourceDeleted  func(ctx context.Context, volumeHandle string, snapshotHandles []string)
	FailedDeleteMessage string
}

func (t *DynamicallyProvisionedVolumeSnapshotTest) Run(ctx context.Context, client clientset.Interface, restclient restclientset.Interface, namespace *v1.Namespace) {
	if t.WhileSourceDeleted != nil && t.ShouldOverwrite {
		ginkgo.Fail("WhileSourceDeleted does not work with ShouldOverwrite: the first pod would still use the source claim")
	}
	tpod := NewTestPod(client, namespace, t.Pod.Cmd, t.Pod.IsWindows, t.Pod.WinServerVer)
	volume := t.Pod.Volumes[0]
	tpvc, pvcCleanup := volume.SetupDynamicPersistentVolumeClaim(ctx, client, namespace, t.CSIDriver, t.StorageClassParameters)
	for i := range pvcCleanup {
		defer pvcCleanup[i](ctx)
	}
	tpod.SetupVolume(tpvc.persistentVolumeClaim, volume.VolumeMount.NameGenerate+"1", volume.VolumeMount.MountPathGenerate+"1", volume.VolumeMount.ReadOnly)

	ginkgo.By("deploying the pod")
	tpod.Create(ctx)
	defer tpod.Cleanup(ctx)
	ginkgo.By("checking that the pod's command exits with no error")
	tpod.WaitForSuccess(ctx)
	ginkgo.By("sleep 10s to make sure the data is written to the disk")
	time.Sleep(time.Millisecond * 10000)

	ginkgo.By("creating volume snapshot class")
	tvsc, cleanup := CreateVolumeSnapshotClass(ctx, restclient, namespace, t.CSIDriver, t.VolumeSnapshotClassParameters)
	defer cleanup()

	ginkgo.By("sleeping for 5 seconds to wait for data to be written to the volume")
	time.Sleep(5 * time.Second)

	var snapshots []*snapshotv1.VolumeSnapshot
	var snapshotHandles []string
	for i := 0; i < 2; i++ {
		ginkgo.By("taking snapshot# " + strconv.Itoa(i+1))
		snapshot := tvsc.CreateSnapshot(ctx, tpvc.persistentVolumeClaim)

		ginkgo.By("sleeping for 3 seconds to wait for snapshot to be ready")
		time.Sleep(3 * time.Second)

		// If the field ReadyToUse is still false, there will be a timeout error.
		tvsc.ReadyToUse(ctx, snapshot)

		if t.ShouldOverwrite && i == 1 { // just overwrite in the last snapshot test case
			tpod = NewTestPod(client, namespace, t.PodOverwrite.Cmd, t.PodOverwrite.IsWindows, t.Pod.WinServerVer)

			tpod.SetupVolume(tpvc.persistentVolumeClaim, volume.VolumeMount.NameGenerate+"1", volume.VolumeMount.MountPathGenerate+"1", volume.VolumeMount.ReadOnly)
			tpod.SetLabel(TestLabel)
			ginkgo.By("deploying a new pod to overwrite pv data")
			tpod.Create(ctx)
			defer tpod.Cleanup(ctx)
			ginkgo.By("checking that the pod is running")
			tpod.WaitForRunning(ctx)
		}

		defer tvsc.DeleteSnapshot(ctx, snapshot)
		snapshots = append(snapshots, snapshot)

		// The deferred delete of the snapshot is registered before this step, so that a failure of it does not leave a
		// snapshot that blocks the delete of the volume.
		if t.AfterSnapshotReady != nil || t.WhileSourceDeleted != nil {
			snapshotHandle := tvsc.SnapshotHandle(ctx, snapshot)
			snapshotHandles = append(snapshotHandles, snapshotHandle)
			if t.AfterSnapshotReady != nil {
				t.AfterSnapshotReady(ctx, tpvc.VolumeHandle(), snapshotHandle)
			}
		}

		if t.ShouldRestore {
			snapshotVolume := volume
			snapshotVolume.DataSource = &DataSource{
				Kind: VolumeSnapshotKind,
				Name: snapshot.Name,
			}
			snapshotVolume.ClaimSize = volume.ClaimSize
			snapshotStorageClassParameters := t.StorageClassParameters
			if t.SnapshotStorageClassParameters != nil {
				snapshotStorageClassParameters = t.SnapshotStorageClassParameters
			}
			t.PodWithSnapshot.Volumes = []VolumeDetails{snapshotVolume}
			tPodWithSnapshot, tPodWithSnapshotCleanup := t.PodWithSnapshot.SetupWithDynamicVolumes(ctx, client, namespace, t.CSIDriver, snapshotStorageClassParameters)
			for idx := range tPodWithSnapshotCleanup {
				defer tPodWithSnapshotCleanup[idx](ctx)
			}

			ginkgo.By("deploying a pod with a volume restored from the snapshot")
			tPodWithSnapshot.Create(ctx)
			defer tPodWithSnapshot.Cleanup(ctx)
			ginkgo.By("checking that the pod's command exits with no error")
			tPodWithSnapshot.WaitForSuccess(ctx)
		}
	}

	if t.WhileSourceDeleted != nil {
		ginkgo.By("deleting the pod and the source claim while the snapshots exist")
		framework.ExpectNoError(e2epod.DeletePodWithWait(ctx, client, tpod.pod))
		tpvc.DeleteClaim(ctx)
		tpvc.WaitForPersistentVolumePhase(ctx, v1.VolumeReleased)
		tpvc.WaitForVolumeFailedDelete(ctx, t.FailedDeleteMessage)
		tpvc.ExpectReleased(ctx)
		t.WhileSourceDeleted(ctx, tpvc.VolumeHandle(), snapshotHandles)
		tpvc.ExpectReleased(ctx)

		ginkgo.By("deleting the snapshots, so that the delete of the volume can finish")
		for _, snapshot := range snapshots {
			tvsc.DeleteSnapshot(ctx, snapshot)
		}
		tpvc.WaitForPersistentVolumeDeleted(ctx)
	}
}
