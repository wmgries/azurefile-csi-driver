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
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/fileshares/armfileshares"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clientset "k8s.io/client-go/kubernetes"
	"k8s.io/kubernetes/test/e2e/framework"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/azurefile-csi-driver/pkg/azurefile"
	volumehelper "sigs.k8s.io/azurefile-csi-driver/pkg/util"
	"sigs.k8s.io/azurefile-csi-driver/test/e2e/driver"
	"sigs.k8s.io/azurefile-csi-driver/test/utils/azure"
	"sigs.k8s.io/azurefile-csi-driver/test/utils/credentials"
)

// DynamicallyProvisionedResizeVolumeTest will provision required StorageClass(es), PVC(s) and Pod(s)
// Waiting for the PV provisioner to resize the PV
// Testing if the PV is resized successfully.
type DynamicallyProvisionedResizeVolumeTest struct {
	CSIDriver              driver.DynamicPVTestDriver
	Pods                   []PodDetails
	StorageClassParameters map[string]string
	// AzureClient is set for a Microsoft.FileShares volume. The test then reads the file share through ARM before and
	// after the resize, and polls where the classic path sleeps. The classic path creates its own client.
	AzureClient *azure.Client
}

var secretNameFormatRE = regexp.MustCompile(`azure-storage-account-(.+)-secret`)

func getStorageAccountName(secretName string) (string, error) {
	matches := secretNameFormatRE.FindStringSubmatch(secretName)
	if len(matches) != 2 {
		return "", fmt.Errorf("could not get account name from %s, correct format: %s", secretName, secretNameFormatRE)
	}
	return matches[1], nil
}

func (t *DynamicallyProvisionedResizeVolumeTest) Run(ctx context.Context, client clientset.Interface, namespace *v1.Namespace) {
	for _, pod := range t.Pods {
		tpod, cleanup := pod.SetupWithDynamicVolumes(ctx, client, namespace, t.CSIDriver, t.StorageClassParameters)
		for i := range cleanup {
			defer cleanup[i](ctx)
		}

		ginkgo.By("deploying the pod")
		tpod.Create(ctx)
		defer tpod.Cleanup(ctx)
		ginkgo.By("checking that the pods command exits with no error")
		tpod.WaitForSuccess(ctx)

		pvcName := tpod.pod.Spec.Volumes[0].VolumeSource.PersistentVolumeClaim.ClaimName
		pvc, err := client.CoreV1().PersistentVolumeClaims(namespace.Name).Get(ctx, pvcName, metav1.GetOptions{})
		if err != nil {
			framework.ExpectNoError(err, fmt.Sprintf("fail to get original pvc(%s): %v", pvcName, err))
		}

		originalSize := pvc.Spec.Resources.Requests["storage"]

		var mfsHandle string
		var mfsBefore *armfileshares.FileShare
		if t.AzureClient != nil {
			handles := tpod.CSIVolumeHandles(ctx)
			gomega.Expect(handles).To(gomega.HaveLen(1))
			mfsHandle = handles[0]
			mfsBefore, err = t.AzureClient.GetMFSFileShare(ctx, mfsHandle)
			framework.ExpectNoError(err, "while reading the file share before the resize")
			// The checks after the resize compare with these values, so they must be there, and the file share must have
			// the original size: a file share that already has the new size would pass the check of the new size.
			gomega.Expect(mfsBefore.Properties).NotTo(gomega.BeNil())
			gomega.Expect(mfsBefore.Properties.ProvisionedStorageGiB).To(gomega.HaveValue(gomega.BeEquivalentTo(originalSize.Value() / volumehelper.GiBToBytes(1))))
			gomega.Expect(mfsBefore.Properties.ProvisionedIOPerSec).NotTo(gomega.BeNil())
			gomega.Expect(mfsBefore.Properties.ProvisionedThroughputMiBPerSec).NotTo(gomega.BeNil())
		}

		delta := resource.Quantity{}
		delta.Set(volumehelper.GiBToBytes(1))
		originalSize.Add(delta)
		pvc.Spec.Resources.Requests["storage"] = originalSize

		ginkgo.By("resizing the pvc")
		updatedPvc, err := client.CoreV1().PersistentVolumeClaims(namespace.Name).Update(ctx, pvc, metav1.UpdateOptions{})
		if err != nil {
			framework.ExpectNoError(err, fmt.Sprintf("fail to resize pvc(%s): %v", pvcName, err))
		}
		updatedSize := updatedPvc.Spec.Resources.Requests["storage"]

		if t.AzureClient != nil {
			t.waitForMFSResize(ctx, client, mfsHandle, mfsBefore, updatedPvc.Spec.VolumeName, updatedSize)
		} else {
			ginkgo.By("sleep 30s waiting for resize complete")
			time.Sleep(30 * time.Second)
		}

		ginkgo.By("checking the resizing result")
		newPvc, err := client.CoreV1().PersistentVolumeClaims(namespace.Name).Get(ctx, tpod.pod.Spec.Volumes[0].VolumeSource.PersistentVolumeClaim.ClaimName, metav1.GetOptions{})
		if err != nil {
			framework.ExpectNoError(err, fmt.Sprintf("fail to get new pvc(%s): %v", pvcName, err))
		}
		newSize := newPvc.Spec.Resources.Requests["storage"]
		if !newSize.Equal(updatedSize) {
			framework.Failf("newSize(%+v) is not equal to updatedSize(%+v)", newSize, updatedSize)
		}

		if t.AzureClient != nil {
			continue
		}

		ginkgo.By("checking the resizing PV result")
		newPv, _ := client.CoreV1().PersistentVolumes().Get(ctx, updatedPvc.Spec.VolumeName, metav1.GetOptions{})
		newPvSize := newPv.Spec.Capacity["storage"]
		newPvSizeStr := newPvSize.String() + "Gi"

		if !strings.Contains(newPvSizeStr, newSize.String()) {
			framework.Failf("newPVCSize(%+v) is not equal to newPVSize(%+v)", newSize.String(), newPvSizeStr)
		}

		ginkgo.By("checking the resizing azurefile result")

		creds, err := credentials.CreateAzureCredentialFile(false)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		azureClient, err := azure.GetAzureClient(creds.Cloud, creds.SubscriptionID, creds.AADClientID, creds.TenantID, creds.AADClientSecret, creds.AADFederatedTokenFile)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		var resourceGroup string
		var accountName string
		var shareName string
		if newPv.Spec.PersistentVolumeSource.CSI != nil {
			resourceGroup, accountName, shareName, _, _, _, err = azurefile.GetFileShareInfo(newPv.Spec.PersistentVolumeSource.CSI.VolumeHandle)
			framework.ExpectNoError(err, fmt.Sprintf("Error getting filesource for azurefile %v", err))
		} else if newPv.Spec.PersistentVolumeSource.AzureFile != nil {
			resourceGroup = creds.ResourceGroup
			azureSource := newPv.Spec.PersistentVolumeSource.AzureFile
			accountName, err = getStorageAccountName(azureSource.SecretName)
			if err != nil {
				framework.Failf("getStorageAccountName(%s) returned with error: %v", azureSource.SecretName, err)
			}
			shareName = azureSource.ShareName
		}

		//get file information
		fileshareClient, err := azureClient.GetAzureFilesClient()
		framework.ExpectNoError(err, fmt.Sprintf("Error getting client for azurefile %v", err))
		share, err := fileshareClient.Get(ctx, resourceGroup, accountName, shareName, nil)
		framework.ExpectNoError(err, fmt.Sprintf("Error getting file for azurefile %v", err))
		newfileSize := strconv.Itoa(int(*share.FileShareProperties.ShareQuota)) + "Gi"
		if !(newSize.String() == newfileSize) {
			framework.Failf("newPVCSize(%+v) is not equal to new azurefileSize(%+v)", newSize.String(), newfileSize)
		}
	}
}

// waitForMFSResize waits until ARM and the persistent volume show the new size of a file share of Microsoft.FileShares.
// It then checks that the resize changed only the size: the IOPS and the throughput are the ones from before the
// resize, and the redundancy is the one that the StorageClass set (a mount works with either redundancy, so only
// ARM shows that the parameter reached the service).
func (t *DynamicallyProvisionedResizeVolumeTest) waitForMFSResize(ctx context.Context, client clientset.Interface, handle string, before *armfileshares.FileShare, pvName string, newSize resource.Quantity) {
	expectedGiB := newSize.Value() / volumehelper.GiBToBytes(1)
	ginkgo.By(fmt.Sprintf("waiting for the file share and the persistent volume to show %d GiB", expectedGiB))

	// The handle names the file share that the driver created. It must be the one that the StorageClass asked for.
	id, err := azurefile.GetMFSFileShareInfo(handle)
	framework.ExpectNoError(err)
	if want := t.StorageClassParameters["subscriptionID"]; want != "" {
		gomega.Expect(strings.EqualFold(id.SubscriptionID, want)).To(gomega.BeTrue(), "the file share is in subscription %s, the StorageClass sets %s", id.SubscriptionID, want)
	}
	if want := t.StorageClassParameters["resourceGroup"]; want != "" {
		gomega.Expect(strings.EqualFold(id.ResourceGroup, want)).To(gomega.BeTrue(), "the file share is in resource group %s, the StorageClass sets %s", id.ResourceGroup, want)
	}

	var share *armfileshares.FileShare
	gomega.Eventually(func(g gomega.Gomega) {
		getCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		var err error
		share, err = t.AzureClient.GetMFSFileShare(getCtx, handle)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(share.Properties).NotTo(gomega.BeNil())
		g.Expect(ptr.Deref(share.Properties.ProvisionedStorageGiB, 0)).To(gomega.BeEquivalentTo(expectedGiB))

		pv, err := client.CoreV1().PersistentVolumes().Get(getCtx, pvName, metav1.GetOptions{})
		g.Expect(err).NotTo(gomega.HaveOccurred())
		capacity := pv.Spec.Capacity[v1.ResourceStorage]
		g.Expect(capacity.Cmp(newSize)).To(gomega.Equal(0))
	}).WithContext(ctx).WithTimeout(5 * time.Minute).WithPolling(10 * time.Second).Should(gomega.Succeed())

	gomega.Expect(share.Properties.ProvisionedIOPerSec).To(gomega.HaveValue(gomega.Equal(*before.Properties.ProvisionedIOPerSec)), "the resize changed the IOPS")
	gomega.Expect(share.Properties.ProvisionedThroughputMiBPerSec).To(gomega.HaveValue(gomega.Equal(*before.Properties.ProvisionedThroughputMiBPerSec)), "the resize changed the throughput")
	if want := t.StorageClassParameters["redundancy"]; want != "" {
		gomega.Expect(strings.EqualFold(string(ptr.Deref(share.Properties.Redundancy, "")), want)).To(gomega.BeTrue(),
			"redundancy of the file share is %q, the StorageClass sets %q", ptr.Deref(share.Properties.Redundancy, ""), want)
	}
}
