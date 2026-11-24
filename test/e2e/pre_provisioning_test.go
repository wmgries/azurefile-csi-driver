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

package e2e

import (
	"context"
	"fmt"
	"regexp"
	"strings"

	"sigs.k8s.io/azurefile-csi-driver/test/e2e/driver"
	"sigs.k8s.io/azurefile-csi-driver/test/e2e/testsuites"

	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/fileshares/armfileshares"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	v1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	clientset "k8s.io/client-go/kubernetes"
	"k8s.io/kubernetes/test/e2e/framework"
	admissionapi "k8s.io/pod-security-admission/api"
	"k8s.io/utils/ptr"
)

const (
	defaultDiskSize      = 100
	defaultDiskSizeBytes = defaultDiskSize * 1024 * 1024 * 1024
)

var _ = ginkgo.Describe("Pre-Provisioned", func() {
	f := framework.NewDefaultFramework("azurefile")
	f.NamespacePodSecurityEnforceLevel = admissionapi.LevelPrivileged

	var (
		cs         clientset.Interface
		ns         *v1.Namespace
		testDriver driver.PreProvisionedVolumeTestDriver
		volumeID   string
		// Set to true if the volume should be deleted automatically after test
		skipManuallyDeletingVolume bool
	)

	ginkgo.BeforeEach(func(_ ginkgo.SpecContext) {
		checkPodsRestart := testCmd{
			command:  "bash",
			args:     []string{"test/utils/check_driver_pods_restart.sh"},
			startLog: "Check driver pods if restarts ...",
			endLog:   "Check successfully",
		}
		execTestCmd([]testCmd{checkPodsRestart})

		cs = f.ClientSet
		ns = f.Namespace
		testDriver = driver.InitAzureFileDriver()
		// A spec that creates no volume, such as the Microsoft.FileShares specs, must not delete the volume of the spec
		// before it.
		volumeID = ""
	})

	ginkgo.AfterEach(func(ctx ginkgo.SpecContext) {
		if !skipManuallyDeletingVolume && volumeID != "" {
			req := &csi.DeleteVolumeRequest{
				VolumeId: volumeID,
			}
			_, err := azurefileDriver.DeleteVolume(ctx, req)
			if err != nil {
				ginkgo.Fail(fmt.Sprintf("create volume %q error: %v", volumeID, err))
			}
		}
	})

	ginkgo.It("should use a pre-provisioned volume and mount it as readOnly in a pod [file.csi.azure.com] [Windows]", func(ctx ginkgo.SpecContext) {
		// Az tests are not yet working for in-tree
		skipIfUsingInTreeVolumePlugin()

		req := makeCreateVolumeReq("pre-provisioned-readonly", ns.Name)
		resp, err := azurefileDriver.CreateVolume(ctx, req)
		if err != nil {
			ginkgo.Fail(fmt.Sprintf("create volume error: %v", err))
		}
		volumeID = resp.Volume.VolumeId
		ginkgo.By(fmt.Sprintf("Successfully provisioned AzureFile volume: %q\n", volumeID))

		diskSize := fmt.Sprintf("%dGi", defaultDiskSize)
		pods := []testsuites.PodDetails{
			{
				Cmd: convertToPowershellCommandIfNecessary("echo 'hello world' > /mnt/test-1/data && grep 'hello world' /mnt/test-1/data"),
				Volumes: []testsuites.VolumeDetails{
					{
						VolumeID:  volumeID,
						ClaimSize: diskSize,
						VolumeMount: testsuites.VolumeMountDetails{
							NameGenerate:      "test-volume-",
							MountPathGenerate: "/mnt/test-",
							ReadOnly:          true,
						},
					},
				},
				IsWindows:    isWindowsCluster,
				WinServerVer: winServerVer,
			},
		}
		test := testsuites.PreProvisionedReadOnlyVolumeTest{
			CSIDriver: testDriver,
			Pods:      pods,
		}
		test.Run(ctx, cs, ns)
	})

	ginkgo.It("should use a pre-provisioned volume and mount it by multiple pods [file.csi.azure.com] [Windows]", func(ctx ginkgo.SpecContext) {
		// Az tests are not yet working for in-tree
		skipIfUsingInTreeVolumePlugin()

		req := makeCreateVolumeReq("pre-provisioned-multiple-pods", ns.Name)
		resp, err := azurefileDriver.CreateVolume(ctx, req)
		if err != nil {
			ginkgo.Fail(fmt.Sprintf("create volume error: %v", err))
		}
		volumeID = resp.Volume.VolumeId
		ginkgo.By(fmt.Sprintf("Successfully provisioned AzureFile volume: %q\n", volumeID))

		diskSize := fmt.Sprintf("%dGi", defaultDiskSize)
		pods := []testsuites.PodDetails{}
		for i := 1; i <= 6; i++ {
			pod := testsuites.PodDetails{
				Cmd: convertToPowershellCommandIfNecessary("echo 'hello world' > /mnt/test-1/data && grep 'hello world' /mnt/test-1/data"),
				Volumes: []testsuites.VolumeDetails{
					{
						// make VolumeID unique in test
						VolumeID:  fmt.Sprintf("%s%d", volumeID, i),
						ClaimSize: diskSize,
						VolumeMount: testsuites.VolumeMountDetails{
							NameGenerate:      "test-volume-",
							MountPathGenerate: "/mnt/test-",
						},
					},
				},
				IsWindows:    isWindowsCluster,
				WinServerVer: winServerVer,
			}
			pods = append(pods, pod)
		}

		test := testsuites.PreProvisionedMultiplePods{
			CSIDriver: testDriver,
			Pods:      pods,
		}
		test.Run(ctx, cs, ns)
	})

	ginkgo.It(fmt.Sprintf("should use a pre-provisioned volume and retain PV with reclaimPolicy %q [file.csi.azure.com] [Windows]", v1.PersistentVolumeReclaimRetain), func(ctx ginkgo.SpecContext) {
		// Az tests are not yet working for in tree driver
		skipIfUsingInTreeVolumePlugin()

		req := makeCreateVolumeReq("pre-provisioned-retain-reclaimpolicy", ns.Name)
		resp, err := azurefileDriver.CreateVolume(ctx, req)
		if err != nil {
			ginkgo.Fail(fmt.Sprintf("create volume error: %v", err))
		}
		volumeID = resp.Volume.VolumeId
		ginkgo.By(fmt.Sprintf("Successfully provisioned AzureFile volume: %q\n", volumeID))

		diskSize := fmt.Sprintf("%dGi", defaultDiskSize)
		reclaimPolicy := v1.PersistentVolumeReclaimRetain
		volumes := []testsuites.VolumeDetails{
			{
				VolumeID:      volumeID,
				ClaimSize:     diskSize,
				ReclaimPolicy: &reclaimPolicy,
			},
		}
		test := testsuites.PreProvisionedReclaimPolicyTest{
			CSIDriver: testDriver,
			Volumes:   volumes,
		}
		test.Run(ctx, cs, ns)
	})

	ginkgo.It("should use existing credentials in k8s cluster [file.csi.azure.com] [Windows]", func(ctx ginkgo.SpecContext) {
		// Az tests are not yet working for in tree driver
		skipIfUsingInTreeVolumePlugin()

		req := makeCreateVolumeReq("pre-provisioned-existing-credentials", ns.Name)
		resp, err := azurefileDriver.CreateVolume(ctx, req)
		if err != nil {
			ginkgo.Fail(fmt.Sprintf("create volume error: %v", err))
		}
		volumeID = resp.Volume.VolumeId
		ginkgo.By(fmt.Sprintf("Successfully provisioned AzureFile volume: %q\n", volumeID))

		volumeSize := fmt.Sprintf("%dGi", defaultDiskSize)
		reclaimPolicy := v1.PersistentVolumeReclaimRetain
		volumeBindingMode := storagev1.VolumeBindingImmediate

		pods := []testsuites.PodDetails{
			{
				Cmd: convertToPowershellCommandIfNecessary("echo 'hello world' > /mnt/test-1/data && grep 'hello world' /mnt/test-1/data"),
				Volumes: []testsuites.VolumeDetails{
					{
						VolumeID:          volumeID,
						FSType:            "ext4",
						ClaimSize:         volumeSize,
						ReclaimPolicy:     &reclaimPolicy,
						VolumeBindingMode: &volumeBindingMode,
						VolumeMount: testsuites.VolumeMountDetails{
							NameGenerate:      "test-volume-",
							MountPathGenerate: "/mnt/test-",
						},
					},
				},
				IsWindows:    isWindowsCluster,
				WinServerVer: winServerVer,
			},
		}
		test := testsuites.PreProvisionedExistingCredentialsTest{
			CSIDriver: testDriver,
			Pods:      pods,
			Azurefile: azurefileDriver,
		}
		test.Run(ctx, cs, ns)
	})

	ginkgo.It("should use provided credentials [file.csi.azure.com] [Windows]", func(ctx ginkgo.SpecContext) {
		// Az tests are not yet working for in tree driver
		skipIfUsingInTreeVolumePlugin()

		req := makeCreateVolumeReq("pre-provisioned-provided-credentials", ns.Name)
		resp, err := azurefileDriver.CreateVolume(ctx, req)
		if err != nil {
			ginkgo.Fail(fmt.Sprintf("create volume error: %v", err))
		}
		volumeID = resp.Volume.VolumeId
		ginkgo.By(fmt.Sprintf("Successfully provisioned Azure File volume: %q\n", volumeID))

		volumeSize := fmt.Sprintf("%dGi", defaultDiskSize)
		reclaimPolicy := v1.PersistentVolumeReclaimRetain
		volumeBindingMode := storagev1.VolumeBindingImmediate

		pods := []testsuites.PodDetails{
			{
				Cmd: convertToPowershellCommandIfNecessary("echo 'hello world' > /mnt/test-1/data && grep 'hello world' /mnt/test-1/data"),
				Volumes: []testsuites.VolumeDetails{
					{
						VolumeID:          volumeID,
						FSType:            "ext4",
						ClaimSize:         volumeSize,
						ReclaimPolicy:     &reclaimPolicy,
						VolumeBindingMode: &volumeBindingMode,
						VolumeMount: testsuites.VolumeMountDetails{
							NameGenerate:      "test-volume-",
							MountPathGenerate: "/mnt/test-",
						},
						NodeStageSecretRef: "azure-secret",
					},
				},
				IsWindows:    isWindowsCluster,
				WinServerVer: winServerVer,
			},
		}
		test := testsuites.PreProvisionedProvidedCredentiasTest{
			CSIDriver: testDriver,
			Pods:      pods,
			Azurefile: azurefileDriver,
		}
		test.Run(ctx, cs, ns)
	})

	ginkgo.It("should mount a file share of Microsoft.FileShares through a pre-provisioned volume that has only the handle [file.csi.azure.com] [mfs]", func(ctx ginkgo.SpecContext) {
		skipIfNotTestingMFS()
		skipIfUsingInTreeVolumePlugin()
		skipIfTestingInWindowsCluster()

		// The node reads the host name and the mount name of the file share with its identity, so the identity of the
		// nodes needs the Reader role for the file share. The file share requires encryption in transit, the default,
		// so the source of the mount is the local address of azurefile-proxy, with the export of the file share. The
		// tester deletes the file share, because the AfterEach uses the in-process driver, which cannot delete it.
		var handle string
		test := testsuites.PreProvisionedMFSVolumeTest{
			CSIDriver:              driver.InitAzureFileDriver(),
			Pod:                    mfsStaticPod(),
			StorageClassParameters: map[string]string{"resourceProvider": "Microsoft.FileShares"},
			AzureClient:            suiteAzureClient,
			StaticVolume: func(ctx context.Context, volumeHandle string) (map[string]string, string) {
				handle = volumeHandle
				_, _, export := mfsMountExport(ctx, volumeHandle, armfileshares.EncryptionInTransitRequiredEnabled)
				return nil, mfsPodCommand(`127\.0\.0\.1`, export)
			},
		}
		test.Run(ctx, cs, ns)
		eventuallyMFSFileShareDeletedByTester(ctx, handle)
	})

	ginkgo.It("should mount a file share of Microsoft.FileShares through a pre-provisioned volume with server and shareName and without encryption in transit [file.csi.azure.com] [mfs]", func(ctx ginkgo.SpecContext) {
		skipIfNotTestingMFS()
		skipIfUsingInTreeVolumePlugin()
		skipIfTestingInWindowsCluster()

		var handle string
		test := testsuites.PreProvisionedMFSVolumeTest{
			CSIDriver:              driver.InitAzureFileDriver(),
			Pod:                    mfsStaticPod(),
			StorageClassParameters: map[string]string{"resourceProvider": "Microsoft.FileShares", "encryptInTransit": "false"},
			AzureClient:            suiteAzureClient,
			StaticVolume: func(ctx context.Context, volumeHandle string) (map[string]string, string) {
				handle = volumeHandle
				hostName, mountName, export := mfsMountExport(ctx, volumeHandle, armfileshares.EncryptionInTransitRequiredDisabled)
				// A mount with encryption in transit has the local address of azurefile-proxy as its source, so a source
				// that is the host name of the file share shows plain NFS. This holds with and without aznfs.
				return map[string]string{
						"server":           hostName,
						"shareName":        mountName,
						"encryptInTransit": "false",
					},
					mfsPodCommand(regexp.QuoteMeta(hostName), export)
			},
		}
		test.Run(ctx, cs, ns)
		eventuallyMFSFileShareDeletedByTester(ctx, handle)
	})
})

// mfsMountExport reads the file share that a handle names, checks its requirement of encryption in transit, and returns
// its host name, its mount name, and the path that a mount of it has after the address of the server:
// /<account>/<mount name>. The account is the first label of the host name.
func mfsMountExport(ctx context.Context, handle string, wantEncryption armfileshares.EncryptionInTransitRequired) (hostName, mountName, export string) {
	eventuallyMFSFileShare(ctx, handle, func(g gomega.Gomega, share *armfileshares.FileShare) {
		hostName = ptr.Deref(share.Properties.HostName, "")
		mountName = ptr.Deref(share.Properties.MountName, "")
		g.Expect(hostName).NotTo(gomega.BeEmpty())
		g.Expect(mountName).NotTo(gomega.BeEmpty())
		account, _, _ := strings.Cut(hostName, ".")
		export = "/" + account + "/" + mountName
		// The service omits the property when the file share does not require encryption.
		required := armfileshares.EncryptionInTransitRequiredDisabled
		if share.Properties.NfsProtocolProperties != nil {
			required = ptr.Deref(share.Properties.NfsProtocolProperties.EncryptionInTransitRequired, required)
		}
		g.Expect(required).To(gomega.Equal(wantEncryption))
	})
	return hostName, mountName, export
}

// mfsPodCommand is the command of a static Microsoft.FileShares pod: it writes and reads a file, and checks that the
// mount of /mnt/test-1 is NFS with the export of the file share on the server that sourceHost, a regular expression,
// matches.
func mfsPodCommand(sourceHost, export string) string {
	return fmt.Sprintf("echo 'hello world' > /mnt/test-1/data && grep 'hello world' /mnt/test-1/data && grep -qE '^%s:%s /mnt/test-1 nfs4 ' /proc/mounts",
		sourceHost, regexp.QuoteMeta(export))
}

// eventuallyMFSFileShareDeletedByTester checks that the tester of a static Microsoft.FileShares test deleted the file share
// that it made. The driver does not delete it, because the reclaim policy is Retain.
func eventuallyMFSFileShareDeletedByTester(ctx context.Context, handle string) {
	gomega.Expect(handle).NotTo(gomega.BeEmpty(), "the tester did not call StaticVolume, so nothing was checked")
	eventuallyMFSFileShareDeleted(ctx, handle)
}

// mfsStaticPod is the pod of a static Microsoft.FileShares test. The tester sets the command and the volume handle.
func mfsStaticPod() testsuites.PodDetails {
	return testsuites.PodDetails{
		Volumes: []testsuites.VolumeDetails{
			{
				ClaimSize: fmt.Sprintf("%dGi", defaultDiskSize),
				VolumeMount: testsuites.VolumeMountDetails{
					NameGenerate:      "test-volume-",
					MountPathGenerate: "/mnt/test-",
				},
			},
		},
	}
}

func makeCreateVolumeReq(volumeName, secretNamespace string) *csi.CreateVolumeRequest {
	req := &csi.CreateVolumeRequest{
		Name: volumeName,
		VolumeCapabilities: []*csi.VolumeCapability{
			{
				AccessType: &csi.VolumeCapability_Mount{
					Mount: &csi.VolumeCapability_MountVolume{},
				},
				AccessMode: &csi.VolumeCapability_AccessMode{
					Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
				},
			},
		},
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: defaultDiskSizeBytes,
			LimitBytes:    defaultDiskSizeBytes,
		},
		Parameters: map[string]string{
			"skuname":         "Standard_LRS",
			"shareName":       volumeName,
			"secretNamespace": secretNamespace,
		},
	}

	return req
}
