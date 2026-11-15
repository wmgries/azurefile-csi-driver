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
	"maps"
	"runtime"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/component-base/metrics/legacyregistry"

	"sigs.k8s.io/cloud-provider-azure/pkg/provider/storage"
)

// nodeStageCount returns the count of node_stage_volume operations with the success label, from the counter of the
// metrics package.
func nodeStageCount(success string) float64 {
	families, err := legacyregistry.DefaultGatherer.Gather()
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	for _, family := range families {
		if family.GetName() != "azurefile_csi_driver_operations_total" {
			continue
		}
		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, label := range metric.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["operation"] == "node_stage_volume" && labels["success"] == success {
				return metric.GetCounter().GetValue()
			}
		}
	}
	return 0
}

var _ = ginkgo.DescribeTable("getNodeStageContext counts a failed stage of a Microsoft.FileShares volume",
	func(ctx context.Context, enableMFS bool, volumeID string, volumeContext map[string]string, expectedCode codes.Code, expectedFailed float64) {
		d := NewFakeDriver()
		d.cloud = &storage.AccountRepo{}
		d.enableMicrosoftFileShares = enableMFS
		failedBefore, succeededBefore := nodeStageCount("false"), nodeStageCount("true")

		_, err := d.getNodeStageContext(ctx, volumeID, volumeContext)

		gomega.Expect(status.Code(err)).To(gomega.Equal(expectedCode))
		gomega.Expect(nodeStageCount("false") - failedBefore).To(gomega.Equal(expectedFailed))
		// The metric context of NodeStageVolume counts a stage that succeeds, so this step never does.
		gomega.Expect(nodeStageCount("true") - succeededBefore).To(gomega.BeZero())
	},
	ginkgo.Entry("an error of the provider", true,
		"/subscriptions/sub/resourceGroups/rg/providers/Microsoft.FileShares/fileShares/share1",
		map[string]string{"server": "fs-abc.z22.file.storage.azure.net"}, codes.InvalidArgument, 1.0),
	ginkgo.Entry("a handle with the option off", false,
		"/subscriptions/sub/resourceGroups/rg/providers/Microsoft.FileShares/fileShares/share1",
		map[string]string{}, codes.InvalidArgument, 1.0),
	ginkgo.Entry("a classic volume, which this step does not count", false,
		"rg#account#share##default",
		map[string]string{"protocol": "nfs"}, codes.OK, 0.0),
)

var _ = ginkgo.DescribeTable("hasClassicMountKeys",
	func(volumeContext map[string]string, expected bool) {
		gomega.Expect(hasClassicMountKeys(volumeContext)).To(gomega.Equal(expected))
	},
	ginkgo.Entry("returns true for the three keys", map[string]string{"server": "s", "shareName": "n", "storageAccount": "a"}, true),
	ginkgo.Entry("returns true for the three keys in another case", map[string]string{"SERVER": "s", "sharename": "n", "StorageAccount": "a"}, true),
	ginkgo.Entry("returns false without server", map[string]string{"shareName": "n", "storageAccount": "a"}, false),
	ginkgo.Entry("returns false without shareName", map[string]string{"server": "s", "storageAccount": "a"}, false),
	ginkgo.Entry("returns false without storageAccount", map[string]string{"server": "s", "shareName": "n"}, false),
)

var _ = ginkgo.Describe("getNodeStageVolumeContext for Microsoft.FileShares", func() {
	const (
		handle = "/subscriptions/sub/resourceGroups/rg/providers/Microsoft.FileShares/fileShares/share1"
		host   = "fs-abc.z22.file.storage.azure.net"
	)

	// mounted is the context of a static volume that sets only server and shareName, after the node has added the rest.
	mounted := map[string]string{
		"protocol":         "nfs",
		"server":           host,
		"sharename":        "mount1",
		"storageaccount":   "fs-abc",
		"encryptintransit": "true",
	}
	// mountedWith returns mounted with more keys. The keys that it adds have the spelling that the node returns.
	mountedWith := func(extra map[string]string) map[string]string {
		m := maps.Clone(mounted)
		maps.Copy(m, extra)
		return m
	}
	// serverAndShare returns the two keys that a static volume sets, with more keys.
	serverAndShare := func(extra map[string]string) map[string]string {
		m := map[string]string{"server": host, "shareName": "mount1"}
		maps.Copy(m, extra)
		return m
	}

	var provider *fileSharesResourceProvider

	ginkgo.BeforeEach(func() {
		if runtime.GOOS == "windows" {
			ginkgo.Skip("the Windows check returns an error before the checks that these specs test")
		}
		provider = &fileSharesResourceProvider{NewFakeDriver()}
		// The method does not check the proxy, so the rows with encryptInTransit true must pass with it off.
		provider.enableAzurefileProxy = false
	})

	getContext := func(volumeID string, volumeContext map[string]string) (map[string]string, error) {
		return provider.getNodeStageVolumeContext(context.Background(), volumeID, volumeContext)
	}

	ginkgo.DescribeTable("returns the context that the classic NFS mount reads",
		func(volumeContext, expected map[string]string) {
			before := maps.Clone(volumeContext)

			result, err := getContext(handle, volumeContext)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(result).To(gomega.Equal(expected))
			// The request's map is not changed.
			gomega.Expect(volumeContext).To(gomega.Equal(before))
		},
		ginkgo.Entry("server and shareName, with a DNS zone", serverAndShare(nil), mounted),
		// The account is the first label, whatever the domain and the account name.
		ginkgo.Entry("server and shareName, in another cloud and for another account",
			map[string]string{"server": "fs-def.file.core.usgovcloudapi.net", "shareName": "mount1"},
			mountedWith(map[string]string{"server": "fs-def.file.core.usgovcloudapi.net", "storageaccount": "fs-def"})),
		ginkgo.Entry("the keys in another case",
			map[string]string{"Server": host, "ShareName": "mount1", "Protocol": "", "EncryptInTransit": ""}, mounted),
		ginkgo.Entry("an empty storageAccount",
			serverAndShare(map[string]string{"storageAccount": ""}), mounted),
		ginkgo.Entry("encryptInTransit set to false",
			serverAndShare(map[string]string{"encryptInTransit": "false"}), mountedWith(map[string]string{"encryptintransit": "false"})),
		// The value is left to the classic code, which returns an error for it.
		ginkgo.Entry("encryptInTransit set to a value that is not a boolean",
			serverAndShare(map[string]string{"encryptInTransit": "maybe"}), mountedWith(map[string]string{"encryptintransit": "maybe"})),
		ginkgo.Entry("protocol and fsType set to nfs",
			serverAndShare(map[string]string{"protocol": "nfs", "fsType": "nfs"}), mountedWith(map[string]string{"fsType": "nfs"})),
		ginkgo.Entry("other keys of the volume, and keys of classic features that do not apply to NFS",
			serverAndShare(map[string]string{"folderName": "data", "mountPermissions": "0777", "secretName": "s", "clientID": "c", "storageEndpointSuffix": "core.windows.net"}),
			mountedWith(map[string]string{"folderName": "data", "mountPermissions": "0777", "secretName": "s", "clientID": "c", "storageEndpointSuffix": "core.windows.net"})),
		ginkgo.Entry("createFolderIfNotExist true, and no folderName",
			serverAndShare(map[string]string{"createFolderIfNotExist": "true"}), mountedWith(map[string]string{"createFolderIfNotExist": "true"})),
		ginkgo.Entry("createFolderIfNotExist false, and a folderName",
			serverAndShare(map[string]string{"createFolderIfNotExist": "false", "folderName": "data"}),
			mountedWith(map[string]string{"createFolderIfNotExist": "false", "folderName": "data"})),
		ginkgo.Entry("subscriptionID and resourceGroup that equal the handle in another case",
			serverAndShare(map[string]string{"subscriptionID": "SUB", "resourceGroup": "RG"}),
			mountedWith(map[string]string{"subscriptionID": "SUB", "resourceGroup": "RG"})),
		ginkgo.Entry("an empty subscriptionID",
			serverAndShare(map[string]string{"subscriptionID": ""}), mountedWith(map[string]string{"subscriptionID": ""})),
	)

	// The classic node reads every key without regard to case, and it rejects an empty encryptInTransit. A map goes
	// through its keys in a random order, so the call repeats to make a copy that is left behind show up.
	ginkgo.It("returns one encryptInTransit key when the context has it in two cases, and one is empty", func() {
		for i := 0; i < 50; i++ {
			result, err := getContext(handle, serverAndShare(map[string]string{"EncryptInTransit": "true", "encryptintransit": ""}))
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(result).To(gomega.Equal(mounted))
		}
	})

	// A volume that has the three keys mounts through the classic path with no change. The checks of the other steps
	// do not run for it, and neither does the parse of the handle.
	ginkgo.DescribeTable("returns the context with no change when it has server, shareName, and storageAccount",
		func(volumeID string) {
			volumeContext := map[string]string{"server": host, "shareName": "mount1", "storageAccount": "fs-abc"}
			expected := maps.Clone(volumeContext)

			result, err := getContext(volumeID, volumeContext)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(result).To(gomega.Equal(expected))
		},
		ginkgo.Entry("a file share handle, and encryptInTransit unset", handle),
		ginkgo.Entry("a handle with a suffix", handle+"#suffix"),
	)

	ginkgo.DescribeTable("returns InvalidArgument for a request that is not valid",
		func(volumeID string, volumeContext map[string]string, expectedMessage string) {
			result, err := getContext(volumeID, volumeContext)
			gomega.Expect(result).To(gomega.BeNil())
			gomega.Expect(err).To(gomega.Equal(status.Error(codes.InvalidArgument, expectedMessage)))
		},
		ginkgo.Entry("a handle that has a suffix, and two of the three keys", handle+"#suffix", serverAndShare(nil),
			"volume handle "+handle+"#suffix has a format that this driver version does not support: update the driver"),
		ginkgo.Entry("createFolderIfNotExist true, and a folderName", handle,
			serverAndShare(map[string]string{"createFolderIfNotExist": "true", "folderName": "data"}),
			`volume attribute "createFolderIfNotExist" is not supported for a Microsoft.FileShares volume: the driver creates the folder with FileREST and a storage account key, and Microsoft.FileShares does not support either, remove the attribute, and create the folder from a pod that mounts the file share`),
		ginkgo.Entry("createFolderIfNotExist and folderName with the keys and the value in another case", handle,
			serverAndShare(map[string]string{"CreateFolderIfNotExist": "TRUE", "FolderName": "data"}),
			`volume attribute "createFolderIfNotExist" is not supported for a Microsoft.FileShares volume: the driver creates the folder with FileREST and a storage account key, and Microsoft.FileShares does not support either, remove the attribute, and create the folder from a pod that mounts the file share`),
		ginkgo.Entry("a subscriptionID that differs from the handle", handle,
			serverAndShare(map[string]string{"subscriptionID": "other-sub"}),
			`volume attribute "subscriptionID" is "other-sub", but the volume handle has "sub": the volume handle has the subscription and resource group, remove the attribute, or set it to the handle's value`),
		ginkgo.Entry("a resourceGroup that differs from the handle", handle,
			serverAndShare(map[string]string{"resourceGroup": "other-rg"}),
			`volume attribute "resourceGroup" is "other-rg", but the volume handle has "rg": the volume handle has the subscription and resource group, remove the attribute, or set it to the handle's value`),
		ginkgo.Entry("a protocol that is not nfs", handle,
			serverAndShare(map[string]string{"protocol": "smb"}),
			`volume attribute "protocol" is "smb": Microsoft.FileShares supports NFS only, set it to "nfs", or remove it`),
		// The value is compared as it is, as classic and the controller do.
		ginkgo.Entry("a protocol that is nfs in another case", handle,
			serverAndShare(map[string]string{"protocol": "NFS"}),
			`volume attribute "protocol" is "NFS": Microsoft.FileShares supports NFS only, set it to "nfs", or remove it`),
		ginkgo.Entry("an fsType that is not nfs", handle,
			serverAndShare(map[string]string{"fsType": "ext4"}),
			`volume attribute "fsType" is "ext4": Microsoft.FileShares supports NFS only, set it to "nfs", or remove it`),
		// The node reads every key without regard to case, so a key in another case is checked like the key that the
		// messages name.
		ginkgo.Entry("a protocol key in another case", handle,
			serverAndShare(map[string]string{"Protocol": "smb"}),
			`volume attribute "protocol" is "smb": Microsoft.FileShares supports NFS only, set it to "nfs", or remove it`),
		ginkgo.Entry("a server and no shareName", handle,
			map[string]string{"server": host},
			"volume attributes server and shareName must be set together for a Microsoft.FileShares volume: set both, or remove both to read them from the file share"),
		ginkgo.Entry("a shareName and no server", handle,
			map[string]string{"shareName": "mount1"},
			"volume attributes server and shareName must be set together for a Microsoft.FileShares volume: set both, or remove both to read them from the file share"),
	)

	// The node reads the host name and the mount name from the file share when neither key is set. Until the node
	// implements that, a volume without both keys returns an error.
	ginkgo.DescribeTable("returns Unimplemented for a volume without server and shareName",
		func(volumeContext map[string]string) {
			result, err := getContext(handle, volumeContext)
			gomega.Expect(result).To(gomega.BeNil())
			gomega.Expect(status.Code(err)).To(gomega.Equal(codes.Unimplemented))
		},
		ginkgo.Entry("an empty context", map[string]string{}),
		ginkgo.Entry("no context", nil),
		ginkgo.Entry("only keys that the node ignores", map[string]string{"storageAccount": "fs-abc", "encryptInTransit": "true"}),
	)
})
