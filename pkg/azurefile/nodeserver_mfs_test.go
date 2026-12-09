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
	"fmt"
	"maps"
	"net/http"
	"runtime"

	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/fileshares/armfileshares"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"sigs.k8s.io/cloud-provider-azure/pkg/azclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/filesharesrpclient/mock_filesharesrpclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/mock_azclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/provider/storage"
)

var _ = ginkgo.DescribeTable("getNodeStageContext counts a failed stage of a Microsoft.FileShares volume",
	func(ctx context.Context, enableMFS bool, volumeID string, volumeContext map[string]string, expectedCode codes.Code, expectedFailed float64) {
		d := NewFakeDriver()
		d.cloud = &storage.AccountRepo{}
		d.enableMicrosoftFileShares = enableMFS
		const operation = "node_stage_volume"
		fileSharesFailedBefore, storageFailedBefore := operationCount(operation, fileSharesProviderLabel, "false"), operationCount(operation, storageProviderLabel, "false")
		fileSharesSucceededBefore, storageSucceededBefore := operationCount(operation, fileSharesProviderLabel, "true"), operationCount(operation, storageProviderLabel, "true")

		_, err := d.getNodeStageContext(ctx, volumeID, volumeContext)

		gomega.Expect(status.Code(err)).To(gomega.Equal(expectedCode))
		// An error of this step is a stage of an MFS volume that failed, and it counts under that provider only
		// (catches: a context with no provider, which counts a Microsoft.FileShares volume as classic).
		gomega.Expect(operationCount(operation, fileSharesProviderLabel, "false") - fileSharesFailedBefore).To(gomega.Equal(expectedFailed))
		gomega.Expect(operationCount(operation, storageProviderLabel, "false") - storageFailedBefore).To(gomega.BeZero())
		// The metric context of NodeStageVolume counts a stage that succeeds, so this step never does.
		gomega.Expect(operationCount(operation, fileSharesProviderLabel, "true") - fileSharesSucceededBefore).To(gomega.BeZero())
		gomega.Expect(operationCount(operation, storageProviderLabel, "true") - storageSucceededBefore).To(gomega.BeZero())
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
			serverAndShare(map[string]string{"protocol": "nfs", "fsType": "nfs"}), mountedWith(map[string]string{"fstype": "nfs"})),
		// The classic code compares the values as they are, so the node writes the lower case spelling.
		ginkgo.Entry("protocol and fsType set to nfs in another case",
			serverAndShare(map[string]string{"protocol": "NFS", "FsType": "Nfs"}), mountedWith(map[string]string{"fstype": "nfs"})),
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
		ginkgo.Entry("a handle with an unsupported suffix", handle+"#a#b"),
	)

	ginkgo.DescribeTable("returns InvalidArgument for a request that is not valid",
		func(volumeID string, volumeContext map[string]string, expectedMessage string) {
			result, err := getContext(volumeID, volumeContext)
			gomega.Expect(result).To(gomega.BeNil())
			gomega.Expect(err).To(gomega.Equal(status.Error(codes.InvalidArgument, expectedMessage)))
		},
		ginkgo.Entry("a handle that has an unsupported suffix, and two of the three keys", handle+"#a#b", serverAndShare(nil),
			"volume handle "+handle+"#a#b has a format that this driver version does not support: update the driver"),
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

	// A volume that sets neither server nor shareName is read from the file share. The specs for that read are in the
	// next Describe, which has a mock client.
})

var _ = ginkgo.Describe("getNodeStageVolumeContext for Microsoft.FileShares reads the file share", func() {
	const (
		// The subscription and the resource group of the handle differ from the cloud config, and the share name
		// differs from the mount name, so that a call with a value from the wrong place fails.
		handle    = "/subscriptions/other-sub/resourceGroups/other-rg/providers/Microsoft.FileShares/fileShares/share-x"
		host      = "fs-xyz.z05.file.storage.azure.net"
		mountName = "mount-x"
		clientID  = "11111111-2222-3333-4444-555555555555"
	)

	var (
		ctrl        *gomock.Controller
		provider    *fileSharesResourceProvider
		factory     *mock_azclient.MockClientFactory
		shareClient *mock_filesharesrpclient.MockInterface
	)

	// readyShare is a file share that the node can mount.
	readyShare := func() *armfileshares.FileShare {
		nfs := armfileshares.ProtocolNFS
		hostName, mount := host, mountName
		return &armfileshares.FileShare{Properties: &armfileshares.FileShareProperties{Protocol: &nfs, HostName: &hostName, MountName: &mount}}
	}
	// expectRead expects one read of the file share of the handle, with the context of the call.
	expectRead := func(ctx context.Context, share *armfileshares.FileShare, err error) {
		factory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(shareClient, nil)
		shareClient.EXPECT().Get(gomock.Eq(ctx), "other-rg", "share-x").Return(share, err)
	}

	ginkgo.BeforeEach(func() {
		if runtime.GOOS == "windows" {
			ginkgo.Skip("the Windows check returns an error before the read")
		}
		ctrl = gomock.NewController(ginkgo.GinkgoT())
		factory = mock_azclient.NewMockClientFactory(ctrl)
		shareClient = mock_filesharesrpclient.NewMockInterface(ctrl)
		driver := NewFakeDriver()
		driver.cloud = &storage.AccountRepo{ComputeClientFactory: factory}
		driver.cloud.SubscriptionID = "cloud-sub"
		driver.cloud.ResourceGroup = "cloud-rg"
		driver.cloud.Config.AzureAuthConfig.UseManagedIdentityExtension = true
		driver.cloud.Config.AzureAuthConfig.UserAssignedIdentityID = clientID
		provider = &fileSharesResourceProvider{driver}
	})

	// The controller registers its own cleanup with GinkgoT, which also runs for a spec that Windows skips above.
	ginkgo.DescribeTable("uses the host name and the mount name of the file share",
		func(ctx context.Context, volumeContext, expected map[string]string) {
			expectRead(ctx, readyShare(), nil)
			before := maps.Clone(volumeContext)

			result, err := provider.getNodeStageVolumeContext(ctx, handle, volumeContext)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(result).To(gomega.Equal(expected))
			// The request's map is not changed.
			gomega.Expect(volumeContext).To(gomega.Equal(before))
		},
		ginkgo.Entry("no context", nil, map[string]string{
			"protocol": "nfs", "server": host, "sharename": mountName, "storageaccount": "fs-xyz", "encryptintransit": "true",
		}),
		// A storageAccount in the input is replaced, and the other keys stay.
		ginkgo.Entry("keys of the volume are kept, and a storageAccount is replaced",
			map[string]string{"storageAccount": "stale", "mountPermissions": "0777", "encryptInTransit": "false"},
			map[string]string{"protocol": "nfs", "server": host, "sharename": mountName, "storageaccount": "fs-xyz", "encryptintransit": "false", "mountPermissions": "0777"}),
	)

	ginkgo.It("reads the file share from ARM when an owned handle has no classic mount keys", func(ctx context.Context) {
		expectRead(ctx, readyShare(), nil)

		result, err := provider.getNodeStageVolumeContext(ctx, handle+"#pvc-1234", nil)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(result).To(gomega.Equal(map[string]string{
			"protocol": "nfs", "server": host, "sharename": mountName, "storageaccount": "fs-xyz", "encryptintransit": "true",
		}))
	})

	ginkgo.DescribeTable("returns the error of the read",
		func(ctx context.Context, readErr error, expectedCode codes.Code, expectedMessage string) {
			expectRead(ctx, nil, readErr)

			result, err := provider.getNodeStageVolumeContext(ctx, handle, nil)
			gomega.Expect(result).To(gomega.BeNil())
			gomega.Expect(status.Code(err)).To(gomega.Equal(expectedCode))
			gomega.Expect(status.Convert(err).Message()).To(gomega.Equal(expectedMessage))
		},
		ginkgo.Entry("no permission, in a wrapped error", fmt.Errorf("get failed: %w", newTestARMError(http.StatusForbidden, "AuthorizationFailed", "No access.")),
			codes.PermissionDenied,
			"the identity "+clientID+" that the node uses cannot read file share "+handle+": set server and shareName in volumeAttributes, or assign the Reader role to this identity on the file share. ARM message: No access."),
		ginkgo.Entry("no file share", newTestARMError(http.StatusNotFound, "ResourceNotFound", "The Resource was not found."),
			codes.NotFound, "The Resource was not found. File share "+handle+"."),
		// A policy denial has the status 403 too, and it is not a missing role, so the message has no hint to assign Reader.
		ginkgo.Entry("an Azure Policy that denies the read", newTestARMError(http.StatusForbidden, "RequestDisallowedByPolicy", "Resource was disallowed by policy."),
			codes.FailedPrecondition, "Resource was disallowed by policy. File share "+handle+". "+mfsPolicyDeniedHint),
	)

	// The message names the client ID that the cloud config sets: the user-assigned ID for a managed identity, and aadClientId otherwise.
	ginkgo.DescribeTable("names the identity that the node uses in the permission error",
		func(ctx context.Context, configure func(auth *azclient.AzureAuthConfig), expectedIdentity string) {
			configure(&provider.cloud.Config.AzureAuthConfig)
			expectRead(ctx, nil, newTestARMError(http.StatusForbidden, "AuthorizationFailed", "No access."))

			_, err := provider.getNodeStageVolumeContext(ctx, handle, nil)
			gomega.Expect(status.Code(err)).To(gomega.Equal(codes.PermissionDenied))
			gomega.Expect(status.Convert(err).Message()).To(gomega.HavePrefix(expectedIdentity + " that the node uses cannot read file share "))
		},
		// The default config of these specs is a managed identity with a user-assigned ID, and the 403 table above pins
		// its message.
		// The cloud config of a managed identity cluster can also have aadClientId set to the text "msi".
		ginkgo.Entry("the system-assigned identity, with aadClientId msi", func(auth *azclient.AzureAuthConfig) {
			auth.UserAssignedIdentityID = ""
			auth.AADClientID = "msi"
		}, "the identity"),
		ginkgo.Entry("a user-assigned identity wins over aadClientId", func(auth *azclient.AzureAuthConfig) {
			auth.AADClientID = "sp-client"
		}, "the identity "+clientID),
		// The user-assigned ID stays in the config, so that a service principal that uses it instead of aadClientId fails.
		ginkgo.Entry("a service principal wins over a user-assigned ID that is left in the config", func(auth *azclient.AzureAuthConfig) {
			auth.UseManagedIdentityExtension = false
			auth.AADClientID = "sp-client"
		}, "the identity sp-client"),
	)

	ginkgo.DescribeTable("returns an error for a file share that the node cannot mount",
		func(ctx context.Context, share *armfileshares.FileShare, expectedCode codes.Code, expectedMessage string) {
			expectRead(ctx, share, nil)

			result, err := provider.getNodeStageVolumeContext(ctx, handle, nil)
			gomega.Expect(result).To(gomega.BeNil())
			gomega.Expect(status.Code(err)).To(gomega.Equal(expectedCode))
			gomega.Expect(status.Convert(err).Message()).To(gomega.Equal(expectedMessage))
		},
		ginkgo.Entry("no properties", &armfileshares.FileShare{}, codes.Internal, "file share "+handle+" has no properties"),
		ginkgo.Entry("another protocol", func() *armfileshares.FileShare {
			share := readyShare()
			smb := armfileshares.Protocol("SMB")
			share.Properties.Protocol = &smb
			return share
		}(), codes.InvalidArgument,
			`file share `+handle+` has the protocol "SMB": Microsoft.FileShares volumes support NFS only, use an NFS file share`),
		ginkgo.Entry("no host name", func() *armfileshares.FileShare {
			share := readyShare()
			share.Properties.HostName = nil
			return share
		}(), codes.Internal, "file share "+handle+" has no hostName or mountName"),
		ginkgo.Entry("an empty mount name", func() *armfileshares.FileShare {
			share := readyShare()
			empty := ""
			share.Properties.MountName = &empty
			return share
		}(), codes.Internal, "file share "+handle+" has no hostName or mountName"),
	)

	// ARM returns the name of an enum value in its own case, and the service can change the case.
	ginkgo.DescribeTable("mounts a file share with the protocol in another case, or with no protocol",
		func(ctx context.Context, protocol *armfileshares.Protocol) {
			share := readyShare()
			share.Properties.Protocol = protocol
			expectRead(ctx, share, nil)

			result, err := provider.getNodeStageVolumeContext(ctx, handle, nil)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(result).To(gomega.Equal(map[string]string{
				"protocol": "nfs", "server": host, "sharename": mountName, "storageaccount": "fs-xyz", "encryptintransit": "true",
			}))
		},
		ginkgo.Entry("lower case", func() *armfileshares.Protocol { p := armfileshares.Protocol("nfs"); return &p }()),
		ginkgo.Entry("no protocol", nil),
	)

	// The read comes after every check of the attributes, and the fsType check is the last of them. The volume sets neither
	// server nor shareName, so a read before a check would reach the mock factory, which has no expectation and fails the spec.
	ginkgo.It("rejects an attribute before it reads the file share", func(ctx context.Context) {
		result, err := provider.getNodeStageVolumeContext(ctx, handle, map[string]string{"fsType": "ext4"})
		gomega.Expect(result).To(gomega.BeNil())
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.InvalidArgument,
			`volume attribute "fsType" is "ext4": Microsoft.FileShares supports NFS only, set it to "nfs", or remove it`)))
	})

	ginkgo.It("returns Internal when the client of the subscription cannot be made", func(ctx context.Context) {
		factory.EXPECT().GetFileSharesRPClientForSub("other-sub").Return(nil, errors.New("no client"))

		result, err := provider.getNodeStageVolumeContext(ctx, handle, nil)
		gomega.Expect(result).To(gomega.BeNil())
		gomega.Expect(err).To(gomega.Equal(status.Error(codes.Internal, "failed to get file share client for subscription other-sub: no client")))
	})

})
