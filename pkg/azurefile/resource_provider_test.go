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

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	mfsTestShareID    = "/subscriptions/x/resourceGroups/y/providers/Microsoft.FileShares/fileShares/z"
	mfsTestSnapshotID = mfsTestShareID + "/fileShareSnapshots/s"
)

var _ = ginkgo.Describe("getResourceProvider", func() {
	ginkgo.It("selects the storage provider for a Microsoft.Storage resource ID, even with the gate on", func() {
		d := NewFakeDriver()
		d.enableMicrosoftFileShares = true
		id := "/subscriptions/x/resourceGroups/y/providers/Microsoft.Storage/storageAccounts/a/fileServices/default/shares/s"
		gomega.Expect(d.getResourceProvider(id)).To(gomega.BeAssignableToTypeOf(&storageResourceProvider{}))
	})
})

func errMutableResourceProvider(key string) error {
	return status.Errorf(codes.InvalidArgument, "parameter %q is not allowed in the mutable parameters of a VolumeAttributesClass: set it in the StorageClass", key)
}

var _ = ginkgo.DescribeTable("getResourceProviderForCreate",
	func(gateOn bool, parameters, mutableParameters map[string]string, expectFileShares bool, expectedErr error) {
		d := NewFakeDriver()
		d.enableMicrosoftFileShares = gateOn
		provider, err := d.getResourceProviderForCreate(&csi.CreateVolumeRequest{Parameters: parameters, MutableParameters: mutableParameters})
		if expectedErr != nil {
			gomega.Expect(err).To(gomega.Equal(expectedErr))
			return
		}
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		if expectFileShares {
			gomega.Expect(provider).To(gomega.BeAssignableToTypeOf(&fileSharesResourceProvider{}))
		} else {
			gomega.Expect(provider).To(gomega.BeAssignableToTypeOf(&storageResourceProvider{}))
		}
	},
	ginkgo.Entry("no resourceProvider", true, map[string]string{}, nil, false, nil),
	ginkgo.Entry("mutable parameters that are not the provider leave the selection to the StorageClass", true,
		map[string]string{"resourceProvider": "Microsoft.FileShares"},
		map[string]string{"provisionedIOPS": "4000"}, true, nil),
	ginkgo.Entry("a resourceProvider in the mutable parameters is rejected, also when the StorageClass has none", true,
		nil, map[string]string{"resourceProvider": "Microsoft.FileShares"}, false, errMutableResourceProvider("resourceProvider")),
	ginkgo.Entry("a resourceProvider in the mutable parameters is rejected, also with the value of the StorageClass", true,
		map[string]string{"resourceProvider": "Microsoft.FileShares"},
		map[string]string{"resourceProvider": "Microsoft.FileShares"}, false, errMutableResourceProvider("resourceProvider")),
	ginkgo.Entry("a resourceProvider in the mutable parameters is rejected, in whatever case", true,
		map[string]string{"resourceProvider": "Microsoft.FileShares"},
		map[string]string{"RESOURCEPROVIDER": "Microsoft.Storage"}, false, errMutableResourceProvider("RESOURCEPROVIDER")),
	ginkgo.Entry("a resourceProvider in the mutable parameters is rejected before the option is checked", false,
		map[string]string{"resourceProvider": "Microsoft.FileShares"},
		map[string]string{"resourceProvider": "Microsoft.Storage"}, false, errMutableResourceProvider("resourceProvider")),
	ginkgo.Entry("key and value in another case", true,
		map[string]string{"RESOURCEPROVIDER": "microsoft.fileshares"}, nil, true, nil),
	ginkgo.Entry("Microsoft.FileShares with the gate off", false,
		map[string]string{"resourceProvider": "Microsoft.FileShares"}, nil, false,
		status.Error(codes.InvalidArgument, "resourceProvider Microsoft.FileShares is not enabled: use the --enable-microsoft-fileshares driver option to enable it")),
	ginkgo.Entry("another value is left to the classic parameter switch", true,
		map[string]string{"resourceProvider": "other"}, nil, false, nil),
)

// Temporary: remove each entry when its fileSharesResourceProvider method is implemented, because the tests of that implementation then cover the routing.
var _ = ginkgo.DescribeTable("an MFS request reaches the fileSharesResourceProvider method with the same name",
	func(ctx context.Context, call func(ctx context.Context, d *Driver) error, expectedMessage string) {
		d := NewFakeDriver()
		d.enableMicrosoftFileShares = true
		err := call(ctx, d)
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.Unimplemented))
		gomega.Expect(status.Convert(err).Message()).To(gomega.Equal(expectedMessage))
	},
	ginkgo.Entry("CreateVolume", func(ctx context.Context, d *Driver) error {
		_, err := d.CreateVolume(ctx, &csi.CreateVolumeRequest{Parameters: map[string]string{"resourceProvider": "Microsoft.FileShares"}})
		return err
	}, "fileSharesResourceProvider.createVolume is not implemented"),
	ginkgo.Entry("DeleteVolume", func(ctx context.Context, d *Driver) error {
		_, err := d.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: mfsTestShareID})
		return err
	}, "fileSharesResourceProvider.deleteVolume is not implemented"),
	ginkgo.Entry("ControllerExpandVolume", func(ctx context.Context, d *Driver) error {
		_, err := d.ControllerExpandVolume(ctx, &csi.ControllerExpandVolumeRequest{VolumeId: mfsTestShareID})
		return err
	}, "fileSharesResourceProvider.controllerExpandVolume is not implemented"),
	ginkgo.Entry("ControllerModifyVolume", func(ctx context.Context, d *Driver) error {
		_, err := d.ControllerModifyVolume(ctx, &csi.ControllerModifyVolumeRequest{VolumeId: mfsTestShareID})
		return err
	}, "fileSharesResourceProvider.controllerModifyVolume is not implemented"),
	ginkgo.Entry("ValidateVolumeCapabilities", func(ctx context.Context, d *Driver) error {
		_, err := d.ValidateVolumeCapabilities(ctx, &csi.ValidateVolumeCapabilitiesRequest{VolumeId: mfsTestShareID})
		return err
	}, "fileSharesResourceProvider.validateVolumeCapabilities is not implemented"),
	ginkgo.Entry("CreateSnapshot", func(ctx context.Context, d *Driver) error {
		_, err := d.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{SourceVolumeId: mfsTestShareID})
		return err
	}, "fileSharesResourceProvider.createSnapshot is not implemented"),
	ginkgo.Entry("DeleteSnapshot", func(ctx context.Context, d *Driver) error {
		_, err := d.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: mfsTestSnapshotID})
		return err
	}, "fileSharesResourceProvider.deleteSnapshot is not implemented"),
)

// The driver has no cloud, so a provider that ran would return another error, or stop on the missing client.
var _ = ginkgo.DescribeTable("CreateVolume rejects a resourceProvider in the mutable parameters before either provider runs",
	func(ctx context.Context, gateOn bool, parameters, mutableParameters map[string]string, key string) {
		d := NewFakeDriver()
		d.enableMicrosoftFileShares = gateOn
		_, err := d.CreateVolume(ctx, &csi.CreateVolumeRequest{
			Name:              "pvc-1234",
			Parameters:        parameters,
			MutableParameters: mutableParameters,
		})
		gomega.Expect(err).To(gomega.Equal(errMutableResourceProvider(key)))
	},
	ginkgo.Entry("a StorageClass for the file shares and a VolumeAttributesClass for classic", true,
		map[string]string{"resourceProvider": "Microsoft.FileShares"}, map[string]string{"RESOURCEPROVIDER": "Microsoft.Storage"}, "RESOURCEPROVIDER"),
	ginkgo.Entry("a classic StorageClass and a VolumeAttributesClass for the file shares", true,
		nil, map[string]string{"resourceProvider": "Microsoft.FileShares"}, "resourceProvider"),
	ginkgo.Entry("the same, with the option off", false,
		nil, map[string]string{"resourceProvider": "Microsoft.FileShares"}, "resourceProvider"),
)
