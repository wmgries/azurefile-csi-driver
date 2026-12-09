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
	"fmt"
	"path/filepath"
	"runtime"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/component-base/metrics/legacyregistry"

	csiMetrics "sigs.k8s.io/azurefile-csi-driver/pkg/metrics"
	"sigs.k8s.io/cloud-provider-azure/pkg/provider/storage"
)

// The literals are the values that a dashboard matches, so a change of a constant must fail a test.
const (
	fileSharesProviderLabel = "Microsoft.FileShares"
	storageProviderLabel    = "Microsoft.Storage"
)

// metricCount returns the sum of the series of a metric of the driver that have these label values, and 0 when there
// is none. A series counts by the value of its counter, or by the sample count of its histogram. Several tests of the package add to the same counters, so a test compares the value before and after.
func metricCount(metric string, labels map[string]string) float64 {
	families, err := legacyregistry.DefaultGatherer.Gather()
	if err != nil {
		// gomega needs a fail handler, which a test of the testing package does not register.
		panic(err)
	}
	total := 0.0
	for _, family := range families {
		if family.GetName() != "azurefile_csi_driver_"+metric {
			continue
		}
		for _, series := range family.GetMetric() {
			values := map[string]string{}
			for _, label := range series.GetLabel() {
				values[label.GetName()] = label.GetValue()
			}
			matches := true
			for name, want := range labels {
				if values[name] != want {
					matches = false
					break
				}
			}
			if matches {
				total += series.GetCounter().GetValue() + float64(series.GetHistogram().GetSampleCount())
			}
		}
	}
	return total
}

// operationCount returns the count of an operation with this result for a provider, from operations_total.
func operationCount(operation, provider, success string) float64 {
	return metricCount("operations_total", map[string]string{"operation": operation, "resource_provider": provider, "success": success})
}

// stageMetrics is what one NodeStageVolume call adds to the stage series: one observation of the RPC, and one of each mount.
type stageMetrics struct {
	provider string
	// success is the result of the RPC. The mounts have the same result.
	success bool
	// mounts are the protocols of the mounts. A volume with a disk has two, the share and the disk.
	mounts []string
}

// series returns the change in the form of stageSeries.
func (s stageMetrics) series() map[string]float64 {
	result := map[string]float64{fmt.Sprintf("stage/%s/%t", s.provider, s.success): 1}
	for _, protocol := range s.mounts {
		result[fmt.Sprintf("mount/%s/%t/%s", s.provider, s.success, protocol)]++
	}
	return result
}

// stageSeries returns the count of every series of the node stage RPC and of the stage mounts, by provider, result and
// protocol. Every series is in it, so a test that compares two snapshots sees an observation under another provider,
// another result, another protocol, or a second observation of the same RPC.
func stageSeries() map[string]float64 {
	families, err := legacyregistry.DefaultGatherer.Gather()
	if err != nil {
		// gomega needs a fail handler, which a test of the testing package does not register.
		panic(err)
	}
	result := map[string]float64{}
	for _, family := range families {
		for _, series := range family.GetMetric() {
			labels := map[string]string{}
			for _, label := range series.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}
			switch {
			case family.GetName() == "azurefile_csi_driver_operations_total" && labels["operation"] == "node_stage_volume":
				result[fmt.Sprintf("stage/%s/%s", labels["resource_provider"], labels["success"])] = series.GetCounter().GetValue()
			case family.GetName() == "azurefile_csi_driver_mount_operations_total" && labels["operation"] == "node_stage_volume_mount":
				result[fmt.Sprintf("mount/%s/%s/%s", labels["resource_provider"], labels["success"], labels["protocol"])] = series.GetCounter().GetValue()
			}
		}
	}
	return result
}

// stageSeriesDelta returns the series that changed between two snapshots of stageSeries, with the change.
func stageSeriesDelta(before, after map[string]float64) map[string]float64 {
	delta := map[string]float64{}
	for key, value := range after {
		if value != before[key] {
			delta[key] = value - before[key]
		}
	}
	return delta
}

// The two names of the provider are written in two places that cannot import each other: the metrics package, which
// holds the default of a classic operation, and this package, which names the provider of an MFS operation.
var _ = ginkgo.It("uses the label values that a dashboard matches", func() {
	gomega.Expect(csiMetrics.DefaultResourceProvider).To(gomega.Equal(storageProviderLabel))
	gomega.Expect(microsoftStorage).To(gomega.Equal(storageProviderLabel))
	gomega.Expect(microsoftFileShares).To(gomega.Equal(fileSharesProviderLabel))
})

var _ = ginkgo.DescribeTable("metricResourceProvider follows the ID of the request, and not the driver option",
	func(id, expected string) {
		gomega.Expect(metricResourceProvider(id)).To(gomega.Equal(expected))
	},
	ginkgo.Entry("a file share ID", "/subscriptions/x/resourceGroups/y/providers/Microsoft.FileShares/fileShares/z", fileSharesProviderLabel),
	ginkgo.Entry("a snapshot ID", "/subscriptions/x/resourceGroups/y/providers/Microsoft.FileShares/fileShares/z/fileShareSnapshots/s", fileSharesProviderLabel),
	ginkgo.Entry("an ID with the provider in another case", "/Subscriptions/x/resourceGroups/y/providers/MICROSOFT.FILESHARES/fileShares/z", fileSharesProviderLabel),
	ginkgo.Entry("an ID with a suffix, which the guard rejects later", "/subscriptions/x/resourceGroups/y/providers/Microsoft.FileShares/fileShares/z#suffix", fileSharesProviderLabel),
	ginkgo.Entry("a classic handle", "rg#account#share###sub", storageProviderLabel),
	ginkgo.Entry("the ID of a classic file share", "/subscriptions/x/resourceGroups/y/providers/Microsoft.Storage/storageAccounts/a/fileServices/default/shares/s", storageProviderLabel),
	ginkgo.Entry("no ID", "", storageProviderLabel),
)

// Each RPC fails at the client of the subscription, because the driver has no client factory. That is after the
// metric context starts, so each call adds one failed operation, and the provider of the series says which code ran.
// The operation names are the ones of classic, so a context that misses the label would count under Microsoft.Storage.
var _ = ginkgo.DescribeTable("the metrics of an RPC for a Microsoft.FileShares volume or snapshot have the provider Microsoft.FileShares",
	func(ctx context.Context, operation string, call func(ctx context.Context, d *Driver) error, expectedMessage string) {
		d := NewFakeDriver()
		d.enableMicrosoftFileShares = true
		d.kubeconfig = noNeedKubeConfig
		d.AddControllerServiceCapabilities([]csi.ControllerServiceCapability_RPC_Type{
			csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME,
			csi.ControllerServiceCapability_RPC_EXPAND_VOLUME,
			csi.ControllerServiceCapability_RPC_MODIFY_VOLUME,
		})
		d.cloud = &storage.AccountRepo{}
		d.cloud.SubscriptionID = "cloud-sub"
		d.cloud.ResourceGroup = "cloud-rg"
		d.cloud.Location = "eastus2"
		fileSharesBefore := operationCount(operation, fileSharesProviderLabel, "false")
		storageBefore := operationCount(operation, storageProviderLabel, "false")
		durationLabels := map[string]string{"operation": operation, "resource_provider": fileSharesProviderLabel, "success": "false"}
		durationBefore := metricCount("operation_duration_seconds", durationLabels)
		labeledLabels := map[string]string{"operation": operation, "resource_provider": fileSharesProviderLabel}
		// Only CreateVolume writes the labeled histogram, as in classic. Differs from classic: the type is the media tier and
		// the redundancy of the default request, because the file share has no SKU. The other RPCs set no protocol.
		expectedLabeled := 0.0
		if operation == "controller_create_volume" {
			expectedLabeled = 1
			labeledLabels["success"], labeledLabels["protocol"], labeledLabels["storage_account_type"] = "false", "nfs", "SSD_Local"
		}
		labeledBefore := metricCount("operation_duration_seconds_labeled", labeledLabels)

		err := call(ctx, d)

		gomega.Expect(err).To(gomega.Equal(status.Error(codes.Internal, expectedMessage)))
		gomega.Expect(operationCount(operation, fileSharesProviderLabel, "false") - fileSharesBefore).To(gomega.Equal(1.0))
		gomega.Expect(operationCount(operation, storageProviderLabel, "false") - storageBefore).To(gomega.BeZero())
		gomega.Expect(metricCount("operation_duration_seconds", durationLabels) - durationBefore).To(gomega.Equal(1.0))
		gomega.Expect(metricCount("operation_duration_seconds_labeled", labeledLabels) - labeledBefore).To(gomega.Equal(expectedLabeled))
	},
	// The default network is a service endpoint, and the driver reads and updates the subnet first. That failure counts too.
	ginkgo.Entry("CreateVolume, at the subnet of the default service endpoint", "controller_create_volume", func(ctx context.Context, d *Driver) error {
		_, err := d.CreateVolume(ctx, &csi.CreateVolumeRequest{
			Name:               "pvc-1234",
			Parameters:         map[string]string{"resourceProvider": microsoftFileShares},
			VolumeCapabilities: []*csi.VolumeCapability{{AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}}, AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER}}},
		})
		return err
	}, "update service endpoints failed with error: NetworkClientFactory is nil, check the cloud config of the driver"),
	ginkgo.Entry("CreateVolume, at the client of the subscription with a private endpoint", "controller_create_volume", func(ctx context.Context, d *Driver) error {
		_, err := d.CreateVolume(ctx, &csi.CreateVolumeRequest{
			Name:               "pvc-1234",
			Parameters:         map[string]string{"resourceProvider": microsoftFileShares, networkEndpointTypeField: privateEndpoint, subnetNameField: "subnet"},
			VolumeCapabilities: []*csi.VolumeCapability{{AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}}, AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER}}},
		})
		return err
	}, "failed to get file share client for subscription cloud-sub: cloud or ComputeClientFactory is nil"),
	ginkgo.Entry("DeleteVolume", "controller_delete_volume", func(ctx context.Context, d *Driver) error {
		_, err := d.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: mfsMetricShareID})
		return err
	}, "failed to get file share client for subscription other-sub: cloud or ComputeClientFactory is nil"),
	ginkgo.Entry("ControllerExpandVolume", "controller_expand_volume", func(ctx context.Context, d *Driver) error {
		_, err := d.ControllerExpandVolume(ctx, &csi.ControllerExpandVolumeRequest{VolumeId: mfsMetricShareID, CapacityRange: &csi.CapacityRange{RequiredBytes: 2 << 30}})
		return err
	}, "failed to get file share client for subscription other-sub: cloud or ComputeClientFactory is nil"),
	ginkgo.Entry("ControllerModifyVolume", "controller_modify_volume", func(ctx context.Context, d *Driver) error {
		_, err := d.ControllerModifyVolume(ctx, &csi.ControllerModifyVolumeRequest{VolumeId: mfsMetricShareID, MutableParameters: map[string]string{"provisionedIOPS": "4000"}})
		return err
	}, "failed to get file share client for subscription other-sub: cloud or ComputeClientFactory is nil"),
	ginkgo.Entry("CreateSnapshot", "controller_create_snapshot", func(ctx context.Context, d *Driver) error {
		_, err := d.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{SourceVolumeId: mfsMetricShareID, Name: "snapshot-1"})
		return err
	}, "failed to get file share client for subscription other-sub: cloud or ComputeClientFactory is nil"),
	ginkgo.Entry("DeleteSnapshot", "controller_delete_snapshot", func(ctx context.Context, d *Driver) error {
		_, err := d.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: mfsMetricShareID + "/fileShareSnapshots/snapshot-1"})
		return err
	}, "failed to get file share snapshot client for subscription other-sub: cloud or ComputeClientFactory is nil"),
)

const mfsMetricShareID = "/subscriptions/other-sub/resourceGroups/other-rg/providers/Microsoft.FileShares/fileShares/pvc-1234"

// The node operations are classic code that serves both providers, so they take the provider from the volume ID. The rows
// come in pairs, one for a Microsoft.FileShares handle and one for a classic handle with the same call, and each row
// checks that every operation of its call counts once under the provider of its handle (catches: a node context that
// always counts as one provider). The calls fail or end early, which is enough, because the counters have the result as
// a label, and the status of the call is checked too.
var _ = ginkgo.DescribeTable("the metrics of a node RPC have the provider of the volume handle",
	func(ctx context.Context, operations []string, call func(ctx context.Context, d *Driver) error, provider, success string, expectedCode codes.Code) {
		if runtime.GOOS == "windows" && operations[0] == "node_unstage_volume" {
			ginkgo.Skip("the unstage of the fake mounter is not the same on Windows")
		}
		other := storageProviderLabel
		if provider == storageProviderLabel {
			other = fileSharesProviderLabel
		}
		d := NewFakeDriver()
		d.enableMicrosoftFileShares = true
		d.cloud = &storage.AccountRepo{}
		mounter, err := NewFakeMounter()
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		d.mounter = mounter
		providerBefore := map[string]float64{}
		otherBefore := map[string]float64{}
		for _, operation := range operations {
			providerBefore[operation] = operationCount(operation, provider, success)
			otherBefore[operation] = operationCount(operation, other, success)
		}

		err = call(ctx, d)

		gomega.Expect(status.Code(err)).To(gomega.Equal(expectedCode))
		for _, operation := range operations {
			gomega.Expect(operationCount(operation, provider, success)-providerBefore[operation]).To(gomega.Equal(1.0), operation)
			gomega.Expect(operationCount(operation, other, success)-otherBefore[operation]).To(gomega.BeZero(), operation)
		}
	},
	ginkgo.Entry("NodePublishVolume of a Microsoft.FileShares volume", []string{"node_publish_volume"}, func(ctx context.Context, d *Driver) error {
		_, err := d.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{VolumeId: mfsMetricShareID})
		return err
	}, fileSharesProviderLabel, "false", codes.InvalidArgument),
	ginkgo.Entry("NodePublishVolume of a classic volume", []string{"node_publish_volume"}, func(ctx context.Context, d *Driver) error {
		_, err := d.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{VolumeId: "rg#account#share###sub"})
		return err
	}, storageProviderLabel, "false", codes.InvalidArgument),
	ginkgo.Entry("NodeUnpublishVolume of a Microsoft.FileShares volume", []string{"node_unpublish_volume"}, func(ctx context.Context, d *Driver) error {
		_, err := d.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: mfsMetricShareID})
		return err
	}, fileSharesProviderLabel, "false", codes.InvalidArgument),
	ginkgo.Entry("NodeUnpublishVolume of a classic volume", []string{"node_unpublish_volume"}, func(ctx context.Context, d *Driver) error {
		_, err := d.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: "rg#account#share###sub"})
		return err
	}, storageProviderLabel, "false", codes.InvalidArgument),
	ginkgo.Entry("NodeUnstageVolume of a Microsoft.FileShares volume", []string{"node_unstage_volume"}, func(ctx context.Context, d *Driver) error {
		_, err := d.NodeUnstageVolume(ctx, &csi.NodeUnstageVolumeRequest{VolumeId: mfsMetricShareID, StagingTargetPath: unstagePath()})
		return err
	}, fileSharesProviderLabel, "true", codes.OK),
	ginkgo.Entry("NodeUnstageVolume of a classic volume", []string{"node_unstage_volume"}, func(ctx context.Context, d *Driver) error {
		_, err := d.NodeUnstageVolume(ctx, &csi.NodeUnstageVolumeRequest{VolumeId: "rg#account#share###sub", StagingTargetPath: unstagePath()})
		return err
	}, storageProviderLabel, "true", codes.OK),
	// The inline counter starts before the request is validated, so a rejected request still counts. It counts under
	// the provider of the handle, as the publish counter of the same request does, so both are checked.
	ginkgo.Entry("an inline NodePublishVolume of a Microsoft.FileShares handle", []string{"inline_mount", "node_publish_volume"}, func(ctx context.Context, d *Driver) error {
		_, err := d.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{VolumeId: mfsMetricShareID, VolumeContext: map[string]string{ephemeralField: trueValue}})
		return err
	}, fileSharesProviderLabel, "false", codes.InvalidArgument),
	ginkgo.Entry("an inline NodePublishVolume of a classic handle", []string{"inline_mount", "node_publish_volume"}, func(ctx context.Context, d *Driver) error {
		_, err := d.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{VolumeId: "rg#account#share###sub", VolumeContext: map[string]string{ephemeralField: trueValue}})
		return err
	}, storageProviderLabel, "false", codes.InvalidArgument),
)

// unstagePath returns a staging path that does not exist, so that the unstage has nothing to unmount. The unstage also
// removes the directory next to it, so the path is in a directory that only this spec uses.
func unstagePath() string {
	return filepath.Join(ginkgo.GinkgoT().TempDir(), "stage")
}
