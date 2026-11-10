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
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestGetMFSInfo(t *testing.T) {
	const (
		share         = "/subscriptions/sub1/resourceGroups/rg1/providers/Microsoft.FileShares/fileShares/share1"
		snapshot      = share + "/fileShareSnapshots/snap1"
		unsuppFmt     = "volume handle %s has a format that this driver version does not support: update the driver"
		unsuppSnapFmt = "snapshot ID %s has a format that this driver version does not support: update the driver"
		volumeFmt     = "volume handle %q is not a Microsoft.FileShares file share ID: expected /subscriptions/<subscription>/resourceGroups/<group>/providers/Microsoft.FileShares/fileShares/<name>"
		snapFmt       = "snapshot ID %q is not a Microsoft.FileShares snapshot ID: expected /subscriptions/<subscription>/resourceGroups/<group>/providers/Microsoft.FileShares/fileShares/<name>/fileShareSnapshots/<snapshot>"
	)
	shareID := &MFSVolumeID{SubscriptionID: "sub1", ResourceGroup: "rg1", Name: "share1"}
	tests := []struct {
		name        string
		id          string
		wantVolume  *MFSVolumeID
		wantSnap    *MFSSnapshotID
		volumeError string
		snapError   string
	}{
		{
			name:       "share ID",
			id:         share,
			wantVolume: shareID,
			snapError:  fmt.Sprintf(snapFmt, share),
		},
		{
			name:       "provider and type in another case",
			id:         "/Subscriptions/sub1/resourcegroups/rg1/providers/MICROSOFT.FILESHARES/FILESHARES/share1",
			wantVolume: shareID,
			snapError:  fmt.Sprintf(snapFmt, "/Subscriptions/sub1/resourcegroups/rg1/providers/MICROSOFT.FILESHARES/FILESHARES/share1"),
		},
		{
			name:        "snapshot ID",
			id:          snapshot,
			wantSnap:    &MFSSnapshotID{Share: *shareID, Snapshot: "snap1"},
			volumeError: fmt.Sprintf(volumeFmt, snapshot),
		},
		{
			name:        "share ID with a suffix",
			id:          share + "#extra",
			volumeError: fmt.Sprintf(unsuppFmt, share+"#extra"),
			snapError:   fmt.Sprintf(snapFmt, share+"#extra"),
		},
		{
			name:        "snapshot ID with a suffix",
			id:          snapshot + "#extra",
			volumeError: fmt.Sprintf(volumeFmt, snapshot+"#extra"),
			snapError:   fmt.Sprintf(unsuppSnapFmt, snapshot+"#extra"),
		},
		{
			name:        "missing snapshot name",
			id:          share + "/fileShareSnapshots/",
			volumeError: fmt.Sprintf(volumeFmt, share+"/fileShareSnapshots/"),
			snapError:   fmt.Sprintf(snapFmt, share+"/fileShareSnapshots/"),
		},
		{
			name:        "empty segment",
			id:          "/subscriptions/sub1/resourceGroups//rg1/providers/Microsoft.FileShares/fileShares/share1",
			volumeError: fmt.Sprintf(volumeFmt, "/subscriptions/sub1/resourceGroups//rg1/providers/Microsoft.FileShares/fileShares/share1"),
			snapError:   fmt.Sprintf(snapFmt, "/subscriptions/sub1/resourceGroups//rg1/providers/Microsoft.FileShares/fileShares/share1"),
		},
		{
			name:        "child resource of another type",
			id:          share + "/other/x",
			volumeError: fmt.Sprintf(volumeFmt, share+"/other/x"),
			snapError:   fmt.Sprintf(snapFmt, share+"/other/x"),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			volume, err := GetMFSFileShareInfo(test.id)
			assertMFSParse(t, test.wantVolume, volume, test.volumeError, err)
			snap, err := GetMFSInfoFromSnapshotID(test.id)
			assertMFSParse(t, test.wantSnap, snap, test.snapError, err)
		})
	}
}

func assertMFSParse[T any](t *testing.T, want, got *T, wantError string, err error) {
	t.Helper()
	if wantError != "" {
		assert.Nil(t, got)
		assert.Equal(t, codes.InvalidArgument, status.Code(err))
		assert.Equal(t, wantError, status.Convert(err).Message())
		return
	}
	assert.NoError(t, err)
	assert.Equal(t, want, got)
}

func TestMFSIDString(t *testing.T) {
	share := MFSVolumeID{SubscriptionID: "sub1", ResourceGroup: "rg1", Name: "share1"}
	assert.Equal(t, "/subscriptions/sub1/resourceGroups/rg1/providers/Microsoft.FileShares/fileShares/share1", share.String())
	assert.Equal(t, "/subscriptions/sub1/resourceGroups/rg1/providers/Microsoft.FileShares/fileShares/share1/fileShareSnapshots/snap1",
		MFSSnapshotID{Share: share, Snapshot: "snap1"}.String())
}
