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
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"sigs.k8s.io/cloud-provider-azure/pkg/provider/storage"
)

func TestCheckMFSParameterKeys(t *testing.T) {
	tests := []struct {
		name       string
		parameters map[string]string
		want       error
	}{
		{name: "no parameters"},
		{name: "keys that differ", parameters: map[string]string{"shareName": "a", "shareNamePrefix": "b", "mediaTier": "SSD"}},
		{name: "one key in a different case from the documented one", parameters: map[string]string{"SHARENAME": "a"}},
		{
			name:       "two spellings of one key",
			parameters: map[string]string{"shareName": "a", "SHARENAME": "b"},
			want: status.Error(codes.InvalidArgument,
				`the StorageClass has the parameters "SHARENAME" and "shareName", which are the same parameter because the names are not case sensitive: keep one of them`),
		},
		{
			name:       "two spellings with the same value",
			parameters: map[string]string{"encryptInTransit": "true", "encryptintransit": "true"},
			want: status.Error(codes.InvalidArgument,
				`the StorageClass has the parameters "encryptInTransit" and "encryptintransit", which are the same parameter because the names are not case sensitive: keep one of them`),
		},
		{
			name:       "three spellings name the first two in order",
			parameters: map[string]string{"Location": "a", "location": "b", "LOCATION": "c"},
			want: status.Error(codes.InvalidArgument,
				`the StorageClass has the parameters "LOCATION" and "Location", which are the same parameter because the names are not case sensitive: keep one of them`),
		},
		{
			name:       "the first pair in name order is named, whatever the order of the map",
			parameters: map[string]string{"tags": "a", "TAGS": "b", "location": "c", "Location": "d"},
			want: status.Error(codes.InvalidArgument,
				`the StorageClass has the parameters "Location" and "location", which are the same parameter because the names are not case sensitive: keep one of them`),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			// A map has no order, so repeat, to catch a message that depends on it.
			for range 50 {
				assert.Equal(t, test.want, checkMFSParameterKeys(test.parameters, "the StorageClass"))
			}
		})
	}
}

func TestCheckMFSParameterKeysNamesTheSource(t *testing.T) {
	err := checkMFSParameterKeys(map[string]string{"provisionedIOPS": "1", "provisionediops": "2"}, "the VolumeAttributesClass")
	assert.Equal(t, status.Error(codes.InvalidArgument,
		`the VolumeAttributesClass has the parameters "provisionedIOPS" and "provisionediops", which are the same parameter because the names are not case sensitive: keep one of them`), err)
}

// CreateVolume checks the StorageClass and the VolumeAttributesClass each on its own, before the merge, and before any
// call to Azure. The driver has no cloud, so a request that got past the check would return another error.
func TestCreateVolumeRejectsParametersThatDifferOnlyInCase(t *testing.T) {
	d := NewFakeDriver()
	d.enableMicrosoftFileShares = true
	d.cloud = &storage.AccountRepo{}
	d.AddControllerServiceCapabilities([]csi.ControllerServiceCapability_RPC_Type{csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME})
	volumeCapabilities := []*csi.VolumeCapability{{
		AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER},
	}}
	tests := []struct {
		name       string
		parameters map[string]string
		mutable    map[string]string
		wantSource string
		wantKeys   string
	}{
		{
			name:       "two spellings in the StorageClass",
			parameters: map[string]string{"resourceProvider": "Microsoft.FileShares", "shareName": "team-a", "SHARENAME": "team-b"},
			wantSource: "the StorageClass", wantKeys: `"SHARENAME" and "shareName"`,
		},
		{
			name:       "two spellings in the VolumeAttributesClass",
			parameters: map[string]string{"resourceProvider": "Microsoft.FileShares"},
			mutable:    map[string]string{"provisionedIOPS": "4000", "PROVISIONEDIOPS": "5000"},
			wantSource: "the VolumeAttributesClass", wantKeys: `"PROVISIONEDIOPS" and "provisionedIOPS"`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			for range 20 {
				_, err := d.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
					Name: "pvc-1234", VolumeCapabilities: volumeCapabilities,
					Parameters: test.parameters, MutableParameters: test.mutable,
				})
				assert.Equal(t, status.Error(codes.InvalidArgument,
					test.wantSource+" has the parameters "+test.wantKeys+", which are the same parameter because the names are not case sensitive: keep one of them"), err)
			}
			// The name lock is free, because the next retry needs it.
			assert.True(t, d.volumeLocks.TryAcquire("pvc-1234"))
			d.volumeLocks.Release("pvc-1234")
		})
	}
}
