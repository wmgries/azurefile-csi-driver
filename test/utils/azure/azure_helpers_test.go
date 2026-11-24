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

package azure

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/to"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/fileshares/armfileshares"
)

func TestIsNotFound(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"not an ARM error", errors.New("not found"), false},
		{"missing resource", &azcore.ResponseError{StatusCode: 404, ErrorCode: "ResourceNotFound"}, true},
		{"wrapped missing resource", fmt.Errorf("get: %w", &azcore.ResponseError{StatusCode: 404, ErrorCode: "ResourceNotFound"}), true},
		{"missing resource group", &azcore.ResponseError{StatusCode: 404, ErrorCode: "ResourceGroupNotFound"}, false},
		{"404 without a code", &azcore.ResponseError{StatusCode: 404}, false},
		{"denied", &azcore.ResponseError{StatusCode: 403, ErrorCode: "AuthorizationFailed"}, false},
		{"the code with another status", &azcore.ResponseError{StatusCode: 500, ErrorCode: "ResourceNotFound"}, false},
	}
	for _, test := range tests {
		if got := IsNotFound(test.err); got != test.want {
			t.Errorf("%s: IsNotFound() = %v, want %v", test.name, got, test.want)
		}
	}
}

func TestIsSnapshotNotFound(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"not an ARM error", errors.New("not found"), false},
		{"missing snapshot", &azcore.ResponseError{StatusCode: 404, ErrorCode: "ResourceNotFound"}, true},
		{"missing file share", &azcore.ResponseError{StatusCode: 404, ErrorCode: "ParentResourceNotFound"}, true},
		{"wrapped missing file share", fmt.Errorf("get: %w", &azcore.ResponseError{StatusCode: 404, ErrorCode: "ParentResourceNotFound"}), true},
		{"missing resource group", &azcore.ResponseError{StatusCode: 404, ErrorCode: "ResourceGroupNotFound"}, false},
		{"404 without a code", &azcore.ResponseError{StatusCode: 404}, false},
		{"the code with another status", &azcore.ResponseError{StatusCode: 500, ErrorCode: "ParentResourceNotFound"}, false},
	}
	for _, test := range tests {
		if got := IsSnapshotNotFound(test.err); got != test.want {
			t.Errorf("%s: IsSnapshotNotFound() = %v, want %v", test.name, got, test.want)
		}
	}
}

func TestParsePrivateEndpointID(t *testing.T) {
	const sub = "00000000-0000-0000-0000-000000000001"
	pe := "/subscriptions/" + sub + "/resourceGroups/rg/providers/Microsoft.Network/privateEndpoints/pe1"
	tests := []struct {
		name    string
		id      string
		wantErr bool
	}{
		{"private endpoint", pe, false},
		{"case of the provider and the subscription", "/SUBSCRIPTIONS/" + strings.ToUpper(sub) + "/resourceGroups/rg/providers/microsoft.network/privateendpoints/pe1", false},
		{"another subscription", "/subscriptions/00000000-0000-0000-0000-000000000002/resourceGroups/rg/providers/Microsoft.Network/privateEndpoints/pe1", true},
		{"another type", "/subscriptions/" + sub + "/resourceGroups/rg/providers/Microsoft.FileShares/fileShares/fs1", true},
		{"a child of a private endpoint", pe + "/privateDnsZoneGroups/g1", true},
		{"not an ID", "pe1", true},
	}
	for _, test := range tests {
		got, err := parsePrivateEndpointID(test.id, sub)
		if (err != nil) != test.wantErr {
			t.Errorf("%s: error = %v, want an error: %v", test.name, err, test.wantErr)
		}
		if err == nil && got.Name != "pe1" {
			t.Errorf("%s: name = %q", test.name, got.Name)
		}
	}
}

func TestMFSPrivateEndpointIDs(t *testing.T) {
	connection := func(id *string) *armfileshares.PrivateEndpointConnection {
		return &armfileshares.PrivateEndpointConnection{Properties: &armfileshares.PrivateEndpointConnectionProperties{
			PrivateEndpoint: &armfileshares.PrivateEndpoint{ID: id}}}
	}
	tests := []struct {
		name  string
		share *armfileshares.FileShare
		want  []string
	}{
		{"nil share", nil, nil},
		{"no properties", &armfileshares.FileShare{}, nil},
		{"no connections", &armfileshares.FileShare{Properties: &armfileshares.FileShareProperties{}}, nil},
		{"two connections", &armfileshares.FileShare{Properties: &armfileshares.FileShareProperties{PrivateEndpointConnections: []*armfileshares.PrivateEndpointConnection{
			connection(to.Ptr("/pe/a")), connection(to.Ptr("/pe/b"))}}}, []string{"/pe/a", "/pe/b"}},
		{"entries without an ID are skipped", &armfileshares.FileShare{Properties: &armfileshares.FileShareProperties{PrivateEndpointConnections: []*armfileshares.PrivateEndpointConnection{
			nil, {}, {Properties: &armfileshares.PrivateEndpointConnectionProperties{}}, connection(nil), connection(to.Ptr("/pe/c"))}}}, []string{"/pe/c"}},
	}
	for _, test := range tests {
		got := MFSPrivateEndpointIDs(test.share)
		if len(got) != len(test.want) {
			t.Errorf("%s: got %v, want %v", test.name, got, test.want)
			continue
		}
		for i := range got {
			if got[i] != test.want[i] {
				t.Errorf("%s: got %v, want %v", test.name, got, test.want)
			}
		}
	}
}
