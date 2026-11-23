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
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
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
