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

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// getNodeStageVolumeContext is a placeholder until the volume context of a file share is implemented.
func (d *fileSharesResourceProvider) getNodeStageVolumeContext(_ context.Context, _ string, _ map[string]string) (map[string]string, error) {
	return nil, status.Error(codes.Unimplemented, "fileSharesResourceProvider.getNodeStageVolumeContext is not implemented")
}
