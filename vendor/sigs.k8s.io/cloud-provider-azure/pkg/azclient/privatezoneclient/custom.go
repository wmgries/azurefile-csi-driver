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

package privatezoneclient

import (
	"context"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/runtime"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/to"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/privatedns/armprivatedns"

	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/metrics"
	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/utils"
)

const CreateOperationName = "PrivateZonesClient.CreateOnly"

// Create creates a private DNS zone, and waits until the operation finishes. It sends If-None-Match: *, so it never
// updates a zone that exists, which CreateOrUpdate does. When the zone exists, the operation fails with the error code
// PreconditionFailed. When another request is still creating the zone, the request fails with HTTP 409. After an
// operation that succeeds, the client reads the zone, and that read can return 404 for a zone that was just created. A
// caller that needs the zone, whoever creates it, reads it after an error.
func (client *Client) Create(ctx context.Context, resourceGroupName string, privateZoneName string, resource armprivatedns.PrivateZone) (result *armprivatedns.PrivateZone, err error) {
	metricsCtx := metrics.BeginARMRequest(client.subscriptionID, resourceGroupName, "PrivateZone", "create")
	defer func() { metricsCtx.Observe(ctx, err) }()
	ctx, endSpan := runtime.StartSpan(ctx, CreateOperationName, client.tracer, nil)
	defer endSpan(err)

	options := &armprivatedns.PrivateZonesClientBeginCreateOrUpdateOptions{IfNoneMatch: to.Ptr("*")}
	resp, err := utils.NewPollerWrapper(client.PrivateZonesClient.BeginCreateOrUpdate(ctx, resourceGroupName, privateZoneName, resource, options)).WaitforPollerResp(ctx)
	if err != nil {
		return nil, err
	}
	if resp != nil {
		return &resp.PrivateZone, nil
	}
	return nil, nil
}
