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
	"errors"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"sigs.k8s.io/cloud-provider-azure/pkg/azclient/mock_azclient"
	"sigs.k8s.io/cloud-provider-azure/pkg/provider/storage"
)

// The helpers return the gRPC error that the caller returns, so that no caller wraps it again.
var _ = ginkgo.DescribeTable("Microsoft.FileShares client helpers",
	func(expect func(*mock_azclient.MockClientFactory), get func(p *fileSharesResourceProvider) error, wantMessage string) {
		// NewFakeDriver has no ComputeClientFactory. The helpers must return an error and not panic.
		d := NewFakeDriver()
		if expect != nil {
			factory := mock_azclient.NewMockClientFactory(gomock.NewController(ginkgo.GinkgoT()))
			expect(factory)
			d.cloud = &storage.AccountRepo{ComputeClientFactory: factory}
		}
		gomega.Expect(get(&fileSharesResourceProvider{d})).To(gomega.Equal(status.Error(codes.Internal, wantMessage)))
	},
	ginkgo.Entry("file share client without a client factory", nil, func(p *fileSharesResourceProvider) error {
		_, err := p.getFileSharesRPClientForSub("sub")
		return err
	}, "failed to get file share client for subscription sub: cloud or ComputeClientFactory is nil"),
	ginkgo.Entry("file share client that the factory cannot give", func(factory *mock_azclient.MockClientFactory) {
		factory.EXPECT().GetFileSharesRPClientForSub("sub").Return(nil, errors.New("no client"))
	}, func(p *fileSharesResourceProvider) error {
		_, err := p.getFileSharesRPClientForSub("sub")
		return err
	}, "failed to get file share client for subscription sub: no client"),
)
