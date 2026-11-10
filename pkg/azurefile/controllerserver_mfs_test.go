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
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
)

var _ = ginkgo.DescribeTable("Microsoft.FileShares client helpers without a client factory",
	func(get func(p *fileSharesResourceProvider) error) {
		// NewFakeDriver has no ComputeClientFactory. The helpers must return an error and not panic.
		gomega.Expect(get(&fileSharesResourceProvider{NewFakeDriver()})).To(gomega.MatchError("cloud or ComputeClientFactory is nil"))
	},
	ginkgo.Entry("file share client", func(p *fileSharesResourceProvider) error {
		_, err := p.getFileSharesRPClientForSub("sub")
		return err
	}),
	ginkgo.Entry("snapshot client", func(p *fileSharesResourceProvider) error {
		_, err := p.getFileSharesRPSnapshotClientForSub("sub")
		return err
	}),
)
