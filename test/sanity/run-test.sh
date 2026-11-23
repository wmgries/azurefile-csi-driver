#!/bin/bash

# Copyright 2019 The Kubernetes Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -eo pipefail

# The temporary parameters file of the Microsoft.FileShares run. It is empty unless this script creates the file.
mfs_parameters=''

function cleanup {
  if [[ -n "$mfs_parameters" ]]; then
    rm -f "$mfs_parameters"
  fi
  echo 'pkill -f azurefileplugin'
  pkill -f azurefileplugin
  echo 'Deleting CSI sanity test binary'
  rm -rf csi-test
}

trap cleanup EXIT

readonly endpoint='unix:///tmp/csi.sock'
nodeid='CSINode'
if [[ "$#" -gt 0 ]] && [[ -n "$1" ]]; then
  nodeid="$1"
fi

ARCH=$(uname -p)
if [[ "${ARCH}" == "x86_64" || ${ARCH} == "unknown" ]]; then
  ARCH="amd64"
fi

azcopyPath="/usr/local/bin/azcopy"
if [ ! -f "$azcopyPath" ]; then
  azcopyTarFile="azcopy.tar.gz"
  echo 'Downloading azcopy...'
  wget -O $azcopyTarFile https://github.com/Azure/azure-storage-azcopy/releases/download/v10.34.1/azcopy_linux_amd64_10.34.1.tar.gz
  tar -zxvf $azcopyTarFile
  mv ./azcopy*/azcopy /usr/local/bin/azcopy
  rm -rf ./$azcopyTarFile
  chmod +x /usr/local/bin/azcopy
fi

mfs_plugin_args=()
if [[ -n "${TEST_MFS:-}" ]]; then
  mfs_plugin_args=(--enable-microsoft-fileshares=true)
fi

_output/${ARCH}/azurefileplugin --endpoint "$endpoint" --nodeid "$nodeid" -v=5 --kubeconfig "no-need-kubeconfig" "${mfs_plugin_args[@]}" &

# sleep a while waiting for azurefileplugin start up
sleep 1

echo 'Begin to run sanity test...'
readonly CSI_SANITY_BIN='csi-sanity'
"$CSI_SANITY_BIN" --ginkgo.v --ginkgo.noColor --csi.endpoint="$endpoint" --csi.testvolumesize=34359738368 --csi.testvolumeparameters="test/sanity/create-volume-params.yaml" --csi.testvolumemutableparameters="test/sanity/modify-volume-params.yaml" --ginkgo.skip='should fail when requesting to create a snapshot with already existing name and different source volume ID'

testvolumeparameters='/tmp/vhd.yaml'
cat > $testvolumeparameters << EOF
fstype: ext4
EOF

echo 'Begin to run sanity test for vhd disk feature...'
"$CSI_SANITY_BIN" --ginkgo.v --ginkgo.noColor --csi.endpoint="$endpoint" --csi.testvolumeparameters="$testvolumeparameters" --ginkgo.skip='should fail when the volume source snapshot is not found|should work|should fail when volume does not exist on the specified path|should fail when the volume does not exist|should fail when the node does not exist|should be idempotent|Node Service NodeGetCapabilities|should remove target path|should fail when requesting to create a snapshot with already existing name and different source volume ID'

# The Microsoft.FileShares run. It creates real file shares, so it runs only when TEST_MFS is set. The host needs a
# region with Microsoft.FileShares, a usable VNet, and permissions, see test/sanity/README.md.
if [[ -n "${TEST_MFS:-}" ]]; then
  # Appends a StorageClass parameter to the parameters file as a single quoted YAML string.
  function add_mfs_parameter {
    local name="$1" value="$2"
    if [[ "$value" =~ [[:cntrl:]] ]]; then
      echo "The value of $name has a control character"
      exit 1
    fi
    printf "%s: '%s'\n" "$name" "${value//\'/\'\'}" >> "$mfs_parameters"
  }

  # CreateVolume enables a service endpoint on the subnets of a VNet. The VNet comes from the cloud config, or from
  # these variables when the cloud config has none.
  mfs_parameters=$(mktemp)
  cat test/sanity/create-volume-params-mfs.yaml > "$mfs_parameters"
  if [[ -n "${MFS_VNET_NAME:-}" ]]; then
    add_mfs_parameter vnetName "$MFS_VNET_NAME"
  fi
  if [[ -n "${MFS_VNET_RESOURCE_GROUP:-}" ]]; then
    add_mfs_parameter vnetResourceGroup "$MFS_VNET_RESOURCE_GROUP"
  fi
  if [[ -n "${MFS_SUBNET_NAME:-}" ]]; then
    add_mfs_parameter subnetName "$MFS_SUBNET_NAME"
  fi

  # The specs that Microsoft.FileShares volumes cannot pass, by their full names in csi-sanity v5.4.0. The driver
  # advertises its capabilities for every volume, so csi-sanity runs the snapshot, clone, and node specs against these
  # volumes too. Ginkgo matches a text that starts with the name of the suite, so the names end in $ and have no ^.
  mfs_skips=(
    # CreateVolume returns InvalidArgument for any volume content source, because restore and clone are not
    # supported. The first spec also panics in csi-sanity, which reads the volume of the failed response, and the two
    # "not found" specs expect NotFound. Remove these four skips with the change that adds restore and clone.
    'Controller Service \[Controller Server\] CreateVolume should create volume from an existing source snapshot$'
    'Controller Service \[Controller Server\] CreateVolume should fail when the volume source snapshot is not found$'
    'Controller Service \[Controller Server\] CreateVolume should create volume from an existing source volume$'
    'Controller Service \[Controller Server\] CreateVolume should fail when the volume source volume is not found$'
    # The name of a snapshot is unique only in its file share, so a second create with the same name for another
    # volume creates a snapshot and does not return AlreadyExists. Classic skips this spec too. No change removes
    # this skip.
    'CreateSnapshot \[Controller Server\] should fail when requesting to create a snapshot with already existing name and different source volume ID$'
  )
  # These specs mount the file share. The plugin of this script runs without azurefile-proxy, which the default
  # encryptInTransit needs. With MFS_NODE_TESTS set, the file shares do not require TLS and the specs mount them, which
  # needs a host in a subnet that the file shares allow. These specs then cover the mount without TLS, and not the
  # default mount with TLS. Without MFS_NODE_TESTS, the run skips these specs.
  if [[ -n "${MFS_NODE_TESTS:-}" ]]; then
    add_mfs_parameter encryptInTransit false
  else
    mfs_skips+=(
      'Node Service should work$'
      'Node Service should be idempotent$'
      'Node Service NodeUnpublishVolume should remove target path$'
      'Node Service NodeGetVolumeStats should fail when volume does not exist on the specified path$'
    )
  fi
  mfs_skip_regex=$(IFS='|'; echo "${mfs_skips[*]}")

  echo 'Begin to run sanity test for Microsoft.FileShares...'
  "$CSI_SANITY_BIN" --ginkgo.v --ginkgo.no-color --csi.endpoint="$endpoint" --csi.testvolumesize=34359738368 --csi.testvolumeparameters="$mfs_parameters" --csi.testvolumemutableparameters="test/sanity/modify-volume-params.yaml" --ginkgo.skip="$mfs_skip_regex"
fi
