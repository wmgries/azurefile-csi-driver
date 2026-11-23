## Sanity Tests
Testing the Azure File CSI driver using the [`sanity`](https://github.com/kubernetes-csi/csi-test/tree/master/pkg/sanity) package test suite.

## Run Integration Tests Locally
### Prerequisite
 - make sure `GOPATH` is set

 - set the environment variable AZURE_CREDENTIAL_FILE with the path to cloud provider config file only if you have the file at a different location than `/etc/kubernetes/azure.json`
 > By default Cloud provider config file is present at `/etc/kubernetes/azure.json` on a kubernetes cluster node
```
export set AZURE_CREDENTIAL_FILE=
```

### Run sanity tests
```
make sanity-test
```

### Run the Microsoft.FileShares sanity tests
Set `TEST_MFS` to add a third `csi-sanity` run, with `create-volume-params-mfs.yaml`, to `make sanity-test`. The driver of the run has `--enable-microsoft-fileshares=true`. The run creates and deletes real file shares of Microsoft.FileShares, so set `TEST_MFS` only where Microsoft.FileShares works:
 - The region of the cloud config has Microsoft.FileShares, and the `Microsoft.FileShares` and `Microsoft.Storage` resource providers are registered in the subscription.
 - The identity of the cloud config can manage file shares in its resource group, for example with the Contributor role, and it can update the subnets of the VNet.
 - The VNet is usable. `CreateVolume` enables the `Microsoft.Storage` service endpoint on the subnets of a VNet, and the endpoint stays there after the run. The cloud config that `make sanity-test` creates has no VNet, so name the VNet with `MFS_VNET_NAME`, and with `MFS_VNET_RESOURCE_GROUP` if it is not in the resource group of the cloud config. Set `MFS_SUBNET_NAME` to one subnet when the VNet is shared, because without it the driver changes every subnet of the VNet that has no endpoint. If you run `test/sanity/run-test.sh` yourself with the cloud config of an AKS node, that cloud config names the VNet and the variables are not needed.
 - Four specs mount a file share, and the run skips them. If the host of the run is in a subnet that the file shares allow (see `MFS_SUBNET_NAME`) and has an NFS client, set `MFS_NODE_TESTS`. The run then creates the file shares with `encryptInTransit: "false"`, because the plugin of the run has no azurefile-proxy, and runs those specs. These specs cover the mount without TLS, and not the default mount with TLS through azurefile-proxy.

```
TEST_MFS=1 MFS_VNET_NAME=sanity-vnet MFS_VNET_RESOURCE_GROUP=network-rg MFS_SUBNET_NAME=sanity-subnet make sanity-test
```

`make sanity-test` runs the tests again when `TEST_MFS` is set, because `go test` returns a cached result otherwise. The run skips the specs that Microsoft.FileShares volumes cannot pass, and `run-test.sh` has the reason for each skip. `make sanity-test` deletes its resource group, with the file shares in it, when the name starts with `azurefile-csi-driver-test-`. That is the case for the group that it generates. It keeps any other resource group that you set with `AZURE_RESOURCE_GROUP`, so check that group for file shares after an interrupted run.
