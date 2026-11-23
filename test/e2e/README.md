## End to End Test

## Run E2E tests Locally
### Prerequisite
 - Make sure a kubernetes cluster(with version >= 1.13) is set up and kubeconfig is under `$HOME/.kube/config`
 - Copy out `/etc/kubernetes/azure.json` under one agent node to local machine
 > For AKS cluster, need to modify `resourceGroup` to the node resource group name inside `/etc/kubernetes/azure.json`

### How to run E2E tests

```console
# Using CSI Driver
make e2e-test

# Using in-tree volume plugin
export AZURE_STORAGE_DRIVER="kubernetes.io/azure-file"
make e2e-test

# Run in a Windows cluster
export TEST_WINDOWS="true"
make e2e-test

# Run migration test
export TEST_MIGRATION="true"
export AZURE_STORAGE_DRIVER="kubernetes.io/azure-file"
make e2e-test
```

 - resize e2e test needs more environment setting, export following environment variables from `azure.json`
```console
export AZURE_TENANT_ID=
export AZURE_SUBSCRIPTION_ID=
export AZURE_CLIENT_ID=
export AZURE_CLIENT_SECRET=
export AZURE_RESOURCE_GROUP=
export AZURE_LOCATION=
```

### Run the Microsoft.FileShares e2e tests
```console
# Run the Microsoft.FileShares tests, and turn on the driver support in the Helm install
export TEST_MFS="true"
make e2e-test
```
 - The Microsoft.FileShares tests (`[mfs]`) are skipped unless `TEST_MFS` is set. With `TEST_MFS`, `make e2e-bootstrap` installs the driver with `--set feature.enableMicrosoftFileShares=true`.
 - Use a region that has Microsoft.FileShares, with the `Microsoft.FileShares` and `Microsoft.Storage` resource providers registered in the subscription. The resize test sets `redundancy: Zone` in a region with zone-redundant file shares of Microsoft.FileShares (`mfsZRSRegions` in `suite_test.go`), and `Local` in any other region. Set `MFS_REDUNDANCY` to `Zone` or `Local` to set it yourself, for example for a region that the list does not have yet.
 - The identity of the driver can manage file shares in the resource group of the cluster and in `AZURE_RESOURCE_GROUP`.
 - The tests read the file shares through ARM, with the credentials of the environment variables above.
 - The static test mounts a file share with a volume handle only, so the node reads the file share with its own identity, which is the kubelet identity on AKS. That identity needs read access (`Microsoft.FileShares/fileShares/read`, for example the Reader role) on the file share or its resource group, or the pod does not start. See [permissions](../../docs/driver-parameters.md#permissions).
