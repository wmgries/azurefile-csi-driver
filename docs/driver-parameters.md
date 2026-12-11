## Driver Parameters
`file.csi.azure.com` driver parameters
> parameter names are case-insensitive

<details><summary>required permissions for CSI driver controller</summary>
<pre>
 # To grant permissions for following actions, you need to assign "Storage Account Contributor" role to the CSI driver controller.
Microsoft.Storage/storageAccounts/read
Microsoft.Storage/storageAccounts/write
Microsoft.Storage/storageAccounts/listKeys/action
# this is only necessary if the driver creates the storage account with a private endpoint:
Microsoft.Network/virtualNetworks/join/action
Microsoft.Network/virtualNetworks/subnets/join/action
Microsoft.Network/virtualNetworks/subnets/write
Microsoft.Network/virtualNetworks/subnets/read
Microsoft.Network/privateEndpoints/write
Microsoft.Network/privateEndpoints/read
Microsoft.Network/privateEndpoints/privateDnsZoneGroups/read
Microsoft.Network/privateEndpoints/privateDnsZoneGroups/write
Microsoft.Network/privateDnsZones/join/action
Microsoft.Network/privateDnsZones/write
Microsoft.Network/privateDnsZones/virtualNetworkLinks/write
Microsoft.Network/privateDnsZones/virtualNetworkLinks/read
Microsoft.Network/privateDnsZones/read
Microsoft.Network/privateDnsOperationStatuses/read
Microsoft.Network/locations/operations/read
Microsoft.Storage/storageAccounts/PrivateEndpointConnectionsApproval/action
# this is only necessary if the subnet carrying the write permission has these additional resources configured:
Microsoft.Network/serviceEndpointPolicies/join/action
Microsoft.Network/natGateways/join/action
Microsoft.Network/networkIntentPolicies/join/action
Microsoft.Network/networkSecurityGroups/join/action
Microsoft.Network/routeTables/join/action
Microsoft.Network/networkManagers/ipamPools/associateResourcesToPool/action
</pre>
</details>

### Dynamic Provision
  > get a [example](../deploy/example/storageclass-azurefile-csi.yaml)

  > to create a file share without a storage account, see [Microsoft.FileShares](#microsoftfileshares)

Name | Meaning | Example | Mandatory | Default value 
--- | --- | --- | --- | ---
skuName | Azure file storage account type (alias: `storageAccountType`) | `Standard_LRS`, `Standard_ZRS`, `Standard_GRS`, `Standard_RAGRS`, `Standard_RAGZRS`, `Premium_LRS`, `Premium_ZRS`, `StandardV2_LRS`, `StandardV2_ZRS`, `StandardV2_GRS`, `StandardV2_GZRS`, `PremiumV2_LRS`, `PremiumV2_ZRS` | No | `Standard_LRS` <br><br> Note:  <br> 1. minimum file share size of Premium account type is `100GB`<br> 2.[`ZRS` account type](https://docs.microsoft.com/en-us/azure/storage/common/storage-redundancy#zone-redundant-storage) is supported in limited regions <br> 3. NFS file share only supports Premium account type
storageAccount | specify Azure storage account name| STORAGE_ACCOUNT_NAME | No | If the driver is not provided with a specific storage account name, it will search for a suitable storage account that matches the account settings within the same resource group. If it cannot find a matching storage account, it will create a new one. However, if a storage account name is specified, the storage account must already exist.
enableLargeFileShares | indicate whether the storage account should have large file shares enabled or disabled. This parameter should be **only** used on Standard account as Premium account is already enabled by default.  | `true`,`false` | No | `false`
protocol | file share protocol | `smb`, `nfs` | No | `smb`
networkEndpointType | specify network endpoint type for the storage account created by driver. If `privateEndpoint` is specified, a private endpoint will be created for the storage account. If `serviceEndpoint` is specified, the `Microsoft.Storage` service endpoint will be configured on the subnet(s) and the storage account firewall will be restricted to those subnets. For `nfs` protocol, a service endpoint is created by default; for `smb` protocol, a service endpoint is only created when `serviceEndpoint` is set explicitly. | "",`privateEndpoint`,`serviceEndpoint` | No | `` <br>for AKS cluster, make sure cluster Control plane identity (that is, your AKS cluster name) is added to the Contributor role in the resource group hosting the VNet
location | specify Azure storage account location | `eastus`, `westus`, etc. | No | if empty, driver will use the same location name as current k8s cluster
resourceGroup | specify the resource group in which Azure file share will be created | existing resource group name | No | if empty, driver will use the same resource group name as current k8s cluster
subscriptionID | specify Azure subscription ID where Azure file share will be created | Azure subscription ID | No | if not empty, `resourceGroup` must be provided
shareName | specify Azure file share name | existing or new Azure file name | No | if empty, driver will generate an Azure file share name
shareNamePrefix | specify Azure file share name prefix created by driver | can only contain lowercase letters, numbers, hyphens, and length should be less than 21 | No |
folderName | specify folder name in Azure file share | existing folder name in Azure file share, supports `${pvc.metadata.name}`, `${pvc.metadata.namespace}`, `${pv.metadata.name}` placeholders | No | if the folder does not exist in the file share, mount may fail unless `createFolderIfNotExist=true`
createFolderIfNotExist | specify whether to create the folder if it does not exist in the Azure file share (supported from v1.34.0) | `true`,`false` | No | `false`
shareAccessTier | [Access tier for file share](https://docs.microsoft.com/en-us/azure/storage/files/storage-files-planning#storage-tiers) (this parameter is ignored when using bring your own account key scenario) | For general-purpose v2 account, the available tiers are `TransactionOptimized`(default), `Hot`, and `Cool`. For file storage account, the available tier is `Premium`. | No | empty(use default setting for different storage account types)
server | specify Azure storage account server address | existing server address, e.g. `accountname.file.core.windows.net` | No | if empty, driver will use default `accountname.file.core.windows.net` or other sovereign cloud account address
disableDeleteRetentionPolicy | specify whether disable DeleteRetentionPolicy for storage account created by driver | `true`,`false` | No | `false`
allowBlobPublicAccess | Allow or disallow public access to all blobs or containers for storage account created by driver | `true`,`false` | No | `false`
requireInfraEncryption | specify whether or not the service applies a secondary layer of encryption with platform managed keys for data at rest for storage account created by driver | `true`,`false` | No | `false`
storageEndpointSuffix | specify Azure storage endpoint suffix | `core.windows.net`, `core.chinacloudapi.cn`, etc | No | if empty, driver will use default storage endpoint suffix according to cloud environment, e.g. `core.windows.net`
tags | [tags](https://docs.microsoft.com/en-us/azure/azure-resource-manager/management/tag-resources) would be created in newly created storage account | tag format: 'foo=aaa,bar=bbb' | No | ""
matchTags | whether matching tags when driver tries to find a suitable storage account | `true`,`false` | No | `false`
selectRandomMatchingAccount | whether randomly selecting a matching account, by default, the driver would always select the first matching account in alphabetical order(note: this driver uses account search cache, which results in uneven distribution of file creation across multiple accounts) | `true`,`false` | No | `false`
accountQuota | to limit the quota for an account, you can specify a maximum quota in GB (`102400`GB by default). If the account exceeds the specified quota, the driver would skip selecting the account | `` | No | `102400`
provisionedIOPS | provisioned IOPS for [file share v2](https://learn.microsoft.com/en-us/azure/storage/files/understanding-billing#provisioned-v2-provisioning-detail) (supported from v1.33.4) | | No | 
provisionedBandwidth | provisioned throughput (MB/s) for [file share v2](https://learn.microsoft.com/en-us/azure/storage/files/understanding-billing#provisioned-v2-provisioning-detail)  (supported from v1.33.4)  | | No | 
--- | **Following parameters are only for SMB protocol** | --- | --- |
storeAccountKey | Should the storage account key be stored in a Kubernetes secret <br> (Note:  if set to `false`, the driver will use the kubelet identity to retrieve the account key during volume mount) | `true`,`false` | No | `true`
getLatestAccountKey | whether getting the latest account key based on the creation time, this driver would get the first key by default | `true`,`false` | No | `false`
secretName | specify secret name to store account key | | No |
secretNamespace | specify the namespace of secret to store account key | `default`,`kube-system`, etc | No | pvc namespace (`csi.storage.k8s.io/pvc/namespace`)
useDataPlaneAPI | specify whether use [data plane API](https://learn.microsoft.com/en-us/rest/api/storageservices/file-service-rest-api) for file share create/delete/resize, this could solve the SRP API throttling issue since data plane API has almost no limit.<br>`true`: use data plane API with shared key; the controller must have network reachability to the data plane endpoint. This is blocked when `publicNetworkAccess=Disabled` (or when firewall / vnet rules do not allow the controller's source network / trusted-service bypass).<br>`false` (default): use the ARM (SRP) management plane; not subject to storage account firewall.<br>`oauth` (supported from v1.33.0): use data plane API authenticated with an OAuth token. On AKS-managed CSI driver this works with private storage accounts (Selected networks / Public disabled / Private Endpoint) when the driver identity has the `Storage File Data Privileged Contributor` role and `networkAcls.bypass` includes `AzureServices` (default). See [private storage account support](#using-usedataplaneapi-oauth-against-private-storage-accounts) below. | `true`,`false`,`oauth` | No | `false`
enableMultichannel | specify whether enable [SMB multi-channel](https://learn.microsoft.com/en-us/azure/storage/files/files-smb-protocol?tabs=azure-portal#smb-multichannel) for **Premium** storage account <br> Note: this feature is used with `max_channels=4` (or 2,3) mount option | `true`,`false` | No | `false`
clientID | Specify the Azure client ID that will be used to create the Azure file share | Azure client ID | No | If left empty, the kubelet managed identity will be used when mounting without an account key
--- | **Following parameters are only for NFS protocol** | --- | --- |
rootSquashType | specify root squashing behavior on the share. The default is `NoRootSquash` | `AllSquash`, `NoRootSquash`, `RootSquash` | No |
mountPermissions | mounted folder permissions. The default is `0777`, if set as `0`, driver will not perform `chmod` after mount | `0777` | No |
encryptInTransit | support [Encrypt in Transit(EiT) for NFS](https://learn.microsoft.com/en-us/azure/storage/files/encryption-in-transit-for-nfs-shares). When `true`, per-protocol encryption in transit is configured on the storage account's file service (`ProtocolSettings.Nfs.EncryptionInTransit.Required=true`) only for storage accounts newly created by the driver; the driver never mutates this property on an existing account, and account matching may reuse an existing NFS account whose `Required` is unset or `false`. The account-level `Required=true` setting, once stamped, applies to all NFS shares in that account. GA and available wherever premium (SSD) NFS file shares are offered. When specifying `storageAccount`, do not mix `encryptInTransit` and non-`encryptInTransit` NFS volumes in the same account. | `true`,`false` | No | `false`
--- | **Following parameter applies to both SMB and NFS protocols** | --- | --- |
allowSharedKeyAccess | Allow or disallow shared key access for storage account created by driver. Applies to both SMB and NFS accounts. <br><br>**NFS:** safe to disable — NFS mount does not use the account key. <br><br>**SMB:** disabling shared key access is supported when combined with identity-based SMB mount — set one of `mountWithManagedIdentity=true`, `mountWithWorkloadIdentityToken=true`, or `mountWithOAuthToken=true` (see [managed identity mount](managed-identity-mount.md)); the driver then automatically sets `storeAccountKey=false` and enables SMB OAuth. If none of those identity-based mount flags are set, the default `storeAccountKey=true` conflicts with `allowSharedKeyAccess=false` and the controller will reject the request. | `true`,`false` | No | `true`
--- | **Following parameters are only for vnet setting, e.g. NFS, private endpoint, service endpoint** | --- | --- |
vnetResourceGroup | specify vnet resource group where virtual network is | existing resource group name | No | if empty, driver will use the `vnetResourceGroup` value in azure cloud config file
vnetName | virtual network name | existing virtual network name | No | if empty, driver will use the `vnetName` value in azure cloud config file
subnetName | subnet name | existing subnet name(s) of virtual network, if you want to update service endpoints on multiple subnets, separate them using a comma (`,`) | No | if empty, driver will update all the subnets under the cluster virtual network
fsGroupChangePolicy | indicates how volume's ownership will be changed by the driver, pod `securityContext.fsGroupChangePolicy` is ignored  | `OnRootMismatch`(by default), `Always`, `None` | No | `OnRootMismatch`
vnetLinkName | virtual network link name associated with private dns zone |  | No | if empty, driver will use the `vnetName + "-vnetlink"` by default
publicNetworkAccess | `PublicNetworkAccess` property of created storage account by the driver | `Enabled`, `Disabled`, `SecuredByPerimeter` | No |

 - account tags format created by dynamic provisioning
```
k8s-azure-created-by: azure
```

 - VolumeID(`volumeHandle`) is the identifier of the volume handled by the driver, format of VolumeID: 
```
{resource-group-name}#{account-name}#{file-share-name}#{placeholder}#{uuid}#{secret-namespace}#{subscription-id}
```
 > `placeholder`, `uuid`, `secret-namespace`, `subscription-id` are optional

 - file share name format created by dynamic provisioning(example)
```
pvc-92a4d7f2-f23b-4904-bad4-2cbfcff6e388
```

### Static Provision(bring your own file share)
  > get a [smb pv example](../deploy/example/pv-azurefile-csi.yaml)

  > for a file share without a storage account, see [static provision](#static-provision-microsoftfileshares)

  > get a [nfs pv example](../deploy/example/pv-azurefile-nfs.yaml)

Name | Meaning | Available Value | Mandatory | Default value
--- | --- | --- | --- | ---
volumeHandle | Specify a value the driver can use to uniquely identify the share in the cluster. | A recommended way to produce a unique value is to combine the globally unique storage account name and share name: {account-name}_{file-share-name}. If you plan to use resize, you must follow the VolumeID format in Dynamic Provisioning. | Yes |
volumeAttributes.subscriptionID | specify Azure subscription ID where Azure file share is located | Azure subscription ID | No | if not empty, `resourceGroup` must be provided
volumeAttributes.resourceGroup | Azure resource group name | existing resource group name | No | if empty, driver will use the same resource group name as current k8s cluster
volumeAttributes.storageAccount | existing storage account name | existing storage account name | Yes |
volumeAttributes.shareName | Azure file share name | existing Azure file share name | Yes |
volumeAttributes.folderName | specify folder name in Azure file share | existing folder name in Azure file share, supports `${pvc.metadata.name}`, `${pvc.metadata.namespace}`, `${pv.metadata.name}` placeholders | No | if folder name does not exist in file share, mount would fail unless `volumeAttributes.createFolderIfNotExist=true`
volumeAttributes.createFolderIfNotExist | specify whether to create the folder if it does not exist in the Azure file share (supported from v1.34.0) | `true`,`false` | No | `false`
volumeAttributes.protocol | specify file share protocol | `smb`, `nfs` | No | `smb`
volumeAttributes.server | specify Azure storage account server address | existing server address, e.g. `accountname.file.core.windows.net` | No | if empty, driver will use default `accountname.file.core.windows.net` or other sovereign cloud account address
volumeAttributes.storageEndpointSuffix | specify Azure storage endpoint suffix | `core.windows.net`, `core.chinacloudapi.cn`, etc | No | if empty, driver will use default storage endpoint suffix according to cloud environment, e.g. `core.windows.net`
--- | **Following parameters are only for SMB protocol** | --- | --- |
volumeAttributes.secretName | secret name that stores storage account name and key | | No |
volumeAttributes.secretNamespace | secret namespace | `default`,`kube-system`, etc | No | pvc namespace (`csi.storage.k8s.io/pvc/namespace`)
volumeAttributes.getLatestAccountKey | whether getting the latest account key based on the creation time, this driver would get the first key by default | `true`,`false` | No | `false`
volumeAttributes.clientID | Specify the Azure client ID that will be used to create the Azure file share | Azure client ID | No | If left empty, the kubelet managed identity will be used when mounting without an account key
nodeStageSecretRef.name | secret name that stores storage account name and key | existing secret name |  Yes  |
nodeStageSecretRef.namespace | secret namespace | k8s namespace  |  Yes  |
--- | **Following parameters are only for NFS protocol** | --- | --- |
volumeAttributes.fsGroupChangePolicy | indicates how volume's ownership will be changed by the driver, pod `securityContext.fsGroupChangePolicy` is ignored  | `OnRootMismatch`(by default), `Always`, `None` | No | `OnRootMismatch`
volumeAttributes.mountPermissions | mounted folder permissions. The default is `0777` |  | No |
volumeAttributes.encryptInTransit | support [Encrypt in Transit(EiT) for NFS](https://learn.microsoft.com/en-us/azure/storage/files/encryption-in-transit-for-nfs-shares)| `true`,`false` | No | `false`

 - create a Kubernetes secret for `nodeStageSecretRef.name`
 ```console
kubectl create secret generic azure-storage-account-{accountname}-secret --from-literal=azurestorageaccountname="xxx" --from-literal azurestorageaccountkey="xxx" --type=Opaque
 ```

### `VolumeSnapshotClass`

Name | Meaning | Available Value | Mandatory | Default value
--- | --- | --- | --- | ---
useDataPlaneAPI | specify whether use [data plane API](https://learn.microsoft.com/en-us/rest/api/storageservices/file-service-rest-api) for snapshot create/delete and restore. This could solve the SRP API throttling issue since data plane API has almost no limit.<br>`true`: use data plane API with shared key; the controller must have network reachability to the data plane endpoint. This is blocked when `publicNetworkAccess=Disabled` (or when firewall / vnet rules do not allow the controller's source network / trusted-service bypass).<br>`false` (default): use SRP for snapshot metadata operations where possible; the snapshot restore data copy is still performed by AzCopy against the data plane endpoint and is subject to the storage account firewall.<br>`oauth` (supported from v1.33.0, **recommended for private storage accounts**): use data plane API authenticated with an OAuth token. On AKS-managed CSI driver this lets snapshot / restore work against private storage accounts (Selected networks / Public disabled / Private Endpoint) when the driver identity has the `Storage File Data Privileged Contributor` role and `networkAcls.bypass` includes `AzureServices` (default). See [private storage account support](#using-usedataplaneapi-oauth-against-private-storage-accounts) below. | `true`,`false`,`oauth` | No | `false`
metadata | metadata to store on the [file share snapshot](https://learn.microsoft.com/en-us/rest/api/storageservices/snapshot-share#request-headers). Metadata names must follow the Azure Files metadata naming rules. The `initiator` name is reserved by the driver. | key-value pairs in the same format as `tags`, e.g. `'comment=snapshot before database migration,environment=production'` | No | `""`

### `VolumeAttributesClass`

> Supported from Azure File CSI driver v1.35.0. Requires Kubernetes 1.31+ (beta) or 1.34+ (GA).

Name | Meaning | Available Value | Mandatory | Default value
--- | --- | --- | --- | ---
provisionedIOPS | provisioned IOPS for [file share v2](https://learn.microsoft.com/en-us/azure/storage/files/understanding-billing#provisioned-v2-provisioning-detail). Only applicable to PremiumV2 and StandardV2 SKUs. | integer string, e.g. `"5000"` | No |
provisionedBandwidth | provisioned throughput (MiB/s) for [file share v2](https://learn.microsoft.com/en-us/azure/storage/files/understanding-billing#provisioned-v2-provisioning-detail). Only applicable to PremiumV2 and StandardV2 SKUs. | integer string, e.g. `"200"` | No |

> For usage examples, see [ModifyVolume example](../deploy/example/modifyvolume/README.md).

### Tips
  - mounting Azure SMB File share requires account key
    - If you set `storeAccountKey: "false"` in the storage class, the driver will not store the account key as a Kubernetes secret,  the driver will not store the account key as a Kubernetes secret. Instead, the driver will use the kubelet identity to retrieve the account key during volume mount (make sure kubelet identity has reader access to the storage account).
    - if the `nodeStageSecretRef` field is not specified in the persistent volume (PV) configuration, the driver will attempt to retrieve the `azure-storage-account-{accountname}-secret` in the pod namespace.
    - If `azure-storage-account-{accountname}-secret` in the pod namespace does not exist, the driver will use the kubelet identity to obtain the account key during volume mount (make sure kubelet identity has reader access to the storage account).
    > If you have recently rotated the account key, it is important to update the account key stored in the Kubernetes secret. Additionally, the application pods that reference the Azure file volume should be restarted after the secret has been updated. In cases where two pods share the same PVC on the same node, it is necessary to reschedule the pods to a different node without that PVC mounted to ensure that remounting occurs successfully. To safely rotate the account key without experiencing downtime, you can follow the steps outlined [here](https://github.com/kubernetes-sigs/azurefile-csi-driver/issues/1218#issuecomment-1851996062).
  - mounting Azure NFS File share does not require account key, NFS mount access is configured by either of the following settings:
    - `Firewalls and virtual networks`: select `Enabled from selected virtual networks and IP addresses` with same vnet as agent node
    - `Private endpoint connections`
  - In case a storage account is full, the driver will add a `skip-matching` tag to the account to prevent the creation of new file shares. This tag will remain for 30 minutes after a file share is deleted from the account. If the user wants to use the account immediately, they can manually remove the tag.
  - The default NFS mount options in this driver are `vers=4,minorversion=1,sec=sys`. It is not supported to specify these NFS mount options, including `nfsvers`.
  - when there is a large number of files inside an NFS volume, the process of setting volume ownership can slow down the NFS volume mount when `securityContext.fsGroup` is different from group ownership of volume. By configuring `fsGroupChangePolicy: None` in the `parameters` of storage class or persistent volume, you can bypass the volume ownership setting step, resulting in faster NFS volume mounts.
       > when the issue is related to setting the volume ownership, the CSI driver logs will display the message: volume_linux.go:128] "Expected group ownership of volume did not match with Gid".
  - If there are CVEs in the `livenessprobe` and `csi-node-driver-registrar` sidecar images, you can run `kubectl edit ds -n kube-system csi-azurefile-node` to change the `imagePullPolicy` to `Always` for both sidecar containers. This will cause the CSI driver to restart and pull the latest patched images, thereby resolving the CVEs in these sidecar components.

#### `shareName` parameter supports following pv/pvc metadata conversion
> if `shareName` value contains following strings, it would be converted into corresponding pv/pvc name or namespace
 - `${pvc.metadata.name}`
 - `${pvc.metadata.namespace}`
 - `${pv.metadata.name}`

#### [Storage considerations for Azure Kubernetes Service (AKS)](https://learn.microsoft.com/en-us/azure/cloud-adoption-framework/scenarios/app-platform/aks/storage)
#### [Compare access to Azure Files, Blob Storage, and Azure NetApp Files with NFS](https://learn.microsoft.com/en-us/azure/storage/common/nfs-comparison#comparison)

## Microsoft.FileShares
> parameter names are case-insensitive, and so are the values of `resourceProvider`, `mediaTier`, `redundancy`, `protocol`, `fsType`, `rootSquashType`, `publicNetworkAccess`, and `networkEndpointType`

With the [Microsoft.FileShares](https://learn.microsoft.com/azure/storage/files/create-file-share) resource provider, the driver can create a file share that is not in a storage account. In this section, a file share is one of these, and a classic file share is one in a storage account. A file share supports NFS only. Set `resourceProvider: Microsoft.FileShares` in the StorageClass to create one. A StorageClass without `resourceProvider`, or with `resourceProvider: Microsoft.Storage`, creates a classic file share, as before.

  > get a [StorageClass example](../deploy/example/storageclass-azurefile-fileshares-nfs.yaml) and a [static PV example](../deploy/example/pv-azurefile-fileshares-nfs.yaml)

The sections below cover the [StorageClass parameters](#storageclass-parameters-microsoftfileshares), [static provision](#static-provision-microsoftfileshares), [snapshots](#volumesnapshotclass-microsoftfileshares), [`VolumeAttributesClass`](#volumeattributesclass-microsoftfileshares), [delete and reclaim policy](#delete-and-reclaim-policy-microsoftfileshares), [permissions](#permissions), and [networking](#networking).

### Requirements
 - The driver option `--enable-microsoft-fileshares` is on, which is the default (Helm value `feature.enableMicrosoftFileShares`). With the option off, a request that creates a file share, or that uses the volume or snapshot of one, returns `InvalidArgument`, and the message names the option. A mount is the exception when the volume has `server`, `shareName`, and `storageAccount` in its attributes, which the driver writes for a dynamic volume: the node mounts it through the classic NFS path.
 - The `Microsoft.FileShares` and `Microsoft.Storage` resource providers are registered in the subscription of the file share, for example `az provider register --namespace Microsoft.FileShares`. The driver does not register them. It returns an error that names the provider.
 - Microsoft.FileShares is available in the region of the file share. A region where it is not offered returns an error. Set `location` to another region, or use a classic StorageClass, which has no `resourceProvider`, `mediaTier`, or `redundancy`. The driver does not fall back to classic by itself.
 - The pods run on Linux nodes. A Windows node cannot mount an NFS volume, and the driver returns an error for a file share volume on a Windows node.
 - `azurefile-proxy` runs on the nodes, because `encryptInTransit` is `true` by default for a file share. The Helm chart enables it by default (`node.azurefileProxy.enabled`). If you turn it off, set `encryptInTransit: "false"` in the StorageClass.
 - The identity of the driver has the roles in [permissions](#permissions).

### StorageClass parameters (Microsoft.FileShares)
The driver creates one file share for each PVC, named `pvcn-<uuid>` in the resource group of the cloud config (on AKS, the node resource group), unless a parameter sets another name or resource group. The size of the file share is the size of the PVC, rounded up to GiB. A smaller PVC gets a file share of 32 GiB, the minimum of the service. The values of the parameters are strings, so quote numbers and booleans in YAML.

Name | Meaning | Example | Mandatory | Default value
--- | --- | --- | --- | ---
resourceProvider | the kind of file share to create | `Microsoft.FileShares`, `Microsoft.Storage` | Yes, for Microsoft.FileShares | `Microsoft.Storage`
mediaTier | media tier of the file share | `SSD` | No | `SSD`
redundancy | redundancy of the file share | `Local`, `Zone` | No | `Local`
protocol | file share protocol (`fsType: nfs` means the same, and the disk values of `fsType` return an error) | `nfs` | No | `nfs`
provisionedIOPS | provisioned IOPS, see [provisioned v2](https://learn.microsoft.com/en-us/azure/storage/files/understanding-billing#provisioned-v2-provisioning-detail). The driver sends the value as it is, and a value that the service rejects returns `InvalidArgument`. | integer string, e.g. `"6000"` | No | from the provisioned v2 formula for the size, e.g. 3032 for 32 GiB. `"0"` is a value and not the default.
provisionedBandwidth | provisioned throughput (MiB/s), checked by the service like `provisionedIOPS` | integer string, e.g. `"300"` | No | from the provisioned v2 formula for the size, e.g. 104 for 32 GiB
rootSquashType | root squash of the NFS file share | `NoRootSquash`, `RootSquash`, `AllSquash` | No | not sent, so the service default applies, which is `NoRootSquash`
encryptInTransit | encrypt the NFS traffic with TLS. For a new file share the driver requires TLS on the file share, and the node mounts with TLS. The default differs from classic, where it is `false`. | `true`,`false` | No | `true`
publicNetworkAccess | whether the file share accepts traffic from the public network. `Disabled` needs `networkEndpointType: privateEndpoint`. | `Enabled`, `Disabled` | No | not sent, so the service default applies, which is `Enabled`
networkEndpointType | how the cluster reaches the file share, see [networking](#networking) | `serviceEndpoint`, `privateEndpoint` | No | `serviceEndpoint`
vnetResourceGroup, vnetName, subnetName, vnetLinkName | network settings, as for classic, see [networking](#networking) for the defaults | | No | from the cloud config
privateDNSZoneResourceGroup | resource group of the private DNS zone. It needs `networkEndpointType: privateEndpoint`, and with a service endpoint it returns an error. | | No | the VNet resource group
location | an Azure region where Microsoft.FileShares is available to your subscription. A region that is neither the region of the VNet nor its paired region needs a network setting, see [networking](#networking) | e.g. `eastus2` | No | `location` of the cloud config (on AKS, the location of the cluster)
subscriptionID | subscription of the file share | Azure subscription ID | No | `subscriptionID` of the cloud config. If it is another one, `resourceGroup` must be set.
resourceGroup | resource group of the file share | existing resource group name | No | `resourceGroup` of the cloud config (on AKS, the node resource group)
shareName | name of the file share resource. The driver changes it to lowercase, cuts it to 63 characters, and replaces `--` with `-`. The result must have 3 to 63 lowercase letters, numbers, and hyphens, and start and end with a letter or number. It supports the placeholders in [`shareName` parameter supports following pv/pvc metadata conversion](#sharename-parameter-supports-following-pvpvc-metadata-conversion). A fixed name with no placeholder serves one PVC only. | | No | the driver generates a name
shareNamePrefix | prefix of the generated name, which is then `<prefix>-pvc-<uuid>`. The driver checks it even when `shareName` is set. | lowercase letters, numbers, and hyphens, at most 20 characters | No |
folderName | folder in the file share to mount. The folder must exist: the driver does not create it, and `createFolderIfNotExist` is not supported. A new file share is empty, so the mount of a folder fails. Use `folderName` with [static provision](#static-provision-microsoftfileshares), or use `subPath` in the pod. | existing folder name, supports `${pvc.metadata.name}`, `${pvc.metadata.namespace}`, `${pv.metadata.name}` placeholders | No | the root of the file share
tags | [tags](https://docs.microsoft.com/en-us/azure/azure-resource-manager/management/tag-resources) on the file share. The driver adds the tags `k8s-azure-created-by` and `k8s-azure-csi-volume-name`, and does not accept these two names in `tags`. | tag format: 'foo=aaa,bar=bbb' | No | ""
tagValueDelimiter | delimiter between the `key=value` pairs in `tags` | e.g. `;` | No | `,`
mountPermissions | mounted folder permissions, in octal. If set as `"0"`, the driver does not run `chmod` after the mount. | `"0777"` | No | `0777`
fsGroupChangePolicy | how the driver changes the ownership of the volume | `OnRootMismatch`, `Always`, `None` | No | `OnRootMismatch`

A parameter that is not in this table returns an error. So do these parameters of classic, and the message says why and what to use instead:
 - `skuName` and `storageAccountType`: use `mediaTier` and `redundancy`.
 - Storage account settings and selection: `storageAccount`, `createAccount`, `matchTags`, `selectRandomMatchingAccount`, `accountQuota`, `enableLargeFileShares`, `accountAccessTier`, `allowBlobPublicAccess`, `allowCrossTenantReplication`, `server`, and `storageEndpointSuffix`.
 - Account keys, because a file share has no account key: `allowSharedKeyAccess`, `storeAccountKey`, `getLatestAccountKey`, `secretName`, `secretNamespace`, and `useSecretCache`. The driver does not use CSI secrets, so remove `csi.storage.k8s.io/provisioner-secret-name` and `csi.storage.k8s.io/provisioner-secret-namespace` from the StorageClass: the provisioner still reads that Secret, and it fails the create if the Secret is missing.
 - `shareAccessTier` and `accessTier`: a file share uses the provisioned v2 billing model. Use `provisionedIOPS` and `provisionedBandwidth`.
 - `requireInfraEncryption`, `disableDeleteRetentionPolicy`, `useDataPlaneAPI`, and `createFolderIfNotExist`: not supported.
 - SMB only: `diskName`, `enableMultichannel`, `clientID`, `tenantID`, `mountWithManagedIdentity`, `mountWithWorkloadIdentityToken`, `mountWithOAuthToken`, `confidentialContainerLabel`, and `runtimeClassHandler`.

### Static provision (Microsoft.FileShares)
  > get a [static PV example](../deploy/example/pv-azurefile-fileshares-nfs.yaml)

Name | Meaning | Available Value | Mandatory | Default value
--- | --- | --- | --- | ---
volumeHandle | the Azure resource ID of the file share itself. Not a snapshot ID, a mount name, or an ID with a `#` suffix, which returns an error. | `/subscriptions/{subscription-id}/resourceGroups/{resource-group-name}/providers/Microsoft.FileShares/fileShares/{file-share-name}` | Yes |
volumeAttributes.protocol | file share protocol (`volumeAttributes.fsType` takes the same value) | `nfs` | No | `nfs`
volumeAttributes.subscriptionID, volumeAttributes.resourceGroup | not needed, because the volume handle has them. A value that differs from the handle returns an error. | | No |
volumeAttributes.server | the `hostName` of the file share. Set it together with `shareName`, or leave both empty. | e.g. `fs-0123456789abcdef.z8.file.storage.azure.net` | No | the node reads it from the file share
volumeAttributes.shareName | the `mountName` of the file share. Set it together with `server`, or leave both empty. Use the values of the file share in the volume handle. | | No | the node reads it from the file share
volumeAttributes.folderName | folder in the file share to mount. The folder must exist: the driver does not create it, and `createFolderIfNotExist` is not supported. | existing folder name | No | the root of the file share
volumeAttributes.mountPermissions, volumeAttributes.fsGroupChangePolicy | as for dynamic provision | | No |
volumeAttributes.encryptInTransit | mount with TLS. It changes only the mount, not the settings of the file share, so use `false` only if the file share allows traffic without TLS. A volume that sets `server`, `shareName`, and `storageAccount` mounts the classic way, where TLS is off by default. Either this attribute set to `true`, or `encryptInTransit` in `mountOptions` of the PV, turns it on, so set one of them when such a volume needs TLS. | `true`,`false` | No | `true`, and `false` for a volume that sets `server`, `shareName`, and `storageAccount`

 - Each file share backs one PV, including a share that you use with `folderName`. The driver cannot see other PVs, so it cannot reject a duplicate. Two PVs with the same file share are not supported, because Kubernetes mounts a volume once on each node, keyed by the volume handle, so they would share one mount and one `folderName` on that node.
 - With `server` and `shareName` empty, the node reads the host name and the mount name of the file share with its own identity (on AKS, the kubelet identity). That identity needs read access to the file share, for example the Reader role on the file share or on its resource group. An existing role assignment can already give it. If the read is denied, the mount fails with `PermissionDenied`, and the message suggests the Reader role. Set both `server` and `shareName` to skip the read. Without them, the node makes one read for each volume that it stages, and it does not cache the result.
 - The driver does not create network access for a static volume. The nodes must reach the `hostName` of the file share, through an allowed subnet or a private endpoint that you set up, see [networking](#networking).
 - `DeleteVolume` deletes only a file share that has the ownership tag `k8s-azure-csi-volume-name`, which the driver sets on the file shares that it creates. For a file share that you created, use `persistentVolumeReclaimPolicy: Retain`. With `Delete`, `DeleteVolume` returns `FailedPrecondition`, and the PV stays `Released` with a failed delete until you change the policy to `Retain`. Do not copy the tag to a file share that you want to keep, and do not remove it from a file share that the driver created, because the driver then does not delete it.
 - The controller expands, modifies (`VolumeAttributesClass`), and snapshots a static file share like a dynamic one, because the volume handle names the file share. For expansion, give the PV and the PVC a StorageClass with `allowVolumeExpansion: true`. `Retain` does not stop these operations.

### `VolumeSnapshotClass` (Microsoft.FileShares)
Name | Meaning | Available Value | Mandatory | Default value
--- | --- | --- | --- | ---
metadata | metadata to store on the snapshot, in the same format as `tags`. Unlike classic, the name `initiator` is not reserved. | key-value pairs, e.g. `'comment=snapshot before database migration'` | No |

 - `useDataPlaneAPI` is not supported and returns an error.
 - Kubernetes snapshots need the snapshot CRDs and the snapshot controller. The Helm chart deploys them with `snapshot.enabled=true`.
 - The snapshot ID is the Azure resource ID of the snapshot. The size that the driver reports for a snapshot is the size of the file share when the driver reads it, because a snapshot has no size of its own.
 - Restoring a volume from a snapshot and cloning a volume are not supported. A PVC with a `dataSource` returns an error. To copy the data of a live volume, mount the source and a new empty volume in one pod and copy the files. This is a copy of the current data, not a restore of a snapshot.
 - The service limits the number of snapshots of a file share. A request over the limit returns `ResourceExhausted`.

### `VolumeAttributesClass` (Microsoft.FileShares)
The parameters are `provisionedIOPS` and `provisionedBandwidth`, as in the [`VolumeAttributesClass`](#volumeattributesclass) of classic. They apply to every file share, and a file share needs no SKU for them.

 - `resourceProvider` is set in the StorageClass only. A `resourceProvider` or any parameter other than `provisionedIOPS` and `provisionedBandwidth` in a `VolumeAttributesClass` returns `InvalidArgument` on both `CreateVolume` and `ControllerModifyVolume`, because a volume keeps its resource provider and access settings from the StorageClass.
 - Microsoft.FileShares allows a decrease of IOPS or throughput 24 hours after the last change of that value. A decrease that is too soon returns `FailedPrecondition` with the next allowed time, or with the hint "Try again after the next allowed time." when the driver cannot read the time. The update fails as a whole, so an increase of the other value in the same request is not applied either.
 - PVC expansion changes only the size. The driver sends no IOPS and no throughput with it.

### Delete and reclaim policy (Microsoft.FileShares)
 - `reclaimPolicy: Delete` deletes the file share, and the private endpoint that the driver created for it. The driver deletes only a file share that has its ownership tag, see [static provision](#static-provision-microsoftfileshares). Dynamically provisioned volume handles append `#<pv-name>` (`<arm-id>#<pv-name>`) to bind delete, snapshot, expand, modify, and capability-validation operations to the creating PV, so a retried delete or stale handle cannot affect a replacement PVC reusing the same fixed `shareName`; legacy bare handles and static PVs (`<arm-id>`) retain tag-key-only delete checks. The driver never deletes a private DNS zone or a VNet link, because other volumes can use them. A private endpoint that you created for the file share blocks the delete with `FailedPrecondition`: delete that private endpoint, and Kubernetes retries.
 - A file share that has snapshots is not deleted. `DeleteVolume` coordinates with `CreateSnapshot` across controller replicas using a per-share Kubernetes `Lease`, checks any pending snapshot recorded after an ambiguous `CreateSnapshot` timeout, and lists snapshots before deleting. If a snapshot exists (including one with no `VolumeSnapshot`), `DeleteVolume` returns `FailedPrecondition` and changes nothing, so the PV stays `Released` until snapshots are deleted from Azure. Deleting a `VolumeSnapshot` deletes its snapshot when its deletion policy is `Delete`, whereas `Retain` keeps it in Azure and blocks share deletion. A snapshot created outside Kubernetes during the delete call can still be deleted with the share because the check happens before the ARM delete. Classic differs: through the management API it deletes snapshots with the file share, and through the data plane API (`useDataPlaneAPI`) it fails the delete.
 - `Retain` keeps the file share and its private endpoint, as for classic.
 - A `CreateVolume` that fails after creating the file share or its private endpoint does **not** delete them. Leaving partially created resources in place lets Kubernetes `external-provisioner` retries reuse a `Succeeded` share or repair a `Failed`/`Canceled` share idempotently without risking a bound volume during controller leader handoff. If the PVC is deleted before binding succeeds, no PV exists for `DeleteVolume` to clean up, so any created file share and private endpoint remain billable in Azure until you delete them manually.
 - **Rollback warning (`v1.35.11` and earlier):** Do not downgrade a cluster with existing dynamically provisioned `Microsoft.FileShares` PVs to `v1.35.11` or earlier. Older driver releases reject `<arm-id>#<pv-name>` volume handles as invalid ARM resource IDs across controller and node RPCs, and do not reconcile or clean up per-share `Lease` objects (`azurefile-mfs-lock-*`) or their pending-snapshot annotations. Before rolling back, drain or delete `Microsoft.FileShares` PVs using `#<pv-name>` handles and confirm no `azurefile-mfs-lock-*` Leases remain in the driver namespace.

### Permissions
 - The driver controller needs management access to the file shares and their snapshots in the resource group of the file share. On AKS, the node resource group already allows it through the Contributor role of the control plane identity. For another resource group, assign a role that includes `Microsoft.FileShares/fileShares/*` on that scope. The Storage Account Contributor role does not include it.
 - For `serviceEndpoint`, the controller reads the subnets of the VNet and writes the service endpoint to them, as for classic.
 - For `networkEndpointType: privateEndpoint`, the controller needs the network permissions to create a private endpoint, a private DNS zone, and a VNet link, and `Microsoft.Network/privateEndpoints/read` and `Microsoft.Network/privateEndpoints/delete` in the VNet resource group. It needs `Microsoft.Network/virtualNetworks/read` only when the StorageClass sets `vnetName` or `vnetResourceGroup`, or when the cloud config has no `location`, because then the driver reads the region of the VNet for the private endpoint. The VNet of the cloud config is the VNet of the nodes, so its region is the `location` of the cloud config, and the driver does not read it.
 - `DeleteVolume` of a file share that no longer exists also looks for the private endpoint of the file share in the default VNet resource group, and deletes the one that the driver created, so a private endpoint stays out of the way when someone deleted the file share outside Kubernetes. If the controller has no `Microsoft.Network/privateEndpoints/read` there, the driver logs a warning and finishes, because nothing says that a private endpoint exists, and the PV is not stuck. A file share that still exists and has a private endpoint connection needs the permission: `DeleteVolume` returns `PermissionDenied` until the controller has it, because the private endpoint would stay and be billed.
 - The node identity needs read access to the file share for a static volume with no `server` and `shareName`, see [static provision](#static-provision-microsoftfileshares).

### Networking
 - `serviceEndpoint` (default): the VNet is `vnetName` and `vnetResourceGroup`, from the cloud config unless the StorageClass sets them. The driver enables the `Microsoft.Storage` service endpoint on the subnets and adds them to the allowed subnets of the file share. This is the service endpoint that classic file shares use too, and it works for both resource providers, so one subnet can reach both kinds of file share. A subnet that has `Microsoft.Storage.Global` also works, and the driver does not add `Microsoft.Storage` to it. The `Microsoft.Storage` endpoint reaches file shares in the region of the VNet and in its paired region only. For a file share in another region, set `Microsoft.Storage.Global` on the subnet yourself. It reaches every region, and it replaces `Microsoft.Storage`, because a subnet cannot have both, and it applies to every storage account that the subnet uses. The driver never adds or changes it. Without it, the create of the file share fails with the Azure message `Virtual network ... can be only be used with resources in following locations`. With `subnetName` unset, these are all the subnets of the VNet. Set `subnetName` to one subnet, or a comma-separated list, to limit them. [Service endpoint policies](https://learn.microsoft.com/azure/virtual-network/virtual-network-service-endpoint-policies-overview) do not support Microsoft.FileShares, so a policy on the subnet of a node blocks the mount. Use a private endpoint for that subnet.
 - `privateEndpoint`: the driver creates a private endpoint for each file share, in the VNet resource group and in the region of the VNet, also when the file share is in another region, because Azure requires a private endpoint to be in the region of its VNet. It needs one existing subnet, from `subnetName` or from the cloud config, and a list returns an error. It also creates the private DNS zone `privatelink.file.<storage endpoint suffix>` (`privatelink.file.core.windows.net` in public Azure) in the VNet resource group, or in `privateDNSZoneResourceGroup`, and the VNet link `vnetLinkName` (default `<vnetName>-vnetlink`), if they do not exist. Use `publicNetworkAccess: Disabled` with it to close the public endpoint. Each file share has its own private endpoint and its own records in the private DNS zone, so each PVC uses one private endpoint, and the limits of Azure apply: a VNet has at most [1,000 private endpoints](https://learn.microsoft.com/azure/azure-resource-manager/management/azure-subscription-service-limits#networking-limits), or 5,000 with [High Scale Private Endpoints](https://learn.microsoft.com/azure/private-link/increase-private-endpoint-vnet-limits), and a private DNS zone has at most 25,000 record sets. Classic uses one private endpoint for each storage account, which holds many file shares, so a cluster with many PVCs can reach the limit of the VNet sooner with Microsoft.FileShares.

## Using `useDataPlaneAPI: oauth` against private storage accounts

Setting `useDataPlaneAPI: "oauth"` on a `StorageClass` or `VolumeSnapshotClass` changes how the CSI driver **authenticates** to the storage account's data plane endpoint (`<account>.file.<storage-endpoint-suffix>`, e.g. `file.core.windows.net` for Azure public cloud, `file.core.chinacloudapi.cn` for Azure China, `file.core.usgovcloudapi.net` for Azure US Government). It uses an OAuth bearer token instead of a shared account key.

On the **AKS-managed CSI driver**, this OAuth token also carries a trusted-service claim, which the Storage firewall recognizes as a bypass when the storage account's `networkAcls.bypass` includes `AzureServices` (the default). That authorization bypass is what allows controller operations to succeed even when:

- `Public network access` is `Enabled from selected networks` with no allowed IP / vnet, or
- `Public network access` is `Disabled` and the account is only reachable via a Private Endpoint from the AKS control plane path.

> Note: OAuth changes **authorization** (who is allowed to call the data plane), not **routing**. The CSI driver controller still needs a network path to the data plane endpoint. On the AKS-managed CSI driver the controller runs on infrastructure that Azure trusts as a service, which is what enables the bypass. For self-managed installations, see [Limitations](#limitations) below.

### Prerequisites

1. **CSI driver** v1.33.0 or later (v1.33.4+ recommended for NFS snapshot restore support).
2. **AKS-managed CSI driver only**: the AKS cluster must be on a release that registers the storage data plane audience for the CSI driver control plane identity. This is included in AKS releases from mid-2026 onwards; if snapshot / restore still fails with `403 AuthorizationFailure`, verify with your AKS support contact whether the trusted-service audience config has reached your region.
3. **RBAC**: assign the **`Storage File Data Privileged Contributor`** role to the CSI driver controller identity on the storage account. Without this role, the driver falls back to SAS-based auth, which does not carry the trusted-service claim.
4. **Storage account settings**:
   - `networkAcls.bypass` includes `AzureServices` (default).
   - Optional (NFS-only file shares): set `allowSharedKeyAccess = false` on the storage account to prevent the driver from silently falling back to SAS-based auth. Do **not** disable shared key access on SMB workloads — SMB mount relies on the account key. The controller rejects the default `storeAccountKey=true` when shared key access is disabled, so disabling it will break SMB provisioning unless you also switch to identity-based SMB mount ([managed identity mount](managed-identity-mount.md)).
5. **`useDataPlaneAPI: "oauth"`** set on both the `StorageClass` (for dynamic provisioning) and the `VolumeSnapshotClass` (for snapshot / restore).

### Example role assignment

```bash
# For AKS-managed CSI driver, use the AKS control plane identity
PRINCIPAL_ID=$(az aks show -g <rg> -n <cluster> --query identity.principalId -o tsv)
STORAGE_ID=$(az storage account show -g <rg> -n <account> --query id -o tsv)

az role assignment create \
  --assignee-object-id "$PRINCIPAL_ID" \
  --assignee-principal-type ServicePrincipal \
  --role "Storage File Data Privileged Contributor" \
  --scope "$STORAGE_ID"
```

### Limitations

- Only affects operations initiated by the CSI driver controller (share create/delete/resize, snapshot metadata, snapshot restore via AzCopy).
- Does **not** affect the CIFS / NFS mount from the node — the node → storage network path still needs to be reachable (Private Endpoint into the node vnet, or storage account allowing the node subnet).
- Self-managed CSI driver installations (non-AKS-managed) do not benefit from this bypass; the trusted-service claim is injected by AKS-managed infrastructure. Those installations still require vnet / IP / PE allowlisting on the storage account.
