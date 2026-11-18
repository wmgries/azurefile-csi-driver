# Microsoft.FileShares support in the Azure Files CSI driver: guide for reviewers
> The branch has two commits that are marked `DO NOT UPSTREAM`: one vendors a local build of `azclient`, and the other is this guide.

This guide has three parts:

1. [What this is](#1-what-this-is): what the CSI driver does, and the design decisions in this change.
2. [Milestones and commits](#2-milestones-and-commits): what changed in the driver and in `cloud-provider-azure`, commit by commit, and what has been run on a cluster.
3. [Run it on AKS](#3-run-it-on-aks): create a cluster, build the driver, replace the built-in driver with your build, and try volumes.

## 1. What this is
### The CSI driver in one minute
Kubernetes talks to storage through the Container Storage Interface (CSI). A CSI driver is a program that implements a small gRPC API. Kubernetes does not call the driver directly. Helper containers from the Kubernetes CSI project, called sidecars, run in the same pod, watch the Kubernetes API, and call the driver when a user creates, resizes, snapshots, or deletes a PersistentVolumeClaim (PVC). The Azure Files CSI driver, `file.csi.azure.com`, has two halves:

- The **controller** (Deployment `csi-azurefile-controller`) manages file shares through Azure Resource Manager (ARM): `CreateVolume`, `DeleteVolume`, `ControllerExpandVolume`, `ControllerModifyVolume`, snapshots, and `ValidateVolumeCapabilities`.
- The **node** plugin (DaemonSet `csi-azurefile-node`) mounts the file share on the node when a pod that uses the volume starts. The kubelet calls it directly: `NodeStageVolume` and `NodePublishVolume`.

AKS ships this driver as a built-in add-on, and the Helm chart in this repository installs the same code. Until now it provisions only classic (`Microsoft.Storage`) file shares. This branch teaches it to provision and mount `Microsoft.FileShares` (MFS) file shares as well.

### Kubernetes terms used in this guide
| Term | What it is |
|---|---|
| AKS | Azure Kubernetes Service, the managed Kubernetes service. Microsoft runs the control plane of the cluster, and the nodes are VMs in your subscription. |
| Cluster | The nodes that run your pods, and the control plane that manages them. |
| Node | A VM in the cluster. |
| Pod | One or more containers that run together on a node. |
| Namespace | A named scope that groups Kubernetes objects. The driver runs in the `kube-system` namespace. |
| Deployment | A workload that Kubernetes keeps running as a set number of identical pods. |
| DaemonSet | A workload that Kubernetes keeps running as one pod on every node. |
| PersistentVolumeClaim (PVC) | A user's request for storage: a size, an access mode, and a StorageClass. With this driver, one PVC becomes one file share. |
| PersistentVolume (PV) | The Kubernetes object for the volume itself. Its `volumeHandle` is the ID that the driver uses (for MFS, the ARM resource ID of the file share). |
| Dynamic PV | A PV that Kubernetes creates automatically for a PVC that uses a StorageClass. The driver creates a new file share for it. |
| Static PV | A PV that the user writes by hand for a file share that already exists. The driver creates no file share for it. |
| StorageClass | A named template for dynamic provisioning: the driver name and the parameters the driver uses to create the file share (here `resourceProvider`, `mediaTier`, `provisionedIOPS`, and so on). |
| VolumeAttributesClass | A named set of settings that can change after creation (here IOPS and throughput). Changing the class of a PVC makes Kubernetes call `ControllerModifyVolume`. |
| Reclaim policy | What happens to the file share when its PVC is deleted: `Delete` deletes it, and `Retain` leaves it. |
| Kubelet | The agent on each node that starts pods and asks the driver's node plugin to mount their volumes. |
| Kubelet identity | The managed identity of the cluster's node VMs. In this setup, the driver calls ARM as this identity. |
| Node resource group | The resource group, usually named `MC_<resource-group>_<cluster>_<region>`, where AKS creates the cluster's VMs, virtual network, and other infrastructure. The driver creates dynamic file shares here by default. |
| kubectl | The command-line tool for the Kubernetes API. |
| Helm | The package manager for Kubernetes. `helm install` and `helm upgrade` deploy a chart to the cluster, and `--set` overrides its settings. |
| Helm chart | The Helm package that installs the driver: the controller Deployment, the node DaemonSet, permissions, and settings such as the flag below. |
| Container registry (ACR) | Where container images are stored. ACR is Azure Container Registry. You push your build of the driver to it, and the nodes pull the image from it. |

### Design decisions
These decisions shape most of the change. Smaller choices are in the commit messages.

#### Match classic behavior as closely as possible
The MFS code follows the classic code path step by step: the same order of checks in each RPC, the same parameter handling (names are not case sensitive, and the folder name, tags, and share name prefix use the classic helpers), the same volume locks, and the same node mount code. A customer who knows the classic driver can predict what MFS does, and a StorageClass that does not choose MFS behaves as before. Where MFS has to differ, the code says so in a comment that starts with `Differs from classic:` (17 of them in `pkg/azurefile`, a quick way to find the decisions that need a second opinion). The differences that matter most:

- The driver deletes only file shares that it created. It tags each file share with the CSI volume name, and `DeleteVolume` deletes a file share only if it has the tag. Without the tag, the call returns `FailedPrecondition`, and the file share and the PV stay until the user deletes the file share or sets the reclaim policy to `Retain`. Classic deletes the file share that the handle names with no check. For MFS, a static PV can point at a file share that the customer created and still needs, and a reclaim policy of `Delete` would remove it. This is a deliberate difference, and a good place for a second opinion.
- On create, an existing file share with the requested name is used only if its tag has the name of this volume, such as a retry after an interrupted create. Otherwise `CreateVolume` fails with `AlreadyExists`. Classic uses any existing file share that is large enough.
- `encryptInTransit` defaults to `true` for MFS and to `false` in classic. The driver sets `encryptionInTransitRequired` on the file share from this value, and the node mounts with TLS through `azurefile-proxy` and the AzNFS mount helper, which the Helm chart turns on by default. A default of `false` would make the driver turn off a security setting on every file share that it creates. A customer who runs the driver with `azurefile-proxy` off must set `encryptInTransit: false` in the StorageClass.
- A classic parameter that has no meaning for MFS, such as a storage account setting, is rejected with the reason and the fix, so it is never silently ignored. An invalid share name is an `InvalidArgument` error, where classic makes up a random name.
- When `DeleteVolume` gets a handle that does not parse, it returns `InvalidArgument`. Classic returns success in that case, so Kubernetes forgets the volume and its file share stays in Azure.
- When a static PV has only the handle, the node reads the file share from ARM to get its host name and mount name. A classic NFS mount makes no ARM call.

#### `resourceProvider` selects between `Microsoft.Storage` and `Microsoft.FileShares`
A StorageClass parameter, `resourceProvider`, chooses the resource provider for new volumes. The values are `Microsoft.Storage` and `Microsoft.FileShares`, not case sensitive. `Microsoft.Storage` is the default when the parameter is not set, so existing StorageClasses keep creating classic file shares. Any other value is rejected.

In the code, the selector chooses between two implementations of the `resourceProvider` interface: `storageResourceProvider`, the existing classic code with unchanged bodies, and `fileSharesResourceProvider`, the MFS code. The interface has the seven controller RPCs that depend on the kind of storage (`CreateVolume`, `DeleteVolume`, `ControllerExpandVolume`, `ControllerModifyVolume`, `ValidateVolumeCapabilities`, `CreateSnapshot`, `DeleteSnapshot`) and the node step that builds the mount context. The RPC methods of the driver only pick a provider and call it. `CreateVolume` picks from the `resourceProvider` parameter. Every other call carries no StorageClass parameters, so it picks from the volume handle or snapshot ID (see [the volume handle decision](#the-arm-resource-id-is-the-volume-handle)). The MFS code is behind a flag, `--enable-microsoft-fileshares` (in Helm, `feature.enableMicrosoftFileShares`), which is off by default. With the flag off, a StorageClass that names MFS fails with a message that says how to enable the flag, and so does a call with an MFS volume handle or snapshot ID. The one exception is the node mount of a PV that sets `server`, `shareName`, and `storageAccount`, which mounts through the classic path as it did before this change. A mount that needs the handle and not those keys also fails with the message that names the flag, and the failure is counted as a failed `node_stage_volume`.

#### The ARM resource ID is the volume handle
Every CSI call after `CreateVolume` identifies the volume by one string. Kubernetes stores it in the PV as `spec.csi.volumeHandle` (the *handle*) and passes it back unchanged for delete, expand, modify, snapshot, validate, and the mount on each node. The driver keeps no state between calls, so the handle has to carry everything the driver needs to find the file share again. Kubernetes treats the string as opaque, and it uses it as the key for mounts: a node mounts a given handle once.

In classic, the handle is a `#` delimited string that `CreateVolume` builds and every later call splits again. It names a storage account and a file share, and it is not the ARM resource ID of the file share:

```
<resource-group>#<storage-account>#<share>#<vhd-name>#<pv-name>#<secret-namespace>[#<subscription-id>]
```

The `<pv-name>` segment is set only when the StorageClass fixes `shareName`. It keeps the handles of PVs that share one file share apart. `<vhd-name>` is for VHD volumes on SMB. The handle has no subscription unless the volume is in a different subscription than the cluster: the driver assumes the subscription of the cluster, and adds another one as the last segment only then. A static classic PV writes the handle by hand in the short form `<resource-group>#<storage-account>#<share>`. This works because a classic file share is identified by its storage account, and the account name is globally unique.

The handle of an MFS volume is the ARM resource ID of the file share instead. An MFS file share is identified by its resource ID, and the storage account behind it belongs to the service, not to the customer. The Azure Disk CSI driver (`disk.csi.azure.com`) makes the same choice with the resource ID of the managed disk:

```
/subscriptions/<subscription-id>/resourceGroups/<resource-group>/providers/Microsoft.FileShares/fileShares/<name>
```

An MFS snapshot ID is the resource ID of the snapshot under the file share (`<file share ID>/fileShareSnapshots/<snapshot-name>`). Snapshots are not implemented yet.

The rules that the code follows:

- **The handle is all the driver needs.** Every ARM call for the volume (read, update, delete) takes the subscription, resource group, and name from the handle. A volume can therefore be in another subscription or resource group than the cluster, and the driver uses the client for the subscription of the handle. For a new volume, the driver creates the file share in the subscription and resource group of the cluster (on AKS, the node resource group), unless the StorageClass sets `subscriptionID` or `resourceGroup`, and the handle records where it is.
- **How the driver tells MFS from classic.** A handle is MFS if it starts with `/subscriptions/` and contains `/providers/Microsoft.FileShares/`, compared without regard to case. Every other handle is classic. The check has to look at the provider because a static classic PV can also start with `/subscriptions/`, for example the resource ID of a `Microsoft.Storage` file share. So every call other than `CreateVolume` can pick the resource provider from the handle alone.
- **A static PV needs only the handle.** Expand and modify work for it too. When the PV does not set `server` and `shareName`, the node reads `hostName` and `mountName` from ARM at mount time with its own identity, so that identity needs the Reader role on the file share.
- **One canonical form.** The driver always writes the handle in the same case. When it reads a handle, it ignores case, but it rejects anything that is not exactly this shape (extra segments, spaces, another scope) with `InvalidArgument`, so that a file share has one handle.
- **The `#` suffix is reserved.** An ARM name cannot contain `#`, so a suffix after `#` is kept free for a later mode in which several volumes use folders in one file share. This release never creates a suffix and returns `InvalidArgument` for a handle that has one, in every call. The one exception is the mount of a PV that sets `server`, `shareName`, and `storageAccount`: that is how MFS file shares were mounted through the classic path before this change, and the node does not parse the handle in that case.
- **One file share for each PV.** Dynamic `CreateVolume` returns `AlreadyExists` if a file share with the requested name exists and the driver did not create it for this volume. For static PVs the driver cannot see other PVs, so each static PV must use a different file share. Two PVs with the same handle share one mount, and one `folderName`, on a node. Classic is different: it allows several PVs on one file share, and gives each PV its own handle.
- **A handle that a driver cannot parse must not look like success.** This is what Milestone 0 fixes. Classic `DeleteVolume` returned success for a handle that it could not parse, so a PVC delete left the MFS file share in Azure.

To see the handle of a volume: `kubectl get pv <name> -o jsonpath='{.spec.csi.volumeHandle}'`. The controller and node logs include the file share ID.

#### Set `storageAccount` in the volume context for backward compatibility
The classic node builds the NFS mount source, `<server>:/<storageAccount>/<shareName>`, from three keys in the volume context. An MFS file share has no storage account in its API, but its `hostName` begins with the name of the storage account behind the file share (in our tests, `fs-` followed by 17 characters, as in `fs-<id>.<zone>.file.storage.azure.net`), and `mountName` is the name of the file share on that host. So for an MFS volume, the volume context that the driver gives the node has `server` set to `hostName`, `shareName` set to `mountName`, and `storageAccount` set to the first label of `hostName`, with `protocol` and `encryptInTransit`.

- The node, `azurefile-proxy`, and the AzNFS mount helper need no MFS-specific mount code.
- A PV that mounted an MFS file share through the classic path before this change has these three keys, and it keeps working. The driver passes such a context through and does not parse the handle.
- A static PV that sets only `server` and `shareName` gets `storageAccount` from the node.

The mount source depends on the first label of `hostName` being the account name in the mount path, and the code does not check the rest of the host name. Please confirm that this form is stable.

## 2. Milestones and commits
The work is in two repositories:

| Repository | Branch | Contents |
|---|---|---|
| [`wmgries/azurefile-csi-driver`](https://github.com/wmgries/azurefile-csi-driver) | `mfs-review-1` | The driver changes (22 commits), the `DO NOT UPSTREAM` vendoring commit, and this guide |
| [`wmgries/cloud-provider-azure`](https://github.com/wmgries/cloud-provider-azure) | `mfs-azclient-review-1` | The `azclient` change (1 commit), on top of the `pkg/azclient/v0.19.0` tag, the `azclient` release that the driver uses |

The driver work is split into milestones. Each commit builds and passes the unit tests on its own, so you can review one commit at a time. Commit subjects follow the repository convention of a type prefix: `feat` for new behavior, `fix` for a bug fix, and `refactor` for a change that keeps behavior. `cloud-provider-azure` uses the same prefixes with a scope, as in `feat(azclient)`. The one exception is the `DO NOT UPSTREAM` commit. To list the driver commits in order:

```bash
git remote add upstream https://github.com/kubernetes-sigs/azurefile-csi-driver.git
git fetch upstream
git log --reverse --oneline upstream/master..HEAD
```

### Milestone 0: guard
**Why.** Classic `DeleteVolume` returns success when it cannot parse a handle. A driver without MFS support that is given an MFS handle (after a rollback, for example) would tell Kubernetes that the volume is gone and leave the file share, and its cost, in Azure. These commits make the existing classic code reject MFS IDs with `InvalidArgument` and the message "update the driver", which is right for a release that has no MFS code. In this branch, a driver that has the MFS code and the flag off says how to enable the flag instead (see Milestone 1). They have no dependency on the rest and are meant to ship first.

- fix: reject Microsoft.FileShares IDs in DeleteVolume
- fix: reject Microsoft.FileShares IDs in DeleteSnapshot
- fix: clear errors for MFS IDs in other RPCs
- fix: reject MFS content sources in CreateVolume

### Milestone 1: foundations
**What.** The pieces that the controller and the node build on. Classic behavior changes in one place, the last commit: a classic StorageClass that sets `mediaTier`, `redundancy`, or a `resourceProvider` other than `Microsoft.Storage` now fails with a clear message instead of ignoring the setting.

- feat: add the Microsoft.FileShares development gate (the flag `--enable-microsoft-fileshares` and the Helm value `feature.enableMicrosoftFileShares`, both off by default)
- refactor: add the resourceProvider interface (the seven controller RPCs that depend on the kind of storage now call an interface. The existing code is `storageResourceProvider` with unchanged bodies. The new `fileSharesResourceProvider` returns `Unimplemented` at this point. With the flag off, an MFS volume handle or snapshot ID gets an error that names the flag.)
- feat: parse and format Microsoft.FileShares handles
- *(`DO NOT UPSTREAM`: use local azclient. This is the commit that vendors the `cloud-provider-azure` change, described [below](#the-cloud-provider-azure-commit).)*
- feat: get the Microsoft.FileShares clients from the azclient factory
- feat: map Microsoft.FileShares ARM errors to gRPC status (each error gets a gRPC code and a hint on how to fix it. Throttling maps to `Unavailable`.)
- feat: parse Microsoft.FileShares StorageClass parameters
- feat: reject Microsoft.FileShares parameters that do not apply (classic parameters such as the storage account settings return an error that gives the reason and the fix)
- feat: validate resourceProvider on classic storage classes (`Microsoft.Storage` is accepted, and `mediaTier` and `redundancy` on a classic class are rejected instead of ignored)

### Milestone 2: controller
**What.** The controller RPCs for MFS, in the order a volume lives.

- feat: create or reuse a Microsoft.FileShares file share (the create-if-needed step: it reuses a file share that this volume created earlier, and fails on one that it did not create)
- feat: create Microsoft.FileShares volumes (`CreateVolume`)
- feat: delete Microsoft.FileShares volumes (`DeleteVolume`, only for file shares that have the ownership tag)
- feat: expand Microsoft.FileShares volumes (`ControllerExpandVolume`)
- refactor: extract the modify parameter parser (shared by classic and MFS)
- feat: modify Microsoft.FileShares volumes (`ControllerModifyVolume`: IOPS and throughput)
- feat: validate volume capabilities for Microsoft.FileShares (`ValidateVolumeCapabilities`)

**Run on an AKS cluster.** Dynamic create and delete with a mount in a pod (using the node commits of the next milestone), expand, and IOPS and throughput changes with a VolumeAttributesClass, including the refusal of a decrease within 24 hours of the last change. `ValidateVolumeCapabilities` is unit tested only.

### Milestone 3: node
**What.** Mounting an MFS volume.

- feat: build the node volume context for Microsoft.FileShares (turns the handle and the volume context into the keys that the classic NFS mount code reads)
- feat: use the node volume context in NodeStageVolume (a failure of this step, such as a read of the file share that fails, is counted as a failed `node_stage_volume`)
- feat: read the file share on the node for a handle-only volume (the node gets the file share from ARM with its own identity, and a 403 returns an error that names the identity and the Reader role)

**Run on an AKS cluster.** Static PVs with `server` and `shareName`, with a legacy handle, and with the handle only, including the 403 (`PermissionDenied`) and 404 errors of the handle-only read.

### The `cloud-provider-azure` commit
- feat(azclient): add Microsoft.FileShares file share and snapshot clients

The driver makes its ARM calls through `azclient`, a Go module at `pkg/azclient` in [kubernetes-sigs/cloud-provider-azure](https://github.com/kubernetes-sigs/cloud-provider-azure). The driver asks an `azclient` factory for a typed client for each resource, for example the classic file share client. This commit adds the MFS clients to `azclient`:

| Package | Operations | Resource |
|---|---|---|
| `filesharesrpclient` | `Get`, `CreateOrUpdate`, `Update`, `Delete` | `Microsoft.FileShares/fileShares` |
| `filesharesrpsnapshotclient` | `Get`, `CreateOrUpdate`, `Delete` | `Microsoft.FileShares/fileShares/fileShareSnapshots` |

- They are built on the public SDK package [`armfileshares`](https://pkg.go.dev/github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/fileshares/armfileshares) v0.1.0. The writes wait for the long-running operation to finish before they return.
- The names carry `RP` so that they do not collide with the existing `fileshareclient`, which is for file shares inside a `Microsoft.Storage` account.
- The commit also has the factory methods (`GetFileSharesRPClient`, `GetFileSharesRPClientForSub`, and the same two for snapshots), the generated mocks, and the two lines in the `Makefile` that run the scaffolding generator.
- Each package has recorded tests (live-recorded cassettes, replayed without credentials) for create, get, and delete, and for update on file shares. A test on the SDK's fake server checks that a write returns the error of a failed long-running operation, which a cassette cannot show. There is no Azure China cassette yet.

The upstream order is: merge and release the `azclient` change, move the driver to that release, then merge the driver change. Until then, the driver branch carries the `DO NOT UPSTREAM` commit that points `go.mod` at a sibling clone of `cloud-provider-azure` and vendors the result. Because the code is in `vendor/`, **you can build the driver without cloning `cloud-provider-azure`**. You need the second clone only to read or change `azclient`. To read the commit, run `git show --stat HEAD` in the `cloud-provider-azure` clone.

### Not started and not supported
- **Milestone 4: private endpoints and snapshots.** Private endpoint creation, ownership, and cleanup, and snapshot create and delete. Until then the driver rejects `networkEndpointType: privateEndpoint` with `InvalidArgument`, and restore from a snapshot and clone are not supported.
- **Milestone 5: docs, tests, and release.** Parameter docs, examples, `csi-sanity`, end-to-end tests in CI, latency measurements, and turning the flag on by default in a later release.
- **SMB and Windows nodes.** Not supported. MFS volumes are NFS only.
- **Test coverage.** The unit tests have run on Linux. The Windows and macOS node tests compile (`go vet`) but have not been run.

## 3. Run it on AKS
These steps create a small AKS cluster, build the driver from the review branch, replace the built-in Azure Files driver with your build, and mount an MFS file share in a pod.

### 3.1 Prerequisites
| Tool | Notes |
|---|---|
| [Azure CLI](https://learn.microsoft.com/cli/azure/install-azure-cli) | Needs the `fileshare` extension for `az fileshare`, which the commands below install. |
| Go 1.26 or later, `make` | `go.mod` requires Go 1.26. |
| Podman | To build the image. Rootless Podman on Linux also needs the `uidmap` and `passt` packages, which the `podman` package only recommends. |
| [Helm](https://helm.sh/docs/intro/install/) 3 and `kubectl` | `az aks install-cli` installs `kubectl` and `kubelogin` into `/usr/local/bin`, so it needs write access there. Or pass `--install-location` and `--kubelogin-install-location`. |
| An Azure subscription | You need rights to create a resource group, an AKS cluster, a container registry, and role assignments. |

The commands are for bash on Linux. We used Ubuntu on WSL.

Pick the names once, then sign in. Everything below uses these variables:

```bash
export SUB=<subscription-id>
export LOCATION=<region>             # a region that has Microsoft.FileShares
export RG=<resource-group>
export AKS=<cluster-name>
export ACR=<registry-name>           # letters and digits only, globally unique
az login
az account set --subscription $SUB
az extension add --name fileshare --upgrade --only-show-errors     # the az fileshare commands
```

### 3.2 Get the code
```bash
git clone -b mfs-review-1 https://github.com/wmgries/azurefile-csi-driver.git
```

That is all you need to build and run the driver, because `vendor/` has the `azclient` change. Clone into the Linux file system. On WSL, do not clone under `/mnt/c`: reading it is much slower, and a clone made with Windows Git can have CRLF line endings, which break the shell scripts that the image build copies.

To read or change `azclient` as well, clone `cloud-provider-azure` **next to** the driver clone. The vendoring commit points `go.mod` at `../cloud-provider-azure/pkg/azclient`, so the directory name and the location matter:

```bash
git clone -b mfs-azclient-review-1 https://github.com/wmgries/cloud-provider-azure.git
# the two clones are siblings:  ./azurefile-csi-driver  ./cloud-provider-azure
```

See [3.7](#37-change-azclient-optional) for how a change in `azclient` reaches the driver.

### 3.3 Create the registry and the cluster
```bash
az group create -n $RG -l $LOCATION -o table
az provider register -n Microsoft.Storage --wait
az provider register -n Microsoft.FileShares --wait
az provider register -n Microsoft.ContainerService --wait

# The output lists the regions where Microsoft.FileShares is available, by display name
# (for example "East US 2"). Your region must be in the list. If it is not, pick another one.
az provider show -n Microsoft.FileShares \
  --query "resourceTypes[?resourceType=='fileShares'].locations | [0]" -o tsv

az acr create -g $RG -n $ACR -l $LOCATION --sku Basic -o table
az aks create -g $RG -n $AKS -l $LOCATION --node-count 2 --generate-ssh-keys --attach-acr $ACR -o table
az aks get-credentials -g $RG -n $AKS --overwrite-existing
kubectl get nodes -o wide      # if kubectl asks for kubelogin: kubelogin convert-kubeconfig -l azurecli
```

`--attach-acr` lets the nodes pull your image from the registry. The cluster takes 5 to 15 minutes. If `az aks create` fails with `RequestDisallowedByPolicy`, a policy on the subscription blocks it, so use another subscription.

Save the node resource group, the subnet, and the identity of the nodes:

```bash
export NODE_RG=$(az aks show -g $RG -n $AKS --query nodeResourceGroup -o tsv)
export VNET=$(az network vnet list -g $NODE_RG --query "[0].name" -o tsv)
az network vnet subnet list -g $NODE_RG --vnet-name $VNET -o table     # the nodes use aks-subnet
export SUBNET=aks-subnet
export SUBNET_ID=$(az network vnet subnet show -g $NODE_RG --vnet-name $VNET -n $SUBNET --query id -o tsv)
export KUBELET_OID=$(az aks show -g $RG -n $AKS --query identityProfile.kubeletidentity.objectId -o tsv)
```

The cluster must have exactly one VNet (`az network vnet list -g $NODE_RG -o table`). The VNet of our cluster had three subnets (`aks-subnet`, `aks-virtualkubelet`, and `aks-appgateway`), and the nodes use `aks-subnet`. If your cluster differs, use the subnet that the node scale set uses.

**Service endpoint.** The default network mode for NFS is a service endpoint: the file share allows the subnet of the nodes, and the subnet needs the `Microsoft.Storage` service endpoint. The driver adds the endpoint when it creates a volume. For file shares that you create yourself, add it first. `--service-endpoints` replaces the whole list, so list the endpoints that are already there and include them:

```bash
az network vnet subnet show -g $NODE_RG --vnet-name $VNET -n $SUBNET --query "serviceEndpoints[].service" -o tsv
# If the output has no Microsoft.Storage (or Microsoft.Storage.Global), add it:
az network vnet subnet update -g $NODE_RG --vnet-name $VNET -n $SUBNET \
  --service-endpoints <existing endpoints, space separated> Microsoft.Storage -o table
```

### 3.4 Build and push the image
In the driver clone:

```bash
make azurefile          # builds _output/amd64/azurefileplugin and azurefile-proxy; the image build copies them
export TAG=dev-$(date +%Y%m%d-%H%M%S)      # use a new tag for every build: the chart pulls an image only if the node does not have the tag
export IMAGE=$ACR.azurecr.io/azurefile-csi:$TAG
```

Build and push the image with Podman. Podman's build engine rejects the `ARG BUILDPLATFORM=...` line in the Dockerfile, so build from a copy without that line. `az acr login` does not log Podman in, so log in with a token:

```bash
grep -vE '^ARG BUILDPLATFORM(=|$)' pkg/azurefileplugin/Dockerfile > /tmp/Dockerfile.podman
podman build --pull --platform=linux/amd64 --build-arg ARCH=amd64 -t $IMAGE -f /tmp/Dockerfile.podman .
az acr login -n $ACR --expose-token --query accessToken -o tsv \
  | podman login $ACR.azurecr.io -u 00000000-0000-0000-0000-000000000000 --password-stdin
podman push $IMAGE
```

`az acr login --expose-token` prints a warning that the token is an ACR refresh token. That is expected, and the login still succeeds.

The nodes are `amd64` with the default VM size. Use the matching `--platform` and `ARCH` if you pick Arm nodes.

### 3.5 Replace the built-in driver with your build
Two drivers cannot both register `file.csi.azure.com`, so turn the built-in one off first. The built-in controller runs in the part of AKS that Microsoft manages (the control plane), so only the node DaemonSet is visible in the cluster. If any pod uses an Azure Files volume, delete it first.

```bash
az aks update -g $RG -n $AKS --disable-file-driver --yes -o none     # takes a few minutes
kubectl get csidriver                                               # file.csi.azure.com is gone
```

Your build runs as the identity of the nodes (the kubelet identity). For dynamic volumes the driver creates file shares in the node resource group, so give that identity the Contributor role there. Contributor covers `Microsoft.FileShares`.

```bash
az role assignment create --assignee-object-id $KUBELET_OID --assignee-principal-type ServicePrincipal \
  --role Contributor --scope $(az group show -n $NODE_RG --query id -o tsv) -o table
```

Install the chart from the clone with the image you built and the flag on:

```bash
helm install azurefile-csi-driver ./charts/latest/azurefile-csi-driver -n kube-system \
  --set image.azurefile.repository=$ACR.azurecr.io/azurefile-csi \
  --set image.azurefile.tag=$TAG \
  --set feature.enableMicrosoftFileShares=true \
  --set controller.replicas=1 --set controller.logLevel=5 --set node.logLevel=5

kubectl -n kube-system rollout status deploy/csi-azurefile-controller --timeout=10m
kubectl -n kube-system rollout status ds/csi-azurefile-node --timeout=10m
kubectl -n kube-system get pods -l 'app in (csi-azurefile-controller,csi-azurefile-node)' \
  -o custom-columns=NAME:.metadata.name,IMAGE:'.spec.containers[?(@.name=="azurefile")].image'
```

The image column must show `$IMAGE`. The chart turns on `azurefile-proxy` and the AzNFS mount helper, which MFS mounts need because they are encrypted in transit by default. Leave them on.

For a later build, run `make azurefile`, build and push with a new tag, and then upgrade only the tag:

```bash
helm upgrade azurefile-csi-driver ./charts/latest/azurefile-csi-driver -n kube-system \
  --reset-then-reuse-values --set image.azurefile.tag=$TAG
```

Do not use `--reuse-values`. It keeps the values of the old release, so a value that a newer chart adds (such as `feature.enableMicrosoftFileShares`) is missing, and the driver pods fail to start with a flag parse error.

### 3.6 Try it
**Dynamic volume.** The driver creates a file share named `pvcn-<uuid>` in the node resource group, with the size, IOPS, and throughput that you ask for (the minimums are 32 GiB, 3,000 IOPS, and 100 MiB/s). Volume expansion and VolumeAttributesClass need `allowVolumeExpansion: true` and Kubernetes 1.34 or later for the VolumeAttributesClass.

```yaml
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: mfs-nfs
provisioner: file.csi.azure.com
allowVolumeExpansion: true
parameters:
  resourceProvider: Microsoft.FileShares
  mediaTier: SSD
  redundancy: Local
  protocol: nfs
  provisionedIOPS: "3000"
  provisionedBandwidth: "100"
  rootSquashType: NoRootSquash
reclaimPolicy: Delete
volumeBindingMode: Immediate
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: data
spec:
  accessModes: [ReadWriteMany]
  storageClassName: mfs-nfs
  resources:
    requests:
      storage: 32Gi
---
apiVersion: v1
kind: Pod
metadata:
  name: app
spec:
  containers:
    - name: app
      image: mcr.microsoft.com/mirror/docker/library/nginx:1.23
      command: ["sleep", "7200"]
      volumeMounts:
        - name: data
          mountPath: /mnt/data
  volumes:
    - name: data
      persistentVolumeClaim:
        claimName: data
```

```bash
kubectl apply -f mfs-dynamic.yaml
kubectl wait pod/app --for=condition=Ready --timeout=5m
kubectl exec app -- sh -c 'echo hello > /mnt/data/test.txt && cat /mnt/data/test.txt'
az fileshare list -g $NODE_RG -o table          # the pvcn-<uuid> file share
kubectl get pv -o jsonpath='{.items[0].spec.csi.volumeHandle}'   # the ARM resource ID of the file share
```

**Expand and modify.**

```bash
kubectl patch pvc data --type merge -p '{"spec":{"resources":{"requests":{"storage":"64Gi"}}}}'

cat <<'EOF' | kubectl apply -f -
apiVersion: storage.k8s.io/v1
kind: VolumeAttributesClass
metadata:
  name: files-gold
driverName: file.csi.azure.com
parameters:
  provisionedIOPS: "4000"
  provisionedBandwidth: "150"
EOF
kubectl patch pvc data --type merge -p '{"spec":{"volumeAttributesClassName":"files-gold"}}'
```

The two patches in a row can make the resizer report a `VolumeResizeFailed` warning ("the object has been modified"). It is a conflict between the two updates. The resizer retries within a second, and the resize and the modify both succeed.

The service refuses a decrease of IOPS or throughput until 24 hours after the last change of that value. The driver returns `FailedPrecondition`, and the message ends with the time at which the decrease is allowed ("Try again after <UTC time>."). `kubectl describe pvc data` shows it as a `VolumeModifyFailed` event.

**Static volume, handle only.** Create a file share yourself (here in the node resource group, where the nodes already have Contributor), and write a PV that has only the handle. The node reads the host name and the mount name from ARM when it mounts.

```bash
az fileshare create -g $NODE_RG -n my-static-share -l $LOCATION \
  --mount-name my-static-share --media-tier SSD --redundancy Local --protocol NFS \
  --provisioned-storage-gib 32 --provisioned-iops 3000 --provisioned-throughput-mib 100 \
  --root-squash NoRootSquash --encryption-in-transit Enabled \
  --public-network-access Enabled --allowed-subnets "$SUBNET_ID" -o none
sleep 120      # wait for the network rules to take effect before a pod mounts the file share
az fileshare show -g $NODE_RG -n my-static-share --query "id" -o tsv      # the volume handle
az fileshare show -g $NODE_RG -n my-static-share --query "properties.{host:hostName, mount:mountName}" -o json
```

```yaml
apiVersion: v1
kind: PersistentVolume
metadata:
  name: pv-static
spec:
  capacity:
    storage: 32Gi
  accessModes: [ReadWriteMany]
  persistentVolumeReclaimPolicy: Retain
  storageClassName: ""
  csi:
    driver: file.csi.azure.com
    volumeHandle: /subscriptions/<subscription-id>/resourceGroups/<node-resource-group>/providers/Microsoft.FileShares/fileShares/my-static-share
    volumeAttributes:
      protocol: nfs
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: data-static
spec:
  accessModes: [ReadWriteMany]
  storageClassName: ""
  volumeName: pv-static
  resources:
    requests:
      storage: 32Gi
---
apiVersion: v1
kind: Pod
metadata:
  name: app-static
spec:
  containers:
    - name: app
      image: mcr.microsoft.com/mirror/docker/library/nginx:1.23
      command: ["sleep", "7200"]
      volumeMounts:
        - name: data
          mountPath: /mnt/data
  volumes:
    - name: data
      persistentVolumeClaim:
        claimName: data-static
```

Replace the placeholders in `volumeHandle` with the ID that `az fileshare show` printed, save the file as `mfs-static.yaml`, and mount it:

```bash
kubectl apply -f mfs-static.yaml
kubectl wait pod/app-static --for=condition=Ready --timeout=5m
kubectl exec app-static -- sh -c 'echo hello > /mnt/data/test.txt && cat /mnt/data/test.txt'
```

A static PV has three forms:

- **Handle only** (above). The node makes one ARM read, so the identity of the node needs the Reader role (or `Microsoft.FileShares/fileShares/read`) on the file share or its resource group. In the node resource group, Contributor already covers it.
- **Handle with `server` and `shareName`** (set them to `hostName` and `mountName` from the second command). The node makes no ARM call.
- **A handle with a `#` suffix and `server`, `shareName`, and `storageAccount`.** This is the form that mounted MFS file shares through the classic path before this change. It still works, and the driver does not parse the handle.

To test the error path, put the file share in another resource group where the nodes have no role. The mount fails with `PermissionDenied`, and the event names the identity and the Reader role.

### 3.7 Change azclient (optional)
The driver gets the MFS clients from `vendor/sigs.k8s.io/cloud-provider-azure/pkg/azclient`. To change them, edit the `cloud-provider-azure` clone that sits next to the driver clone, and then, in the driver clone:

```bash
go mod vendor          # copies ../cloud-provider-azure/pkg/azclient into vendor/ (the go.mod replace points there)
make azurefile         # then build, push, and upgrade as in 3.4 and 3.5
```

To run the tests of the two new packages, in `cloud-provider-azure/pkg/azclient`:

```bash
go test ./filesharesrpclient/ ./filesharesrpsnapshotclient/ -count=1
```

They replay the recorded cassettes and need no Azure credentials. To record again, delete `testdata/AZURECLOUD.yaml` in the package and run the same command signed in with `az login`, with `AZURE_SUBSCRIPTION_ID` and `AZURE_TENANT_ID` set. The suite creates a temporary resource group and deletes it at the end. Check the new cassette for names and IDs before you commit it.

To run the driver unit tests, in the driver clone: `go test ./pkg/azurefile/ -count=1 -timeout=30m` (about 8 minutes).

### 3.8 Logs, behavior to know, and clean up
```bash
kubectl logs -n kube-system deploy/csi-azurefile-controller -c azurefile -f
kubectl logs -n kube-system -l app=csi-azurefile-node -c azurefile --tail=200 --prefix
```

The controller log has each ARM step with the file share resource ID. The node log has the mount source. Events on the PVC show the errors that the driver returns.

Behavior worth knowing:

- **A new role can take a long time to apply.** After you assign a role to the identity of the nodes, ARM can return 403 for minutes, in our tests more than 20 minutes at times, and it can flip back to 403 for a short time after the first success. This is ARM and Microsoft Entra propagation. It is the same for `Microsoft.Storage`. The kubelet retries the mount, so the pod starts on its own when the role takes effect.
- **A file share that the driver did not create is not deleted.** `DeleteVolume` returns `FailedPrecondition` for a file share without the ownership tag, such as the file share of a static PV, and the PV stays until you delete the file share or set the reclaim policy to `Retain`. Classic deletes the file share that the handle names, with no check.
- **Names.** Dynamic file shares are named `pvcn-<uuid>`. The ownership tag has the volume name (`pvc-<uuid>`).
- **Errors.** ARM errors map to gRPC codes, and most carry a hint on how to fix them: 403 is `PermissionDenied`, 404 is `NotFound` (a delete treats it as success), throttling is `Unavailable`, a bad argument or a region without `Microsoft.FileShares` is `InvalidArgument`, the limit on file shares is `ResourceExhausted`, a provider that is not registered, a delete that a private endpoint blocks, and a refused decrease are `FailedPrecondition`, and anything else is `Internal`.

Clean up. Delete the PVCs **before** you uninstall the driver, because the driver deletes the file share when a PVC with reclaim policy `Delete` goes away. File shares of `Retain` volumes and of static PVs stay until you delete them.

```bash
kubectl delete pod app app-static && kubectl delete pvc data data-static     # the pvcn-<uuid> file share is deleted
kubectl delete pv pv-static
kubectl delete storageclass mfs-nfs
kubectl delete volumeattributesclass files-gold
az fileshare delete -g $NODE_RG -n my-static-share --yes
az fileshare list -g $NODE_RG -o table                      # nothing of yours is left

# Go back to the built-in driver:
helm uninstall azurefile-csi-driver -n kube-system
az aks update -g $RG -n $AKS --enable-file-driver

# Or remove everything:
az group delete -n $RG --yes --no-wait
```

Do not roll back to a driver build that has no MFS guard (Milestone 0) while MFS volumes exist. Such a build returns success from `DeleteVolume` for an MFS handle, so a PVC delete would leave the file share in Azure.
