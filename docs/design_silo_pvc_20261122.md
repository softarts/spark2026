# **Silo PVC 存储架构与数据持久化总结**

> 更新记录：
> - 2026-11-22 初版：PVC / PV / StorageClass 配置与数据保留分析。
> - 2026-11-24 补充：完整链路图、每层映射表、kubelet bind mount 的证据、
>   Pod volume 与 Docker volume 的区别、OpenShift 对照。更正了初版中
>   "Docker named volume" 的说法，实际是**匿名 volume**。

## **1. 总体结论**

当前项目中的 Silo 使用 Kubernetes PVC 持久化数据。PVC 通过 Rancher Local Path Provisioner 动态创建 PV，实际数据存储在 Docker Desktop Kubernetes Node 的本地目录中。

**Silo 数据既不在 Pod 容器的可写层里，也不在 Mac 的普通目录里。它存放在 Docker Desktop Node 容器挂载的一个匿名 Docker volume 中，这个 volume 又位于 Docker Desktop 虚拟磁盘 Docker.raw 里。**

因此，普通重启 Mac Studio、Docker Desktop 或 Node，按当前存储结构预期不会丢失数据。但如果删除底层 Docker volume、重置 Docker Desktop，或者误删 PVC 并触发存储回收，则存在数据丢失风险。

## **2. 存储链路图**

从 Mac 物理磁盘到 Silo 进程看到的 `/data`，一共经过六层：

```
┌──────────────────────────────────────────────────────────────────────┐
│ ① Mac Studio APFS 磁盘                                                │
│   ~/Library/Containers/com.docker.docker/Data/vms/0/data/Docker.raw  │
│   (稀疏文件：逻辑 460G，实际占用约 29G)                                 │
└───────────────┬──────────────────────────────────────────────────────┘
                │ Docker Desktop 把它作为虚拟磁盘挂给 Linux VM
┌───────────────▼──────────────────────────────────────────────────────┐
│ ② Docker Desktop Linux VM                                            │
│   /dev/vda1 (ext4, 453G)  →  Docker 数据根 /var/lib/docker            │
└───────────────┬──────────────────────────────────────────────────────┘
                │ Docker Engine 管理的匿名 volume
┌───────────────▼──────────────────────────────────────────────────────┐
│ ③ Docker 匿名 volume 846388d5…                                        │
│   /var/lib/docker/volumes/846388d5…/_data                            │
└───────────────┬──────────────────────────────────────────────────────┘
                │ 挂载到 Node 容器的 /var
┌───────────────▼──────────────────────────────────────────────────────┐
│ ④ Kubernetes Node = Docker 容器 desktop-control-plane (kindest/node)  │
│   /var/lib/etcd、/var/lib/containerd、/var/lib/kubelet                 │
│   /var/local-path-provisioner/   ← local-path 的 PV 根目录            │
└───────────────┬──────────────────────────────────────────────────────┘
                │ local-path-provisioner 为每个 PVC 建一个子目录
┌───────────────▼──────────────────────────────────────────────────────┐
│ ⑤ PV pvc-3bd6717b-…  (hostPath)                                       │
│   /var/local-path-provisioner/pvc-3bd6717b-…_spark-lab_silo-data     │
│   ↑ 由 PVC spark-lab/silo-data 绑定                                   │
└───────────────┬──────────────────────────────────────────────────────┘
                │ kubelet → containerd → runc：bind mount
┌───────────────▼──────────────────────────────────────────────────────┐
│ ⑥ Silo Pod 容器内 /data                                               │
│   silo server /data  →  .minio.sys/、spark-data/                      │
└──────────────────────────────────────────────────────────────────────┘
```

一句话：**Silo `/data` → PV hostPath 目录 → Node 的 `/var` → 匿名 Docker volume → VM 的 `/dev/vda1` → Docker.raw → Mac 磁盘。**

## **3. 每层映射表**

| 层 | 是什么 | 谁创建的 | 在哪里声明 / 配置 | 查看命令 |
| --- | --- | --- | --- | --- |
| ① Docker.raw | Mac 上的一个稀疏文件，充当 VM 磁盘 | Docker Desktop 安装/首次启动时创建（文件生成于 2026-10-28，早于本项目） | Docker Desktop → Settings → Resources → Disk image location | `ls -lhs ~/Library/Containers/com.docker.docker/Data/vms/0/data/Docker.raw` |
| ② VM 磁盘 | VM 内的 `/dev/vda1`，ext4，存放 Docker 数据根 | Docker Desktop | Docker Desktop 内部，用户不直接配置 | `docker run --rm --privileged --pid=host alpine nsenter -t 1 -m -- df -h /var/lib/docker` |
| ③ 匿名 volume | `846388d5…`，label `com.docker.volume.anonymous` | Docker Desktop 在启用 Kubernetes 时创建（2026-11-20T14:08:58Z，比 Node 容器晚 1 秒） | Docker Desktop 内部的 kind 配置；不是本项目创建的 | `docker volume inspect 846388d5…` |
| ④ Node 容器 | `desktop-control-plane`，镜像 `kindest/node:v1.36.1`，privileged，运行 kubelet / containerd / etcd / apiserver | Docker Desktop（kind 模式），2026-11-20T14:08:57Z | Docker Desktop → Settings → Kubernetes | `docker inspect desktop-control-plane --format '{{json .Mounts}}'`；`kubectl get nodes -o wide` |
| ⑤a StorageClass | `standard`（默认），provisioner `rancher.io/local-path`，`WaitForFirstConsumer` | Docker Desktop kind 自带 | ConfigMap `local-path-storage/local-path-config`（`nodePathMap` 根目录 `/var/local-path-provisioner`） | `kubectl get sc standard -o yaml`；`kubectl -n local-path-storage get cm local-path-config -o yaml` |
| ⑤b PVC | `spark-lab/silo-data`，5Gi，RWO | 本项目 | `k8s/30-silo.yaml` 第 4–14 行 | `kubectl -n spark-lab get pvc silo-data -o yaml` |
| ⑤c PV + 节点目录 | PV `pvc-3bd6717b-…`，hostPath 目录 `…_spark-lab_silo-data` | local-path-provisioner 动态创建 | 由 StorageClass + ConfigMap 决定，不在本项目文件里 | `kubectl get pv pvc-3bd6717b-962e-48dd-beca-472f6d778e72 -o yaml` |
| ⑥ Pod 挂载 | 容器内 `/data` | kubelet 在 Pod 启动时 bind mount | `k8s/30-silo.yaml`：`volumes` 第 72–75 行、`volumeMounts` 第 63–65 行、`args` 第 41 行 | `docker exec desktop-control-plane crictl inspect <容器ID>` |

## **4. 概念澄清**

### **4.1 desktop-control-plane 是什么**

它是 Kubernetes 集群里唯一的节点名（`kubectl get nodes`），同时也是一个 Docker 容器的名字。Docker Desktop 的 kind 模式用 "容器当节点"：

- 镜像 `kindest/node:v1.36.1`，label `io.x-k8s.kind.cluster=desktop`、`io.x-k8s.kind.role=control-plane`。
- 容器里运行 kubelet、containerd、etcd、kube-apiserver，Node IP 是 `172.19.0.5`。
- 它是 privileged 容器，被 Docker Desktop 隐藏，`docker ps -a` 看不到，但 `docker inspect` / `docker exec` 可以用。
- 所有 Pod 实际是这个 Node 容器里 containerd 启动的"容器中的容器"。

### **4.2 三种 "volume" 不是一回事**

| 名称 | 所属层 | 作用 | 本项目例子 |
| --- | --- | --- | --- |
| Docker volume | Docker Engine（层③） | 给 Docker 容器提供独立于容器可写层的存储 | `846388d5…` 挂到 Node 的 `/var` |
| Kubernetes Pod volume | Pod spec 的 `spec.volumes` | 给 Pod 里的容器提供目录，类型很多 | Silo 的 `data`（PVC 类型） |
| PV / PVC | Kubernetes 存储 API | PVC 是"我要 5Gi"的申请，PV 是实际分配的存储 | `silo-data` ↔ `pvc-3bd6717b-…` |

Pod volume 的常见类型：

- `emptyDir`：Pod 生命周期内的临时目录，Pod 删除即消失。
- `configMap` / `secret`：把配置或密钥以文件形式放进容器。
- `projected`：把多种来源合并成一个目录。每个 Pod 默认带的 ServiceAccount token（`/var/run/secrets/kubernetes.io/serviceaccount`）就是 projected volume。
- `persistentVolumeClaim`：引用 PVC，用来保存需要跨 Pod 重启保留的数据。
- `hostPath`：直接挂节点目录。用户 namespace 的 Pod Security baseline 禁止它。

**Pod volume 不是必须的。** 无状态的 Pod 不需要 PVC。本项目里：

- History Server 的 Pod 一个 volume 都没有（`automountServiceAccountToken: false`，事件日志从 Silo 读）。
- Portal 只有两个 configMap volume（`html`、`nginx-templates`）和自动注入的 SA token（`kube-api-access-*`，projected 类型）。
- Silo 除了 `data`（PVC）外，也有自动注入的 `kube-api-access-*`。

只有 Silo、Hub 数据库和每个用户的家目录需要 PVC。

### **4.3 匿名 volume 846388d5… 的来历**

- label 是 `com.docker.volume.anonymous`，没有人为起名，所以是**匿名 volume**，不是 named volume。
- 创建时间 2026-11-20T14:08:58Z，Node 容器创建于 14:08:57，所以它是 Docker Desktop 启用 Kubernetes 时和 Node 一起创建的。
- 它挂在 Node 的 `/var`，里面有 etcd 数据（`/var/lib/etcd`，约 466M）、containerd 镜像和容器层、kubelet 状态、所有 local-path PV。**整个集群的状态都在这个 volume 里。**
- 另有一个匿名 volume `e7acf223…`（创建于 14:09:18Z），当前没有挂到 Node 容器上，用途未确认，不在 Silo 链路中。

### **4.4 Docker.raw 是不是 Node 的本地硬盘**

基本可以这样理解，但中间隔了两层：

```
Docker.raw (Mac 文件) → VM 的 /dev/vda1 → /var/lib/docker/volumes/846388d5…/_data → Node 的 /var
```

Node 容器认为自己的 `/var` 是一块本地 ext4 盘（`df` 显示来自 `/dev/vda1`）。local-path-provisioner 正是把这块"本地盘"上的目录分给 PVC。所以 Docker.raw 被删或重置，Node 的"本地盘"就没了。

## **5. Silo 用哪个卷：声明在哪里**

Silo 对存储的声明全部在 `k8s/30-silo.yaml`：

```yaml
# 第 4–14 行：申请存储
kind: PersistentVolumeClaim
metadata:
  name: silo-data
  namespace: spark-lab
spec:
  accessModes: ["ReadWriteOnce"]
  storageClassName: standard     # 指向 local-path-provisioner
  resources:
    requests:
      storage: 5Gi

# Deployment 内
args: ["server", "/data", "--console-address", ":9001"]   # 第 41 行：Silo 把 /data 当数据目录
volumeMounts:                                              # 第 63–65 行
  - name: data
    mountPath: /data
volumes:                                                   # 第 72–75 行
  - name: data
    persistentVolumeClaim:
      claimName: silo-data
```

项目文件只声明到 PVC 为止。具体落到节点哪个目录，由 StorageClass `standard` 和 ConfigMap `local-path-config` 决定，本项目没有改动它们。

### **5.1 StorageClass 和 ConfigMap 在哪里**

它们不是本项目的文件，而是 Docker Desktop 建集群时创建的 Kubernetes 对象：

| 对象 | 源文件 | 谁、何时应用 | 现在存放在哪里 |
| --- | --- | --- | --- |
| StorageClass `standard`（默认） | Node 镜像里的 `/kind/manifests/default-storage.yaml` | kind 建集群时 `kubectl apply`，2026-11-20T14:09:05Z（`managedFields` 的 manager 是 `kubectl-client-side-apply`） | etcd 键 `/registry/storageclasses/standard` |
| ConfigMap `local-path-storage/local-path-config` | 同一个文件 | 同上，14:09:05Z | etcd 键 `/registry/configmaps/local-path-storage/local-path-config` |
| Deployment `local-path-storage/local-path-provisioner` | 同一个文件 | 同上 | etcd；Pod 运行在本节点 |
| StorageClass `hostpath`（非默认，也是 `rancher.io/local-path`） | Docker Desktop 额外创建 | 14:09:16Z | etcd；本项目不使用 |

etcd 的数据目录是 Node 的 `/var/lib/etcd`，也在匿名 volume `846388d5…` 里。所以这些配置和 Silo 数据在同一个 volume 中。

查看方式：

```bash
# 源文件（kind 自带）
docker exec desktop-control-plane cat /kind/manifests/default-storage.yaml

# 集群里的生效版本
kubectl get sc standard -o yaml
kubectl -n local-path-storage get cm local-path-config -o jsonpath='{.data.config\.json}'

# etcd 里的键
kubectl -n kube-system exec etcd-desktop-control-plane -- etcdctl \
  --endpoints=https://127.0.0.1:2379 --cacert=/etc/kubernetes/pki/etcd/ca.crt \
  --cert=/etc/kubernetes/pki/etcd/server.crt --key=/etc/kubernetes/pki/etcd/server.key \
  get --prefix --keys-only /registry/storageclasses/
```

### **5.1a 谁创建了什么，目录是怎么关联到 Silo 的**

最底层的存储是在 Docker Desktop 图形界面里打开 Kubernetes 开关时，由 Docker Desktop 自动建好的，不在项目代码里。Docker Desktop 的日志记录了全过程：

```
# ~/Library/Containers/com.docker.docker/Data/log/host/com.docker.backend.log.20261120-223739.162
14:08:37Z  Docker-Desktop/4.97.0 (Mac; arm64; GUI) POST /app/settings/gui
           {"settings":{"kubernetes.enabled":true,"kubernetes.mode":"kind","kubernetes.nodesCount":1,...}}
# ~/Library/Containers/com.docker.docker/Data/log/host/kind.log
14:08:57Z  Creating cluster "desktop" ...
14:08:58Z  ✓ Preparing nodes        ← Node 容器 desktop-control-plane 和匿名 volume 846388d5… 在这一步创建
14:09:05Z  ✓ Starting control-plane
14:09:05Z  ✓ Installing StorageClass ← /kind/manifests/default-storage.yaml
```

请求来自 `GUI` 客户端，说明是在 Settings → Kubernetes 里点的开关，不是命令行。`docker desktop kubernetes` 命令只有 `images`、`reset-cluster`、`status` 三个子命令，不能开启 Kubernetes。项目脚本也不创建集群：`scripts/common.sh` 第 36 行在连不上集群时报错，提示去 Docker Desktop > Settings > Kubernetes 开启。

所以创建顺序是：

| 顺序 | 时间 | 创建了什么 | 由谁触发 |
| --- | --- | --- | --- |
| 1 | 2026-10-28 | Docker.raw | 安装 Docker Desktop |
| 2 | 2026-11-20 14:08:37Z | 打开 Kubernetes 开关 | 在 Docker Desktop 图形界面操作 |
| 3 | 14:08:57–14:09:16Z | Node 容器、匿名 volume `846388d5…`（此时里面还没有 `local-path-provisioner/pvc-…` 目录）、StorageClass、provisioner | Docker Desktop 的 kind，自动完成 |
| 4 | 14:16:33Z | PVC `silo-data` | `kubectl apply -f k8s/30-silo.yaml` |
| 5 | 14:16:35Z | PV 和 volume 里的子目录 `local-path-provisioner/pvc-3bd6717b-…_spark-lab_silo-data` | local-path-provisioner 自动完成 |

volume 本身是集群的"硬盘"，开 Kubernetes 时就有了；`pvc-3bd6717b-…` 这个子目录是 PVC 出现后才在这块"硬盘"上建的。

| 对象 | 创建者（`managedFields` 记录） | 时间 |
| --- | --- | --- |
| 集群、Node、StorageClass、local-path-provisioner | Docker Desktop（kind） | 2026-11-20T14:08:57Z–14:09:16Z |
| PVC `spark-lab/silo-data` | `kubectl-client-side-apply`，即有人执行了 `kubectl apply -f k8s/30-silo.yaml`；现在由 `startcluster.sh` 第 92–94 行每次启动时重新 apply（已存在则不变） | 14:16:33Z |
| PV `pvc-3bd6717b-…` 和节点目录 | `local-path-provisioner` | 14:16:35Z |
| PVC 与 PV 的绑定 | `kube-controller-manager`（PV controller） | 14:16:35Z |

Kubernetes 只记录用的是哪个工具（kubectl），不记录是人还是 AI 执行的。线索来自 `~/.zsh_history` 第 213–236 行：

```
git clone https://github.com/softarts/spark2026.git
cd spark2026
kubectl config use-context docker-desktop
docker build --platform linux/arm64 -t spark-lab-runtime:0.2.0 -f images/Dockerfile .
kubectl apply -f k8s/00-namespace.yaml
kubectl apply -f k8s/10-spark-rbac.yaml
kubectl --namespace spark-lab create secret generic silo-root-credentials ...   # 第一次引号没闭合，又重输了一次
kubectl apply -f k8s/30-silo.yaml                                               # ← 第 235 行，创建了 PVC silo-data
kubectl apply -f k8s/20-client-driver-service.yaml
helm upgrade --install jupyterhub ...
```

- 这些命令与初始提交的 README（`git show 63b0f93:README.md` 第 114–142 行"部署步骤"）逐条对应，第 133 行就是 `kubectl apply -f k8s/30-silo.yaml`。
- 中间有没闭合的引号、单独一行的数字、重输的命令，像是人在终端里手动粘贴。
- 但这不是确证：这份 history 没有时间戳（没开 `EXTENDED_HISTORY`），而且 Kiro 执行的命令也会写进同一个文件，所以无法精确对应到 14:16:33Z。
- 初始提交里 `30-silo.yaml` 的 `storageClassName` 还是占位符 `REPLACE_STORAGE_CLASS`，PVC 却以 `standard` 创建，说明 apply 前文件被改过。谁改的查不到：shell history 里没有编辑命令，Kiro 编辑器对这个文件的历史从 2026-11-21 才开始。

结论：PVC 最初是按 README 的部署步骤手动 `kubectl apply -f k8s/30-silo.yaml` 创建的（很可能是你本人在终端里执行的）；2026-11-23 起改由 `startcluster.sh` 第 92–94 行在每次启动时 apply。

没有任何文件直接写"把这个目录挂到 Silo"。目录和 Silo 是通过三个字段一环扣一环连起来的：

```
Deployment silo（k8s/30-silo.yaml，项目写的）
  spec.template.spec.volumes[data].persistentVolumeClaim.claimName = silo-data
      │
      ▼
PVC spark-lab/silo-data（k8s/30-silo.yaml，项目写的）
  spec.volumeName = pvc-3bd6717b-962e-48dd-beca-472f6d778e72        ← PV controller 绑定时写入
      │
      ▼
PV pvc-3bd6717b-…（local-path-provisioner 自动创建）
  spec.claimRef   = spark-lab/silo-data (uid 3bd6717b-…)             ← 反向指回 PVC
  spec.hostPath.path = /var/local-path-provisioner/pvc-3bd6717b-…_spark-lab_silo-data
      │
      ▼  kubelet 在 Pod 启动时按这条链解析，bind mount 到容器的 /data
```

**为什么 `silo-data` 绑定的是 `pvc-3bd6717b-…`，而不是别的 PV？** 因为这个 PV 就是专门为它创建的，名字来自它自己的 UID，不存在"从一堆 PV 里挑一个"：

1. 14:16:33Z，`kubectl apply` 创建 PVC。API server 给每个新对象分配一个随机 UID，这次是 `3bd6717b-962e-48dd-beca-472f6d778e72`。PVC 状态为 `Pending`。
2. StorageClass 是 `WaitForFirstConsumer`，所以 PV 要等 Pod 调度后才创建。调度器把 Silo Pod 放到 `desktop-control-plane`，并在 PVC 上写注解 `volume.kubernetes.io/selected-node: desktop-control-plane`（`managedFields` 中 `kube-scheduler` 14:16:33Z）。
3. local-path-provisioner 看到这个 PVC，按固定规则命名 PV：`pvc-` + PVC 的 UID，即 `pvc-3bd6717b-…`。创建 PV 时就把 `spec.claimRef` 设为 `spark-lab/silo-data`，**连同 UID 一起**。这是动态供给的通用做法，不是 local-path 特有的。
4. PV controller（`kube-controller-manager`）看到一个 `claimRef` 已经指向某个 PVC 的 PV，就只把它绑给这个 PVC：在 PVC 上写入 `spec.volumeName = pvc-3bd6717b-…`，加注解 `pv.kubernetes.io/bind-completed: yes`（14:16:35Z）。

`claimRef` 里带 UID 的作用：如果 PVC 被删除后又用同一个名字重建，新 PVC 的 UID 不同，旧 PV 不会绑给它。新 PVC 会得到一个新 PV 和一个新的空目录。换句话说，**数据跟着 PVC 的 UID 走，不是跟着名字走**；`./stopcluster.sh --purge` 之后再启动，`silo-data` 会是一个全新的空目录。

集群里 4 个 PVC 都符合这条规则：

| PVC | UID | 绑定的 PV |
| --- | --- | --- |
| `spark-lab/silo-data` | `3bd6717b-962e-48dd-beca-472f6d778e72` | `pvc-3bd6717b-962e-48dd-beca-472f6d778e72` |
| `spark-lab/hub-db-dir` | `75f709d5-d719-4070-be88-39750cbea351` | `pvc-75f709d5-d719-4070-be88-39750cbea351` |
| `user-spark/claim-spark` | `4e9a0415-4c2a-46dd-93b0-f216c3001422` | `pvc-4e9a0415-4c2a-46dd-93b0-f216c3001422` |
| `user-zhourui/claim-zhourui` | `5fccbc68-4c90-43a0-9ec9-aabb7a356c40` | `pvc-5fccbc68-4c90-43a0-9ec9-aabb7a356c40` |

另一种方式是**静态供给**：管理员先手工建好一批 PV，PVC 创建后由 PV controller 在没被占用的 PV 中按 StorageClass、容量、访问模式挑一个最合适的。那种情况下才存在"为什么选了这个 PV"的问题。本项目没有手工建 PV，全部是动态供给。

```bash
kubectl -n spark-lab get pvc silo-data -o jsonpath='{.metadata.uid} {.spec.volumeName}{"\n"}'
kubectl get pv pvc-3bd6717b-962e-48dd-beca-472f6d778e72 -o jsonpath='{.spec.claimRef.uid}{"\n"}'
kubectl -n spark-lab get pvc silo-data \
  -o jsonpath='{range .metadata.managedFields[*]}{.manager} {.time}{"\n"}{end}'
```

```bash
kubectl -n spark-lab get deploy silo -o jsonpath='{.spec.template.spec.volumes}'
kubectl -n spark-lab get pvc silo-data -o jsonpath='{.spec.volumeName}'
kubectl get pv pvc-3bd6717b-962e-48dd-beca-472f6d778e72 \
  -o jsonpath='{.spec.claimRef.namespace}/{.spec.claimRef.name} {.spec.hostPath.path}'
```

### **5.2 Silo 的 /data 在"本地"的哪里**

Mac 的文件系统里**没有**一个可以直接打开的目录对应 Silo 的 `/data`，数据在 Docker.raw 这个磁盘镜像文件内部。同一个目录在各层的路径：

| 视角 | 路径 | 怎么进去 |
| --- | --- | --- |
| Silo 容器 | `/data` | `kubectl -n spark-lab exec deploy/silo -- ls -la /data` |
| Node 容器 | `/var/local-path-provisioner/pvc-3bd6717b-962e-48dd-beca-472f6d778e72_spark-lab_silo-data` | `docker exec desktop-control-plane ls -la <路径>` |
| Docker Desktop VM | `/var/lib/docker/volumes/846388d5f383d4a95231edc90baa994fd523f0410f0edbd60ca039284e680ed0/_data/local-path-provisioner/pvc-3bd6717b-…_spark-lab_silo-data` | `docker run --rm --privileged --pid=host alpine nsenter -t 1 -m -- ls -la <路径>` |
| Mac | `~/Library/Containers/com.docker.docker/Data/vms/0/data/Docker.raw`（整个 VM 磁盘，ext4 格式，macOS 不能直接挂载） | 不能直接浏览 |

三个视角下 inode 都是 181408，是同一个目录。

即使进入这个目录，看到的也是 Silo 的磁盘格式（每个对象一个目录加 `xl.meta`），不是原始文件。要在 Mac 上拿到可以打开的文件，用 `scripts/silo-export.sh`，它通过 Silo 的 S3 接口导出逻辑对象到 `data/silo-export/`。

## **6. 从 PVC 到 /data 的完整过程**

### **6.1 PV 的创建（只发生一次，2026-11-20T14:16:33Z）**

1. `kubectl apply -f k8s/30-silo.yaml` 创建 PVC。StorageClass 是 `WaitForFirstConsumer`，所以 PVC 先保持 `Pending`。
2. Silo Pod 被调度到 `desktop-control-plane`，调度器在 PVC 上写入选中的节点。
3. local-path-provisioner 看到这个 PVC，启动 helper Pod（镜像 `kindest/local-path-helper`），执行 ConfigMap 中的 setup 脚本：
   ```
   mkdir -m 0777 -p "$VOL_DIR"
   ```
4. provisioner 创建 PV：`hostPath` 指向该目录，`nodeAffinity` 锁定到 `desktop-control-plane`。
5. PV controller 把 PVC 和 PV 绑定，PVC 变成 `Bound`。

命名规则：

```
PV 名称   = pvc-<PVC 的 UID>                       → pvc-3bd6717b-962e-48dd-beca-472f6d778e72
目录名称  = <PV 名称>_<namespace>_<PVC 名称>         → pvc-3bd6717b-…_spark-lab_silo-data
```

用 `kubectl -n spark-lab get pvc silo-data -o jsonpath='{.metadata.uid}'` 可以验证 UID 一致。

### **6.2 bind mount（每次 Pod 启动都发生）**

bind mount 不在项目文件里，由 Node 容器内的 kubelet 完成：

1. kubelet 读 Pod spec，`volumes.data` → PVC `silo-data` → PV `pvc-3bd6717b-…` → `hostPath.path`。
2. hostPath 类型的卷不需要额外挂载设备，kubelet 直接把节点路径作为 mount 写进 CRI `CreateContainer` 请求（`host_path` → `container_path: /data`）。
3. containerd 把它转换成 OCI spec 里的 `bind` mount，runc 在容器的 mount namespace 里执行 mount。

证据一：CRI 层看到的 mount

```
docker exec desktop-control-plane crictl ps --name silo -q          # 取容器 ID
docker exec desktop-control-plane crictl inspect <容器ID> | grep -A3 '"/data"'
# host_path: /var/local-path-provisioner/pvc-3bd6717b-…_spark-lab_silo-data
# container_path: /data
```

证据二：容器进程的 mountinfo（Silo 进程在 Node 内的 pid 为 2483，重启后会变）

```
docker exec desktop-control-plane sh -c 'grep " /data " /proc/<pid>/mountinfo'
# /docker/volumes/846388d5…/_data/local-path-provisioner/pvc-3bd…_silo-data /data rw ...
```

这一行把层③（匿名 volume）、层⑤（PV 目录）和层⑥（`/data`）串在一起。

证据三：inode 相同，说明是同一个目录

```
kubectl -n spark-lab exec deploy/silo -- stat -c %i /data                                   # 181408
docker exec desktop-control-plane stat -c %i \
  /var/local-path-provisioner/pvc-3bd6717b-962e-48dd-beca-472f6d778e72_spark-lab_silo-data  # 181408
```

### **6.3 为什么 /data 可写**

- helper 用 `mkdir -m 0777` 创建目录。
- Silo 容器以 root（uid 0）运行。
- `30-silo.yaml` 第 36 行的 `fsGroup: 1000` 对 hostPath 卷不生效，local-path-provisioner 不会按 fsGroup 修改属主。

用户家目录也有同样的问题。`jupyterhub/values.yaml` 里用 root 的 init 容器把家目录改成 uid 1000 可写。

## **7. PVC、PV 和 StorageClass 配置**

根据实际 `kubectl` 输出：

| 配置项          | 当前值                                        |
| ------------ | ------------------------------------------ |
| Namespace    | `spark-lab`                                |
| PVC 名称       | `silo-data`                                |
| PVC UID      | `3bd6717b-962e-48dd-beca-472f6d778e72`     |
| PVC 状态       | `Bound`                                    |
| PV 名称        | `pvc-3bd6717b-962e-48dd-beca-472f6d778e72` |
| 容量           | `5Gi`                                      |
| Access Mode  | `ReadWriteOnce`                            |
| StorageClass | `standard`                                 |
| Provisioner  | `rancher.io/local-path`                    |
| PV 类型        | `hostPath`                                 |
| Volume Mode  | `Filesystem`                               |
| PV 回收策略      | `Delete`                                   |
| Node 绑定      | `desktop-control-plane`                    |

注意：local-path 的 5Gi 只是声明值，不做配额限制，实际可用空间取决于 Docker.raw 的剩余空间。

PV 的关键配置：

```
spec:
  hostPath:
    path: /var/local-path-provisioner/pvc-3bd6717b-962e-48dd-beca-472f6d778e72_spark-lab_silo-data
    type: DirectoryOrCreate

  nodeAffinity:
    required:
      nodeSelectorTerms:
      - matchExpressions:
        - key: kubernetes.io/hostname
          operator: In
          values:
          - desktop-control-plane

  persistentVolumeReclaimPolicy: Delete
  storageClassName: standard
```

StorageClass 配置：

```
provisioner: rancher.io/local-path
reclaimPolicy: Delete
volumeBindingMode: WaitForFirstConsumer
```

### **7.1 同一目录下的其他 PV**

`/var/local-path-provisioner/` 下目前有：

| 目录 | 来源 |
| --- | --- |
| `…_spark-lab_silo-data` | `k8s/30-silo.yaml` 的 PVC |
| `…_spark-lab_hub-db-dir` | JupyterHub Helm chart 的 Hub 数据库 PVC |
| `…_user-spark_claim-spark` | 用户 `spark` 的家目录 |
| `…_user-zhourui_claim-zhourui` | 用户 `zhourui` 的家目录 |

用户家目录 PVC 不是 `pre_spawn_hook` 创建的，而是 KubeSpawner 在启动 Notebook 时创建（`kubespawner/spawner.py` 的 `create_namespaced_persistent_volume_claim`），参数来自 `jupyterhub/values.yaml` 的 `singleuser.storage`（`type: dynamic`、`5Gi`、`storageClass: standard`）。

## **8. Docker Desktop 层面的持久化**

通过：

```
docker inspect desktop-control-plane --format '{{json .Mounts}}'
```

确认 Node 容器的 `/var` 挂载到了匿名 Docker volume：

```
Type:        volume
Name:        846388d5f383d4a95231edc90baa994fd523f0410f0edbd60ca039284e680ed0
Destination: /var
Driver:      local
RW:          true
```

另外两个 bind mount 是 `/lib/modules` 和 containerd 镜像仓库配置 `hosts.toml`，与数据无关。

通过：

```
docker volume inspect 846388d5f383d4a95231edc90baa994fd523f0410f0edbd60ca039284e680ed0
```

进一步确认：

- Driver 为 `local`。
- Scope 为 `local`。
- Label 为 `com.docker.volume.anonymous`，说明它是匿名 volume。
- Mountpoint 位于 Docker Engine 的 `/var/lib/docker/volumes/.../_data`。

**重要意义：** Node 的 `/var` 位于 Docker volume 中，而不是仅存在于 Node 容器的临时可写层。因此，只要 Node 容器重建时继续使用原来的 Docker volume，原有存储目录就具备保留条件。但因为它是匿名 volume，没有可读的名字，手动清理时容易被当成无用 volume 删掉（例如 `docker volume prune`）。

## **9. Silo 实际数据目录验证**

通过以下命令：

```
docker exec desktop-control-plane ls -lah \
  /var/local-path-provisioner/pvc-3bd6717b-962e-48dd-beca-472f6d778e72_spark-lab_silo-data
```

已经实际检查到：

```
total 16K
drwxrwxrwx 4 root root 4.0K Nov 20 14:16 .
drwxr-xr-x 5 root root 4.0K Nov 20 15:58 ..
drwxr-xr-x 7 root root 4.0K Nov 22 03:04 .minio.sys
drwxr-xr-x 6 root root 4.0K Nov 22 03:07 spark-data
```

其中：

| 目录            | 用途                    |
| ------------- | --------------------- |
| `.minio.sys/` | Silo/MinIO 内部系统数据和元数据 |
| `spark-data/` | 业务对象存储数据              |

这一步确认了 PV 对应的数据目录确实存在，而且已经有实际业务数据目录。目录权限 `drwxrwxrwx` 与 6.3 节的 `mkdir -m 0777` 一致。

## **10. OpenShift 对照**

PV / PVC / StorageClass / Pod volume 是 Kubernetes 标准 API，OpenShift 完全相同，`k8s/30-silo.yaml` 中的 PVC 和 volume 声明无需修改，只需要把 `storageClassName` 换成集群里有的类。

不同的是 PVC 下面的实现：

| 本项目（Docker Desktop kind） | OpenShift 常见对应 |
| --- | --- |
| `rancher.io/local-path`，节点目录 hostPath | ODF（OpenShift Data Foundation，基于 Ceph）的 RBD / CephFS；LVMS（LVM Storage）；Local Storage Operator；云上的 EBS / Azure Disk 等 CSI 驱动 |
| Node 是 Docker 容器，`/var` 是 Docker volume | Node 是真实机器或虚拟机，没有 Docker volume 这一层 |
| Docker.raw 虚拟磁盘 | 节点的物理盘、SAN 或云盘 |
| 单机开发：OpenShift Local（CRC） | 自带 hostpath provisioner，和本项目的 local-path 类似 |
| Silo（MinIO fork） | ODF 的 NooBaa / RGW 提供 S3 接口（ObjectBucketClaim） |

层③（Docker volume）和层④（容器当节点）是 kind / Docker Desktop 特有的，在 OpenShift 上不存在。

## **11. 不同操作对数据的影响**

| 操作                                   | 数据影响    | 判断依据                                                     |
| ------------------------------------ | ------- | -------------------------------------------------------- |
| `./stopcluster.sh`                   | 保留      | 项目脚本不删除 PVC                                              |
| 重启 Mac Studio                        | 预期保留    | Docker volume 位于 Docker Desktop 持久化存储中；项目 README 也明确记载保留 |
| 退出并重启 Docker Desktop                 | 预期保留    | 普通重启不会主动删除 Docker volume；README 明确记载保留                   |
| 重启 Node 容器                           | 预期保留    | 前提是继续挂载原 Docker volume                                   |
| 删除 Node 容器，但保留原 Docker volume        | 具备保留条件  | 新 Node 需要重新挂载原 volume                                    |
| 删除并重建 Node，但使用新 volume               | 无法访问原数据 | 原数据仍在旧 volume 中                                          |
| 删除 Silo PVC                          | 有数据丢失风险 | PV 和 StorageClass 的回收策略均为 `Delete`                       |
| `./stopcluster.sh --purge`           | 数据会被删除  | 项目脚本会删除 `spark-lab` namespace，PVC 随之删除，PV 按 `Delete` 回收 |
| `docker volume prune` 等清理操作          | 有数据丢失风险 | 匿名 volume 容易被误清理                                         |
| Docker Desktop Reset / Clean up data | 有数据丢失风险 | 可能清除底层 Kubernetes 和 Docker volume 数据                     |
| 关闭再开启 Docker Desktop 的 Kubernetes     | 有数据丢失风险 | 可能重建 Node 和匿名 volume（未验证）                              |

需要特别区分：

- 删除 Kubernetes Node 对象，不等于删除 Docker Node 容器。
- 删除 Docker Node 容器，不等于删除它使用的 Docker volume。
- 删除 Docker volume，才会直接威胁保存在该 volume 中的数据。

## **12. 当前风险与改进建议**

### **建议一：将 PV 回收策略改为 Retain**

当前配置：

```
persistentVolumeReclaimPolicy: Delete
```

建议修改：

```
kubectl patch pv pvc-3bd6717b-962e-48dd-beca-472f6d778e72 \
  -p '{"spec":{"persistentVolumeReclaimPolicy":"Retain"}}'
```

修改后，删除 PVC 时，PV 会进入保留状态，不再按 `Delete` 策略自动回收底层存储。

注意：`Retain` 不能防止手动删除目录、Docker volume 或重置 Docker Desktop。

### **建议二：建立独立于 Docker.raw 的备份**

使用项目已有的导出脚本：

```
scripts/silo-export.sh
```

将导出结果保存到 Mac Studio 的普通文件系统目录，例如：

```
/Users/zhourui/spark-backups/silo/
```

这样即使 Docker Desktop 虚拟磁盘发生损坏或被清理，仍然有独立的数据副本。

### **建议三：暂时不必迁移 Silo 存储架构**

当前匿名 Docker volume 已经提供了一层独立于 Node 容器可写层的持久化机制。

现阶段更值得优先处理的是：

1. 将 PV 回收策略调整为 `Retain`。
2. 建立定期 Silo 数据导出备份。
3. 避免误执行 Docker Desktop Reset、Clean up data、`docker volume prune` 或删除底层 volume。

## **13. 最终结论**

当前架构可继续使用

当前 Silo 的存储结构是：

**Silo `/data` → PVC `silo-data` → Local Path PV（Node hostPath 目录）→ Node 的 `/var` → 匿名 Docker volume `846388d5…` → VM 磁盘 `/dev/vda1` → Docker.raw → Mac Studio 磁盘。**

它可以满足日常开发环境的持久化需求。普通重启 Mac Studio、Docker Desktop，以及复用原 Docker volume 的 Node 重建，预期都能保留数据。

但它还不是独立于 Docker Desktop 的业务存储系统。Docker Desktop 虚拟磁盘或底层匿名 volume 被删除，仍可能导致 Silo 数据丢失。

因此，建议保留当前架构，先调整 PV 回收策略，并增加 Mac 本地独立备份。

## **附录：检查命令速查**

```bash
# ① Docker.raw：逻辑大小与实际占用
ls -lhs ~/Library/Containers/com.docker.docker/Data/vms/0/data/Docker.raw

# ③④ Node 容器与它的 volume
docker inspect desktop-control-plane --format '{{.Created}} {{range .Mounts}}{{.Type}} {{.Name}} -> {{.Destination}}; {{end}}'
docker volume inspect 846388d5f383d4a95231edc90baa994fd523f0410f0edbd60ca039284e680ed0
docker exec desktop-control-plane du -sh /var/lib/etcd /var/local-path-provisioner

# ⑤ StorageClass / PVC / PV / provisioner 配置
kubectl get sc
kubectl -n local-path-storage get cm local-path-config -o yaml
kubectl -n spark-lab get pvc silo-data -o jsonpath='{.metadata.uid} {.spec.volumeName}{"\n"}'
kubectl get pv pvc-3bd6717b-962e-48dd-beca-472f6d778e72 -o jsonpath='{.spec.hostPath.path}{"\n"}'
docker exec desktop-control-plane ls -la /var/local-path-provisioner/

# ⑥ Pod 声明与实际 mount
kubectl -n spark-lab get deploy silo -o jsonpath='{.spec.template.spec.volumes}{"\n"}'
CID=$(docker exec desktop-control-plane crictl ps --name silo -q)
docker exec desktop-control-plane crictl inspect "$CID" | grep -B1 -A4 '"/data"'
```
