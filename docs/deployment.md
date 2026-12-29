# 部署、配置与安全边界

## 前置条件

1. Kubernetes ≥ 1.29（原生 Sidecar Beta 稳定、Indexed Job 标签与 CRD CEL `quantity()` 函数需要 1.29+），已安装 **JobSet**（`jobset.x-k8s.io/v1alpha2`）。
2. （可选）如需成组排队与 TAS 拓扑感知调度，安装 **Kueue**（`kueue.x-k8s.io/v1beta2`）并在 `integrations.frameworks` 启用 `jobset.x-k8s.io/jobset`。
3. （可选，生产推荐）安装 **cert-manager** 与名为 `selfsigned-cluster-issuer` 的 `ClusterIssuer` 以启用 Fail-closed TLS 准入 Webhook 与 cert-manager 签发的 HTTPS 指标证书。

## 安装模式（Standalone / Production / External Webhook）

### 1. 独立开箱安装（默认 `values.yaml`，零外部依赖）

默认配置仅依赖 JobSet（`replicaCount: 1`、`webhook.enabled: false`、`metrics.secure: false`、`rdmaResourceName: ""`），不要求 cert-manager、Kueue 或 Prometheus Operator：

```bash
helm upgrade --install training oci://ghcr.io/scclabs/charts/training \
  --namespace training-system --create-namespace
```

### 2. 生产高可用安装（叠加 `values-production.yaml`）

启用 2 副本选主、PodDisruptionBudget、cert-manager Fail-closed Webhook 及 cert-manager HTTPS（TLS 1.2+，TokenReview/SAR 鉴权、校验证书 CA）指标端点：

```bash
helm upgrade --install training oci://ghcr.io/scclabs/charts/training \
  --namespace training-system --create-namespace \
  -f charts/training/values-production.yaml
```

### 3. 对接外部 Mutating Webhook（如 Workspace，叠加 `values-workspace.yaml`）

在集群启用外部 Mutating Webhook（根据 `podLabels` 自动注入机型资源、节点亲和、RDMA）并开启 PSA `baseline` 时，叠加 `values-workspace.yaml` 关闭默认 CPU/Memory 自动填充与 `IPC_LOCK`/`hostNetwork`：

```bash
helm upgrade --install training oci://ghcr.io/scclabs/charts/training \
  --namespace training-system --create-namespace \
  -f charts/training/values-production.yaml \
  -f charts/training/values-workspace.yaml
```

对接 Workspace 时的实践要点：
- **机型展开与动态默认环境变量**：角色留空 `resources` 并在 `roles[].podLabels` 指定 `workspace.scclabs.dev/instance-type` 时，控制器会自动从落盘后的 `JobSet` 回读生效资源（含 `rdma/hca`）与 GPU 型号；`script` 角色还会在启动期按实际分配的加速器动态推导 `PET_NPROC_PER_NODE` 与 `controller.defaultEnvByResource`（不覆盖用户显式设置的 `env`）。
- **多机 Multus RDMA**：多机（≥2 副本）使用满节点 RDMA 机型时，须在 `roles[].podLabels` 同时声明 `workspace.scclabs.dev/rdma: "true"`（单节点携带会被 Workspace Webhook 拒绝）。
- **Kueue TAS 与 `spreadPolicy`**：若 Workspace 的 `ResourceFlavor` 绑定了含 `kubernetes.io/hostname` 层级的 Kueue `Topology`，非满卡多副本角色应使用默认 `spreadPolicy: Preferred`（或 `None`），避免与 TAS 主机级 bin-packing 产生调度死锁。
- **镜像仓库前缀策略**：Workspace 启用镜像白名单 VAP（如 `workspace-workload-image-policy`）时，任务镜像需携带显式允许的仓库前缀（例如 `docker.io/library/busybox:1.36` 而非裸 `busybox:1.36`）；若子 Job 创建被 VAP 拒绝，控制器会通过 `JobCreationFailed` 快速失败并回填 `status.lastFailureSummary`。

### 4. 开源训练工作负载外置增强（`values-enhancer.yaml` 或双轨并用）

如果团队已使用 **Kubeflow Trainer v2**、原生 **JobSet**、**KubeRay**、**Volcano** 或 **Training Operator v1**，可选择：

- **纯外置增强模式（零 `TrainTask` CRD）**：叠加 `values-enhancer.yaml`，不安装 `TrainTask` CRD，仅运行 `Enhancer` Webhook 与旁路控制器（需 cert-manager）：

```bash
helm upgrade --install training oci://ghcr.io/scclabs/charts/training \
  --namespace training-system --create-namespace \
  -f charts/training/values-enhancer.yaml
```

- **双轨并用模式（`TrainTask` + `Enhancer` 共存）**：在生产安装基础上额外启用 `enhancer.enabled=true`：

```bash
helm upgrade --install training oci://ghcr.io/scclabs/charts/training \
  --namespace training-system --create-namespace \
  -f charts/training/values-production.yaml \
  --set enhancer.enabled=true \
  --set enhancer.defaultPreflight=true
```

在租户命名空间打标 `enhance.training.scclabs.dev/enabled=true`（对 Kubeflow Trainer v2 / 原生 `JobSet` 生效）或 `enhance.training.scclabs.dev/pod-enabled=true`（对 KubeRay / Volcano / `PyTorchJob` / `MPIJob` 等非 `JobSet` Pod 生效；也可直接在 Pod 模板上打标签 `enhance.training.scclabs.dev/enabled=true`），并按需附加 `enhance.training.scclabs.dev/*` 注解即可透明生效，示例见 [`examples/enhancer/`](../examples/enhancer/)。

## 核心配置参数（[`charts/training/values.yaml`](../charts/training/values.yaml)）

| Key | 默认值（独立） | 说明 |
| --- | --- | --- |
| `replicaCount` / `leaderElection` | `1` / `false` | 控制器副本与选主（`values-production.yaml` 设为 `2` / `true`，HA 模式下仅 Leader 输出集群 Gauge 指标） |
| `controller.gpuNodeLabels` / `gpuResourceNames` | `nvidia.com/gpu.product` / `nvidia.com/gpu` | 逗号分隔的加速器型号节点标签（只读观测）与加速器资源名（支持多厂商如 `nvidia.com/gpu,amd.com/gpu`） |
| `controller.tolerationByResource` | `nvidia.com/gpu=nvidia.com/gpu` | 按资源名自动注入污点容忍（格式 `res=key[:NoSchedule\|PreferNoSchedule\|NoExecute]`，逗号分隔） |
| `controller.defaultEnvByResource` | `{"nvidia.com/gpu":{"TORCH_NCCL_ASYNC_ERROR_HANDLING":"1"}}` | 按资源名注入默认环境变量（可由用户 `env` 覆盖；当 `resources` 留空交由外部 Webhook 展开时，`script` 角色会在启动期按实际可见加速器动态回退注入） |
| `controller.defaultWorkerCPU` / `defaultWorkerMemory` | `"4"` / `"16Gi"` | 未显式填写 CPU/内存时的保底值；设为空字符串 `""` 时禁用自动填充（供外部 Mutating Webhook 注入） |
| `controller.defaultSchedulerName` | `""` | 默认自定义调度器名（如 `volcano`、`yunikorn`） |
| `controller.runtimeImage` / `autoSSHSecret` | `""`(默认同 operator 镜像) / `true` | 内置纯 Go `/training-runtime` 辅助镜像（免业务镜像预装 `ssh`/`sshd`，设为 `"none"` 关闭）与 `spec.ssh.secretName` 留空时自动盲写创建不可变 Ed25519 Secret 开关（配套 `rbac.autoSSHSecret`） |
| `controller.bootstrapImage` / `sshdImage` | `""` / `""` | 传统 Shell 模式 `training-bootstrap` 与自定义 OpenSSH `training-sshd` 原生 Sidecar 覆盖镜像（留空默认走内置纯 Go 运行时） |
| `controller.sharedMemoryRatio` / `defaultSharedMemorySize` | `0.5` / `""` | `/dev/shm` 占内存上限比例；当角色未显式声明内存且 `defaultWorkerMemory=""`（如对接外部 Webhook）时，若设置了 `defaultSharedMemorySize`（`values-workspace.yaml` 默认 `"8Gi"`）则填充正值 `sizeLimit` 以满足严格准入策略 |
| `controller.workerServiceAccount` | `""` | 默认 worker Pod ServiceAccount（留空且任务未指定 `spec.serviceAccountName` 时自动关闭 `automountServiceAccountToken`；租户 SA 权限限制交由集群 RBAC / VAP / Kyverno / OPA） |
| `controller.defaultQueueName` / `enforceDefaultQueue` | `""` / `false` | 全局默认 LocalQueue 及是否禁止 `queue-name=none` 跳过 |
| `controller.recoveryPriorityClass` | `""` | 可选 Kueue `WorkloadPriorityClass`：当排队任务因 `NodeFailure` 进入恢复轮次（`round > 1`）时自动注入 `kueue.x-k8s.io/priority-class`，防止整轮重建在满载队列中被新任务插队 |
| `controller.allowHostNetwork` / `allowRDMAIPCLock` / `strictWorkerSecurity` | `false` / `true` / `true` | RDMA `hostNetwork` 许可（默认关闭，需 hostNetwork 的 RDMA 集群显式设为 `true`）、RDMA `IPC_LOCK` 注入（PSA `baseline` 设为 `false`）与严格容器安全上下文 |
| `controller.passthroughLabelPrefixes` | `""` | 非 Kueue 标签透传白名单前缀（逗号分隔，无平台硬编码）；统一作用于任务级 `metadata.labels` 与 `spec.podLabels` / `spec.podAnnotations`（`values-workspace.yaml` 设为 `workspace.scclabs.dev/,modeldock.scclabs.dev/,datadock.scclabs.dev/`）；未命中白名单的 `podLabels`/`podAnnotations` 会在准入 Webhook 返回 Warning 且由控制器发出 `PassthroughFiltered` Warning Event |
| `controller.rdmaResourceName` / `rdmaPerWorker` | `""` / `1` | `rdma: true` 时补齐的默认 RDMA 设备资源名与数量（留空仅注入能力/网络，不强加不存在的扩展资源） |
| `controller.defaultTTLSecondsAfterFinished` / `deleteFinishedTasksAfterSeconds` | `-1` / `-1` | 终态子资源默认 TTL 与终态 `TrainTask` CR 自动 GC 保留秒数（支持设为 `0` 立即回收，`-1` 关闭） |
| `controller.configFile` / `controller.configFileOnly` | `""` / `false` | 可选结构化 YAML 配置文件路径；设 `configFileOnly: true` 时省略默认 `controller.*` CLI 参数使 YAML 成为单一配置源（仅 `controller.extraArgs` 覆盖） |
| `controller.unhealthyNodeConditions` / `unhealthyNodeTaints` | `""` / `""` | 确认硬件故障的节点 Condition / 污点（`values-production.yaml` 默认对齐 `nodehealth`：`GPUXidError=True,RDMALinkDown=True,GPUHealthy=False` 与 `scclabs.dev/node-unhealthy`；严禁写入 `scclabs.dev/node-suspected`） |
| `controller.extraNodeFaultPatterns` | `[]` | 自定义灰故障正则表达式列表（扩展内置 NVIDIA/AMD/Ascend 规则） |
| `controller.defaultPreflightMinReplicas` / `defaultPreflightTimeoutSeconds` / `preflightSettleSeconds` | `0` / `180` / `3` | 集群级默认就地预检副本阈值（`0` 关闭，开启后对 ≥N 副本 GPU/RDMA 角色自动注入内置快检，单任务可用 `spec.preflight.disabled=true` 退出）、默认预检超时（秒）与多副本预检失败聚合静默窗口（秒） |
| `controller.watchNamespaces` | `""` | 可选限制 Informer 监听的命名空间白名单（留空为全集群） |
| `metrics.enabled` / `metrics.secure` / `metrics.port` / `metrics.certManager.enabled` / `metrics.customCert` | `true` / `false` / `8080` / `false` / `false` | Prometheus 控制面指标（`values-production.yaml` 开启 `metrics.secure: true`、端口 `8443`、cert-manager TLS 证书与 `insecureSkipVerify: false`；使用自备 TLS 证书时设 `metrics.certManager.enabled: false` 与 `metrics.customCert: true`）；默认渲染 `metrics.networkPolicy.enabled=true` 的 NetworkPolicy，仅允许带 `metrics: enabled` 标签的命名空间抓取指标（可设为 `false` 关闭） |
| `webhook.enabled` / `webhook.failurePolicy` / `webhook.caBundle` | `false` / `Fail` / `""` | 全集群范围 `TrainTask` 准入校验 Webhook（`values-production.yaml` 设为 `true`，无命名空间豁免绕过）；关闭 `webhook.certManager.enabled` 时可通过 `webhook.caBundle` 与 `webhook.annotations` 对接自备证书 |
| `traintask.enabled` | `true` | 是否启用 `TrainTask` CRD 控制器与 Webhook（`--enable-traintask`；纯外置增强模式下设为 `false` 并配 `crds.install: false`） |
| `enhancer.enabled` / `enhancer.webhookFailurePolicy` | `false` / `Ignore` | 是否启用开源训练工作负载外置增强轨道（`--enable-enhancer`，需 `webhook.enabled: true`）；默认 `Ignore` 避免控制器升级阻塞外部工作负载，严格校验场景可设 `Fail` |
| `enhancer.defaultPreflight` | `false` | 对 opt-in 外部工作负载默认开启内置 GPU/RDMA/存储就地预检（`--enhancer-default-preflight`） |
| `enhancer.concurrentReconciles` / `enhancer.podWebhook.enabled` | `8` / `true` | `Enhancer` 旁路控制器并发度（`--concurrent-enhancer-reconciles`）与面向 KubeRay/Volcano/PyTorchJob/MPIJob/独立 Pod 的精准作用域 Pod Webhook 开关 |
| `crds.install` / `crds.keep` | `true` / `true` | 安装 `TrainTask` CRD，`helm uninstall` 默认保留（升级 CRD 请执行 `kubectl apply --server-side -f config/crd/bases/training.scclabs.dev_traintasks.yaml`） |

## 安全与权限边界

- **极简最小权限面（按轨隔离）**：Operator **永不拥有 `secrets` 的 `get`/`list`/`watch`/`update`/`patch`/`delete` 权限**（仅在 `rbac.autoSSHSecret=true` 且 `controller.autoSSHSecret=true` 时授予盲写 `create` 用于创建带 `OwnerReference` 的一次性不可变 SSH Secret；当设 `rbac.autoSSHSecret=false` 时 Chart 会自动同步将控制器 `--auto-ssh-secret=false` 关闭，避免无权限报错），且**不拥有任何 `configmaps`、`pods/log`、`networking.k8s.io`、`workspace.scclabs.dev`、`modeldock.scclabs.dev`、`nodehealth.scclabs.dev` 或 `finalizers` 权限**；Helm ClusterRole 按双轨自动最小化——仅 `traintask.enabled=true` 时授予 `traintasks`/`traintasks/status`/`batch/jobs`、`jobsets` 的 `create;delete` 以及核心 `events` 的 `get;list`（纯外置增强模式下 `jobsets` 严格只读 `get;list;watch` 且 `events` 仅保留 `create;patch`），仅 `enhancer.enabled=true` 时授予 `namespaces` 只读 `get;list;watch`，`services` 仅 `get;list;watch;create;patch;delete`；`metrics-auth-rbac`（含 `<fullname>-metrics-auth` 与供 Prometheus 抓取端绑定的 `<fullname>-metrics-reader` ClusterRole）仅在 `metrics.secure=true` 时渲染。
- **Webhook 强一致与纵深防御**：生产环境启用 `webhook.failurePolicy: Fail`（TLS 1.2+，`/readyz` 探针校验 Webhook 就绪，拦截全命名空间 `TrainTask`）；未启用 Webhook 时，CRD CEL 与控制器入口复用 `pkg/validation` 兜底纵深防御。
- **凭据隔离**：`envFrom`、`spec.volumes[].secret` 与 `spec.ssh` 密钥卷均由 kubelet 在节点侧直接只读挂载，控制器永不读取任何 Secret 明文。`training-bootstrap` initContainer 仅挂载 `training-runtime` 与 `training-ssh-key` 两个系统卷，无法访问业务数据卷或凭据卷。**命名空间即信任域**：`envFrom` 与 `volumes[].secret` 只校验 Secret 名称格式，不校验存在性或归属，因此 Pod 可按名称读取所在命名空间内任意 Secret；互相不信任的团队应使用独立命名空间，且平台控制面 Secret 不应与租户任务放在同一命名空间。
- **薄控制器职责与集群策略层解耦**：`training` 遵循标准开源薄 Operator 模式，仅负责自身安全的 PSS-Baseline worker Pod 渲染默认值（`allowHostNetwork: false`、`strictWorkerSecurity: true`、无 SA 时 `automountServiceAccountToken: false`）及 `training.scclabs.dev` 所有权防伪造校验；集群级多租户 PodSpec 安全护栏（非 root、特权容器/HostPath/Capabilities 阻断）以及租户级 `ServiceAccount` / `PriorityClass` / `RuntimeClass` / `SchedulerName` 准入限制交由集群策略层（如 **Workspace** 的 PSA + ValidatingAdmissionPolicy，或独立的 **PSA / Kyverno / OPA**）集中治理。
- **Worker 与 SSH 安全**：默认注入 `privileged: false`、`allowPrivilegeEscalation: false`、`capabilities.drop: ["ALL"]` 与 `seccompProfile: RuntimeDefault`；内置纯 Go `sshd` 始终 `Drop: ["ALL"]` 且**无需任何附加 Linux Capabilities**（原生兼容 `runAsNonRoot` 与 PSA `restricted`）并收紧 `AcceptEnv` 白名单；传统 OpenSSH 模式仅在非 root Pod 的脚本角色中于主容器内运行（零附加能力），UID 0 时 sshd 运行在独立 `training-sshd` 原生 Sidecar 中并按需保留最小 privsep 能力，主容器始终保持 `Drop: ["ALL"]` 且不追加能力。**SSH 主机密钥校验**：自动生成的 SSH Secret 含 `ssh_host_ed25519_key`，服务端与客户端 Pod 均挂载该密钥；客户端 `ssh_config` 写入 `StrictHostKeyChecking yes` 并以 `[*]:<port>` 形式的 `known_hosts` 钉住该主机公钥，纯 Go 客户端按 `known_hosts` 校验主机密钥（显式 `StrictHostKeyChecking=no` 仍可关闭）；仅当自定义 Secret 未提供主机密钥时回退为宽松模式，bootstrap 自动生成的主机私钥权限为 `0600`。在强制 PSA `baseline` 的集群中，叠加 `values-workspace.yaml` 或设置 `--set controller.allowRDMAIPCLock=false --set controller.allowHostNetwork=false`。

## 与外部节点健康系统的零耦合联动

当检测到灰故障、慢启动掉队节点或用户排除活跃节点时，控制器始终在对应 `TrainTask` 与 `Node`（`Related` 对象）上发送脱敏后的标准 Kubernetes Warning Event（`SuspectedNodeFault`）。外部节点健康系统（如 Node Problem Detector / 自研节点隔离控制器）可通过订阅 `SuspectedNodeFault` 事件触发诊断与打污点，控制器再通过 `--unhealthy-node-conditions` / `--unhealthy-node-taints` 零耦合感知节点隔离状态。
