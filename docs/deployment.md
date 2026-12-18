# 部署、配置与安全边界

## 前置条件

1. Kubernetes ≥ 1.28（原生 Sidecar 与 Indexed Job 标签需要 1.28+），已安装 **JobSet**（`jobset.x-k8s.io/v1alpha2`）。
2. （可选）如需成组排队与 TAS 拓扑感知调度，安装 **Kueue**（`kueue.x-k8s.io/v1beta2`）并在 `integrations.frameworks` 启用 `jobset.x-k8s.io/jobset`。
3. （可选，生产推荐）安装 **cert-manager** 与名为 `selfsigned-cluster-issuer` 的 `ClusterIssuer` 以启用 Fail-closed TLS 准入 Webhook 与安全指标。

## 安装模式（Standalone / Production / External Webhook）

### 1. 独立开箱安装（默认 `values.yaml`，零外部依赖）

默认配置仅依赖 JobSet（`replicaCount: 1`、`webhook.enabled: false`、`metrics.secure: false`、`rdmaResourceName: ""`），不要求 cert-manager、Kueue 或 Prometheus Operator：

```bash
helm upgrade --install training oci://ghcr.io/scclabs/charts/training \
  --namespace training-system --create-namespace
```

### 2. 生产高可用安装（叠加 `values-production.yaml`）

启用 2 副本选主、PodDisruptionBudget、cert-manager Fail-closed Webhook 及 TLS 1.2+ TokenReview/SAR 指标鉴权：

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

## 核心配置参数（[`charts/training/values.yaml`](../charts/training/values.yaml)）

| Key | 默认值（独立） | 说明 |
| --- | --- | --- |
| `replicaCount` / `leaderElection` | `1` / `false` | 控制器副本与选主（`values-production.yaml` 设为 `2` / `true`） |
| `controller.gpuNodeLabels` / `gpuResourceNames` | `nvidia.com/gpu.product` / `nvidia.com/gpu` | 逗号分隔的加速器型号节点标签（只读观测）与加速器资源名（支持多厂商如 `nvidia.com/gpu,amd.com/gpu`） |
| `controller.tolerationByResource` | `nvidia.com/gpu=nvidia.com/gpu` | 按资源名自动注入污点容忍（格式 `res=key[:effect]`，逗号分隔） |
| `controller.defaultEnvByResource` | `{"nvidia.com/gpu":{"TORCH_NCCL_ASYNC_ERROR_HANDLING":"1"}}` | 按资源名注入默认环境变量（可由用户 `env` 覆盖） |
| `controller.defaultWorkerCPU` / `defaultWorkerMemory` | `"4"` / `"16Gi"` | 未显式填写 CPU/内存时的保底值；设为空字符串 `""` 时禁用自动填充（供外部 Mutating Webhook 注入） |
| `controller.defaultSchedulerName` | `""` | 默认自定义调度器名（如 `volcano`、`yunikorn`） |
| `controller.bootstrapImage` / `sshdImage` | `""` / `""` | `spec.hostfile` 的 `training-bootstrap` 与 `spec.ssh` 的 `training-sshd` 镜像（留空默认复用对应角色主容器镜像） |
| `controller.sharedMemoryRatio` / `defaultSharedMemorySize` | `0.5` / `""` | `/dev/shm` 占内存上限比例；当角色未显式声明内存且 `defaultWorkerMemory=""`（如对接外部 Webhook）时，若设置了 `defaultSharedMemorySize`（`values-workspace.yaml` 默认 `"8Gi"`）则填充正值 `sizeLimit` 以满足严格准入策略 |
| `controller.workerServiceAccount` / `allowCustomServiceAccount` | `""` / `false` | worker Pod ServiceAccount 与任务级自定义开关 |
| `controller.defaultQueueName` / `enforceDefaultQueue` | `""` / `false` | 全局默认 LocalQueue 及是否禁止 `queue-name=none` 跳过 |
| `controller.allowHostNetwork` / `allowRDMAIPCLock` / `strictWorkerSecurity` | `true` / `true` / `true` | `hostNetwork` 许可、RDMA `IPC_LOCK` 注入（PSA `baseline` 设为 `false`）与严格容器安全上下文 |
| `controller.passthroughLabelPrefixes` | `""` | 非 Kueue 标签透传白名单前缀（逗号分隔，无平台硬编码） |
| `controller.rdmaResourceName` / `rdmaPerWorker` | `""` / `1` | `rdma: true` 时补齐的默认 RDMA 设备资源名与数量（留空仅注入能力/网络，不强加不存在的扩展资源） |
| `controller.defaultTTLSecondsAfterFinished` / `deleteFinishedTasksAfterSeconds` | `-1` / `-1` | 终态子资源默认 TTL 与终态 `TrainTask` CR 自动 GC 保留秒数（`-1` 关闭） |
| `controller.configFile` | `""` | 可选结构化 YAML 配置文件路径（显式 CLI 参数优先生效） |
| `controller.unhealthyNodeConditions` / `unhealthyNodeTaints` | `""` / `""` | 确认硬件故障的节点 Condition / 污点（如 `scclabs.dev/node-unhealthy`） |
| `controller.extraNodeFaultPatterns` | `[]` | 自定义灰故障正则表达式列表（扩展内置 NVIDIA/AMD/Ascend 规则） |
| `controller.enableNodeReporting` | `false` | 可选外部 `nodehealth.scclabs.dev` `NodeReport` 适配器开关（关闭时仍发送标准 `SuspectedNodeFault` Warning Event） |
| `controller.watchNamespaces` | `""` | 可选限制 Informer 监听的命名空间白名单（留空为全集群） |
| `metrics.enabled` / `metrics.secure` / `metrics.port` | `true` / `false` / `8080` | Prometheus 控制面指标（`values-production.yaml` 开启 `metrics.secure: true`、端口 `8443`、TLS 1.2+ 与 TokenReview/SAR 鉴权） |
| `webhook.enabled` / `webhook.failurePolicy` | `false` / `Fail` | 准入校验 Webhook（`values-production.yaml` 设为 `true`，排除 `kube-system` 与自身命名空间防死锁） |
| `crds.install` / `crds.keep` | `true` / `true` | 安装 `TrainTask` CRD，`helm uninstall` 默认保留（升级 CRD 请执行 `kubectl apply --server-side -f config/crd/bases/training.scclabs.dev_traintasks.yaml`） |

## 安全与权限边界

- **极简最小权限面**：Operator **不拥有任何 `secrets`、`configmaps`、`pods/log`、`networking.k8s.io`、`workspace.scclabs.dev`、`modelhub.scclabs.dev` 或 `finalizers` 权限**；对 `traintasks` 仅 `get;list;watch;delete`（状态走 `traintasks/status`），对 `jobsets` 仅 `get;list;watch;create;delete`，对 `services` 仅 `get;list;watch;create;patch;delete`，对 `events` 仅按需非缓存查询 `JobCreationFailed`/`FailedCreate` 告警并发送 `SuspectedNodeFault` 事件；`nodehealth.scclabs.dev` 仅在开启 `enableNodeReporting=true` 时注入 `create` 权限，`metrics-auth-rbac` 仅在 `metrics.secure=true` 时渲染。
- **Webhook 强一致与纵深防御**：生产环境启用 `webhook.failurePolicy: Fail`（TLS 1.2+，`/readyz` 探针校验 Webhook 就绪）；未启用 Webhook 时，CRD CEL 与控制器入口复用 `pkg/validation` 兜底纵深防御。
- **凭据隔离**：`envFrom`、`spec.volumes[].secret` 与 `spec.ssh.secretName`（自动 `0400` 只读）均由 kubelet 在节点侧直接挂载，控制器永不读取任何 Secret 明文。
- **Worker 安全**：默认注入 `privileged: false`、`allowPrivilegeEscalation: false`、`capabilities.drop: ["ALL"]` 与 `seccompProfile: RuntimeDefault`。在强制 PSA `baseline` 的集群中，叠加 `values-workspace.yaml` 或设置 `--set controller.allowRDMAIPCLock=false --set controller.allowHostNetwork=false`。

## 可选联动独立组件 `scclabs/nodehealth`

无论是否开启 `enableNodeReporting`，当检测到灰故障或用户排除活跃节点时，控制器均会在对应 `Node` 与 `TrainTask` 上发送标准 Kubernetes Warning Event（`SuspectedNodeFault`）。当显式开启 `--set controller.enableNodeReporting=true` 时，额外脱敏提交 `nodehealth.scclabs.dev/v1alpha1` `NodeReport`（建议同步配置 `controller.unhealthyNodeTaints: "scclabs.dev/node-unhealthy"`）。
