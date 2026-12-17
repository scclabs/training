# 部署、配置与安全边界

## 前置条件

1. Kubernetes ≥ 1.28（原生 Sidecar 与 Indexed Job 标签需要 1.28+），已安装 **JobSet**（`jobset.x-k8s.io/v1alpha2`）。不再需要 Kubeflow Trainer。
2. 如需成组排队与 TAS 拓扑感知调度，安装 **Kueue**（`kueue.x-k8s.io/v1beta2`）并在 `integrations.frameworks` 启用 `jobset.x-k8s.io/jobset`。
3. 默认启用 Webhook 证书（依赖 **cert-manager** 与名为 `selfsigned-cluster-issuer` 的 `ClusterIssuer`）。

## 安装 `training`

```bash
helm upgrade --install training oci://ghcr.io/scclabs/charts/training \
  --namespace training-system --create-namespace
```

集群无 cert-manager 时：

```bash
helm upgrade --install training oci://ghcr.io/scclabs/charts/training \
  --namespace training-system --create-namespace \
  --set webhook.enabled=false
```

[`charts/training/values.yaml`](../charts/training/values.yaml) 核心参数：

| Key | 默认值 | 说明 |
| --- | --- | --- |
| `replicaCount` / `leaderElection` | `2` / `true` | 控制器副本与选主 |
| `controller.gpuNodeLabel` / `gpuResourceName` / `gpuTolerationKeys` | `nvidia.com/gpu.product` / `nvidia.com/gpu` / `nvidia.com/gpu` | GPU 型号标签、扩展资源名与容忍污点 |
| `controller.spotTolerationKeys` / `spotPriorityClass` / `guaranteedPriorityClass` | `""` | Spot 算力额外容忍污点及 Kueue `WorkloadPriorityClass`（写入标准 `kueue.x-k8s.io/priority-class`；在开启 `enableWorkspaceIntegration` 的 Workspace 队列托管命名空间中，因 Workspace Webhook 严格校验队列与优先级的一一对应关系，控制器不写入默认优先级标签，仅保留 `training.scclabs.dev/capacity-type=Spot` 与 Spot 污点容忍，Spot 优先级需提交至 Workspace 的 Spot 队列） |
| `controller.sharedMemoryRatio` | `0.5` | `/dev/shm` 占内存上限比例 |
| `controller.workerServiceAccount` / `allowCustomServiceAccount` | `""` / `false` | worker Pod ServiceAccount 与任务级自定义开关 |
| `controller.defaultQueueName` / `enforceDefaultQueue` | `""` / `false` | 全局默认 LocalQueue 及是否禁止 `queue-name=none` 跳过 |
| `controller.allowHostNetwork` / `allowRDMAIPCLock` / `strictWorkerSecurity` | `true` / `true` / `true` | `hostNetwork` 许可、RDMA `IPC_LOCK` 能力注入（PSA `baseline` 节点级 `RLIMIT_MEMLOCK` 集群设为 `false`）与严格容器安全上下文 |
| `controller.passthroughLabelPrefixes` | `""` | 非 Kueue 标签透传白名单前缀（逗号分隔，如 `workspace.scclabs.dev/`） |
| `controller.allowedModelNamespaces` | `""` | 允许跨命名空间挂载 `ModelCache` 的白名单（留空仅同命名空间） |
| `controller.rdmaResourceName` / `rdmaPerWorker` | `rdma/hca` / `1` | 独立任务默认 RDMA 扩展资源名与数量（`InstanceType` 优先） |
| `controller.defaultTTLSecondsAfterFinished` / `deleteFinishedTasksAfterSeconds` | `-1` / `-1` | 终态子资源默认 TTL 与终态 `TrainTask` CR 自动 GC 保留秒数（`-1` 关闭） |
| `controller.configFile` | `""` | 可选结构化 YAML 配置文件路径（搭配 `extraVolumes`/`extraVolumeMounts` 挂载，显式 CLI 参数优先生效） |
| `controller.unhealthyNodeConditions` / `unhealthyNodeTaints` | `""` | 确认硬件故障的节点 Condition / 污点（如 `scclabs.dev/node-unhealthy`） |
| `controller.enableNodeReporting` / `enableWorkspaceIntegration` / `enableModelHubIntegration` | `false` | 可选外部生态适配器开关（默认全部关闭，Helm RBAC 按开关条件渲染） |
| `controller.watchNamespaces` | `""` | 可选限制 Informer 监听的命名空间白名单（留空为全集群） |
| `extraVolumes` / `extraVolumeMounts` / `topologySpreadConstraints` | `[]` | 控制器自定义卷挂载（如 YAML `--config`）与拓扑分布约束 |
| `podDisruptionBudget.enabled` / `minAvailable` | `false` / `1` | 可选高可用 `PodDisruptionBudget` |
| `metrics.enabled` / `metrics.secure` / `metrics.port` | `true` / `true` / `8443` | Prometheus 控制面指标（自动渲染匹配 `ServiceMonitor` 的 ClusterIP Metrics Service、强制 TLS 1.2+ 与 TokenReview/SAR 鉴权；支持自定义 CA 校验） |
| `webhook.enabled` / `webhook.failurePolicy` | `true` / `Fail` | 准入校验 Webhook（覆盖 `TrainTask`，默认排除 `kube-system` 与自身命名空间防死锁） |
| `crds.install` / `crds.keep` | `true` / `true` | 安装/升级 `TrainTask` CRD，`helm uninstall` 默认保留 |

## 安全与权限边界

- **极简最小权限面**：Operator **不拥有任何 `secrets`、`configmaps`、`pods/log`、`networking.k8s.io`、`trainer.kubeflow.org` 或 `finalizers` 权限**；对 `traintasks` 仅拥有 `get;list;watch;delete`（写状态通过 `traintasks/status`），对 `jobsets` 仅 `get;list;watch;create;delete`（每轮新建、永不原地改写），对 `services` 仅 `get;list;watch;create;patch;delete`，对核心 `events` 仅按需经非缓存 `APIReader` 查询启动期下游 `JobCreationFailed`/`FailedCreate` 告警（不建立集群级 Event Informer 缓存）；外部生态 API Group（`workspace.scclabs.dev`、`modelhub.scclabs.dev`、`nodehealth.scclabs.dev`）默认完全不出现在渲染后的 ClusterRole 中，仅在显式开启对应开关时注入。
- **Webhook 强一致与纵深防御**：默认 `webhook.failurePolicy: Fail` 覆盖 `TrainTask`（`/readyz` 探针校验 Webhook 证书与监听就绪，挂载证书只读 `defaultMode: 0444`，TLS 最低版本 `1.2`）；即使集群无 cert-manager 关闭 Webhook，控制器仍复用 `pkg/validation` 在调谐入口执行纵深校验。
- **节点与跨组件权限**：对 `nodes` 仅只读（`get/list/watch`），开启 `enableNodeReporting` 后对 `nodereports` 仅 `create` 且写入前强制执行 `naming.RedactSecrets` 凭据脱敏；对 `services` 仅管理任务自身暴露端口的 ClusterIP Service 并在终态自动清理。
- **凭据隔离**：`envFrom` 与 `spec.volumes[].secret`（自动 0400 只读）均由 kubelet 在节点侧直接消费，控制器永不读取 Secret 明文。
- **Worker 安全**：默认注入 `privileged: false`、`allowPrivilegeEscalation: false`、`capabilities.drop: ["ALL"]`（RDMA 按 `allowRDMAIPCLock` 决定是否保留 `IPC_LOCK`）与 `seccompProfile: RuntimeDefault`。在强制 PSA `baseline` 的集群（如对接 `workspace`）中，安装时请设置 `--set controller.allowRDMAIPCLock=false --set controller.allowHostNetwork=false`（RDMA 内存锁定由节点 `RLIMIT_MEMLOCK` 提供）。

## 可选联动独立组件 `scclabs/nodehealth`

当显式开启 `--set controller.enableNodeReporting=true` 时，`training` 可与独立仓库 [`scclabs/nodehealth`](https://github.com/scclabs/nodehealth) 协同完成节点隔离与主动诊断：

- `training` 在最先失败容器摘要命中上下文精确匹配的 NVIDIA/AMD/Ascend 灰故障特征或用户通过 `spec.excludedNodes` 摘除活跃节点时，自动脱敏并提交 `Suspected` `NodeReport`。
- 建议同时配置 `controller.unhealthyNodeTaints: "scclabs.dev/node-unhealthy"`（勿配 `node-suspected`）。
