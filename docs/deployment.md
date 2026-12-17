# 部署、配置与安全边界

## 前置条件

1. Kubernetes ≥ 1.28（原生 Sidecar 与 Indexed Job 标签需要 1.28+），已安装 **Kubeflow Trainer v2** 与 **JobSet**。
2. 如需成组排队与 TAS 拓扑感知调度，安装 **Kueue**（`kueue.x-k8s.io/v1beta2`）并在 `integrations.frameworks` 启用 `trainer.kubeflow.org/trainjob`。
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
| `controller.spotTolerationKeys` / `spotPriorityClass` / `guaranteedPriorityClass` | `""` | Spot 算力额外容忍污点及 Kueue `WorkloadPriorityClass`（写入标准 `kueue.x-k8s.io/priority-class`；在开启 `enableWorkspaceIntegration` 的 Workspace 队列托管命名空间自动让位给 Workspace 按队列分配） |
| `controller.sharedMemoryRatio` | `0.5` | `/dev/shm` 占内存上限比例 |
| `controller.workerServiceAccount` / `allowCustomServiceAccount` | `""` / `false` | worker Pod ServiceAccount 与任务级自定义开关 |
| `controller.defaultQueueName` / `enforceDefaultQueue` | `""` / `false` | 全局默认 LocalQueue 及是否禁止 `queue-name=none` 跳过 |
| `controller.allowHostNetwork` / `allowRDMAIPCLock` / `allowPreflightInitDevices` / `strictWorkerSecurity` | `true` / `true` / `true` / `true` | `hostNetwork` 许可、RDMA `IPC_LOCK` 能力注入（PSA `baseline` 节点级 `RLIMIT_MEMLOCK` 集群设为 `false`）、预检 initContainer 设备申请（关闭或使用 `InstanceType` 时自动在主容器前置执行硬件预检）与严格容器安全上下文 |
| `controller.enableTaskNetworkPolicy` | `false` | 单任务 NetworkPolicy（同任务互访 + 同命名空间及白名单命名空间暴露端口入站 + 拦截 AWS/GCP/Azure/阿里云/IPv6 云元数据出站） |
| `controller.exposedPortIngressNamespaces` | `""` | 允许访问任务暴露端口的额外命名空间白名单（逗号分隔） |
| `controller.passthroughLabelPrefixes` | `""` | 非 Kueue 标签透传白名单前缀（逗号分隔，如 `workspace.scclabs.dev/`） |
| `controller.allowedModelNamespaces` | `""` | 允许跨命名空间挂载 `ModelCache` 的白名单（留空仅同命名空间） |
| `controller.rdmaResourceName` / `rdmaPerWorker` | `rdma/hca` / `1` | 独立任务默认 RDMA 扩展资源名与数量（`InstanceType` 优先） |
| `controller.datasetCSIDriver` | `""` | `spec.datasetMounts[].uri` 使用的 CSI 驱动名（留空时仅允许 PVC 挂载，避免私有硬编码） |
| `controller.allowedDatasetURISchemes` | `s3,tos,oss,gs,cos` | `datasetMounts[].uri` 允许的协议白名单 |
| `controller.prometheusURL` / `gpuUtilMetric` / `prometheusCAFile` / `prometheusBearerTokenFile` | `""` / `DCGM_FI_DEV_GPU_UTIL` | 可选 Prometheus/VictoriaMetrics 地址、异构 GPU/NPU 利用率指标名（支持 AMD ROCm / Ascend NPU）与自动热重载 CA/Bearer Token 认证 |
| `controller.executionBackend` | `trainer` | 底层执行后端：`trainer`（Kubeflow Trainer v2，默认）或 `jobset`（零 Trainer 依赖的原生 JobSet，Helm RBAC 自动按后端切换） |
| `controller.deleteFinishedTasksAfterSeconds` | `-1` | 可选终态 `TrainTask` CR 自动 GC 保留秒数（`-1` 关闭，默认仅按 `defaultTTLSecondsAfterFinished` 清理子资源） |
| `controller.configFile` | `""` | 可选结构化 YAML 配置文件路径（搭配 `extraVolumes`/`extraVolumeMounts` 挂载，显式 CLI 参数优先生效） |
| `controller.unhealthyNodeConditions` / `unhealthyNodeTaints` | `""` | 确认硬件故障的节点 Condition / 污点（如 `scclabs.dev/node-unhealthy`） |
| `controller.enableNodeReporting` / `enableWorkspaceIntegration` / `enableModelHubIntegration` | `false` | 可选外部生态适配器开关（默认全部关闭，Helm RBAC 按开关条件渲染） |
| `controller.enablePerTaskMetrics` | `false` | 是否暴露高基数任务级计量指标（默认 `false` 保持 O(namespaces) 常数基数） |
| `controller.watchNamespaces` | `""` | 可选限制 Informer 监听的命名空间白名单（留空为全集群） |
| `controller.shardCount` / `shardID` / `shardLabelSelector` | `1` / `0` / `""` | 水平分片与服务端 Informer 标签预过滤（含按分片独立选主 Lease） |
| `extraVolumes` / `extraVolumeMounts` / `topologySpreadConstraints` | `[]` | 控制器自定义卷挂载（如 Prometheus CA/Token Secret、YAML `--config`）与拓扑分布约束 |
| `podDisruptionBudget.enabled` / `minAvailable` | `false` / `1` | 可选高可用 `PodDisruptionBudget` |
| `metrics.enabled` / `metrics.secure` / `metrics.port` | `true` / `true` / `8443` | Prometheus 指标（自动配置 TokenReview/SAR RBAC；ServiceMonitor 支持自定义 CA 校验） |
| `webhook.enabled` / `webhook.failurePolicy` | `true` / `Fail` | 准入校验 Webhook（覆盖 `TrainTask`，默认排除 `kube-system` 与自身命名空间防死锁） |
| `crds.install` / `crds.keep` | `true` / `true` | 安装/升级 `TrainTask` CRD，`helm uninstall` 默认保留 |

## 安全与权限边界

- **纯内核最小权限**：Operator **不拥有任何 `secrets` 权限**，无多余 `finalizers` 或 `configmaps` 权限；外部生态 API Group（`workspace.scclabs.dev`、`modelhub.scclabs.dev`、`nodehealth.scclabs.dev`、`networking.k8s.io`）默认完全不出现在渲染后的 ClusterRole 中，仅在显式开启对应开关时注入。
- **Webhook 强一致与纵深防御**：默认 `webhook.failurePolicy: Fail` 覆盖 `TrainTask`；即使集群无 cert-manager 关闭 Webhook，控制器仍复用 `pkg/validation` 在调谐入口执行纵深校验。
- **节点与跨组件权限**：对 `nodes` 仅只读（`get/list/watch`），开启 `enableNodeReporting` 后对 `nodereports` 仅 `create` 且写入前强制执行 `naming.RedactSecrets` 凭据脱敏；对 `services` 仅管理任务自身暴露端口的 ClusterIP Service 并在终态自动清理。
- **凭据与网络安全**：`envFrom`、`configMounts` 与 `datasetMounts[].secretRef` 均由 kubelet / CSI 驱动在节点侧消费；内置预检（无 `customCommand`）不注入 `envFrom` 且对路径执行 POSIX 单引号转义；`TaskNetworkPolicy` 限制暴露端口仅同命名空间及白名单命名空间可访问，并阻断 `169.254.0.0/16`、`100.100.100.200/32`、`fd00:ec2::254/128` 与 `fe80::/10`。
- **Worker 安全**：默认注入 `privileged: false`、`allowPrivilegeEscalation: false`、`capabilities.drop: ["ALL"]`（RDMA 按 `allowRDMAIPCLock` 决定是否保留 `IPC_LOCK`，PSA `baseline` 集群可设 `false`）与 `seccompProfile: RuntimeDefault`。

## 可选联动独立组件 `scclabs/nodehealth`

当显式开启 `--set controller.enableNodeReporting=true` 时，`training` 可与独立仓库 [`scclabs/nodehealth`](https://github.com/scclabs/nodehealth) 协同完成节点隔离与主动诊断：

- `training` 在最先失败容器摘要命中上下文精确匹配的 NVIDIA/AMD/Ascend 灰故障特征、预检（`preflightCheck`）失败或用户通过 `spec.excludedNodes` 摘除活跃节点时，自动脱敏并提交 `Suspected` `NodeReport`。
- 建议同时配置 `controller.unhealthyNodeTaints: "scclabs.dev/node-unhealthy"`（勿配 `node-suspected`）。
