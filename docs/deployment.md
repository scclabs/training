# 部署、配置与安全边界

## 前置条件

1. Kubernetes ≥ 1.28（原生 Sidecar 与 Indexed Job 标签需要 1.28+），已安装 **Kubeflow Trainer v2** 与 **JobSet**。
2. 如需成组排队与 TAS 拓扑感知调度，安装 **Kueue**（`kueue.x-k8s.io/v1beta2`）并在 `integrations.frameworks` 启用 `trainer.kubeflow.org/trainjob`。
3. 默认启用 Webhook 证书（依赖 **cert-manager** 与名为 `selfsigned-cluster-issuer` 的 `ClusterIssuer`）。

## 安装 `trainjob`

```bash
helm upgrade --install trainjob oci://ghcr.io/scclabs/charts/trainjob \
  --namespace trainjob-system --create-namespace
```

集群无 cert-manager 时：

```bash
helm upgrade --install trainjob oci://ghcr.io/scclabs/charts/trainjob \
  --namespace trainjob-system --create-namespace \
  --set webhook.enabled=false
```

[`charts/trainjob/values.yaml`](../charts/trainjob/values.yaml) 核心参数：

| Key | 默认值 | 说明 |
| --- | --- | --- |
| `replicaCount` / `leaderElection` | `2` / `true` | 控制器副本与选主 |
| `controller.gpuNodeLabel` / `gpuResourceName` / `gpuTolerationKeys` | `nvidia.com/gpu.product` / `nvidia.com/gpu` / `nvidia.com/gpu` | GPU 型号标签、扩展资源名与容忍污点 |
| `controller.spotTolerationKeys` / `spotPriorityClass` / `guaranteedPriorityClass` | `""` | Spot 算力额外容忍污点及 Kueue `WorkloadPriorityClass` 映射 |
| `controller.sharedMemoryRatio` | `0.5` | `/dev/shm` 占内存上限比例 |
| `controller.workerServiceAccount` / `allowCustomServiceAccount` | `""` / `false` | worker Pod ServiceAccount 与任务级自定义开关 |
| `controller.defaultQueueName` / `enforceDefaultQueue` | `""` / `false` | 全局默认 LocalQueue 及是否禁止 `queue-name=none` 跳过 |
| `controller.allowHostNetwork` / `strictWorkerSecurity` | `true` / `true` | `hostNetwork` 许可与严格容器安全上下文 |
| `controller.enableTaskNetworkPolicy` | `false` | 单任务 NetworkPolicy（同任务互访 + 显式暴露端口入站 + 拦截云元数据出站） |
| `controller.passthroughLabelPrefixes` | `""` | 非 Kueue 标签透传白名单前缀（逗号分隔，如 `workspace.scclabs.dev/`） |
| `controller.allowedModelNamespaces` | `""` | 允许跨命名空间挂载 `ModelCache` 的白名单（留空仅同命名空间） |
| `controller.rdmaResourceName` / `rdmaPerWorker` | `rdma/hca` / `1` | 独立任务默认 RDMA 扩展资源名与数量（`InstanceType` 优先） |
| `controller.datasetCSIDriver` | `csi.s3.scclabs.dev` | `spec.datasetMounts[].uri` 渲染使用的 CSI 驱动名 |
| `controller.prometheusURL` | `""` | 可选 Prometheus/VictoriaMetrics HTTP 地址，用于 DCGM GPU 低利用率治理 |
| `controller.unhealthyNodeConditions` / `unhealthyNodeTaints` | `""` | 确认硬件故障的节点 Condition / 污点（如 `scclabs.dev/node-unhealthy`） |
| `controller.enableNodeReporting` / `enableWorkspaceIntegration` / `enableModelHubIntegration` | `true` | 外部组件按需解耦开关 |
| `controller.enablePerTaskMetrics` | `true` | 是否暴露任务级计量指标（超大集群可设 `false` 保持 O(namespaces) 基数） |
| `controller.shardCount` / `shardID` | `1` / `0` | 水平分片参数 |
| `metrics.enabled` / `metrics.secure` / `metrics.port` | `true` / `true` / `8443` | Prometheus 指标（自动配置 TokenReview/SAR RBAC） |
| `webhook.enabled` / `webhook.failurePolicy` | `true` / `Ignore` | 准入校验 Webhook |
| `crds.install` / `crds.keep` | `true` / `true` | 安装/升级 `TrainTask` 与 `TrainTaskGroup` CRD，`helm uninstall` 默认保留 |

## 安全与权限边界

- **纯内核最小权限**：Operator **不拥有任何 `secrets` 权限**，不内嵌 Web UI，不向外部发起通知或计费 HTTP 推送（零 SSRF 面）。
- **节点与跨组件权限**：对 `nodes` 仅只读（`get/list/watch`），对 `nodereports` 仅 `create`，对 `services` 仅管理任务自身暴露端口的 ClusterIP Service。
- **凭据安全**：`envFrom`、`configMounts` 与 `datasetMounts[].secretRef` 均由 kubelet / CSI 驱动在节点侧消费，控制器永不读取 Secret 内容。
- **Worker 安全**：默认注入 `privileged: false`、`allowPrivilegeEscalation: false`、`capabilities.drop: ["ALL"]`（RDMA 保留 `IPC_LOCK`）与 `seccompProfile: RuntimeDefault`。

## 联动独立组件 `scclabs/nodehealth`

节点的自动隔离、NPD 硬件采集、疑似故障聚合与主动诊断压测（含集群多机通信基准验收）由独立仓库 [`scclabs/nodehealth`](https://github.com/scclabs/nodehealth) 完成：

- `trainjob` 在最先失败容器摘要命中 NVIDIA/AMD/Ascend 灰故障特征、预检（`preflightCheck`）失败或用户通过 `spec.excludedNodes` 摘除活跃节点时，自动提交 `Suspected` `NodeReport`。
- 建议在 `trainjob` values 中配置 `controller.unhealthyNodeTaints: "scclabs.dev/node-unhealthy"`（勿配 `node-suspected`）。
