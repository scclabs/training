# Training

基于 **Kubeflow Trainer v2** 与 **Kueue** 的零外部耦合云原生分布式 GPU 训练任务执行内核（API Group：`training.scclabs.dev/v1alpha1`）。可选通过标准 SPI 适配器按需对接集群机型目录（`workspace.scclabs.dev`）、模型缓存（`modelhub.scclabs.dev`）与节点健康诊断（[`scclabs/nodehealth`](https://github.com/scclabs/nodehealth)），默认全部关闭以保持零外部 CRD 依赖与最小权限面。

## 核心能力与 CRD

| CRD | API Group | 作用域 | 说明 |
| --- | --- | --- | --- |
| `TrainTask` | `training.scclabs.dev/v1alpha1` | Namespace | 分布式训练任务：单角色/多角色异构拓扑（PyTorch/Ray/MPI/Plain）、成组排队、弹性容错、启动预检、失败保留现场、异步批量硬件空转治理与分层按段计量 |
| `TrainTaskGroup` | `training.scclabs.dev/v1alpha1` | Namespace | 批量作业编排：显式 `members`（零默认值 `TrainTaskSpecOverride` 覆盖）、`maxParallelism` 并发限流、令牌桶创建限流、`suspend` 与 `failurePolicy` 快停 |

关键特性：
- **多角色异构与多框架编排**：支持 `spec.roles[]`（如 Ray Head + Worker、RLHF Actor + Rollout、MPI Launcher + Worker）与 `completionPolicy: All|Leader`，自动注入 `ROLE_NAME`、`ROLE_INDEX`、`LEADER_ADDR`、`RAY_HEAD_ADDR`、`MPI_HOSTLIST` 等拓扑变量，按角色独立反亲和打散。
- **成组排队与三层诊断容错**：支持 Kueue 整任务准入与 TAS 拓扑感知调度、`maxRestarts` / `maxPreemptions` / `maxNodeFailures` 三类独立预算与随机抖动指数退避、启动前预检（`preflightCheck`）、异步批量异构 GPU/NPU 利用率治理（可配置 `--gpu-util-metric` 且支持 Token/CA 热重载）与日志僵死看门狗、最先失败容器上下文灰故障识别（含 NVIDIA/AMD/Ascend 特征）与故障节点自动排除。
- **弹性扩缩与分层计量**：支持 `spec.elastic`（`minWorkers..maxWorkers` 故障降级缩容续跑）与 `spec.capacityType`（`Guaranteed`/`Spot` 优先级映射与分档计费标签），按段记录 `status.segments[]`（精确统计容器实际运行时间与异构多角色 `totalGPUs` / `resolvedTotalGPUs`）。
- **失败保留现场与受控服务暴露**：支持 `spec.debug.retainOnFailureSeconds` 失败保留容器现场（进入 `DebugHolding` 供 `kubectl exec` 排查，支持 `spec.debug.release=true` 提前释放）、受控 `spec.ports[]` ClusterIP Service 暴露与原生 K8s `spec.sidecars[]`（如 TensorBoard）；任务终止自动回收 Service 与 NetworkPolicy。
- **纯声明式生命周期与零耦合扩展**：统一由 `spec.suspend`、`spec.resumeToken`、`spec.runID`、`spec.excludedNodes`、`spec.debug.release` 控制生命周期（配套 `kubectl-training` 插件，提供零外部依赖的 `from-pod` 一键生成）；可选按需启用 `instanceTypeRef`、`modelMounts`、`NodeReport` 上报与 `datasetMounts`（任意合规 CSI 驱动或 PVC）。
- **极简最小权限与高扩展架构**：控制器不内嵌 Web UI、不读 `Secret`、不做外呼通知/计费推送；支持 Kubeflow Trainer v2 或零 Trainer 依赖的原生 `JobSet` 双执行后端（`--execution-backend`）、结构化 `--config` YAML 配置；默认 `webhook.failurePolicy: Fail` 与纵深防御双重校验，仅按启用开关渲染对应外部 RBAC；采用精确事件驱动 Requeue、`Status().Patch` 增量补丁、精确整数 `O(1)` 锁外发送指标存储、全栈分片与缓存裁剪，支持超大集群规模运行。

## 快速开始

使用 Helm 安装 `training`：

```bash
helm upgrade --install training oci://ghcr.io/scclabs/charts/training \
  --namespace training-system --create-namespace
```

集群未安装 `cert-manager` 时：

```bash
helm upgrade --install training oci://ghcr.io/scclabs/charts/training \
  --namespace training-system --create-namespace \
  --set webhook.enabled=false
```

提交示例任务并观察状态：

```bash
kubectl create namespace training-demo
kubectl apply -f examples/verification/01-basic.yaml
kubectl -n training-demo get traintasks -w
```

## 文档索引

| 文档 | 内容 |
| --- | --- |
| [`docs/quickstart.md`](docs/quickstart.md) | 从安装到第一个多机/多角色任务的实战路径、声明式干预与排障速查 |
| [`docs/architecture.md`](docs/architecture.md) | 架构原理、核心能力实现机制、状态机、原因码、Conditions 与监控指标 |
| [`docs/crd.md`](docs/crd.md) | `TrainTask` / `TrainTaskGroup` 字段参考、多角色、预检、保留现场、数据集/模型挂载与示例索引 |
| [`docs/deployment.md`](docs/deployment.md) | 前置条件、Helm 安装与参数、安全边界（含 Metrics Auth RBAC）与 `nodehealth` 组件部署 |
| [`docs/operations.md`](docs/operations.md) | 常用检查命令、声明式生命周期控制（及 `kubectl-training`）与常见故障速查 |
| [`docs/development.md`](docs/development.md) | 代码结构、测试与契约测试、Lint 及发布流程 |

## 许可

Apache-2.0，详见 [LICENSE](LICENSE)。
