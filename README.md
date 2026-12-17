# Training

基于原生 **JobSet** 与 **Kueue** 的零外部耦合云原生分布式 GPU 训练任务执行内核（API Group：`training.scclabs.dev/v1alpha1`）。可选通过标准 SPI 适配器按需对接集群机型目录（`workspace.scclabs.dev`）、模型缓存（`modelhub.scclabs.dev`）与节点健康诊断（[`scclabs/nodehealth`](https://github.com/scclabs/nodehealth)），默认全部关闭以保持零外部 CRD 依赖与最小权限面。

## 核心能力与 CRD

| CRD | API Group | 作用域 | 说明 |
| --- | --- | --- | --- |
| `TrainTask` | `training.scclabs.dev/v1alpha1` | Namespace | 分布式训练任务：纯原生 `JobSet` 执行、单/多角色异构拓扑（支持 PyTorch / Ray / MPI / 自定义分布式脚本）、Kueue 成组排队与 TAS、三本独立容错预算、节点灰故障隔离、失败保留现场、受控端口暴露与原生 Sidecar |

关键特性：
- **纯原生 JobSet 与多角色异构编排**：直接渲染 Kubernetes `JobSet`（零 Kubeflow Trainer 依赖），自动注入标准 `PET_*`（`PET_NNODES`/`PET_NODE_RANK`/`PET_MASTER_ADDR`/`PET_MASTER_PORT`/`PET_NPROC_PER_NODE`）、`JOBSET_DNS_SUBDOMAIN`、`MASTER_ADDR`/`NODE_RANK`/`NNODES` 及多角色拓扑变量（`ROLE_NAME`/`ROLE_INDEX`/`LEADER_ADDR`/`<ROLE>_HOST`/`<ROLE>_REPLICAS`）；通过 `spec.roles[]` + `completionPolicy: All|Leader` 支持 PyTorch DDP/FSDP、Ray Head+Worker、MPI Launcher+Worker 与 RLHF 异构任务。
- **成组排队与三本独立容错预算**：支持 Kueue 整任务准入与 TAS 拓扑感知调度、`maxRestarts` / `maxPreemptions` / `maxNodeFailures` 三类独立预算与 ±20% 随机抖动指数退避、最先失败容器上下文灰故障识别（覆盖 NVIDIA/AMD/Ascend 特征）与基于 `Pod.spec.nodeName` 索引的 O(1) 节点失健监听与自动排除。
- **统一卷模型与失败保留现场**：`spec.volumes[]` 与 DevBox 保持风格一致（支持 `persistentVolumeClaim`、`configMap`、`secret`、`emptyDir` 一选一与路径/防穿越校验），搭配独立 `spec.modelMounts[]`（ModelHub SPI）；支持 `spec.debug.retainOnFailureSeconds` 失败保留现场进入 `DebugHolding` 供 `kubectl exec` 排查及 `spec.debug.release=true` 提前释放。
- **受控服务暴露与原生 Sidecar**：支持 `spec.ports[]` / `role.ports[]` / `sidecars[].ports[]` 自动创建指向 Rank-0 的 ClusterIP Service 并回填 `status.endpoints[]`，原生 K8s `spec.sidecars[]`（如 TensorBoard、`sshd`）随主容器退出自动回收，任务终止自动清理 Service。
- **纯声明式生命周期与 O(1) 精简状态**：统一由 `spec.suspend`、`spec.resumeToken`、`spec.runID`、`spec.excludedNodes`、`spec.debug.release` 控制生命周期（配套 `kubectl-training` 插件）；`TrainTaskStatus` 保持常数级大小（仅存 `workerSummary` 与控制面 `meteredSeconds` 标量），详细计量交由外部 `metering` 组件基于 Pod 独立采集。
- **极简最小权限与零耦合扩展**：控制器无 `secrets`、`configmaps`、`pods/log`、`networking.k8s.io`、`trainer.kubeflow.org` 权限，不内嵌 Web UI、不做外呼 HTTP 推送；默认 `webhook.failurePolicy: Fail` 与纵深防御双重校验，仅按启用开关渲染对应外部 SPI RBAC；支持结构化 `--config` YAML、`Status().Patch` 增量补丁与 O(1) `MetricsStore`。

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
| [`docs/crd.md`](docs/crd.md) | `TrainTask` 字段参考（含 `volumes[]`、PyTorch/Ray/MPI/TensorBoard 范式与 v0.9.0 迁移说明） |
| [`docs/deployment.md`](docs/deployment.md) | 前置条件、Helm 安装与参数、安全边界（含 Metrics Auth RBAC）与 `nodehealth` 联动 |
| [`docs/operations.md`](docs/operations.md) | 常用检查命令、声明式生命周期控制（及 `kubectl-training`）与常见故障速查 |
| [`docs/development.md`](docs/development.md) | 代码结构、测试与契约测试、Lint 及发布流程 |

## 许可

Apache-2.0，详见 [LICENSE](LICENSE)。
