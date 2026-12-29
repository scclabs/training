# Training

基于原生 **JobSet** 的零外部平台耦合、可独立运行的云原生分布式训练任务编排与增强内核（API Group：`training.scclabs.dev/v1alpha1`）。采用**双轨共享内核**架构：
- **轨道 A（`TrainTask` 全量编排，`traintask.enabled: true`）**：提供完整 1:N 多轮容错编排、三本独立预算、声明式生命周期与统一 `spec.roles[]` 异构拓扑。
- **轨道 B（`Enhancer` 开源工作负载外置增强，`enhancer.enabled: true`）**：零外部框架 Go/CRD 依赖，通过精准作用域 Webhook + 旁路诊断控制器，直接为原生 **Kubeflow Trainer v2（`TrainJob` → `JobSet`）**、原生 `JobSet` 以及 **KubeRay / Volcano / `PyTorchJob` / `MPIJob` / 独立 Pod** 无侵入注入就地预检、内置纯 Go `ssh`/`sshd` + `hostfile`、失败保留现场、快速失败策略、受控端点 Service 与 `SuspectedNodeFault` 灰故障事件——既可与 `TrainTask` 双轨共存，也可零 CRD 纯外挂独立安装（`values-enhancer.yaml`）。

不绑定特定 AI 框架（PyTorch / Ray / MPI / RLHF），也不绑定任何外部平台 CRD——仅提供可组合的通用分布式机制，开箱即用；可选联动 Kueue（成组排队与 TAS），疑似节点故障统一通过标准 Kubernetes Warning Event（`SuspectedNodeFault`）对外暴露。

## 核心能力与 CRD

| CRD | API Group | 作用域 | 说明 |
| --- | --- | --- | --- |
| `TrainTask` | `training.scclabs.dev/v1alpha1` | Namespace | 分布式训练任务：纯原生 `JobSet` 执行、统一 `spec.roles[]` 异构拓扑、K8s 原生 `ResourceList` 与 `command`/`args`/`script`、可组合通用机制（`dependsOn`/`readyCheck`/`hostfile`/`ssh`/`restartPolicy: Pod`/`successPolicy`/`fastFailExitCodes`）、Kueue 成组排队与 TAS、三预算容错隔离、灰故障隔离与失败保留现场 |

关键特性：
- **统一角色拓扑与框架无关可组合机制**：全部单角色/多角色作业统一通过 `spec.roles[]`（1–8 个角色）声明；资源直接使用 K8s 原生 `ResourceList`（支持 `nvidia.com/gpu`、`nvidia.com/mig-*`、`amd.com/gpu`、`huawei.com/Ascend910`、自定义 RDMA 资源名等），`command`/`args` 保持原生 exec argv、`script` 运行 POSIX shell 脚本。按需组合 `successPolicy`（`All|Any` + `targetRoles`）、`dependsOn`（`Ready|Complete`）、`readyCheck`（独立 `startupProbe`）、`rendezvousScope`（`Task|Role|None`）、`restartPolicy: Round|Pod`（分层爆炸半径）、零 ConfigMap `hostfile` 与内置纯 Go `ssh`/`sshd`（自动生成一次性不可变 Ed25519 Secret，业务镜像无需预装 OpenSSH，零特权兼容非 root）。
- **零外部平台耦合，兼容任意 Mutating Webhook**：核心不包含任何外部平台 CRD（无 `InstanceType` / `ModelCache` / `NodeReport` 依赖）；需要对接外部机型展开或模型卷注入平台时，仅需在 `spec.podLabels` / `roles[].podLabels` 写入选择器标签，控制器自动从落盘的 `JobSet` 回读最终有效资源与 GPU 型号到 `status.roles[]` 与 `status.resolvedTotalGPUs`。
- **成组排队、拓扑感知与三本独立容错预算**：可选对接 Kueue（通过 `kueue.x-k8s.io/queue-name` / `priority-class` 标签与 `spec.topology` TAS 注解，无 Kueue 自动降级为独立 `PodAffinity`），支持 `spec.schedulerName`（Volcano/YuniKorn 等）与 `spec.priorityClassName`；提供 `maxRestarts` / `maxPreemptions` / `maxNodeFailures` 三类独立预算、`fastFailExitCodes` 快速失败、可配置 `extraNodeFaultPatterns` 灰故障自动隔离（归入 `NodeFailure` 预算，不被 `fastFailExitCodes` 误杀）与标准 K8s Warning Event（`SuspectedNodeFault`，携带 `Related: Node`）。
- **失败保留现场、受控端口暴露与原生 Sidecar**：支持 `spec.debug.retainOnFailureSeconds` 进入 `DebugHolding`（独立 `readinessProbe`，与 `readyCheck` 的 `startupProbe` 正交）及边沿触发 `spec.debug.releaseToken` 提前释放；支持 `roles[].ports[]` / `sidecars[].ports[]` 自动创建 `Leader`/`All` ClusterIP Service 并回填 `status.endpoints[]`，任务终态自动回收。
- **独立开箱安装、薄控制器职责边界与极简最小权限**：默认 Helm `values.yaml` 零前置依赖（仅需 JobSet，无需 cert-manager / Prometheus / Kueue），生产环境叠加 `values-production.yaml` 启用高可用、Fail-closed Webhook 与 cert-manager TLS Metrics；控制器默认采用安全的 PSS-Baseline worker Pod 渲染默认值（`allowHostNetwork: false`、`strictWorkerSecurity: true`、未设 SA 时禁用 Token 自动挂载），集群级多租户 PodSpec 安全护栏与租户 RBAC/PriorityClass/RuntimeClass/Scheduler 策略交由集群策略层（`workspace` / PSA / ValidatingAdmissionPolicy / Kyverno / OPA）统一执行；控制器永不读取/列举/修改/删除 `secrets`（自动生成 SSH Secret 仅按需盲写 `create`，可通过 `rbac.autoSSHSecret=false` 关闭），且始终无 `configmaps`、`pods/log`、`networking.k8s.io`、`finalizers` 权限。

## 快速开始

仅安装了 JobSet 的独立集群（零外部依赖，开箱即用）：

```bash
helm upgrade --install training oci://ghcr.io/scclabs/charts/training \
  --namespace training-system --create-namespace
```

生产环境（启用 2 副本高可用、cert-manager TLS Webhook、cert-manager HTTPS Metrics、PDB）：

```bash
helm upgrade --install training oci://ghcr.io/scclabs/charts/training \
  --namespace training-system --create-namespace \
  -f charts/training/values-production.yaml
```

仅作为开源训练框架（Kubeflow Trainer v2 / JobSet / KubeRay / Volcano）外置增强组件运行（零 `TrainTask` CRD，需 cert-manager）：

```bash
helm upgrade --install training oci://ghcr.io/scclabs/charts/training \
  --namespace training-system --create-namespace \
  -f charts/training/values-enhancer.yaml
```

提交示例任务并观察状态：

```bash
kubectl create namespace training-demo
kubectl -n training-demo apply -f examples/verification/01-basic.yaml
kubectl -n training-demo get traintasks -w
```

## 文档索引

| 文档 | 内容 |
| --- | --- |
| [`docs/quickstart.md`](docs/quickstart.md) | 从独立安装到第一个分布式/多角色任务、可组合机制与声明式运维 |
| [`docs/architecture.md`](docs/architecture.md) | 架构原理、可组合机制渲染、状态机、原因码、Conditions 与监控指标 |
| [`docs/crd.md`](docs/crd.md) | `TrainTask` 字段参考（PyTorch / Ray / MPI / RLHF 组合范式与 v0.9.x → v0.10.0 迁移指南） |
| [`docs/deployment.md`](docs/deployment.md) | 前置条件、Helm Overlay（standalone / production / workspace）、配置参数与安全边界 |
| [`docs/operations.md`](docs/operations.md) | 常用检查命令、声明式生命周期控制（及 `kubectl-training`）与常见故障速查 |
| [`docs/development.md`](docs/development.md) | 代码结构、测试与契约测试、Lint 及发布流程 |
| [`docs/dual-track-enhancer-design.md`](docs/dual-track-enhancer-design.md) | 双轨共享内核与开源训练工作负载外置增强设计方案（配套示例见 [`examples/enhancer/`](examples/enhancer/)） |

## 许可

Apache-2.0，详见 [LICENSE](LICENSE)。
