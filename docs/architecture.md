# 架构与状态机

## 整体架构

```text
TrainTask (training.scclabs.dev/v1alpha1)
   │  统一 roles[] 拓扑 / 可组合机制 / 预算与运行计时 / 声明式生命周期 / 节点隔离 / 保留现场 / 端点 Service
   │  直接渲染原生 JobSet（有队列时打 Kueue 标签并以 suspend: true 创建）
   ▼
JobSet (jobset.x-k8s.io/v1alpha2, failurePolicy.maxRestarts=0)
   │  每个 role 映射 1 个 Indexed ReplicatedJob（支持 dependsOn / SuccessPolicy / BackoffLimit）
   │  按需注入 training-bootstrap (hostfile/topology/ssh_config) 与 training-sshd (非特权原生 Sidecar)
   │  外部 Mutating Webhook（如 Workspace）可在准入阶段透明改写 PodTemplate，控制器从落盘 JobSet 回读有效规格
   │  Kueue：配额足够时整任务准入并 unsuspend；不装 Kueue 则直接调度（支持 schedulerName / priorityClassName）
   ▼
batch/v1 Indexed Job → Pod(role × N) + Native Sidecars
```

Operator 为每一轮运行直接渲染独立的原生 `JobSet`（无外部平台或框架耦合），JobSet 的 `failurePolicy.maxRestarts` 固定为 `0`——跨轮重启、带抖动退避与节点排除账本由 Operator 统一管理；单个角色的局部容错可通过 `role.restartPolicy: Pod` 下放至该子 Job 的 `backoffLimit`。

## 核心能力与实现机制

| 能力 | 实现机制 |
| --- | --- |
| 统一角色与可组合机制 | 所有任务通过 `spec.roles[]` 映射 `ReplicatedJob`；支持 `successPolicy`（`All\|Any` + `targetRoles`）、`dependsOn`（`Ready\|Complete` 有向无环编排）、`readyCheck`（独立 `startupProbe`）、`rendezvousScope`（`Task\|Role\|None`）、`restartPolicy: Round\|Pod`（分层故障爆炸半径）、`spreadPolicy`（`Preferred\|Required\|None`） |
| 零 ConfigMap `hostfile` 与零 Secret RBAC `ssh` | 开启 `spec.hostfile` / `spec.ssh` 时自动挂载 16Mi `emptyDir`（`/var/run/training`）与 `training-bootstrap` initContainer 生成确定性 `hostfile`、`topology.json` 与 `ssh/config`；`ssh.serverRoles` 自动注入非特权 `training-sshd` 原生 Sidecar 并由 kubelet `0400` 只读挂载用户提供的同命名空间 Secret |
| 原生资源、外部 Webhook 兼容与自动回读 | 用户使用 K8s 原生 `ResourceList` 对称渲染 Requests == Limits；当通过 `podLabels` 对接外部 Mutating Webhook（如 Workspace 机型展开）时，控制器在调谐期自动从落盘的 `JobSet` 回读最终生效的 `resources`/`gpus`/`gpuType` 写入 `status.roles[]` 与 `status.resolvedTotalGPUs`，绝不改写用户 `spec` |
| 排队、调度器与拓扑感知 | 有队列时打 `kueue.x-k8s.io/queue-name` 并以 `suspend: true` 创建；支持 `spec.topology`（`required\|preferred\|unconstrained` 映射 Kueue TAS 注解，无队列降级为 `podAffinity`）；独立集群支持 `spec.schedulerName` 与 `spec.priorityClassName` |
| 三本独立容错预算与快速失败 | `maxRestarts`（默认 10）、`maxPreemptions`（默认 40）、`maxNodeFailures`（默认 20）互不侵占，支持 ±20% 抖动指数退避；命中 `faultTolerance.fastFailExitCodes` 直接进入 `Failed(FastFailExitCode)` 不消耗重试预算；`startupTimeoutSeconds` 可按大镜像自定义（覆盖 `readyCheck` 探针窗口） |
| 失败保留现场（`debug`） | `spec.debug.retainOnFailureSeconds` 包装主命令（向子进程透传 `SIGTERM`/`SIGINT`），非 0 退出时写标志文件使 `readinessProbe` 变 `False` 但保持容器 `Running`（与 `readyCheck` 的 `startupProbe` 完全正交），控制器进入 `DebugHolding`；推荐通过边沿触发 `spec.debug.releaseToken` 提前释放 |
| 节点隔离、标准事件与可选 `NodeReport` | 基于 Pod `spec.nodeName` 字段索引 O(1) 监听节点失健；灰故障匹配覆盖 NVIDIA/AMD/Ascend 及 `--extra-node-fault-patterns` 自定义正则；每次检测到节点疑似故障**始终发送标准 K8s Warning Event（`SuspectedNodeFault`）**，仅在显式开启 `--enable-node-reporting=true` 时额外通过 `FaultSink` 脱敏提交 `NodeReport` |
| O(1) 精简状态与计量解耦 | `TrainTaskStatus` 仅保留常数级字段（`workerSummary`、有界 `roles[] <= 8`、`meteredSeconds` 标量），详细 GPU/存储账单交由外部 `metering` 组件独立采集 |

## 状态机与阶段流转

```text
Queued → Starting → Running ────────────────→ Succeeded
   ↑         │          │   ├→ DebugHolding ─┐
   │         │          │   ├→ Recovering ───┴→ (下一轮) Starting
   └─────────┴──────────┴───┴→ Failed / Stopped / Interrupted
```

- `Starting` 子步骤（`status.startingStep`）：`AllocatingResources` → `MountingStorage` → `PullingImage` → `StartingContainers`。
- `DebugHolding`：worker 容器非 0 退出后保持存活等待排查，到达 `status.debugHoldUntil` 或设置新的 `spec.debug.releaseToken`（或 `spec.debug.release=true`）后结束本轮。
- `Recovering`：±20% 抖动指数退避（最长 60s），`status.round` 自增并重建新一轮 `JobSet`。

## 原因码（`status.reason`）

| 原因码 | 触发条件 | 消耗预算 | 走向 |
| --- | --- | --- | --- |
| `Succeeded` | `JobSet` `Completed=True`（满足 `successPolicy`） | 无 | `Succeeded` |
| `ExitCode` | `restartPolicy: Round` 角色容器非 0 退出（且节点健康） | `maxRestarts` | `DebugHolding` / `Recovering` / `Failed(RestartsExhausted)` |
| `FastFailExitCode` | 退出码命中 `faultTolerance.fastFailExitCodes` | 无 | `Failed` |
| `StartupCheckFailed` | 镜像拉取/配置错误、下游 `JobCreationFailed`/`FailedCreate` 确定性拒绝，或超 `startupTimeoutSeconds` 未就绪 | `maxRestarts` | `Recovering` / `Failed(RestartsExhausted)` |
| `NodeFailure` | 节点失健、命中不健康 Condition/Taint、或 `spec.excludedNodes` 命中运行节点 | `maxNodeFailures` | `Recovering`（排除节点）/ `Interrupted(NodeFailuresExhausted)` |
| `Preempted` | Pod `Evicted`、Kueue 重新挂起、本轮 `JobSet` 或健康节点 Pod 被删除 | `maxPreemptions` | `Recovering` / `Interrupted(PreemptionsExhausted)` |
| `MaxRuntimeExceeded` | `meteredSeconds` 达上限（或 `JobSet` `DeadlineExceeded`） | 无 | `Failed` |
| `QueueTimeout` | 单次排队超 `queueTimeoutSeconds` | 无 | `Interrupted` |
| `UserStopped` | `spec.suspend=true` | 无 | `Stopped` |

## Conditions 与 Prometheus 指标

- `TrainTask` Conditions：`SpecValid`、`Admitted`、`WorkersReady`、`Stopped`、`DebugHolding`（全部常量导出于 `api/v1alpha1`）。
- Prometheus 控制面指标（零高基数任务级序列）：
  - `training_round_terminations_total{reason}`
  - `training_task_terminal_total{phase,reason}`
  - `training_admission_rejections_total{reason}`
  - `training_node_reports_total{source,result}`
  - `training_queue_wait_seconds{queue}`
  - `training_startup_seconds{gpu_type}`
  - `training_tasks{phase}`
  - `training_active_gpus`、`training_active_gpus_by_namespace{namespace,gpu_type}`
  - `training_excluded_nodes`（跨任务按唯一节点去重计数）
