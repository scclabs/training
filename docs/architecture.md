# 架构与状态机

## 整体架构（双轨共享内核）

```text
                       ┌─────────────────────────────────────────────┐
                       │           共享内核（零外部框架耦合）            │
                       │    internal/diagnosis · internal/inject      │
                       └───────────────┬─────────────────┬───────────┘
                                       │                 │
         轨道 A: TrainTask（1:N 全量编排）               轨道 B: Enhancer（外置增强）
         ──────────────────────────────                 ──────────────────────────
TrainTask (training.scclabs.dev/v1alpha1)        Kubeflow Trainer v2 / Native JobSet
  │ roles[] / 三本预算 / 跨轮节点隔离 / 计费计时     KubeRay / Volcano / PyTorchJob / MPIJob
  ▼                                                │ 按 Namespace/Label 显式 opt-in
JobSet (managed-by=training-controller)            ▼
  │ 控制器独占，Enhancer 自动跳过                  JobSet/Pod Mutating + Validating Webhook
  ▼                                                │ 注入 preflight/ssh/hostfile/debug/
batch/v1 Indexed Job → Pod + Sidecars              │ failurePolicy + 保护 Trainer SSA UPDATE
                                                   ▼
                                                 Enhancer 旁路 Controller（自动 SSH Secret、
                                                 端点 Service、少数派预检/灰故障 SuspectedNodeFault）
```

Operator 通过两个可独立开关的运行轨道复用同一套故障诊断与运行时注入内核（详见 [`docs/dual-track-enhancer-design.md`](dual-track-enhancer-design.md)）；集群级多租户 PodSpec 安全护栏与租户 RBAC 交由集群策略层（`workspace` / PSA / ValidatingAdmissionPolicy / Kyverno / OPA）统一执行：
- **轨道 A（`TrainTask`，`--enable-traintask`）**：为每一轮运行直接渲染独立的原生 `JobSet`（零外部平台或框架耦合），JobSet 的 `failurePolicy.maxRestarts` 固定为 `0`——跨轮重启、带抖动退避与节点排除账本由 Operator 统一管理；单个角色的局部容错可通过 `role.restartPolicy: Pod` 下放至该子 Job 的 `backoffLimit`。
- **轨道 B（`Enhancer`，`--enable-enhancer`）**：不引入任何外部训练框架 Go/CRD 依赖，仅拦截显式 opt-in（`enhance.training.scclabs.dev/enabled: "true"` 注解/标签或 Namespace 标签）且非 `TrainTask` 拥有的外部 `JobSet` 与 `Pod`：
  - **所有权严格隔离**：带 `training.scclabs.dev/task` 标签或 `OwnerReference` 指向 `TrainTask` 的对象自动跳过，双轨同命名空间共存零串扰。
  - **Kubeflow Trainer v2 SSA 更新保护**：`JobSetMutator` 在 `UPDATE` 阶段保留外部控制器（如 Trainer v2 Server-Side Apply）或 Kueue 修改的 `spec.suspend`，同时还原增强字段与不可变 `spec.failurePolicy` 规则顺序，避免 CEL 不可变冲突。
  - **旁路自愈与标准事件**：`Enhancer` 旁路控制器为已落盘外部 `JobSet` 盲写创建不可变 Ed25519 SSH Secret、管理 `Leader`/`All` 端点 Service（终态自动 GC），并对 `JobSet` 及按框架标签（`ray.io/cluster`、`volcano.sh/job-name`、`training.kubeflow.org/job-name` 或 `OwnerReference`）聚合的 Pod 组执行预检静默期少数派反投毒判定、灰故障检测与 `SuspectedNodeFault` Warning Event 上报。

## 核心能力与实现机制

| 能力 | 实现机制 |
| --- | --- |
| 统一角色与可组合机制 | 所有任务通过 `spec.roles[]` 映射 `ReplicatedJob`；支持 `successPolicy`（`All\|Any` + `targetRoles`）、`dependsOn`（`Ready\|Complete` 有向无环编排）、`readyCheck`（独立 `startupProbe`）、`rendezvousScope`（`Task\|Role\|None`）、`restartPolicy: Round\|Pod`（分层故障爆炸半径）、`spreadPolicy`（`Preferred\|Required\|None`） |
| 零 ConfigMap `hostfile` 与内置纯 Go `ssh`/`sshd` | 开启 `spec.hostfile` / `spec.ssh` 时自动挂载 32Mi `emptyDir`（`/var/run/training`）与最小权限 `training-bootstrap` initContainer（仅挂载 runtime 与 ssh-key 卷），以纯 Go 静态二进制 `/training-runtime` 写入确定性 `hostfile`、`topology.json`、`ssh/config` 并安装 `/var/run/training/bin/ssh`；省略 `spec.ssh.secretName` 时控制器通过盲写 `secrets create` 自动创建不可变 Ed25519 Secret（带 `OwnerReference` 随任务 GC）；`ssh.serverRoles` 默认在主容器内以纯 Go 协程运行非特权 `sshd`（`Drop: ALL`，无需业务镜像预装 OpenSSH） |
| 原生资源、外部 Webhook 兼容与自动回读 | 用户使用 K8s 原生 `ResourceList` 对称渲染 Requests == Limits；当通过 `podLabels` 对接外部 Mutating Webhook（如 Workspace 机型展开）时，控制器在调谐期自动从落盘的 `JobSet` 回读最终生效的 `resources`/`gpus`/`gpuType` 写入 `status.roles[]` 与 `status.resolvedTotalGPUs`，绝不改写用户 `spec` |
| 排队、调度器与拓扑感知 | 有队列时打 `kueue.x-k8s.io/queue-name` 并以 `suspend: true` 创建；支持 `spec.topology`（`required\|preferred\|unconstrained` 映射 Kueue TAS 注解，无队列降级为 `podAffinity`）；独立集群支持 `spec.schedulerName` 与 `spec.priorityClassName` |
| 三本独立容错预算与快速失败 | `maxRestarts`（默认 10）、`maxPreemptions`（默认 40）、`maxNodeFailures`（默认 20）互不侵占，支持 ±20% 抖动指数退避；命中 `faultTolerance.fastFailExitCodes` 直接进入 `Failed(FastFailExitCode)` 不消耗重试预算；`startupTimeoutSeconds` 可按大镜像自定义（覆盖 `readyCheck` 探针窗口） |
| 失败保留现场（`debug`） | `spec.debug.retainOnFailureSeconds` 包装主命令（向子进程透传 `SIGTERM`/`SIGINT`），非 0 退出时写标志文件使 `readinessProbe` 变 `False` 但保持容器 `Running`（与 `readyCheck` 的 `startupProbe` 完全正交），控制器进入 `DebugHolding`；通过边沿触发 `spec.debug.releaseToken` 提前释放 |
| 节点隔离与标准事件 | 基于稀疏 Pod `spec.nodeName` 字段索引与无锁 Node 健康快照 O(1) 监听节点失健（`NodeReady=Unknown` 自动调度 1 分钟宽限期重入队计时器）；灰故障匹配覆盖 NVIDIA/AMD/Ascend 及 `--extra-node-fault-patterns` 自定义正则并归入 `NodeFailure` 预算；`StartupTimeout` 仅在少数慢节点掉队（存在已就绪同角色节点且未就绪节点 ≤ 25% 且 ≤ 4）时隔离节点；每次疑似节点故障均发送脱敏后的标准 K8s Warning Event（`SuspectedNodeFault`，携带 `Related: Node`、事件消息含来源任务 `task=<ns>/<name>`，并以注解 `training.scclabs.dev/evidence-source=tenant-pod` 标明证据来自租户可控容器输出） |
| O(1) 精简状态与高性能控制面 | `TrainTaskStatus` 仅保留常数级字段（`workerSummary`、有界 `roles[] <= 8`、`meteredSeconds` 标量）；控制面采用命名空间隔离字段索引、无锁 RCU 指标快照（HA 仅 Leader 输出集群 Gauge，高基数标签有界封顶至 64）与按需脱敏诊断事件指数退避查询 |

## 状态机与阶段流转

```text
Queued → Starting → Running ────────────────→ Succeeded
   ↑         │          │   ├→ DebugHolding ─┐
   │         │          │   │                ▼
   │         │          │   └→ Recovering ───→ (下一轮) Starting / Queued
   └─────────┴──────────┴────→ Failed / Stopped / Interrupted
```

- `Starting` 子步骤（`status.startingStep`）：`AllocatingResources` → `MountingStorage` → `PullingImage` → `StartingContainers` → `PreflightCheck`（同步汇总 `initContainerStatuses` 与主容器等待原因；只要任一 Pod 处于 `Unschedulable` 即保持 `AllocatingResources`）。
- `DebugHolding`：worker 容器（含 `Starting` 阶段 `readyCheck` 期间失败的主容器）非 0 退出后保持存活等待排查，到达 `status.debugHoldUntil` 或设置新的 `spec.debug.releaseToken` 后进入 `Recovering`（或预算耗尽进入 `Failed`）。
- `Recovering`：±20% 抖动指数退避（最长 60s），`status.round` 自增并重建新一轮 `JobSet`（重建前自动清扫任何残留旧轮次 JobSet）。

## 原因码（`status.reason`）

| 原因码 | 触发条件 | 消耗预算 | 走向 |
| --- | --- | --- | --- |
| `Succeeded` | `JobSet` `Completed=True`（满足 `successPolicy`） | 无 | `Succeeded` |
| `ExitCode` | `restartPolicy: Round` 角色容器非 0 退出（且节点健康、非硬件/集合通信灰故障） | `maxRestarts` | `DebugHolding` / `Recovering` / `Failed(RestartsExhausted)` |
| `FastFailExitCode` | 非硬件故障退出码命中 `faultTolerance.fastFailExitCodes` | 无 | `Failed` |
| `StartupCheckFailed` | 镜像拉取/配置错误、下游 `JobCreationFailed`/`FailedCreate` 确定性拒绝，或超 `startupTimeoutSeconds` 未就绪 | `maxRestarts` | `Recovering` / `Failed(RestartsExhausted)` |
| `PreflightFailed` | 作业级就地预检失败且属于配置/脚本错误、多数派/全局失败或命中 `preflight.failurePolicy=FailFast`（少数派硬件/通信预检故障归入 `NodeFailure` 隔离节点重排，且失败预检不计 `meteredSeconds`） | `maxRestarts`（`FailFast` 直接终态） | `Recovering` / `Failed` |
| `NodeFailure` | 节点失健（含 `Ready=Unknown` 超 1m 宽限期）、命中不健康 Condition/Taint、硬件/集合通信灰故障（Xid/ECC/NCCL/RDMA 等）或 `spec.excludedNodes` 命中运行节点 | `maxNodeFailures` | `Recovering`（排除节点）/ `Interrupted(NodeFailuresExhausted)` |
| `Preempted` | Pod `Evicted`、Kueue 重新挂起、本轮 `JobSet` 或健康节点 Pod 被删除 | `maxPreemptions` | `Recovering` / `Interrupted(PreemptionsExhausted)` |
| `MaxRuntimeExceeded` | `meteredSeconds` 达上限（或 `JobSet` `DeadlineExceeded`） | 无 | `Failed` |
| `QueueTimeout` | 单次排队超 `queueTimeoutSeconds` | 无 | `Interrupted` |
| `UserStopped` | `spec.suspend=true` | 无 | `Stopped` |

## Conditions 与 Prometheus 指标

- `TrainTask` Conditions：`SpecValid`、`Admitted`、`WorkersReady`、`Stopped`、`DebugHolding`（全部常量导出于 `api/v1alpha1`）。
- Prometheus 控制面指标（零高基数任务级序列，动态 `queue`/`gpu_type` 标签有界封顶 64，超出归入 `other`；HA 模式下集群级 Gauge 仅在 Leader 副本输出）：
  - `training_round_terminations_total{reason}`
  - `training_task_terminal_total{phase,reason}`
  - `training_admission_rejections_total{reason}`
  - `training_queue_wait_seconds{queue}`
  - `training_startup_seconds{gpu_type}`
  - `training_preflight_duration_seconds{gpu_type}`、`training_preflight_results_total{result,class}`
  - `training_enhancer_mutations_total{kind,feature}`、`training_enhancer_suspected_faults_total{kind,reason}`、`training_enhancer_preflight_results_total{kind,result,class}`（外置增强轨道指标）
  - `training_tasks{phase}`
  - `training_active_gpus`、`training_active_gpus_by_namespace{namespace,gpu_type}`（统计 `Running` 与 `DebugHolding` 占卡量）
  - `training_excluded_nodes`（跨任务按唯一节点去重计数）
