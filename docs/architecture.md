# 架构与状态机

## 整体架构

```text
TrainTask (training.scclabs.dev/v1alpha1)
   │  预算 / 控制面运行计时 / 声明式生命周期 / 节点隔离 / 保留现场 / 端点 Service
   │  直接渲染原生 JobSet 并打队列与优先级标签（有队列时以 suspend: true 创建）
   ▼
JobSet (jobset.x-k8s.io/v1alpha2, maxRestarts=0)
   │  单角色：1 ReplicatedJob (Indexed Job) + 自动注入 PET_* / MASTER_ADDR / NODE_RANK
   │  多角色：多 ReplicatedJob + Leader/All SuccessPolicy + JOBSET_DNS_SUBDOMAIN
   │  Kueue：配额足够时整任务准入并 unsuspend；不装则直接调度
   ▼
batch/v1 Indexed Job → Pod(role × N) + Native Sidecars
```

Operator 为每一轮运行直接渲染独立的原生 `JobSet`（无 Kubeflow Trainer 中间层），使 `hostNetwork`、多轨 RDMA、`/dev/shm`、统一 `volumes[]` 挂载、原生 Sidecar、环境变量、亲和性与容忍完全可控。JobSet 的 `failurePolicy.maxRestarts` 固定为 `0`——重启、带抖动退避与重排账本由 Operator 统一管理。

## 核心能力与实现机制

| 能力 | 实现机制 |
| --- | --- |
| 纯原生 JobSet 与多角色编排 | 单角色自动生成 1 个 `Indexed` `ReplicatedJob` 并注入 `PET_*` + `MASTER_ADDR`/`NODE_RANK`/`NNODES`；多角色通过 `spec.roles[]` 与 `spec.completionPolicy`（`All`/`Leader`）或 `roles[].completionRequired` 映射多 `ReplicatedJob`，自动注入 `JOBSET_DNS_SUBDOMAIN`/`ROLE_NAME`/`ROLE_INDEX`/`ROLE_LEADER_ADDR`/`LEADER_ADDR`/`<ROLE>_HOST`/`<ROLE>_REPLICAS`，按角色独立配置 `PodAntiAffinity` 打散 |
| 排队与拓扑感知调度 | `JobSet` 打 `kueue.x-k8s.io/queue-name` 与标准 `kueue.x-k8s.io/priority-class`（在 Workspace 队列托管命名空间自动交由 Workspace Webhook 注入）并以 `spec.suspend: true` 创建；支持 `spec.topology`（Kueue TAS 注解，无队列降级为 `podAffinity`）、确定性准入拒绝透出至 `Admitted=False(AdmissionRejected)` 与精确事件驱动排队超时（`queueTimeoutSeconds`，支持 `0` 不限时） |
| Spot 算力分级 | `spec.capacityType`（`Guaranteed`/`Spot`）映射 Kueue 优先级、Spot 容忍污点与 Pod/JobSet 标签 `training.scclabs.dev/capacity-type`（供外部 `metering` 按档位计费） |
| 三本独立容错预算 | `maxRestarts`（默认 10，用户退出/启动失败）、`maxPreemptions`（默认 40，抢占/驱逐）、`maxNodeFailures`（默认 20，节点失健/人工摘除）互不侵占，均支持 ±20% 随机抖动指数退避防惊群雪崩 |
| 失败保留现场（`debug`） | `spec.debug.retainOnFailureSeconds` 包装主命令（支持向子进程透传 `SIGTERM`/`SIGINT` 且正常终止不误进入保留），非 0 退出时写标志文件使 `readinessProbe` 变 `False` 但保持容器 `Running`，控制器进入 `DebugHolding` 供 `kubectl exec` 排查；推荐通过边沿触发 `spec.debug.releaseToken` 提前释放当前轮（同 `runID` 内 `retainOnFailureSeconds` 冻结、`releaseToken`/`release` 可变，后续轮次仍保持失败保留） |
| 节点故障隔离与异构灰故障上报 | `status.excludedNodes`（用户与自动独立池）+ 声明式 `spec.excludedNodes`；基于受管 Pod 的 `spec.nodeName` 字段索引（`PodNodeNameIndexField`）O(1) 反查受影响任务并监听 `Node` 失健边沿；最先失败容器命中上下文精确匹配的 NVIDIA/AMD/Ascend 灰故障特征时自动排除节点并（开启适配器时）强制脱敏提交 `Suspected` `NodeReport` |
| 端口暴露与原生 Sidecar | `spec.ports[]` / `role.ports[]` / `sidecars[].ports[]` 标记 `expose: true` 时创建指向 Rank-0（`Leader`）或全副本（`All`）的 ClusterIP Service 并回写 `status.endpoints[]`（支持 `appProtocol`，终态自动回收 Service）；`sidecars[]` 渲染为 K8s 1.28+ 原生 Sidecar（`restartPolicy=Always` initContainer），支持 `leaderOnly` 或 `roles[]` 定向绑定，主容器退出自动回收 |
| 统一卷模型与可选 SPI 适配器 | `spec.volumes[]` 与 DevBox 保持一致（`persistentVolumeClaim`/`configMap`/`secret`/`emptyDir`）；核心零耦合外部项目，按需通过 `internal/adapters/*` 启用 `InstanceType` / `Workspace`（只读展开显式与命名空间默认 `defaultInstanceType`、队列托管优先级协同与单轨 RDMA）、`ModelCache`（就绪后只读挂载）与 `NodeReport`（脱敏上报） |
| O(1) 精简状态与计量解耦 | `TrainTaskStatus` 仅保留常数级聚合字段（`workerSummary`、`meteredSeconds` 标量用于 `maxRuntimeSeconds` 控制面执行），不再写入明细段或全量 Pod 列表以彻底消除 etcd 写放大；精确 GPU/Pod/PVC 账单计量由外部 `metering` 组件独立完成 |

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
| `Succeeded` | `JobSet` `Completed=True` | 无 | `Succeeded` |
| `ExitCode` | 容器非 0 退出（且节点健康） | `maxRestarts` | `DebugHolding` / `Recovering` / `Failed(RestartsExhausted)` |
| `StartupCheckFailed` | 镜像拉取/配置错误、下游 `JobSet`/`Job` 策略或准入创建拒绝（`JobCreationFailed`/`FailedCreate`），或准入后 15m 未全部 Running | `maxRestarts` | `Recovering` / `Failed(RestartsExhausted)` |
| `NodeFailure` | 节点失健、命中不健康 Condition/Taint、或 `spec.excludedNodes` 命中运行节点 | `maxNodeFailures` | `Recovering`（排除节点）/ `Interrupted(NodeFailuresExhausted)` |
| `Preempted` | Pod `Evicted`、Kueue 重新挂起、本轮 `JobSet` 或健康节点 Pod 被删除 | `maxPreemptions` | `Recovering` / `Interrupted(PreemptionsExhausted)` |
| `MaxRuntimeExceeded` | `meteredSeconds` 达上限（或 `JobSet` `DeadlineExceeded`） | 无 | `Failed` |
| `QueueTimeout` | 单次排队超 `queueTimeoutSeconds` | 无 | `Interrupted` |
| `UserStopped` | `spec.suspend=true` | 无 | `Stopped` |

## Conditions 与 Prometheus 指标

- `TrainTask` Conditions：`SpecValid`、`Admitted`、`WorkersReady`、`Stopped`、`DebugHolding`、`InstanceTypeReady`、`ModelMountsReady`（全部常量导出于 `api/v1alpha1`）。
- Prometheus 控制面指标（经 ClusterIP Metrics Service 暴露端口 `8443`，强制 TLS 1.2+ 与 TokenReview/SAR 鉴权，零高基数任务级序列）：
  - `training_round_terminations_total{reason}`
  - `training_task_terminal_total{phase,reason}`
  - `training_admission_rejections_total{reason}`
  - `training_node_reports_total{source,result}`
  - `training_queue_wait_seconds{queue}`
  - `training_startup_seconds{instance_type}`
  - `training_tasks{phase}`
  - `training_active_gpus`、`training_active_gpus_by_namespace{namespace,gpu_type}`
  - `training_excluded_nodes`（跨任务按唯一节点去重计数）
