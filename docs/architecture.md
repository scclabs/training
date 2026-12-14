# 架构与状态机

## 整体架构

```text
TrainTaskGroup (批量作业集 + 零默认值 Override + 并发限流 / 快停)
       │
       ▼
TrainTask (trainjob.scclabs.dev/v1alpha1)
   │  预算 / 分层计量 / 声明式生命周期 / 节点隔离 / 保留现场 / 端点 Service
   │  TrainJob 打队列与优先级标签并以 suspend 创建
   ▼
TrainingRuntime + TrainJob  (trainer.kubeflow.org/v1alpha1)
   │  单角色 PyTorch：MLPolicy(Torch) + 1 ReplicatedJob
   │  多角色 / Ray / MPI / Plain：多 ReplicatedJob + Leader/All SuccessPolicy
   │  Kueue：配额足够时整任务准入并 unsuspend；不装则直接调度
   ▼
JobSet (maxRestarts=0) → Job → Pod(role × N) + Native Sidecars + Preflight Init
```

Operator 为每一轮运行渲染独立的 `TrainingRuntime`（不复用外部预设 runtime），使 `hostNetwork`、多轨 RDMA、`/dev/shm`、存储与数据集挂载、预检、原生 Sidecar、环境变量、亲和性与容忍完全可控。JobSet 的 `failurePolicy.maxRestarts` 固定为 `0`——重启与重排账本由 Operator 统一管理。

## 核心能力与实现机制

| 能力 | 实现机制 |
| --- | --- |
| 多角色异构与多框架 | 支持 `spec.roles[]`、`spec.framework`（`PyTorch`/`Ray`/`MPI`/`Plain`）与 `spec.completionPolicy`（`All`/`Leader`），自动注入 `ROLE_NAME`/`ROLE_INDEX`/`LEADER_ADDR`/`RAY_HEAD_ADDR`/`MPI_HOSTLIST` 与各角色 `*_HOST`/`*_REPLICAS` |
| 排队与拓扑感知调度 | `TrainJob` 打 `kueue.x-k8s.io/queue-name` 并以 `spec.suspend: true` 创建；支持 `spec.topology`（Kueue TAS 注解，无队列降级为 `podAffinity`）与排队超时（`queueTimeoutSeconds`） |
| 弹性伸缩与 Spot 分层 | `spec.elastic`（`minWorkers..maxWorkers`）注入 `RDZV_BACKEND=c10d`，遇 `NodeFailure`/`PreflightFailed`/`Preempted` 自动降级缩容至 `>= minWorkers`；`spec.capacityType`（`Guaranteed`/`Spot`）映射 Kueue 优先级与 Spot 容忍并在 `RunSegment` 记录算力档位 |
| 三本独立容错预算 | `maxRestarts`（默认 10，用户退出/启动失败/僵死）、`maxPreemptions`（默认 40，抢占/驱逐）、`maxNodeFailures`（默认 20，节点失健/预检失败/人工摘除）互不侵占 |
| 启动前预检（`preflightCheck`） | 注入 `trainjob-preflight` initContainer 验证存储读写、GPU 可见数、RDMA 设备与自定义探针；失败归因 `PreflightFailed`（计入 `maxNodeFailures`、排除节点并上报 `NodeReport`） |
| 失败保留现场（`debug`） | `spec.debug.retainOnFailureSeconds` 包装主命令，非 0 退出时写标志文件使 `readinessProbe` 变 `False` 但保持容器 `Running`，控制器进入 `DebugHolding` 供 `kubectl exec` 排查；支持 `spec.debug.release=true` 提前释放 |
| 硬件空转与僵死检测 | `stallDetection` 同时支持日志静默检测与基于 `--prometheus-url` 的 `DCGM_FI_DEV_GPU_UTIL` 低利用率检测，支持 `Warn` / `Restart` / `Fail` 三种处置动作 |
| 节点故障隔离与异构灰故障上报 | `status.excludedNodes` + 声明式 `spec.excludedNodes`；监听 `Node` 失健边沿；最先失败容器命中 NVIDIA(NCCL/Xid/ECC/RDMA)、AMD(RCCL/HIP) 或 Ascend(HCCL/AICore) 灰故障特征时自动排除节点并提交 `Suspected` `NodeReport` |
| 端口暴露与原生 Sidecar | `spec.ports[]` / `role.ports[]` / `sidecars[].ports[]` 标记 `expose: true` 时创建指向 Rank-0 的 ClusterIP Service 并回写 `status.endpoints[]`；`sidecars[]` 渲染为 K8s 1.28+ 原生 Sidecar（`restartPolicy=Always` initContainer），主容器退出自动回收 |
| 机型目录与多轨 RDMA | 内存只读展开 `InstanceType`（支持顶层及每角色独立引用、多轨 RDMA 资源与通信调优 `rdma.env`、异构加速器厂商）；RDMA 单轨优先级：`spec.rdma` > `InstanceType.rdma` > 独立任务自动规则 |
| 模型缓存与数据集直挂 | `modelMounts` 只读挂载 `ModelCache`；`datasetMounts` 支持 S3/TOS CSI 驱动（`--dataset-csi-driver` + `nodePublishSecretRef`）或 PVC，默认只读 |
| 声明式生命周期与纯内核 | 统一通过 `spec.suspend`、`spec.resumeToken`、`spec.runID`、`spec.excludedNodes`、`spec.debug.release` 驱动；移除内置 UI、外呼通知与计费推送，聚焦 CRD `status.segments[]`、Events 与鉴权 Prometheus 指标（`:8443`） |

## 状态机与阶段流转

```text
Queued → Starting → Running ────────────────→ Succeeded
   ↑         │          │   ├→ DebugHolding ─┐
   │         │          │   ├→ Recovering ───┴→ (下一轮) Starting
   └─────────┴──────────┴───┴→ Failed / Stopped / Interrupted
```

- `Starting` 子步骤（`status.startingStep`）：`AllocatingResources` → `MountingStorage` → `PullingImage` → `PreflightCheck` → `StartingContainers`。
- `DebugHolding`：worker 容器非 0 退出后保持存活等待排查，到达 `status.debugHoldUntil` 或 `spec.debug.release=true` 后结束本轮。
- `Recovering`：退避最长 60s，`status.round` 自增；弹性任务遇节点/预检/抢占失败时自动缩容 `status.currentWorkers`。

## 原因码（`status.reason` / `segments[].endReason`）

| 原因码 | 触发条件 | 消耗预算 | 走向 |
| --- | --- | --- | --- |
| `Succeeded` | `TrainJob` `Complete=True` | 无 | `Succeeded` |
| `ExitCode` | 容器非 0 退出（且节点健康） | `maxRestarts` | `DebugHolding` / `Recovering` / `Failed(RestartsExhausted)` |
| `StartupCheckFailed` | 镜像拉取/配置错误，或准入后 15m 未全部 Running | `maxRestarts` | `Recovering` / `Failed(RestartsExhausted)` |
| `PreflightFailed` | `trainjob-preflight` 预检失败 | `maxNodeFailures` | `Recovering`（排除节点并上报）/ `Interrupted(NodeFailuresExhausted)` |
| `NodeFailure` | 节点失健、命中不健康 Condition/Taint、或 `spec.excludedNodes` 命中运行节点 | `maxNodeFailures` | `Recovering`（排除节点）/ `Interrupted(NodeFailuresExhausted)` |
| `Preempted` | Pod `Evicted`、Kueue 重新挂起、本轮 `TrainJob` 或健康节点 Pod 被删除 | `maxPreemptions` | `Recovering` / `Interrupted(PreemptionsExhausted)` |
| `StallDetected` | 开启 `stallDetection` 且所有 worker 日志静默超阈值 | `maxRestarts`（`Warn` 仅告警，`Fail` 直接终止） | `Recovering` / `Failed` |
| `GPUIdleDetected` | 开启 `minGPUUtilizationPercent` 且 DCGM 利用率持续低于阈值 | `maxRestarts`（`Warn` 仅告警，`Fail` 直接终止） | `Recovering` / `Failed` |
| `MaxRuntimeExceeded` | `meteredSeconds` 达上限（或外部 `activeDeadlineSeconds` 到期） | 无 | `Failed` |
| `QueueTimeout` | 单次排队超 `queueTimeoutSeconds` | 无 | `Interrupted` |
| `UserStopped` | `spec.suspend=true` | 无 | `Stopped` |

## Conditions 与 Prometheus 指标

- `TrainTask` Conditions：`Queued`、`WorkersReady`、`Stopped`、`DebugHolding`、`GPUUtilizationLow`、`InstanceTypeReady`、`ModelMountsReady`。
- `TrainTaskGroup` Condition：`Ready`。
- Prometheus 指标（端口 `8443`，默认 HTTPS+TokenReview/SAR 鉴权）：
  - `trainjob_round_terminations_total{reason}`
  - `trainjob_task_terminal_total{phase,reason}`
  - `trainjob_queue_wait_seconds{queue}`
  - `trainjob_startup_seconds{instance_type}`
  - `trainjob_tasks{phase}`
  - `trainjob_active_gpus`、`trainjob_active_gpus_by_namespace{namespace,gpu_type}`
  - `trainjob_excluded_nodes`
  - `trainjob_namespace_metered_gpu_seconds{namespace}`
  - `trainjob_namespace_metered_gpu_seconds_by_tier{namespace,capacity_type}`
  - `trainjob_task_metered_seconds{namespace,name,run_id}`、`trainjob_task_metered_gpu_seconds{namespace,name,run_id}`（终态保留 1h，可通过 `--enable-per-task-metrics=false` 关闭）
