# 架构与状态机

## 整体架构

```text
TrainTask (training.scclabs.dev/v1alpha1)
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

Operator 为每一轮运行渲染独立的 `TrainingRuntime`（不复用外部预设 runtime；或当 `--execution-backend=jobset` 时直接渲染原生 `JobSet`，零 Kubeflow Trainer 依赖），使 `hostNetwork`、多轨 RDMA、`/dev/shm`、存储与数据集挂载、预检、原生 Sidecar、环境变量、亲和性与容忍完全可控。JobSet 的 `failurePolicy.maxRestarts` 固定为 `0`——重启、带抖动退避与重排账本由 Operator 统一管理。

## 核心能力与实现机制

| 能力 | 实现机制 |
| --- | --- |
| 多角色异构与多框架 | 支持 `spec.roles[]`、`spec.framework`（`PyTorch`/`Ray`/`MPI`/`Plain`）与 `spec.completionPolicy`（`All`/`Leader`），自动注入 `ROLE_NAME`/`ROLE_INDEX`/`LEADER_ADDR`/`RAY_HEAD_ADDR`/`MPI_HOSTLIST` 与各角色 `*_HOST`/`*_REPLICAS`，按角色独立配置 `PodAntiAffinity` 打散 |
| 排队与拓扑感知调度 | `TrainJob` 打 `kueue.x-k8s.io/queue-name` 与标准 `kueue.x-k8s.io/priority-class`（在 Workspace 队列托管命名空间自动交由 Workspace Webhook 注入）并以 `spec.suspend: true` 创建；支持 `spec.topology`（Kueue TAS 注解，无队列降级为 `podAffinity`）、确定性准入拒绝透出至 `Queued(AdmissionRejected)` 与精确事件驱动排队超时（`queueTimeoutSeconds`，无轮询风暴） |
| 弹性伸缩与 Spot 分层 | `spec.elastic`（`minWorkers..maxWorkers`）注入 `RDZV_BACKEND=c10d`，遇 `NodeFailure`/`PreflightFailed`/`Preempted` 自动降级缩容至 `>= minWorkers`；`spec.capacityType`（`Guaranteed`/`Spot`）映射 Kueue 优先级与 Spot 容忍并在 `RunSegment` 记录算力档位 |
| 三本独立容错预算 | `maxRestarts`（默认 10，用户退出/启动失败/僵死）、`maxPreemptions`（默认 40，抢占/驱逐）、`maxNodeFailures`（默认 20，节点失健/预检失败/人工摘除）互不侵占，均支持 ±20% 随机抖动指数退避防惊群雪崩 |
| 启动前预检（`preflightCheck`） | 注入 `training-preflight` initContainer 验证存储读写、GPU 可见数、RDMA 设备与自定义探针（POSIX 单引号转义、内置探针不继承 Secret `envFrom`）；失败归因 `PreflightFailed`（计入 `maxNodeFailures`、排除节点并可选上报 `NodeReport`） |
| 失败保留现场（`debug`） | `spec.debug.retainOnFailureSeconds` 包装主命令（支持向子进程透传 `SIGTERM`/`SIGINT` 且正常终止不误进入保留），非 0 退出时写标志文件使 `readinessProbe` 变 `False` 但保持容器 `Running`，控制器进入 `DebugHolding` 供 `kubectl exec` 排查；支持 `spec.debug.release=true` 提前释放（同 `runID` 内 `retainOnFailureSeconds` 冻结、`release` 可变） |
| 异步批量硬件空转与僵死检测 | 后台 `TelemetryProber` 异步执行日志静默探测与单次批量 HTTP POST PromQL 查询（默认 `DCGM_FI_DEV_GPU_UTIL`，可通过 `--gpu-util-metric` 适配 AMD ROCm / Ascend NPU，CA/BearerToken 支持轮换热重载，不阻塞 Reconcile 热路径），支持 `Warn` / `Restart` / `Fail` 与 GPU 恢复自动清除 `GPUUtilizationLow` |
| 节点故障隔离与异构灰故障上报 | `status.excludedNodes`（用户与自动独立池）+ 声明式 `spec.excludedNodes`；监听 `Node` 失健边沿；最先失败容器命中上下文精确匹配的 NVIDIA/AMD/Ascend 灰故障特征时自动排除节点并（开启适配器时）强制脱敏提交 `Suspected` `NodeReport` |
| 端口暴露与原生 Sidecar | `spec.ports[]` / `role.ports[]` / `sidecars[].ports[]` 标记 `expose: true` 时创建指向 Rank-0 的 ClusterIP Service 并回写 `status.endpoints[]`（终态自动回收 Service/NetworkPolicy）；`sidecars[]` 渲染为 K8s 1.28+ 原生 Sidecar（`restartPolicy=Always` initContainer），主容器退出自动回收 |
| 可选 SPI 外部适配器 | 核心零耦合外部项目；按需通过 `internal/adapters/*` 启用 `InstanceType` / `Workspace`（只读展开显式与命名空间默认 `defaultInstanceType`、队列托管优先级协同与单轨 RDMA）、`ModelCache`（就绪后只读挂载）与 `NodeReport`（脱敏上报）；`datasetMounts` 支持管理员显式配置的 CSI 驱动（`--dataset-csi-driver`）或标准 PVC |
| 声明式生命周期与高扩展纯内核 | 统一通过 `spec.suspend`、`spec.resumeToken`、`spec.runID`、`spec.excludedNodes`、`spec.debug.release` 驱动；采用 `Status().Patch` 乐观锁增量补丁、精确整数 `O(1)` `MetricsStore`、受管缓存裁剪与全栈分片，聚焦 CRD `status.segments[]`、Events 与鉴权 Prometheus 指标（`:8443`） |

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
| `PreflightFailed` | `training-preflight` 预检失败 | `maxNodeFailures` | `Recovering`（排除节点并上报）/ `Interrupted(NodeFailuresExhausted)` |
| `NodeFailure` | 节点失健、命中不健康 Condition/Taint、或 `spec.excludedNodes` 命中运行节点 | `maxNodeFailures` | `Recovering`（排除节点）/ `Interrupted(NodeFailuresExhausted)` |
| `Preempted` | Pod `Evicted`、Kueue 重新挂起、本轮 `TrainJob` 或健康节点 Pod 被删除 | `maxPreemptions` | `Recovering` / `Interrupted(PreemptionsExhausted)` |
| `StallDetected` | 开启 `stallDetection` 且所有 worker 日志静默超阈值 | `maxRestarts`（`Warn` 仅告警，`Fail` 直接终止） | `Recovering` / `Failed` |
| `GPUIdleDetected` | 开启 `minGPUUtilizationPercent` 且 DCGM 利用率持续低于阈值 | `maxRestarts`（`Warn` 仅告警，`Fail` 直接终止） | `Recovering` / `Failed` |
| `MaxRuntimeExceeded` | `meteredSeconds` 达上限（或外部 `activeDeadlineSeconds` 到期） | 无 | `Failed` |
| `QueueTimeout` | 单次排队超 `queueTimeoutSeconds` | 无 | `Interrupted` |
| `UserStopped` | `spec.suspend=true` | 无 | `Stopped` |

## Conditions 与 Prometheus 指标

- `TrainTask` Conditions：`SpecValid`、`Queued`、`WorkersReady`、`Stopped`、`DebugHolding`、`GPUUtilizationLow`、`InstanceTypeReady`、`ModelMountsReady`。
- Prometheus 指标（端口 `8443`，默认 HTTPS+TokenReview/SAR 鉴权）：
  - `training_round_terminations_total{reason}`
  - `training_task_terminal_total{phase,reason}`
  - `training_queue_wait_seconds{queue}`
  - `training_startup_seconds{instance_type}`
  - `training_tasks{phase}`
  - `training_active_gpus`、`training_active_gpus_by_namespace{namespace,gpu_type}`
  - `training_excluded_nodes`
  - `training_namespace_metered_gpu_seconds{namespace}`
  - `training_namespace_metered_gpu_seconds_by_tier{namespace,capacity_type}`
  - `training_task_metered_seconds{namespace,name,run_id}`、`training_task_metered_gpu_seconds{namespace,name,run_id}`（默认关闭，开启 `--enable-per-task-metrics=true` 后终态保留 1h）
