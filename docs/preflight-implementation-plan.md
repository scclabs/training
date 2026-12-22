# 大规模集群训练任务预检（Preflight）双仓实施方案

- **协同基线版本**：
  - **`scclabs/training`**（本仓库，**Layer 2 作业级就地预检**）：`v0.11.2`（Commit `b0bfb11`，Go `1.27.0`，`sigs.k8s.io/jobset v0.13.0`）
  - **`scclabs/nodehealth`**（同级项目 `../nodehealth`，**Layer 1 集群级巡检与隔离**）：`v0.4.0` + PR #18（Commit `24f3e52`，Go `1.27.5`，已内置 `SuspectedNodeFault` Event Bridge）
- **方案定位**：面向百卡至千卡级大规模 GPU 训练集群，通过 **`nodehealth`（集群池级主动巡检与隔离）+ `training`（作业级就地预检）**双仓零耦合协同，解决“硬件硬故障漏进正式任务、IB/RoCE 降速与慢卡等亚健康状态无法在开训前自动剔除、单点坏机拖垮整批成组调度”的工程落地问题。
- **双仓架构红线**：
  - **`training`**（[`AGENTS.md`](../AGENTS.md)）：纯原生 `JobSet` 内核、零外部平台 CRD 耦合（严禁引入 `nodehealth.scclabs.dev` GVK）、零 `pods/log` 与零 `secrets` 读权限、O(1) `TrainTaskStatus`、单源校验与反射门禁、独立开箱默认。
  - **`nodehealth`**（`nodehealth/AGENTS.md`）：双污点严格分层（`scclabs.dev/node-suspected` 仅拦新调度保护存量任务、`scclabs.dev/node-unhealthy` 表示确诊隔离）、所有自动打污点必须经过 `QuarantineBudget`（默认池内 ≤ 5%，保底 1 台）熔断校验、零新增外部 Go 依赖、控制器内不内置 Cron 调度器。

---

## 1. 背景痛点与设计目标

### 1.1 现状缺口分析

双仓均已打好基础但各自留有最后一块拼图：

- **`scclabs/nodehealth` 侧现状与缺口**：
  - 已具备 L1 确定性快路（NPD/DCGM `NodeCondition` → 5% 熔断 → `scclabs.dev/node-unhealthy`）、L2 `SuspectedNodeFault` Event Bridge（PR #18 已能解析 `training` 事件并降级为 `Suspected` `NodeReport` 做多任务聚合 → `scclabs.dev/node-suspected`）、L3 多 Profile 独占诊断 Job 及入池 `EnableAutoVerify`。
  - **缺口 1（无健康空闲池主动巡检）**：现有 `action: Verify` 强校验节点必须已持有 `scclabs.dev/node-unhealthy` 永久污点（健康节点会被直接跳过），无法对健康算力池里的空闲节点定期做主动硬件/RDMA 体检，静默掉卡与链路降级只能等正式任务踩雷。
  - **缺口 2（事件桥接反作弊与专项 Profile 路由未闭环）**：尚未透传 `training.scclabs.dev/evidence-source` 注解；`countDistinctTasks` 仅按 `taskRef` 计数（同命名空间多任务可触发 L2 临时隔离）；生产 `NodeHealthPolicy` 尚未针对 `PreflightHardwareFault`/`PreflightCommFault`/`IdlePatrol` 配置分流 Profile。
- **`scclabs/training` 侧现状与缺口**：
  - 已具备运行期灰故障匹配（[`internal/controller/diagnosis.go`](../internal/controller/diagnosis.go)）、启动慢节点少数派隔离（[`internal/controller/startup.go`](../internal/controller/startup.go)）、三预算独立容错及标准 `SuspectedNodeFault` 事件上报。
  - **缺口 1（`initContainers` 无法覆盖硬件预检）**：[`pkg/validation/spec.go`](../pkg/validation/spec.go) 禁止在 `initContainers`/`sidecars` 上申请加速器与 RDMA 资源；对接外部 Mutating Webhook 时扩展资源仅注入主容器 `node`。
  - **缺口 2（`dependsOn: Complete` 不保同节点）**：JobSet 前置角色完成后释卡重调度可能落到不同物理机，且在 Kueue 下叠加配额。
  - **缺口 3（写在 `roles[].script` 开头缺少预检归因与防误杀语义）**：隐性亚健康（IB/RoCE 降速、慢卡、AllReduce 带宽不达标）退出会被当成 `ReasonExitCode` 扣 `maxRestarts` 且不拉黑节点；同时缺少预检阶段观测、计费隔离及 `DebugHolding` 跳过语义。

### 1.2 核心量化目标

| 维度 | 落地仓库 | 目标 |
| --- | --- | --- |
| **调度前硬故障拦截** | `nodehealth` | 通过 L1 条件快路 + 新增空闲池 `action: Patrol` 主动体检，在调度前拦截 ≥ 80% 的常驻硬故障（掉卡、ECC/Xid、IB 断链/降速） |
| **空闲巡检零业务抢占** | `nodehealth` | `Patrol` 不预先打 `suspected` 污点、支持低优先级与 `pendingTimeout` 节点繁忙即优雅让出（`Cleared(NodeBusy)`），绝不干扰大任务抢卡与震荡计数 |
| **就地预检耗时** | `training` | 内置单机快检（GPU/RDMA/存储）**< 5s**；跨机 NCCL 集合通信预检 **15–60s**；通过后原地无缝启动正式训练（**零重调度、零 Kueue 重排队**） |
| **健康节点误杀率** | 双仓协同 | **0%**（`training` 3s 聚合静默窗口 + 多数派阈值；`nodehealth` L2 跨命名空间聚合 + L3 独立复测 + 5% `QuarantineBudget` 熔断） |
| **控制面开销增量** | 双仓协同 | `training` 零新增 Informer/RBAC、`cmd/cache.go` 增 **0 B**、CRD 增 **< 4 KB**；`nodehealth` 零新增外部 Go 依赖、复用既有 O(1) Field Indexer |

---

## 2. 总体架构：双层防御与双仓零耦合闭环

在大规模 GPU 集群中，**不应把所有硬件排查都压在正式任务提交瞬间**——等 256 台机器凑齐再发现 1 台常驻坏卡会导致整批重排。本方案在同级仓库 **`scclabs/nodehealth`** 与 **`scclabs/training`** 之间通过标准 Kubernetes 原语（`NodeCondition` / `Taint` / `events.k8s.io/v1 Event`）构建双层零耦合闭环：

```mermaid
flowchart TD
    subgraph L1["Layer 1: scclabs/nodehealth（集群级持续巡检、聚合与隔离）"]
        A1["L1 确定性快路 (NodeConditionReconciler)<br/>NPD / DCGM Condition → 5% Budget → node-unhealthy"]
        A2["空闲池主动巡检 (新增 action: Patrol + CronJob)<br/>不打 suspected 污点 / 节点忙即让出<br/>DCGM L2 + IB 速率 + 单机 NCCL 快测"]
        A3["L2 Event Bridge (EventBridgeReconciler, PR #18)<br/>过滤 training/TrainTask + 透传 evidence-source<br/>多任务/跨命名空间聚合 → node-suspected"]
        A4["L3 主动压测验证 (NodeReportReconciler)<br/>按 matchReasons 路由专项 Profile (GPU/RDMA/Patrol)<br/>通过 Clear / 失败过 5% Budget 升 node-unhealthy"]
        A2 --> A4
        A3 --> A4
    end

    subgraph L2["Layer 2: scclabs/training（作业级就地预检 In-Place Preflight）"]
        B1["Kueue / JobSet 成组调度到位<br/>（自动避开 node-suspected / node-unhealthy）"]
        B2["主容器内 training-runtime preflight-run<br/>1. 按需起内置 sshd<br/>2. 内置快检: GPU / RDMA sysfs / Storage<br/>3. 可选自定义/跨机 NCCL 带宽预检"]
        B3{"预检通过?"}
        B4["写入 preflight.passed<br/>StartupProbe 转 True → PhaseRunning & 开始计时<br/>原地启动正式训练进程"]
        B5["写入结构化 termination-log<br/>退出容器（跳过 DebugHolding、不计 meteredSeconds）"]
        B6["控制器 3s 静默聚合 + 多数派保护<br/>仅少数派坏节点: 拉黑 excludedNodes + 扣 NodeFailure 预算 + 重排<br/>多数派/配置错: 零排点，归类 PreflightFailed"]
        B1 --> B2 --> B3
        B3 -- "是" --> B4
        B3 -- "否" --> B5 --> B6
    end

    A1 -. "NodeCondition + 仅 node-unhealthy Taint<br/>（严禁对 node-suspected 杀在途任务）" .-> B1
    A4 -. "调度前阻断 + 确诊后触发运行期重排" .-> B1
    B6 -. "Warning Event: SuspectedNodeFault<br/>Related: Node + evidence-source: tenant-pod<br/>reason=PreflightHardwareFault / PreflightCommFault" .-> A3
```

### 双仓职责边界

| 故障类别 | 主责仓库与层级 | 协作方式 |
| --- | --- | --- |
| 掉卡、持久 Xid/ECC、IB 端口长期 Down、NVLink/PCIe 退化 | **`nodehealth`（L1 Condition + 新增 `Patrol` 空闲体检）** | 空闲期与常驻监控提前隔离，不进入训练调度池 |
| 新扩容/维修回归节点入池验收 | **`nodehealth`（已有 `EnableAutoVerify` + `action: Verify`）** | 节点带 `node-unhealthy` + `auto-verify=true` 自动跑满卡压测通过后放行 |
| 容器侧 GPU 挂载异常、RDMA 设备未就绪、作业专属 PVC/Checkpoint 不可写 | **`training`（Layer 2 内置快检）** | 依赖作业挂载与外部 Webhook 注入结果，在主容器实测 |
| 跨机 IB/RoCE 丢包降速、同拓扑 NCCL AllReduce 带宽不达标、跨机慢卡 | **`training`（Layer 2 自定义/集合通信预检）** | 拿到真实本轮物理节点集合后实测端到端集合通信质量 |
| 预检揪出的单点坏机长期集群隔离 | **`training` 上报 → `nodehealth` L2/L3 复核** | `training` 仅发 `SuspectedNodeFault` 事件并在本任务内排点；`nodehealth` 经聚合 + 独立 L3 压测 + 5% 熔断后决定是否集群级封锁 |

---

## 3. Layer 1 实施方案：`scclabs/nodehealth` 增强设计

Layer 1 全部落地在同级仓库 **`scclabs/nodehealth`**（`/Users/wutz/dev/nodehealth`，基线 Commit `24f3e52`），`scclabs/training` 内核仅通过标准 K8s `NodeCondition`/`Taint`/`Event` 对接，保持 100% 零代码/CRD 耦合。

### 3.1 `scclabs/nodehealth` 已有能力盘点（直接复用，不重复造轮子）

| 模块 | 现有实现位置（`nodehealth` 仓库） | 已具备能力 |
| --- | --- | --- |
| **L1 确定性快路** | `internal/nodehealth/node_controller.go` | 默认监控 `GPUXidError=True,RDMALinkDown=True,GPUHealthy=False`（支持 `NodeHealthPolicy` 按池覆盖与 `conditionHoldDuration` 防抖）；经 `QuarantineBudget`（5% 熔断，保底 1 台）打 `scclabs.dev/node-unhealthy:NoSchedule`；内置 `EnableAutoVerify` 入池自动复检 |
| **L2 Event Bridge** | `internal/nodehealth/event_bridge_controller.go`（PR #18） | 已监听 `events.k8s.io/v1` `Reason=SuspectedNodeFault` + `Related: Node` 告警事件，**已内置 `parseSuspectedFaultNote` 解析 `training` 固定格式消息**（`node=<n> task=<ns>/<name> source=training reason=<r> ...`），强制降级为 `Severity=Suspected, Action=Report, SkipDiagnostic=false` `NodeReport`，含 UID/`TaskRef` 去重与单节点活跃数上限 `16` |
| **L2 聚合与防抖** | `internal/nodehealth/report_aggregation.go` | 时间窗（`30m`）内 `minDistinctTasks`（默认 `2`）聚合 + `diagnosticCooldown` + `flappingWindow`/`maxDiagnosticsPerWindow` 震荡保护 + `QuarantineBudget` → 施加 `scclabs.dev/node-suspected:NoSchedule` |
| **L3 多 Profile 压测** | `internal/nodehealth/diagnostic_job*.go`、`diagnostic_eval.go`、`policy_compile.go` | `NodeAffinity` 排队独占压测、`matchReasons` 多 Profile 路由、`metricRules` 多指标阈值（`gte`/`lte`/`eq`）、RDMA `extraResources`/`allowIPCLock`/`hostNetwork`/`shmSize`、安全驱逐（`drain_controller.go`）与 Webhook 通知 |

### 3.2 `scclabs/nodehealth` 待补齐的 4 项核心增强（NH-1 ~ NH-4）

#### NH-1：新增健康空闲节点主动巡检原语（`NodeReport.spec.action: Patrol`）+ 外部 CronJob

**根因**：现有 `report_verify.go` 中 `action: Verify` 强制要求节点已持有 `scclabs.dev/node-unhealthy` 永久污点（健康节点直接返回 `Cleared(NotQuarantined)`），导致无法对健康算力池中的空闲 GPU 节点发起周期主动体检。

**实施方案**（严格遵循 `nodehealth` 双污点红线、5% 熔断与零内置 Cron 调度器原则）：

1. **CRD Schema 扩展（`api/v1alpha1/nodereport_types.go` & `nodehealthpolicy_types.go`）**：
   - `NodeReportAction` 枚举扩展为 `Report;Verify;Patrol`：
     ```go
     const (
         ActionReport NodeReportAction = "Report"
         ActionVerify NodeReportAction = "Verify"
         ActionPatrol NodeReportAction = "Patrol"
     )
     ```
   - 新增 `NodeReportSpec` CEL 校验：
     - `self.action != 'Patrol' || !self.skipDiagnostic`
     - `self.action != 'Patrol' || (!has(self.taskRef) || size(self.taskRef) == 0)`
     - `self.action != 'Patrol' || self.severity != 'Confirmed'`
   - `DiagnosticProfile` 新增两个可选字段支持低侵入巡检：
     - `PriorityClassName string`（最大 253 字符，巡检 Profile 可设低优先级类如 `nodehealth-patrol-low`，避免抢占正式训练任务）
     - `PendingTimeoutSeconds int64`（可选，默认 `0` 表示不启用；`Patrol` 推荐设 `60–120s`：若巡检 Pod 在该时间内仍处于 `Pending`，说明节点已被正式业务占卡，立即删除诊断 Job 并以 `Cleared(NodeBusy)` 结束，**绝不阻塞正式任务排队**）
2. **控制器核心逻辑（新建 `internal/nodehealth/report_patrol.go`，接线 `report_controller.go` / `diagnostic_job.go` / `diagnostic_eval.go`）**：
   - **前置跳过护栏**（零干扰正在处理的故障节点）：
     - 节点已持有 `scclabs.dev/node-unhealthy` 或 `scclabs.dev/node-suspected` 污点 → 直接 `Cleared(AlreadyQuarantined)`；
     - 节点存在活跃 L1 不健康 Condition → 直接 `Cleared(UnhealthyConditionActive)`（交由 L1 快路处理）；
     - 节点带有 `nodehealth.scclabs.dev/exempt=true` 或未命中任何 Pool → 直接 `Cleared`；
     - 节点距上次 `LastPatrolledAt`（或 `LastClearedAt`）在 `DiagnosticCooldown` 内 → 直接 `Cleared(InCooldown)`。
   - **零污点启动**：`ActionPatrol` **不施加 `scclabs.dev/node-suspected` 污点**（避免巡检期间无故阻断大任务调度），仅利用既有 `NodeAffinity` + `findOrAttachDiagnosticJob` 单节点去重提交诊断 Job。
   - **Pending 超时礼让**：在 `reconcileDiagnosticJob` 中针对 `ActionPatrol` 检查 `prof.PendingTimeoutSeconds`——若 Job 创建超过该时长且 `job.Status.Active == 0` 且 Pod 仍为 `Pending`（未调度），主动删除 Job 并收口为 `Cleared(NodeBusy)`（不计入 `ConfirmedUnhealthy`，不触发告警）。
   - **结果裁决与防震荡污染**：
     - **巡检通过**：写入独立注解 `nodehealth.scclabs.dev/last-patrolled-at`（RFC3339），**严禁写入 `nodehealth.scclabs.dev/diag-history`**（避免正常周期巡检触发 `flappingWindow`/`maxDiagnosticsPerWindow` 误报震荡！），收口为 `Cleared(PatrolPassed)`。
     - **巡检失败（Job 失败或 `metricRules` 不达标）**：**必须先经 `eff.Budget.CanQuarantine(node)` 5% 熔断校验**！若预算允许，升级为 `scclabs.dev/node-unhealthy:NoSchedule`（`QuarantineSource = "L3/patrol/<report>"`）、收口 `ConfirmedUnhealthy` 并触发可选 Safe Drain 与 Webhook 通知；若命中预算上限，转 `BlockedByBudget` 告警而不突破熔断。
   - **隔离非故障报告污染**：在 `report_aggregation.go`（`countDistinctTasks`、`settleSiblingReports`、`siblingPendingReportRequests`）与 `event_bridge_controller.go`（活跃报告计数）中将 `ActionPatrol` 与 `ActionVerify` 一视同仁跳过，绝不污染 L2 故障聚合计数。
3. **CLI 与解耦 CronJob 示例**：
   - `cmd/kubectl-nodehealth/main.go` 新增 `kubectl nodehealth patrol <node> [--reason IdlePatrol] [--watch]` 子命令。
   - 新增 `docs/integrations/idle-patrol-cronjob-example.yaml`（参考现有 `scheduled-verify-cronjob-example.yaml`）：每小时扫描 GPU 池中无活跃 GPU Pod、无隔离污点、且距 `nodehealth.scclabs.dev/last-patrolled-at` 超过 24h 的节点，每次最多按池内 `5%`（且不超过并发上限，如 `10` 台）创建 `action: Patrol, reason: IdlePatrol` `NodeReport`。

#### NH-2：Event Bridge 信任边界加固与多租户跨命名空间防刷

**根因**：`training` `v0.11.2` 已在 `SuspectedNodeFault` 事件上标注 `training.scclabs.dev/evidence-source: tenant-pod`；在多租户集群中，同一租户若在同一命名空间批量提交 2 个失败任务，当前 `countDistinctTasks` 会按 `taskRef` 判定达到 `minDistinctTasks=2` 从而反复触发 L2 `node-suspected` 临时污点。

**实施方案**：

1. **证据溯源注解透传（`internal/nodehealth/event_bridge_controller.go`）**：
   - 在 `buildNodeReportFromEvent` 读取 `ev.Annotations["training.scclabs.dev/evidence-source"]`（及通用 `evidence-source`），若有值则写入 `NodeReport.Annotations["nodehealth.scclabs.dev/evidence-source"]`，供审计、Webhook 通知与策略差异化处理使用。
2. **可选跨命名空间去重聚合（`api/v1alpha1/nodehealthpolicy_types.go` & `internal/nodehealth/report_aggregation.go`）**：
   - `AggregationSpec` 新增可选字段 `RequireDistinctNamespaces *bool`（默认 `false` 保持单租户与既有行为 100% 兼容；多租户集群设为 `true`）。
   - 当 `eff.RequireDistinctNamespaces == true` 且上报携带 `evidence-source=tenant-pod`（或来源自 Event Bridge）时，`countDistinctTasks` 提取 `taskRef` 的 `<namespace>` 前缀去重计数（无命名空间前缀归入单一 `_unspecified` 桶），确保至少 2 个不同租户命名空间独立命中同一节点才触发 L2 临时隔离与 L3 压测。
3. **生产 Event Bridge 白名单收紧（`charts/nodehealth/values.yaml` 生产部署参数）**：
   - `training` 控制器的 EventRecorder 固定名为 `"training"`（[`internal/controller/reconcile.go:386`](../internal/controller/reconcile.go)），生产环境显式收紧白名单：
     ```yaml
     controller:
       eventBridge:
         enabled: true
         allowedControllers: "training"
         allowedKinds: "TrainTask"
         maxAge: "30m"
     ```

#### NH-3：NPD / DCGM L1 确定性监控规则扩展

在 `nodehealth/docs/integrations/npd-rules-example.yaml` 基础上，为大集群补齐以下 3 类高频硬件故障 Condition（由独立部署的 NPD / DCGM Health Monitor 写入 `Node.status.conditions`）：

| Condition Type | Unhealthy Status | 来源 | 建议 `conditionHoldDuration` | 覆盖故障 |
| --- | --- | --- | --- | --- |
| `GPUXidError` | `True` | NPD `kmsg` | `0s`（立即隔离） | 致命 Xid（`31/48/63/64/69/74/79/92/94/95/119/120/140/149`）、GPU fell off bus |
| `RDMALinkDown` | `True` | NPD `kmsg` / custom plugin | `30s` | `mlx5_core`/`ib_*` 端口 link down、HCA 消失 |
| `GPUHealthy` | `False` | DCGM Health Watch | `30s` | NVLink Down、ECC Row Remap Failed、PCIe 降级（如 Gen4→Gen1）、持续热/功耗限频 |
| `RDMADegraded` | `True` | NPD custom plugin（周期脚本） | `2m` | IB/RoCE 端口协商速率低于机型标称值或 `symbol_error`/`port_rcv_errors` 持续激增 |
| `StorageMountUnhealthy` | `True` | NPD custom plugin（周期脚本） | `2m` | 共享训练文件系统挂载点 hung / stale handle |

#### NH-4：标准多机型池 `NodeHealthPolicy` 与双仓双污点对齐规范

在 `nodehealth/docs/integrations/` 新增生产级 `NodeHealthPolicy` 样板（例如面向 8×H100 / 8×A100 RoCE/IB 节点池），实现按 `reason` 自动路由专项压测 Profile：

```yaml
apiVersion: nodehealth.scclabs.dev/v1alpha1
kind: NodeHealthPolicy
metadata:
  name: gpu-h100-rdma-pool
spec:
  priority: 100
  nodeSelector:
    matchLabels:
      nvidia.com/gpu.product: NVIDIA-H100-80GB
  unhealthyConditions:
    - GPUXidError=True
    - RDMALinkDown=True
    - GPUHealthy=False
    - RDMADegraded=True
  conditionHoldDuration: 30s
  budget:
    maxUnhealthyPercent: 5
    minAllowed: 1
  aggregation:
    minDistinctTasks: 2
    window: 30m
    requireDistinctNamespaces: true
  cooldown:
    diagnosticCooldown: 30m
    flappingWindow: 24h
    maxDiagnosticsPerWindow: 3
  diagnostics:
    defaultProfile: gpu-dcgm-nccl
    profiles:
      # 1. 空闲池周期轻体检（1-2 分钟，低优先级，节点繁忙 90s 自动让出）
      - name: idle-patrol
        matchReasons: ["IdlePatrol"]
        image: registry.example.com/nodehealth-diag:v1.0
        command: ["/opt/diag/run_idle_patrol.sh"]   # DCGM L2 + ibstat 速率 + 单机 8 卡 NCCL
        gpuCount: 8
        extraResources:
          rdma/hca: "8"
        allowIPCLock: true
        shmSize: "8Gi"
        priorityClassName: nodehealth-patrol-low
        pendingTimeoutSeconds: 90
        timeoutSeconds: 180
        metricRules:
          - name: dcgm_diag_pass
            operator: eq
            threshold: "1"
          - name: rdma_active_ports
            operator: gte
            threshold: "8"
          - name: nccl_allreduce_busbw_gbps
            operator: gte
            threshold: "300"

      # 2. GPU 硬件/入池深度压测（覆盖 training 的 PreflightHardwareFault 与 OnboardingVerify）
      - name: gpu-dcgm-nccl
        matchReasons: ["PreflightHardwareFault", "SuspectedHardwareOrCommFault", "OnboardingVerify", "ScheduledVerify"]
        image: registry.example.com/nodehealth-diag:v1.0
        command: ["/opt/diag/run_gpu_deep.sh"]       # DCGM L3 + 满卡显存/算力/NVLink 压测
        gpuCount: 8
        shmSize: "8Gi"
        timeoutSeconds: 360
        metricRules:
          - name: dcgm_diag_pass
            operator: eq
            threshold: "1"
          - name: nccl_allreduce_busbw_gbps
            operator: gte
            threshold: "300"

      # 3. RDMA/集合通信专项排查（覆盖 training 的 PreflightCommFault）
      - name: rdma-fabric-check
        matchReasons: ["PreflightCommFault", "NCCLTimeout"]
        image: registry.example.com/nodehealth-diag:v1.0
        command: ["/opt/diag/run_rdma_diag.sh"]      # ibstat + iblinkinfo + HCA 回环带宽 + 单机 NCCL
        gpuCount: 8
        extraResources:
          rdma/hca: "8"
        allowIPCLock: true
        hostNetwork: true
        shmSize: "8Gi"
        timeoutSeconds: 240
        metricRules:
          - name: rdma_active_ports
            operator: gte
            threshold: "8"
          - name: rdma_min_rate_gbps
            operator: gte
            threshold: "200"
```

**双仓污点与 Condition 对齐规范（关键红线）**：

在 `scclabs/training` 的生产部署 overlay（[`charts/training/values-production.yaml`](../charts/training/values-production.yaml)）中配置：

```yaml
controller:
  unhealthyNodeConditions: "GPUXidError=True,RDMALinkDown=True,GPUHealthy=False"
  unhealthyNodeTaints: "scclabs.dev/node-unhealthy"
```

> **重要防误杀说明**：
> 1. **`training` 的 `unhealthyNodeTaints` 严禁包含 `scclabs.dev/node-suspected`**：`nodehealth` 的双污点设计规定 `node-suspected` 仅拦截新任务调度、保护节点上既有运行中的任务跑完后再执行 L3 压测；若 `training` 将其配入 `unhealthyNodeTaints`，会导致刚进入疑似态时就主动中断正在正常运行的训练任务。
> 2. **与 `training` `v0.11.2` `conditionAppliesToPod` 协同**：对于 Pod 创建前已存在的历史 Condition，`training` 不会误杀存量健康任务；而 Pod 运行后新出现的 L1 致命 Condition 或确诊 `scclabs.dev/node-unhealthy` 污点会立刻触发 `ReasonNodeFailure` 隔离重排。

### 3.3 `scclabs/nodehealth` 代码模块改动清单（精确落点）

| `nodehealth` 仓库文件 | 改动内容 |
| --- | --- |
| `api/v1alpha1/nodereport_types.go` | `NodeReportAction` 新增 `ActionPatrol = "Patrol"`；补齐 `Patrol` 专属 CEL 约束 |
| `api/v1alpha1/nodehealthpolicy_types.go` | `DiagnosticProfile` 新增可选 `PriorityClassName`、`PendingTimeoutSeconds`；`AggregationSpec` 新增可选 `RequireDistinctNamespaces` |
| `internal/nodehealth/rules.go` | 新增常量 `LastPatrolledAtAnnotation = "nodehealth.scclabs.dev/last-patrolled-at"`、`EvidenceSourceAnnotation = "nodehealth.scclabs.dev/evidence-source"` 及 `LastPatrolledAt`/`RecordPatrolPass` 辅助函数 |
| `internal/nodehealth/policy_types.go` & `policy_compile.go` | 编译透传 `PriorityClassName`、`PendingTimeoutSeconds`、`RequireDistinctNamespaces` 及配置合法性校验 |
| `internal/nodehealth/report_patrol.go`（新建） | 实现 `reconcilePatrol`（前置跳过、零污点启动、不写 `diag-history`、失败走 `QuarantineBudget` 升级） |
| `internal/nodehealth/report_controller.go`、`diagnostic_job.go`、`diagnostic_job_builder.go`、`diagnostic_eval.go` | 接入 `ActionPatrol` 分发；诊断 Job 支持 `PriorityClassName` 与 `PendingTimeoutSeconds` 节点繁忙优雅让出（`Cleared(NodeBusy)`）；`applyDiagnosticVerdict` 区分 `Patrol` 通过/失败分支 |
| `internal/nodehealth/report_aggregation.go` | `countDistinctTasks` 支持 `RequireDistinctNamespaces` 跨命名空间计数；聚合与兄弟结算跳过 `ActionPatrol` |
| `internal/nodehealth/event_bridge_controller.go` | 透传 `training.scclabs.dev/evidence-source` 至 `NodeReport` 注解；活跃上限统计跳过 `ActionPatrol` |
| `cmd/kubectl-nodehealth/main.go` | 新增 `patrol` 子命令 |
| `docs/integrations/idle-patrol-cronjob-example.yaml`（新建）、`docs/integrations/npd-rules-example.yaml`、`docs/integrations/policy-gpu-rdma-example.yaml`（新建） | 补齐空闲巡检 CronJob、扩展 NPD/DCGM 规则与多 Profile `NodeHealthPolicy` 样板 |
| `internal/metrics/metrics.go` | 复用既有 `nodehealth_diagnostics_total` 与 `nodehealth_quarantine_actions_total`，按需新增 `patrol_busy` / `patrol_passed` 结果标签 |

---

## 4. Layer 2 实施方案：`training` 内核作业级就地预检

Layer 2 的核心思想是**复用于 `v0.11.0` 已内置的纯 Go 静态二进制 `/training-runtime`**，在主容器 `node` 内部执行轻量级前置门控（in-container pre-exec gate），在不引入新容器抢卡、不依赖用户镜像工具、不新增 RBAC 的前提下，打通“就地验证 → 结构化归因 → 防误杀隔离 → 无缝开训”全链路。

### 4.1 CRD API 设计与体积/校验约束

#### 4.1.1 API Schema（`api/v1alpha1/traintask_spec.go`）

采用**顶层单字段 `spec.preflight` + 角色作用域选择器**设计（与 `spec.hostfile`、`spec.ssh`、`spec.volumes` 保持完全一致），避免修改 `RoleSpec` 导致 `traintask_types.go` 中 8 份 `[0..7]` 角色 CEL 规则膨胀：

```go
// PreflightFailurePolicy controls how the controller responds to preflight failures.
// +kubebuilder:validation:Enum=IsolateAndRetry;FailFast
type PreflightFailurePolicy string

const (
	// PreflightFailurePolicyIsolateAndRetry isolates minority faulty nodes into status.excludedNodes
	// under the NodeFailure budget and reschedules, while avoiding node exclusion on majority/config errors.
	PreflightFailurePolicyIsolateAndRetry PreflightFailurePolicy = "IsolateAndRetry"
	// PreflightFailurePolicyFailFast ends the TrainTask immediately as Failed(PreflightFailed) without retrying.
	PreflightFailurePolicyFailFast PreflightFailurePolicy = "FailFast"
)

// PreflightBuiltinChecks configures zero-dependency built-in hardware and mount checks
// executed by training-runtime before any custom preflight command.
type PreflightBuiltinChecks struct {
	// GPU verifies accelerator device visibility and healthy count (defaults true when role uses GPUs).
	// +optional
	GPU *bool `json:"gpu,omitempty"`

	// RDMA verifies InfiniBand/RoCE devices in /sys/class/infiniband and active port state
	// (defaults true when role enables RDMA).
	// +optional
	RDMA *bool `json:"rdma,omitempty"`

	// MinRDMAPorts optionally requires at least this many ACTIVE RDMA ports per pod (1-32).
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=32
	MinRDMAPorts int32 `json:"minRDMAPorts,omitempty"`

	// MinRDMARateGbps optionally requires each active RDMA port rate to be >= this value in Gbps (1-1600).
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=1600
	MinRDMARateGbps int32 `json:"minRDMARateGbps,omitempty"`

	// Storage verifies declared volumes and local checkpoint.dir are mounted and writable as configured
	// (defaults true when PVC volumes or local checkpoint.dir are present).
	// +optional
	Storage *bool `json:"storage,omitempty"`
}

// PreflightSpec configures in-place pre-start verification executed inside the main container
// before the training workload begins, sharing the exact allocated GPUs, RDMA HCAs, and mounts.
// +kubebuilder:validation:XValidation:rule="!(has(self.disabled) && self.disabled && (has(self.checks) || (has(self.command) && size(self.command) > 0) || (has(self.args) && size(self.args) > 0) || (has(self.script) && size(self.script) > 0)))",message="preflight.disabled=true cannot be combined with checks, command, args, or script"
// +kubebuilder:validation:XValidation:rule="!(has(self.script) && size(self.script) > 0 && ((has(self.command) && size(self.command) > 0) || (has(self.args) && size(self.args) > 0)))",message="preflight.script is mutually exclusive with preflight.command and preflight.args"
// +kubebuilder:validation:XValidation:rule="!(has(self.commandRoles) && size(self.commandRoles) > 0) || (has(self.command) && size(self.command) > 0) || (has(self.args) && size(self.args) > 0) || (has(self.script) && size(self.script) > 0)",message="preflight.commandRoles requires preflight command, args, or script"
type PreflightSpec struct {
	// Disabled explicitly opts out of cluster-level default preflight when operator defaults are enabled.
	// +optional
	Disabled bool `json:"disabled,omitempty"`

	// Roles restricts built-in preflight checks to the listed spec.roles[].name entries; empty applies to all roles.
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=8
	Roles []string `json:"roles,omitempty"`

	// Checks configures built-in GPU, RDMA, and storage checks (defaults to auto-enabled checks when omitted and !Disabled).
	// +optional
	Checks *PreflightBuiltinChecks `json:"checks,omitempty"`

	// Command sets a custom exec argv preflight check (e.g. NCCL bandwidth verifier). Mutually exclusive with Script.
	// +optional
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	Command []string `json:"command,omitempty"`

	// Args sets arguments for Command (or image ENTRYPOINT when combined with Command). Mutually exclusive with Script.
	// +optional
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=128
	Args []string `json:"args,omitempty"`

	// Script runs a non-login POSIX shell custom preflight check. Mutually exclusive with Command and Args.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=32768
	Script string `json:"script,omitempty"`

	// CommandRoles restricts custom command/args/script execution to specific roles (e.g. [launcher] in MPI topologies
	// while workers run built-in checks). Empty defaults to Roles (or all roles if Roles is empty).
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=8
	CommandRoles []string `json:"commandRoles,omitempty"`

	// TimeoutSeconds bounds total preflight execution duration per pod (10-1800s, default 180s).
	// +optional
	// +kubebuilder:default=180
	// +kubebuilder:validation:Minimum=10
	// +kubebuilder:validation:Maximum=1800
	TimeoutSeconds int32 `json:"timeoutSeconds,omitempty"`

	// FailurePolicy selects IsolateAndRetry (default) or FailFast.
	// +optional
	// +kubebuilder:default=IsolateAndRetry
	FailurePolicy PreflightFailurePolicy `json:"failurePolicy,omitempty"`
}
```

在 `TrainTaskSpec` 中新增单一字段：

```go
	// Preflight configures optional in-place hardware, storage, and collective pre-start checks.
	// +optional
	Preflight *PreflightSpec `json:"preflight,omitempty"`
```

#### 4.1.2 O(1) Status 与常量改动（`api/v1alpha1/traintask_status.go`）

严禁新增按节点或 Pod 规模增长的列表，仅新增两个常量：

```go
// Reason 常量新增：
ReasonPreflightFailed = "PreflightFailed"

// StartingStep 常量新增：
StepPreflightCheck = "PreflightCheck"
```

#### 4.1.3 校验与 CRD 一致性清单

必须同步更新以下位置以通过 [`test/contract/consistency_test.go`](../test/contract/consistency_test.go) 反射门禁：

1. **`pkg/validation/validation.go`**：
   - 将 `"preflight": true` 加入 `FrozenSpecFields`（同一 `runID` 内冻结，需重跑递增 `runID` 才可变更）。
   - 在 `ValidateRunIDImmutability` 新增 `{"preflight", !reflect.DeepEqual(oldSpec.Preflight, newSpec.Preflight)}`。
   - 在 `ValidateTrainTaskSpec` 调用 `validatePreflight(p.Child("preflight"), spec, definedRoles, opts)`。
2. **`pkg/validation/spec.go`**：
   - 校验 `preflight.roles[]` 与 `preflight.commandRoles[]` 均引用已定义的 `spec.roles[].name`。
   - 校验目标启用预检的角色不能是隐式 `ENTRYPOINT`（仅填 `args`、既无 `command` 也无 `script`），因为 `training-runtime` 无法包装未知镜像 `ENTRYPOINT`；给出明确错误提示。
   - 校验 `preflight.command` / `args` / `script` 互斥与长度限制，且仅填 `preflight.args` 时必须同时填 `preflight.command`。
   - 当 `opts.RuntimeImageDisabled == true`（`--runtime-image=none`）且任务显式启用 `preflight` 时拒绝准入，提示需启用内置运行时镜像。
3. **`api/v1alpha1/traintask_types.go`**：
   - 新增 CRD CEL：校验 `preflight.roles` / `preflight.commandRoles` 角色存在性，以及 `self.runID != oldSelf.runID || (has(self.preflight) == has(oldSelf.preflight) && (!has(self.preflight) || self.preflight == oldSelf.preflight))`。
   - 预估 CRD YAML 体积增量约 **3.2 KB**（总计 ~188 KB / 262 KB，余量 > 74 KB）。
4. **`pkg/naming/validate.go` 与 CRD 保留环境变量**：
   - 新增保留环境变量 `TRAINING_PREFLIGHT_RESULT_FILE`（写入 `CoreReservedEnvNames()` 并同步更新 CRD CEL，由 `consistency_test.go` Gate 2 强校验）。

#### 4.1.4 典型使用示例

**示例 1：PyTorch 多机训练（内置 GPU/RDMA/存储快检 + NCCL 带宽门槛）**

```yaml
apiVersion: training.scclabs.dev/v1alpha1
kind: TrainTask
metadata:
  name: llm-pretrain-64n
  namespace: training-prod
spec:
  image: registry.example.com/pytorch:2.5-cuda12.4
  rdma: true
  preflight:
    timeoutSeconds: 180
    checks:
      gpu: true
      rdma: true
      minRDMAPorts: 8
      minRDMARateGbps: 200
      storage: true
    script: |
      torchrun \
        --nnodes="${PET_NNODES}" \
        --nproc_per_node="${PET_NPROC_PER_NODE}" \
        --node_rank="${PET_NODE_RANK}" \
        --master_addr="${PET_MASTER_ADDR}" \
        --master_port="${PET_MASTER_PORT}" \
        /opt/scripts/preflight_nccl.py --min-busbw-gbps 180
  roles:
    - name: worker
      replicas: 64
      resources:
        nvidia.com/gpu: "8"
        cpu: "64"
        memory: 512Gi
      script: |
        torchrun \
          --nnodes="${PET_NNODES}" \
          --nproc_per_node="${PET_NPROC_PER_NODE}" \
          --node_rank="${PET_NODE_RANK}" \
          --master_addr="${PET_MASTER_ADDR}" \
          --master_port="${PET_MASTER_PORT}" \
          train.py
```

**示例 2：MPI `launcher` + `worker`（Worker 跑单机硬检，Launcher 等 Worker Ready 后跑跨机 `mpirun` NCCL 预检）**

```yaml
spec:
  hostfile: {format: OpenMPI, roles: [worker]}
  ssh: {port: 2222, serverRoles: [worker], clientRoles: [launcher]}
  preflight:
    roles: [worker]            # 64 个 GPU worker 先过内置 GPU/RDMA/存储快检并起 sshd
    commandRoles: [launcher]   # launcher 在 dependsOn: worker(Ready) 后执行 64 机 MPI 集合预检
    timeoutSeconds: 240
    script: |
      mpirun --allow-run-as-root /opt/nccl-tests/build/all_reduce_perf -b 64M -e 256M -f 2 -g 8
  roles:
    - name: launcher
      replicas: 1
      dependsOn: [{role: worker, status: Ready}]
      rendezvousScope: None
      script: mpirun --allow-run-as-root ./train_mpi
    - name: worker
      replicas: 64
      script: sleep infinity
```

---

### 4.2 `training-runtime` 执行引擎与探针设计

复用现有纯 Go 静态二进制 `/training-runtime`（[`cmd/training-runtime/main.go`](../cmd/training-runtime/main.go) 与 [`internal/runtimehelper/`](../internal/runtimehelper/)），新增配置文件 `/var/run/training/preflight.json`（由 `training-bootstrap` initContainer 写入）以及两个子命令：

1. **`training-runtime preflight-run --config /var/run/training/preflight.json [--with-sshd ...] -- <main-cmd...>`**
2. **`training-runtime probe --require-file /var/run/training/preflight.passed [--tcp <port>] [--http <url>] [--exec -- <argv...>]`**

#### 主容器内部执行时序

```mermaid
sequenceDiagram
    participant K as Kubelet
    participant Init as training-bootstrap (initContainer)
    participant Main as node 主容器 (training-runtime preflight-run)
    participant Ctrl as TrainTask Controller

    Init->>Init: 拷贝 /training-runtime 至 /var/run/training/bin/<br/>写入 hostfile / ssh / preflight.json
    K->>Main: 启动主容器 (StartupProbe = training-runtime probe)
    Note over Main,Ctrl: Container Running, Started=false<br/>Controller 更新 StartingStep=PreflightCheck
    opt 角色启用内置 in-container sshd
        Main->>Main: 协程启动纯 Go sshd (监听 spec.ssh.port)
    end
    Main->>Main: Step 1: 执行内置快检 (GPU / RDMA sysfs / Storage / SHM)
    opt 配置了自定义 preflight script/command
        Main->>Main: Step 2: 带 timeout 执行自定义预检<br/>暴露 TRAINING_PREFLIGHT_RESULT_FILE
    end
    alt 全部通过
        Main->>Main: 原子写入 /var/run/training/preflight.passed
        K->>Main: StartupProbe (training-runtime probe) 返回 0
        Note over Main,Ctrl: Pod Ready=True → Controller 进入 PhaseRunning<br/>打开 SegmentStartedAt 开始计费计时
        Main->>Main: 转发信号并执行正式训练命令 (含可选 DebugHolding 包装)
    else 任一步骤失败或超时
        Main->>Main: 收集 $TRAINING_PREFLIGHT_RESULT_FILE / stderr 尾部<br/>写入结构化信封至 /dev/termination-log
        Main-->>K: 直接非 0 退出 (跳过 DebugHolding)
        K-->>Ctrl: Pod Terminated (含 termination-log)
        Ctrl->>Ctrl: 3s 静默聚合 + 多数派防误杀 + 排点/发 SuspectedNodeFault + 重排
    end
```

#### 内置快检实现细节（纯 Go，零额外权限，兼容 PSA `restricted` & 外部 Webhook）

| 检查项 | 触发条件 | 实现逻辑（`internal/runtimehelper/preflight.go`） | 失败分类 `class` |
| --- | --- | --- | --- |
| **GPU 检查** | `checks.gpu == true`（或未设且角色分配了 GPU） | ① 若 spec 有显式 `expectedGPUs > 0`，要求可见设备数 `>= expectedGPUs`；② 若因外部 Webhook 展开导致 `expectedGPUs == 0`，从 `NVIDIA_VISIBLE_DEVICES`/`CUDA_VISIBLE_DEVICES`/`ROCR_VISIBLE_DEVICES`/`ASCEND_RT_VISIBLE_DEVICES` 或 `/dev/nvidia[0-9]*`/`/dev/davinci[0-9]*` 推导期望卡数；③ 若镜像内存在 `nvidia-smi`/`rocm-smi`/`npu-smi`，带 10s 超时执行 `nvidia-smi -L` / `nvidia-smi --query-gpu=index,pci.bus_id,ecc.errors.uncorrected.volatile.total --format=csv,noheader`（检测掉卡、SMI 卡死、未纠正 ECC 错误）并比对活跃卡数 `>= 期望卡数` | `hardware` |
| **RDMA 检查** | `checks.rdma == true`（或未设且 `rdma == true` / 有 RDMA 扩展资源） | 纯 Go 扫描 `/sys/class/infiniband/*/ports/*/`：① 检查至少存在 1 个 HCA（或 `>= minRDMAPorts` 个端口）；② 读取 `state`（必须含 `ACTIVE`）与 `phys_state`（含 `LinkUp`）；③ 若配置 `minRDMARateGbps`，解析 `rate` 文件（如 `200 Gb/sec`）校验带宽 `>= 阈值` | `hardware` |
| **Storage & SHM 检查** | `checks.storage == true`（或未设且有 PVC / 本地 `checkpoint.dir`） | ① 对每个 PVC 挂载点与本地 `checkpoint.dir` 执行 `os.Stat` 验证目录可访问；② 对非 `readOnly` 挂载点执行轻量原子探针文件创建+删除（`.training-preflight-<pod>-<pid>`，容忍 `EEXIST`）；③ 检查 `/dev/shm` 可写且 `syscall.Statfs` 可用空间 `> 0` | `storage` |

#### 关键组合兼容性处理

- **与 `spec.ssh` 组合**：内置纯 Go SSH + Preflight 时，合并为一次 `training-runtime preflight-run --with-sshd ... -- <main>` 入口（替代原先的 `run-with-sshd`），保证 `sshd` 先于预检启动；`training-runtime probe` 同时校验 `preflight.passed` 与 `127.0.0.1:<sshPort>` TCP 连通性。
- **与 `role.readyCheck` 组合**：`StartupProbe` 统一渲染为 `training-runtime probe --require-file /var/run/training/preflight.passed` 并附带原 `readyCheck` 的 `--tcp` / `--http` / `--exec` 动作，确保**预检未通过且就绪探针未通过前，Pod 不会转 `Ready`**（同时兼容 `dependsOn: Ready` 的下游角色编排）。
- **与 `spec.debug.retainOnFailureSeconds` 组合**：`DebugHolding` 仅包装 `<main-cmd...>`（即预检通过后的正式训练命令）。预检失败直接退出，绝不触发 `DebugHolding` 白白占卡。
- **与 `roleStartupTimeout` 组合**：在 `internal/controller/startup.go` 的 `roleStartupTimeout()` 中自动确保：
  `timeout = max(timeout, preflightWindow + readyCheckWindow + 60s)`（上限仍受 `maxRoleStartupTimeout = 7200s` 约束），防止大集群集合通信预检被 `StartupTimeout` 误杀。

---

### 4.3 结构化故障上报、跨机精准归因与防误杀协议

#### 4.3.1 零 RBAC 诊断通道（`/dev/termination-log`）

控制器严禁申请 `pods/log` 权限，所有预检失败证据通过 kubelet 原生 `/dev/termination-log`（映射至 `ContainerStatus.State.Terminated.Message`，[`cmd/cache.go`](../cmd/cache.go) 已完整保留）回传。

`training-runtime` 预检失败退出前写入严格单行格式（≤ 1024 字节，剔除换行与控制字符）：

```text
TRAINING_PREFLIGHT_FAIL v1 class=<class> check=<check> suspects=<target1,target2> detail=<summary>
```

字段约束：
- `class`：`hardware` | `comm` | `storage` | `config` | `timeout`
- `check`：`gpu` | `rdma` | `storage` | `custom`
- `suspects`（可选，最多 4 项，逗号分隔）：
  - 为空时默认指向**当前失败 Pod 自身所在节点**（`pod.Spec.NodeName`）。
  - 跨机预检脚本可通过写 `$TRAINING_PREFLIGHT_RESULT_FILE`（即 `/var/run/training/preflight-result.json`）显式指认异常 peer：
    ```json
    {
      "class": "comm",
      "check": "nccl-allreduce",
      "suspects": ["worker:19", "llm-pretrain-64n-r1-1-worker-0-19.llm-pretrain-64n-r1-1"],
      "detail": "rank 19 busbw=42.5GB/s < min 180GB/s"
    }
    ```
  - **控制器安全解析规则（防跨租户恶意污蔑）**：控制器只接受能精确匹配到**本 `TrainTask` 当前 `(runID, round)` 活跃 Pod 列表**（按 `<role>:<completionIndex>` 或 `<podHostname>`）的 `suspects`，并转换为对应的 `pod.Spec.NodeName`；任何不匹配本轮 Pod 的字符串一律丢弃，绝不接受租户传入任意集群节点名。

#### 4.3.2 故障聚合静默窗口（解决 Informer 乱序到达偏置）

**工程陷阱**：当 128 个 Pod 因用户脚本 bug 或全员阈值配置错误在 1 秒内同时失败时，API Server / Informer 推送 Pod 更新存在几十至几百毫秒先后顺序。若控制器在收到第 1 个失败 Pod 时就立刻裁决，会误判为“只有 1 个节点失败（少数派）”并错误拉黑该健康节点。

**解决方案（零额外状态存储）**：
- 在 `observeStartingRound`（[`internal/controller/lifecycle.go`](../internal/controller/lifecycle.go)）检测到首个预检失败 Pod 且 `roleReplicas > 1` 且失败类别不是 `config` 时：
  1. 取所有已终止预检失败 Pod 中最早的 `earliestFinishedAt := cs.State.Terminated.FinishedAt.Time`。
  2. 若 `now.Sub(earliestFinishedAt) < preflightSettleWindow`（默认 `3s`，通过 `--preflight-settle-seconds` 可配）且当前已统计到的失败节点数尚未超过多数派阈值 `maxIsolateNodes`（且 JobSet 尚未终态 `h.done`）：
     - 暂不终结本轮，返回 `ctrl.Result{RequeueAfter: preflightSettleWindow - now.Sub(earliestFinishedAt)}` 等待同行 Pod 状态汇聚。
  3. 一旦满足以下任一条件立即裁决：
     - 已失败节点数 `> maxIsolateNodes`（立即判定多数派/全局失败，无需等满 3s）；
     - 静默窗口 `3s` 到期；
     - `h.done == true`（JobSet 已收敛至终态）。

#### 4.3.3 故障归因与多数派防误杀裁决矩阵

设当前角色副本数 $R = \text{max}(\text{role.Replicas}, 1)$，单轮允许隔离的最大故障节点数阈值：
$$M = \min(\max(1, \lfloor R / 4 \rfloor), 4)$$
（与现有 `excludeStartupStragglers` 保持完全一致的常数上界，1000 机单轮最多隔离 4 台）。

设汇聚后的去重疑似故障节点集合为 $S$（$|S| = k$）：

| 失败类型 `class` | 场景判定 | `status.reason` | 消耗预算 | 是否加入 `excludedNodes` | 是否发 `SuspectedNodeFault` | 说明 |
| --- | --- | --- | --- | --- | --- | --- |
| `config`（或退出码命中 `fastFailExitCodes` 如 `2`/`127`） | 任意规模 | `FastFailExitCode` / `PreflightFailed` | 无 / `maxRestarts` | **否** | **否** | 脚本语法错、命令不存在、参数错，绝不怪罪节点 |
| `hardware` / `comm` | $R = 1$ 且内置检查失败（或命中 `greyFaultPatterns`） | `NodeFailure` | `maxNodeFailures` | **是（排除该 1 节点）** | **是**（`PreflightHardwareFault` / `PreflightCommFault`） | 单机掉卡/IB down，换台好机器重跑 |
| `hardware` / `comm` | $R \ge 2$ 且 $1 \le k \le M$ | `NodeFailure` | `maxNodeFailures` | **是（排除 $S$）** | **是** | 典型少数派坏卡/慢机/坏链路，精准剔除后重排 |
| `hardware` / `comm` | $R \ge 2$ 且 $k > M$（或全员失败） | `PreflightFailed` | `maxRestarts` | **否（零排点）** | **否** | 大面积失败（如带宽阈值设太高、驱动/镜像不兼容、全局交换机故障），防误杀健康池 |
| `storage` | $R \ge 2$ 且 $1 \le k \le M$（且存在同行通过/正常） | `NodeFailure` | `maxNodeFailures` | **是（排除 $S$）** | **是**（`PreflightStorageFault`） | 仅个别节点挂载异常（如本地 CSI/NFS 挂载点卡死） |
| `storage` | $R = 1$ 或 $k > M$ | `PreflightFailed` | `maxRestarts` | **否** | **否** | PVC 权限/路径配置错或全局存储宕机 |
| `timeout` | $R \ge 2$ 且已有同行就绪且未就绪节点 $\le M$ | `NodeFailure` | `maxNodeFailures` | **是（排除掉队节点）** | **是**（`PreflightHardwareFault`） | 少数慢节点/卡死节点拖垮预检 |
| `timeout` | 全员或超过 $M$ 节点超时 | `PreflightFailed` | `maxRestarts` | **否** | **否** | 预检超时设置过短或脚本死锁 |
| 任意失败 | `spec.preflight.failurePolicy == FailFast` | `PreflightFailed`（保留上述排点事件便于运维审计） | 无（直接 `PhaseFailed`） | 仅发 Event（不重排） | 仅少数派硬件/通信故障时发送 | 适用于“提交前独立体检任务”模式 |

> **计费与运行时长隔离**：在 `observeStartingRound`（[`internal/controller/lifecycle.go`](../internal/controller/lifecycle.go)）中，若本轮在 `PhaseStarting` 期间因预检失败结束（`isPreflightTermination == true`），**禁止调用 `openSegmentFromPods`**，确保预检失败的轮次不累计 `status.meteredSeconds`、不消耗 `maxRuntimeSeconds`。

---

### 4.4 代码模块改动清单（精确落点）

| 模块 / 文件 | 改动内容 |
| --- | --- |
| [`api/v1alpha1/traintask_spec.go`](../api/v1alpha1/traintask_spec.go) | 新增 `PreflightSpec`、`PreflightBuiltinChecks`、`PreflightFailurePolicy` 与 `TrainTaskSpec.Preflight` 字段 |
| [`api/v1alpha1/traintask_status.go`](../api/v1alpha1/traintask_status.go) | 新增常量 `ReasonPreflightFailed`、`StepPreflightCheck` |
| [`api/v1alpha1/traintask_types.go`](../api/v1alpha1/traintask_types.go) | 补齐 `spec.preflight` 角色存在性、冻结不可变性与 `TRAINING_PREFLIGHT_RESULT_FILE` 保留变量 CRD CEL |
| [`pkg/naming/validate.go`](../pkg/naming/validate.go) | 将 `TRAINING_PREFLIGHT_RESULT_FILE` 加入 `CoreReservedEnvNames()` |
| [`pkg/validation/validation.go`](../pkg/validation/validation.go) & [`pkg/validation/spec.go`](../pkg/validation/spec.go) | 加入 `FrozenSpecFields["preflight"]`、`ValidateRunIDImmutability`、`validatePreflight`（含 `args`-only 拦截与 `--runtime-image=none` 校验） |
| `internal/runtimehelper/preflight.go`（新建）& `probe.go`（新建） | 实现纯 Go 内置快检（GPU/RDMA sysfs/Storage/SHM）、自定义预检执行器、超时控制、`$TRAINING_PREFLIGHT_RESULT_FILE` 解析、结构化 `/dev/termination-log` 写入与组合 `probe` |
| [`internal/runtimehelper/bootstrap.go`](../internal/runtimehelper/bootstrap.go) & [`config.go`](../internal/runtimehelper/config.go) | `BootstrapConfig` 新增 `Preflight *PreflightBootstrap`，写出 `/var/run/training/preflight.json` |
| [`cmd/training-runtime/main.go`](../cmd/training-runtime/main.go) | 注册 `preflight-run` 与 `probe` 两个子命令 |
| `internal/render/preflight.go`（新建）、[`internal/render/discovery.go`](../internal/render/discovery.go)、[`internal/render/pod.go`](../internal/render/pod.go)、[`internal/render/types.go`](../internal/render/types.go) | 解析集群默认预检 + 任务级 `spec.preflight`；扩展 `needsRuntimeDiscovery` 与 `InstallBinary`；包装主容器命令与组合 `StartupProbe`；注入 `TRAINING_PREFLIGHT_RESULT_FILE` |
| [`internal/controller/startup.go`](../internal/controller/startup.go) & [`diagnosis.go`](../internal/controller/diagnosis.go) | `startingStepOrder` 插入 `StepPreflightCheck`；更新 `updateStartingStep` 与 `roleStartupTimeout`；新增 `parsePreflightTermination`、`resolvePreflightSuspects`、`detectPreflightFailure`（含 3s 静默窗口与多数派防误杀矩阵） |
| [`internal/controller/lifecycle.go`](../internal/controller/lifecycle.go) & [`observe.go`](../internal/controller/observe.go) | 在 `observeStartingRound` 集成预检失败判定与计费跳过逻辑；处理 `FailFast` 终态与 `PreflightDurationSeconds` 观测 |
| [`internal/metrics/metrics.go`](../internal/metrics/metrics.go)、[`charts/training/templates/prometheusrule.yaml`](../charts/training/templates/prometheusrule.yaml)、[`docs/dashboards/training-overview.json`](../docs/dashboards/training-overview.json) | 新增 `training_preflight_duration_seconds{gpu_type}`（Histogram，复用 64 基数封顶）与 `training_preflight_results_total{result,class}`（Counter）；补齐告警与大盘面板 |
| [`cmd/config.go`](../cmd/config.go)、[`charts/training/values.yaml`](../charts/training/values.yaml)、[`values-production.yaml`](../charts/training/values-production.yaml) | 新增 `--default-preflight-min-replicas`（默认 `0` 关闭）、`--default-preflight-timeout-seconds`（默认 `180`）、`--preflight-settle-seconds`（默认 `3`） |
| [`cmd/kubectl-training/main.go`](../cmd/kubectl-training/main.go) | `kubectl training status` 展示 `PreflightCheck` 进度与预检失败摘要 |

> **确认无需改动**：[`cmd/cache.go`](../cmd/cache.go)（`transformPod` 已保留 `Started`/`Ready`/`State.Running`/`State.Terminated`）、`config/rbac/role.yaml`（零新增权限）。

---

### 4.5 边界条件与安全审计检查表

| 边界 / 安全点 | 设计处理方式 |
| --- | --- |
| **集群级默认开启策略** | 默认 `values.yaml` 保持 `--default-preflight-min-replicas=0`（完全向后兼容、零行为突变）；生产集群可在 `values-production.yaml` 设为 `2` 或 `4`，对所有 ≥ N 副本 GPU 角色自动开启内置 `gpu + rdma + storage` 快检；用户仍可通过 `spec.preflight.disabled: true` 显式关闭 |
| **`args`-only 角色（依赖镜像 ENTRYPOINT）** | `pkg/validation` 与默认预检逻辑明确区分：若用户显式开启 `spec.preflight` 且目标角色为 `args`-only，准入直接报错；若由集群级 `--default-preflight-min-replicas` 触发且角色为 `args`-only，则跳过自动包装并发出准入 Warning（避免破坏既有 `args`-only 作业） |
| **`role.restartPolicy: Pod`** | 对局部自愈角色（如 RLHF `sandbox`），单 Pod 预检失败由子 Job `backoffLimit` 原地重建，不触发整轮中断；仅当该角色属于 `Round` 重启策略时执行 `excludedNodes` + 整轮重排 |
| **跨租户恶意 `suspects` 攻击** | 控制器严格校验 `suspects` 只能映射到**当前 `TrainTask` + `runID` + `round` 实际承载 Pod 的 Node**，上限 `4` 个，且所有 `SuspectedNodeFault` 事件强制标注 `training.scclabs.dev/evidence-source: tenant-pod` |
| **敏感信息防泄露** | `training-runtime` 与控制器两侧对 `detail` 双重截断与 `naming.RedactAndTruncateTail` 脱敏，防止环境变量/脚本日志中的 Token/AKSK 流入 `status.lastFailureSummary` 或 Event |
| **容器最小权限（PSA `restricted`）** | `training-runtime` 静态编译无外部依赖，沿用主容器 `Capabilities.Drop: ["ALL"]`、`allowPrivilegeEscalation: false`、`seccompProfile: RuntimeDefault`，兼容 `runAsNonRoot: true` |

---

## 5. 跨机 NCCL 带宽门槛预检参考脚本模板

在 Phase 2 落地后，业务方或平台模板可直接将如下脚本放入 `spec.preflight.script`（无需修改 `training` 内核代码即可对接 PyTorch/NCCL 带宽检测与故障节点精准定位）：

```python
# /opt/scripts/preflight_nccl.py (示例：验证全员 NCCL 连通性 + AllReduce 带宽门限 + 定位慢/断连 rank)
import argparse, json, os, socket, sys, time
import torch, torch.distributed as dist

def write_result(cls, check, suspects, detail):
    path = os.environ.get("TRAINING_PREFLIGHT_RESULT_FILE")
    if path:
        with open(path, "w") as f:
            json.dump({"class": cls, "check": check, "suspects": suspects, "detail": detail}, f)

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--min-busbw-gbps", type=float, default=150.0)
    ap.add_argument("--size-mb", type=int, default=128)
    args = ap.parse_args()

    local_rank = int(os.environ.get("LOCAL_RANK", "0"))
    node_rank = int(os.environ.get("NODE_RANK", "0"))
    role = os.environ.get("ROLE_NAME", "worker")
    torch.cuda.set_device(local_rank)

    try:
        dist.init_process_group(backend="nccl", timeout=torch.distributed.timedelta(seconds=60))
        rank, world = dist.get_rank(), dist.get_world_size()

        # 1. 本地显存带宽快测：识别单机慢卡/ECC 降频
        n_elem = (args.size_mb * 1024 * 1024) // 4
        buf = torch.ones(n_elem, dtype=torch.float32, device="cuda")
        torch.cuda.synchronize()
        t0 = time.perf_counter()
        for _ in range(10):
            buf.mul_(1.0001)
        torch.cuda.synchronize()
        local_ms = (time.perf_counter() - t0) * 1000.0

        # 2. 跨机 AllReduce 带宽测量
        for _ in range(3):
            dist.all_reduce(buf)
        torch.cuda.synchronize()
        t0 = time.perf_counter()
        iters = 10
        for _ in range(iters):
            dist.all_reduce(buf)
        torch.cuda.synchronize()
        elapsed = (time.perf_counter() - t0) / iters
        algbw = (args.size_mb * 1024 * 1024 / 1e9) / elapsed
        busbw = algbw * 2.0 * (world - 1) / world

        # 3. 汇总各节点本地耗时，定位显著慢卡 (例如 > 中位数 2x)
        local_t = torch.tensor([local_ms, float(node_rank)], device="cuda")
        gathered = [torch.zeros_like(local_t) for _ in range(world)]
        dist.all_gather(gathered, local_t)
        dist.destroy_process_group()

        if rank == 0:
            vals = sorted(x[0].item() for x in gathered)
            median = vals[len(vals) // 2]
            slow_nodes = sorted({
                f"{role}:{int(x[1].item())}" for x in gathered if x[0].item() > median * 2.0
            })
            if slow_nodes:
                msg = f"slow GPU nodes detected (>2x median {median:.1f}ms): {','.join(slow_nodes[:4])}"
                write_result("hardware", "gpu-compute", slow_nodes[:4], msg)
                print(msg, file=sys.stderr)
                sys.exit(1)
            if busbw < args.min_busbw_gbps:
                msg = f"NCCL all_reduce busbw {busbw:.1f}GB/s < threshold {args.min_busbw_gbps:.1f}GB/s"
                write_result("comm", "nccl-allreduce", [], msg)
                print(msg, file=sys.stderr)
                sys.exit(1)
            print(f"preflight ok: world={world} busbw={busbw:.1f}GB/s median_local={median:.1f}ms")
    except Exception as exc:
        write_result("comm", "nccl-allreduce", [f"{role}:{node_rank}"], f"{socket.gethostname()}: {exc}")
        print(f"preflight error on {socket.gethostname()}: {exc}", file=sys.stderr)
        sys.exit(1)

if __name__ == "__main__":
    main()
```

---

## 6. 双仓分阶段落地路线与验收门禁

为控制变更风险、确保两个仓库可独立发版、并行推进与灰度回滚，分 4 个里程碑推进：

| 阶段 | 周期建议 | `scclabs/nodehealth`（Layer 1）交付 | `scclabs/training`（Layer 2）交付 | 联合验收标准 |
| --- | --- | --- | --- | --- |
| **Phase 0：配置对齐与基线加固** | 0.5–1 周 | ① 生产启用 Event Bridge 白名单（`allowedControllers=training`, `allowedKinds=TrainTask`）；② 扩展 `npd-rules-example.yaml` 与多 Profile `NodeHealthPolicy`（NH-3/NH-4）；③ 开启 `enableAutoVerify` 覆盖新入池节点 | ① `values-production.yaml` 显式对齐 `unhealthyNodeConditions` 与 `unhealthyNodeTaints=scclabs.dev/node-unhealthy`（严禁含 `node-suspected`）；② 提供基于 [`examples/nccl-multi-node.yaml`](../examples/nccl-multi-node.yaml) 的按需池级诊断模板 | L1 故障节点调度前被 `node-unhealthy` 挡住；`node-suspected` 仅拦新调度不杀存量任务；现有运行期 `SuspectedNodeFault` 自动桥接为 `NodeReport` |
| **Phase 1：双仓核心 MVP（并行开发）** | 2 周 | **NH-1 + NH-2**：<br/>① `NodeReport` 新增 `action: Patrol`、`PriorityClassName`、`PendingTimeoutSeconds` 与 `RequireDistinctNamespaces`；<br/>② 实现 `report_patrol.go`（零污点启动、繁忙让出 `NodeBusy`、独立 `last-patrolled-at` 不污染震荡计数、失败过 5% 熔断）；<br/>③ `EventBridgeReconciler` 透传 `evidence-source`；<br/>④ 补齐 `kubectl nodehealth patrol` 与 `idle-patrol-cronjob-example.yaml` | **Layer 2 内置快检 MVP**：<br/>① `PreflightSpec`（`disabled`/`roles`/`checks`/`timeoutSeconds`/`failurePolicy`）与单源校验 + CRD CEL；<br/>② `training-runtime preflight-run`（GPU/RDMA sysfs/Storage/SHM）与 `probe`；<br/>③ `StepPreflightCheck`、3s 静默聚合、多数派防误杀、计费跳过、跳过 `DebugHolding`、与 `spec.ssh`/`readyCheck` 组合 | **nodehealth**：健康空闲节点 `Patrol` 通过写 `last-patrolled-at`、繁忙超时返回 `NodeBusy`、失败过 5% 熔断打 `node-unhealthy`；同命名空间多任务在 `requireDistinctNamespaces=true` 下不触发 L2 隔离。<br/>**training**：16 机 1 台掉卡/IB down 排除坏点并重排 vs 8 台失败零排点；失败不扣 `meteredSeconds`；兼容 PSA `restricted` 与 Workspace Webhook |
| **Phase 2：跨机集合通信预检与运营闭环** | 1–2 周 | ① 补充 `PreflightHardwareFault` / `PreflightCommFault` / `PreflightStorageFault` 专项 Profile 契约与集成测试；② `nodehealth` Grafana 面板新增 Patrol 通过率/NodeBusy/熔断观测 | ① 开放 `preflight.command`/`args`/`script` + `commandRoles`；② `$TRAINING_PREFLIGHT_RESULT_FILE` 跨节点 `suspects` 解析与租户归属校验；③ 集群级默认预检 Flag（`--default-preflight-min-replicas`）；④ Prometheus 指标、Grafana 面板与 `kubectl-training status` 适配 | rank-0 指认 `worker:3` 慢卡精准排除 `worker-3` 宿主机；租户伪造无关节点名被静默拒绝；`FailFast` 直接终态；双仓契约门禁全绿 |
| **Phase 3：双层全闭环联调与 `bz1-dev1` 真机故障注入验收** | 1 周 | 在 `bz1-dev1` 部署 `nodehealth` 新版 + `NodeHealthPolicy` + `idle-patrol` CronJob | 在 `bz1-dev1` 部署 `training` 新版 + 生产配置 | 真机验收 6 大场景：<br/>1. **空闲池巡检**：健康空闲节点注入故障 → `Patrol` 提前发现并打 `node-unhealthy` 阻断后续训练调度<br/>2. **繁忙让出**：节点正在跑 `TrainTask` 时触发 `Patrol` → `PendingTimeout` 自动 `Cleared(NodeBusy)` 零干扰<br/>3. **单机掉卡/IB Down**：逃逸进任务的单点故障 → `training` 就地预检 < 5s 剔除重排，同时发 `SuspectedNodeFault(PreflightHardwareFault)` → `nodehealth` 桥接聚合 + L3 复测隔离<br/>4. **跨机 NCCL 降速/全员坏脚本**：全员失败触发多数派保护 → `training` 零排点零虚假事件、`nodehealth` 零隔离<br/>5. **机制共存**：`Preflight + SSH + MPI` 与 `Preflight + Ray readyCheck` 共存通过<br/>6. **规模水位**：100 并发任务下 `training` RSS < 256 MiB、`nodehealth` 100k 基准零回归 |

### 每阶段合并前必跑校验命令

**`scclabs/training` 仓库（对齐 [`AGENTS.md`](../AGENTS.md)）**：

```bash
make manifests generate fmt vet
make lint
go test -race ./...
make helm-lint
make test-contract
make test-e2e-suite
```

**`scclabs/nodehealth` 仓库（对齐 `nodehealth/AGENTS.md`）**：

```bash
make manifests generate fmt vet
make lint
make test
make helm-lint
make test-contract
```
