# Training 项目演进与简化实施方案

- **基线版本**：`v0.10.0`（Commit `fbdc64f`，`origin/main`，Go `1.27.0`，`sigs.k8s.io/jobset v0.13.0`）
- **方案定位**：基于对全仓库代码、外部依赖、公开接口（CRD / Webhook / CLI / Helm / Kustomize / Metrics）与现有文档的逐行审计，制定面向生产大规模稳定运行的**增删收敛、零耦合简化、极限性能降维与安全健壮性加固**蓝图。
- **架构红线**：严格遵守 [`AGENTS.md`](../AGENTS.md) —— 坚持纯原生 `JobSet` 内核、零外部业务平台耦合、统一 `spec.roles[]` 拓扑与原生 K8s 资源/命令语义、单源校验、O(1) 常数状态空间、最小权限（零 `secrets`/`configmaps`/`pods/log`/`networking.k8s.io` 权限）与独立开箱默认。

---

## 0. 代码库、外部依赖与公开接口全景基线

### 0.1 代码规模与外部依赖树审计
- **代码体量**：全仓 Go 代码 `21,453` 行（生产代码约 `10,100` 行，单元测试/基准/契约/E2E 约 `10,400` 行，自动生成 DeepCopy `950` 行）；生成的 `TrainTask` CRD（`config/crd/bases/training.scclabs.dev_traintasks.yaml`）共 `3,273` 行 / `192,893` 字节（已占 `kubectl apply` 注解上限 `262,144` 字节的 **73.6%**），包含 `17` 组 `x-kubernetes-validations`、`94` 条 CEL 规则。
- **直接外部依赖（`go.mod`）**：仅 `8` 个直接模块——`k8s.io/{api,apimachinery,client-go}` `v0.37.1`、`sigs.k8s.io/controller-runtime` `v0.25.2`、`sigs.k8s.io/jobset` `v0.13.0`、`sigs.k8s.io/yaml` `v1.6.0`、`github.com/prometheus/client_golang` `v1.25.0`、`github.com/prometheus/client_model` `v0.6.3`（其中 `client_model` 仅在 `internal/metrics/metrics_test.go` 用于断言）。已零 Kubeflow Trainer、零 `workspace`/`modelhub` 依赖。
- **唯一剩余外部项目耦合**：`internal/adapters/nodehealth/`（`nodehealth.scclabs.dev/v1alpha1` `NodeReport`）及配套的 `internal/core/spi.go`、`Makefile` 的 `NODEHEALTH_REPO ?= ../nodehealth` / `sync-nodehealth-crd`、`test/contract/testdata/nodehealth.scclabs.dev_nodereports.yaml` 与 `hack/sync-helm-rbac.sh` 的 Python 条件块注入脚本。

### 0.2 公开接口面盘点

| 接口面 | 位置 | 规模与现状 |
| --- | --- | --- |
| **CRD API** | `api/v1alpha1/traintask_{spec,status,types}.go` | `training.scclabs.dev/v1alpha1` `TrainTask`（Namespaced, `tt`）：35 个 Frozen 字段、8 个 Mutable 字段、O(1) `TrainTaskStatus`（5 类 Condition、13 类 Reason、4 级 StartingStep） |
| **准入 Webhook** | `internal/webhook/v1alpha1/traintask_webhook.go` | 仅 `ValidatingWebhook`（Create/Update），复用 `pkg/validation`；独立安装默认关闭 |
| **控制器配置面** | `cmd/config.go`、`charts/training/values*.yaml` | 46 个 CLI Flag（支持 `--config` YAML 覆写）+ `POD_NAMESPACE`；3 套 Helm Overlay（standalone / production / workspace）+ Kustomize `config/default/` |
| **可观测性接口** | `internal/metrics/{metrics,store}.go`、`internal/controller/metering.go` | 10 项 Prometheus 指标（6 Counter/Histogram + 4 Gauge）、结构化 `metering` 审计日志、标准 K8s Events（含 `SuspectedNodeFault` + `Related: Node`） |
| **用户 CLI 插件** | `cmd/kubectl-training/main.go` | 8 个声明式子命令（`list`/`stop`/`continue`/`rerun`/`release-debug`/`exclude-node`/`report-worker`/`logs`），当前未纳入构建与发布流水线 |

### 0.3 当前实测性能基线（Apple M1 Pro, Commit `fbdc64f`）

```text
BenchmarkCacheTransformNode                 2,973 ns/op   7,120 B/op   90 allocs/op   (461 B/obj retained)
BenchmarkCacheTransformPod                  1,919 ns/op   5,256 B/op   14 allocs/op   (623 B/obj retained)
BenchmarkMapNodeToTasks/N=10000            11,125 ns/op  62,872 B/op   14 allocs/op
BenchmarkRoundPods/N=10000 (2 pods/task)    1,059 ns/op   3,440 B/op   12 allocs/op
BenchmarkEqualStatus                           36.3 ns/op     0 B/op    0 allocs/op
BenchmarkStoreCollectAggregateOnly/N=100k   4,529 ns/op   7,688 B/op  210 allocs/op
BenchmarkMetricsStore10000Tasks             2,053 ns/op   3,352 B/op   90 allocs/op
BenchmarkJobSet (1 role, 64 env)           12,798 ns/op  26,362 B/op   93 allocs/op
```

> **压测盲区提示**：现有基准仅覆盖 2-worker 小任务与离线 Store `Collect`，未覆盖大规模（256-worker）稳态 `Reconcile`、无变更 `Generation` 重复校验、`observeRunningRound` 256 节点缓存深拷贝、多租户同名索引碰撞、`detectJobCreationFailure` API Server 穿透及 `Store.Upsert` 并发写锁竞争——而这些恰恰是线上规模上限的真正瓶颈。

---

## 1. 增删评估

### 1.1 建议补齐的核心功能与缺陷闭环（附理由与 ROI）

| 编号 | 补齐项 | 根因与业务必要性 | 实施方案 | 投入 / ROI |
| --- | --- | --- | --- | --- |
| **A1** | **非终态跨轮孤儿 JobSet 自愈与 `beginRun` 原子化** | ① `reconcile.go:150-167` 在 `Status().Patch` 将 `Round` 推进至 `N+1` 后再执行 `runDeferredDeletes`；一旦删 Round `N` 遇到瞬态 429/503，重试进入 `lifecycle.go:97-102` 时因 `NextRoundAfter > now` 直接返回，随后建出 Round `N+1`，**旧轮次 JobSet 与 GPU 在整个新轮次期间永久僵尸泄露、双倍占卡**。② `beginRun`（`reconcile.go:207-214`）在 `validateDefenseInDepth` 与 `Status().Patch` 之前立即删除旧 Run 全部资源，无效 `runID` 变更会误毁运行中任务。 | ① 在 `prepareAndStartRound`（建新轮次前）通过 O(1) `TaskLabelIndexField` 缓存检查并清理所有 `round != currentRound` 的遗留 Owned JobSet；② 将 `beginRun` 的旧 Run 清理改为通过 `delta.deferDeleteAllJobSets()` + `delta.deferNetworkCleanup()` 延迟到 `validateDefenseInDepth` 与 `Status().Patch` 成功后提交。 | 低 / **极高 (P0)** |
| **A2** | **灰故障预算精准归类与 `fastFailExitCodes` 防误杀** | `fault_diagnosis.go:818-825, 873-880` 检测到 Xid / HBM ECC / NCCL 传输等灰故障时，虽排除了节点并发出 `SuspectedNodeFault`，最终却返回 `ReasonExitCode`：**误扣用户 `maxRestarts(10)` 而非基础设施 `maxNodeFailures(20)`**；且若用户配置了 `fastFailExitCodes`（如 `134`/`139`），硬件崩溃会直接触发 FastFail 杀掉整任务。 | 当 `firstNode != "" && r.isSuspectedHardwareOrCommFault(summary)` 命中时，优先返回 `ReasonNodeFailure`（归入 `maxNodeFailures` 预算且绕过 `fastFailExitCodes` 误杀）。 | 极低 / **极高 (P0)** |
| **A3** | **`NodeReady=Unknown` 宽限期定时器与节点失联感知闭环** | `node_health.go:162-170` 的 `nodeHealthTransitionPredicate` 存在必然漏检：`T=0` 节点转 `Unknown` 时 `age=0 <= 60s` 被 Predicate 丢弃；`T>60s` 后无新事件，即便再有更新 `oldNode` 与 `newNode` 也均超 60s（`!true && true == false`），**导致断网/宕机节点永不通过 Node Watch 触发重排**，被迫苦等 K8s 5 分钟默认驱逐。 | Predicate 放行 `NodeReady` 首次转入 `Unknown` 的事件；`observeRunningRound`/`observeStartingRound` 发现 Pod 所在节点处于 `Unknown` 且未超 `nodeUnknownGrace` 时，将剩余宽限时长并入 `RequeueAfter`，60s 到期瞬间自动排除重排。 | 低 / **极高 (P0)** |
| **A4** | **HA 多副本指标防双倍计数与安全 Metrics TLS 闭环** | `values-production.yaml` 跑 2 副本，但 `cmd/main.go:140-151` 在 Leader 与 Standby 副本同时挂载 `metricsStore`，且 `services.yaml` 指向所有副本，导致 `training_tasks`/`training_active_gpus`/`training_excluded_nodes` 在 Prometheus 出现双份序列、告警重复、Grafana 双线错乱；同时 Helm 缺 Metrics `Certificate` 模板导致 `insecureSkipVerify: true` 成为常态。 | ① 为 `metrics.Store` 注入 `isLeader atomic.Bool`（通过 `mgr.Elected()` 置位），仅 Leader 对外暴露集群态 Gauge（Standby 返回空集合，消除重复序列），同时将 `PrometheusRule` 和 Grafana 集群 Gauge 表达式加固为 `max(...)`；② Helm 补齐 `metrics.certManager.enabled` 下的 `Certificate`、Secret 挂载（`defaultMode: 292`）与 `--metrics-cert-path`，生产模式关闭 `insecureSkipVerify`。 | 中低 / **高 (P0)** |
| **A5** | **启动超时故障归因 Straggler 多数派保护（防误杀健康节点）** | `fault_diagnosis.go:399-409` 在 `anyInitialRoleTimedOut` 时无差别排除全部未就绪 Pod 的宿主机并上报 `SuspectedNodeFault`/`NodeReport`。128 机任务若因用户镜像/脚本/`readyCheck` 缺陷全员超时，**单轮制造 128 条虚假 `NodeReport` 与 16 个健康节点误隔离**。 | 引入 Straggler 隔离阈值：仅当角色已有部分 Pod 就绪且未就绪节点占比 `< 25%`（且绝对数量 `<= 4`）时，才归因为孤立节点故障并排除/上报；大面积/全员超时直接返回 `StartupCheckFailed`，零节点排除、零虚假上报。 | 低 / **高 (P1)** |
| **A6** | **运维策略安全护栏（`PriorityClass` / `RuntimeClass` / `SchedulerName` 白名单 + 非 root 强约束）** | 当前仅门禁 `serviceAccountName` 与 `hostNetwork`，租户可在任意命名空间指定 `priorityClassName: system-cluster-critical` 跨租户抢占系统组件，或指定非预期 `runtimeClassName`/`schedulerName`。 | 在 `cmd/config.go` 与 `validation.Options` 增加可选护栏：`--denied-priority-classes`（默认禁止 `system-cluster-critical,system-node-critical`）、`--allowed-runtime-classes`、`--allowed-schedulers`、`--require-non-root`（强制 PSA `restricted`）。 | 中低 / **高 (P1)** |
| **A7** | **`kubectl-training` 发行闭环、乐观锁与多容器排障增强** | 文档推荐 `kubectl training`，但 `Makefile` 与 `.github/workflows/release.yml` 未编译/分发二进制；`stop`/`continue`/`rerun`/`release-debug` 缺乐观锁重试；`logs` 写死 `-c node` 无法查 `initContainers`/`sidecars`/`training-bootstrap`/`training-sshd`；`PhaseRecovering` 期间 `logs` 查不到上一轮 Pod；缺少紧凑 `status` 摘要视图。 | ① `Makefile` 增 `build-cli`，`release.yml` 在 GitHub Release 附带 `darwin/linux × amd64/arm64` CLI 与 SHA256SUMS；② 全量 Patch 子命令统一 `retry.RetryOnConflict` + `MergeFromWithOptimisticLock`；③ `logs` 增加 `-c/--container` 并在 `Recovering` 时回退查询上一轮 Pod；④ 新增 `status` 子命令展示 `roles[]`/`endpoints[]`/`conditions`/`lastFailureSummary`。 | 中低 / **高 (P1)** |
| **A8** | **`tolerationByResource` Effect 支持、`inContainerSSHD` 健壮性与 `excludedNodes` 撤回语义** | ① 文档宣称 `res=key[:effect]`，代码却硬编码 `NoSchedule`；② `inContainerSSHDPreamble` 未设 `set -e`、未创建 `/run/sshd`、固定追加端口名 `"ssh"` 易冲突、且 `readyCheck` 会吞掉 `sshdStartupProbe`；③ 用户从 `spec.excludedNodes` 移出已修复节点后 `status.excludedNodes` 仍永久保留。 | ① `parseResourceTolerationMap` 真实解析可选 `:NoSchedule\|:PreferNoSchedule\|:NoExecute`；② `inContainerSSHDPreamble` 补齐 `mkdir -p /run/sshd` 与失败立即退出、端口名去重（如 `training-ssh`）、与 `readyCheck` 共存时做校验或组合检测；③ 区分用户排除与自动排除（用户从 `spec.excludedNodes` 删除且非系统自动排除时同步移出 `status.excludedNodes`）。 | 低 / **中高 (P1)** |
| **A9** | **控制面自观测告警与仪表盘补齐** | 已有 `training_admission_rejections_total` 与 `training_node_reports_total` 指标，但 `PrometheusRule` 与 Grafana Dashboard 均未展示，也缺少 `workqueue_depth` / `reconcile_errors` 告警。 | 扩展 `prometheusrule.yaml` 与 `docs/dashboards/training-overview.json`，零新增高基数指标。 | 极低 / **中 (P2)** |

> **评估后明确拒绝（反模式 / 负 ROI）**：不引入内嵌 Web UI、不在控制器直查 Prometheus、不引入框架专属 `runtime.type` 枚举编译器、不引入 `secrets`/`configmaps` 写权限、不开放裸 `PodTemplateSpec`/`VolumeSource` 透传——确保内核长期维持零膨胀、零外部耦合与最小权限面。

### 1.2 建议移除的冗余功能、历史遗留设计与死代码

| 编号 | 位置 | 清理对象 | 原因与移除收益 |
| --- | --- | --- | --- |
| **R1** | `api/v1alpha1/traintask_spec.go:691-695` 及 6 处代码引用（`validation.go:370`, `spec.go:947`, `observe.go:53`, `pod.go:129`, `runtime.go:218`, `kubectl-training/main.go:305,324`） | **已弃用字段 `spec.debug.release` (`bool`)** | 已被边沿触发 `spec.debug.releaseToken` 彻底替代；保留它导致 `validateDebug` 存在 `!d.Release` 校验漏洞与重跑误关风险。近期先移除 `!d.Release` 校验豁免，下个 API 清理窗彻底删除字段。 |
| **R2** | `internal/controller/reconcile.go:66, 478` | **`legacyConditionQueued = "Queued"`** | v0.5/v0.6 遗留过渡清理逻辑，每次 `setAdmittedCondition` 均做一次无效数组扫描。直接删除。 |
| **R3** | `internal/controller/observe.go:322-324` | **`endRun` 中的 `ReasonUserStopped` 死分支** | `endRun` 仅由 `ReasonMaxRuntimeExceeded` 调用，该分支不可达且硬编码 `"Failed: maximum runtime limit exceeded"` 错误文案。直接删除并复用 `r.terminal`。 |
| **R4** | `pkg/naming/validate.go:55, 61, 106` | **零调用导出死函数**：`CoreReservedEnvNames()`、`RendezvousReservedEnvNames()`、`ValidateEnvName()` | 全仓（含测试）零调用。删除 `ValidateEnvName`；将前两者真正接入 `consistency_test.go` Gate 2 分别验证 `RoleSpec` 与 `TrainTaskSpec` CEL（否则一并删除）。 |
| **R5** | `internal/render/runtime.go:386`、`cmd/cache.go:33` | **伪生产导出函数**：`render.WorkerPodSpec()`、`cmd.managerCacheOptions()` | 生产路径零调用，仅服务于单元测试。移入对应 `*_test.go`，收缩生产导出面。 |
| **R6** | `internal/render/types.go:98-108, 165-169`、`internal/controller/reconcile.go:50-64` | **重复透传别名**：`render.IsAllowedKueue*` / `QueueNameLabel`、`controller.Condition*` | 仅转调 `pkg/validation` 与 `api/v1alpha1` 常量/函数，增加阅读跳转与维护噪音。改为直接引用单一真源包。 |
| **R7** | `internal/core/spi.go`（整包 47 行，含 `NoopFaultSink`） | **单接口过度抽象包与冗余空实现** | v0.10.0 移除 `workspace`/`modelhub` SPI 后仅剩 1 个单方法接口；且 `delta.go:160` 已检查 `r.FaultSink != nil`，`NoopFaultSink` 多余。短期内联至 `internal/controller`，中期随 `nodehealth` 外置彻底移除。 |
| **R8** | `fault_diagnosis.go:1026` / `nodehealth/sink.go:111` / `lifecycle.go:376`；`render/types.go:314,324` / `lifecycle.go:276,290` / `validation/spec.go:376`；`observe.go:457-477` / `kubectl-training/main.go:351-369` | **多处复制粘贴的重复工具函数**（3 份 `truncate*`、3 份 `mergeResourceLists`、2 份 `mergeStringMaps`、2 份 `podIsNewer`） | 分别统一收敛至 `pkg/naming`（UTF-8 安全截断+脱敏）与 `pkg/validation`/`api/v1alpha1`；同时取消 `.golangci.yml` 对 `internal/*` 的 `dupl` 豁免防止回潮。 |
| **R9** | `cmd/cache.go:75-86`（`stripReadOnlyMetadata` 未接入 `DefaultTransform`） | **半死代码导致 `TrainTask` 缓存冗余** | 将 `stripReadOnlyMetadata` 真正设为 `cache.Options.DefaultTransform`，替代仅剥离 `ManagedFields` 的 `TransformStripManagedFields()`，消除每条 `TrainTask` 的 `last-applied-configuration` 双倍内存驻留。 |
| **R10** | `.golangci.yml:11`、`cmd/config.go:244`、`charts/training/values.yaml:59,162`、`docs/api-topology-evolution-plan.md`、`config/default/` 死脚手架 | **历史残留配置、注释与已完结 RFC** | 移除无用 `ginkgolinter`（全仓零 Ginkgo 代码）；清除 `"RDMA mode is HostNetwork"`、`"Prometheus CA/token secrets"` 过时注释；归档已落地的 `docs/api-topology-evolution-plan.md`；精简 `config/default/kustomization.yaml` 中 150+ 行未使用的 kubebuilder 注释与漂移 patch。 |
| **R11** | `api/v1alpha1/traintask_types.go:72-88`（13 条手写下标 `[0]..[7]` 复制 CEL 规则） | **CRD CEL 极度膨胀块（~10 KB 重复字符串）** | 压缩为基于索引范围迭代或统一语义等价模板的精简规则（目标 `<= 4` 条），降低 CRD 体积与 API Server 编译/运行开销，远离 262 KB `kubectl apply` 天花板。 |

---

## 2. 解耦与简化

### 2.1 剥离外部项目耦合改造路径

v0.10.0 已彻底剥离 `workspace` 与 `modelhub`，目前全仓唯一残留的外部项目耦合是 **`scclabs/nodehealth`**（以及示例性命名 `values-workspace.yaml`）。同时审计发现 **`internal/adapters/nodehealth/sink.go` 存在架构依赖反转违规**：作为外部适配器，它反向 `import` 了内核包 `internal/render`（读标签常量）与 `internal/metrics`（直接递增全局指标），而非仅依赖 SPI。

改造分两阶段执行：

1. **阶段 A（短期零破坏收敛，立即落地）**：
   - **消除反向依赖**：`nodehealth.Sink` 仅保留纯 `client.Writer` + `ManagedByLabel`/`TaskLabel` 常量与 `OnResult func(source, result string)` 回调（由 `cmd/main.go` 注入 `metrics.NodeReportsTotal`），彻底斩断对 `internal/render` 与 `internal/metrics` 的导入。
   - **固化标准 K8s Event 一等契约**：保持并标准化控制器向 `TrainTask` 与 `Related: Node` 发送的 `SuspectedNodeFault` Warning Event 结构（固定 `Reason=SuspectedNodeFault`、结构化字段 `node=<n> source=<s> reason=<r> run=<id> round=<rd>: <redacted>`），作为与任意外部节点运维系统协作的零耦合协议。
   - **泛化外部 Webhook 示例配置**：保留 `charts/training/values-workspace.yaml` 兼容（或软链至 `values-external-webhook.yaml`），在文档中清晰标识其为“通用外部 Mutating Webhook Overlay 示例”，消除社区误解。
2. **阶段 B（中期彻底零耦合，面向 v1.0）**：
   - 在独立仓库 `scclabs/nodehealth` 实现轻量 `Event` Watch 桥接器（监听 `reason=SuspectedNodeFault` 的 K8s Event 自动生成 `NodeReport`）。
   - 随后从 `training` 仓库**物理删除**：`internal/adapters/nodehealth/`、`--enable-node-reporting`、`Makefile` 中的 `NODEHEALTH_REPO` 与 `sync-nodehealth-crd`、`test/contract/testdata/nodehealth.scclabs.dev_nodereports.yaml`，并将 `hack/sync-helm-rbac.sh` 中 80 行 Python 条件切块脚本简化为 ~15 行纯 shell 模板同步。
   - `training` 达成 **100% 零外部 `scclabs.dev` CRD 引用、零外部仓库同步依赖**的纯粹独立开源项目形态。

### 2.2 压缩架构层级与极简重构模块边界

#### 现状架构痛点
- **过度分层**：`internal/core` 仅 47 行单接口，与 `internal/controller` 之间形成无价值间接层。
- **职责过载**：`internal/controller/fault_diagnosis.go` 膨胀至 `1,039` 行，混杂了启动进度推演、多角色依赖门控、API Server 下游 Event 穿透查询、容器失败提取、灰故障正则与 OOM 摘要拼接 6 类职责。
- **跨层重复**：`render`、`controller`、`validation`、`kubectl-training` 重复实现资源合并、Pod 新旧排序与 GPU 计数；`internal/metrics` 依赖 `internal/render` 却传入空 `render.Options{}`。

#### 目标极简无环分层（DAG）

```text
api/v1alpha1           纯 CRD Schema + 零外部依赖的轻量默认/合并方法（如 EffectiveRoleResources）
     ▲
pkg/naming             命名截断 + 凭据脱敏 + UTF-8 安全尾截断 + 路径/环境名基础谓词
     ▲
pkg/validation         唯一单源校验引擎（Create/Update/RunID 不可变）+ 统一资源/角色作用域谓词
     ▲
internal/render        纯无副作用渲染器（启动期 CompileOptions 预解析，热路径零 ParseQuantity/零排序）
     ▲
internal/controller    扁平高内聚调谐器（删除 internal/core，拆解 1039 行 fault_diagnosis.go）：
                         reconcile.go    入口、Generation 门控校验、乐观锁 Patch
                         lifecycle.go    主状态机（Queued/Starting/Running/DebugHolding/Recovering）
                         startup.go      StartingStep、多角色 dependsOn 推进、节流事件诊断、启动超时
                         diagnosis.go    容器失败提取、灰故障识别、预算归类与终态收口
                         node_health.go  无锁 UnhealthyNodeSnapshot、Node Watch 与 FaultSink 接口
                         backend.go      薄 JobSet CRUD 封装
                         cleanup.go      非终态旧轮次自愈 + TTL/GC 清理
                         queries.go      命名空间感知 O(1) 索引查询（返回 []*Pod）
                         indexes.go      稀疏索引提取器与精细 Predicate
                         delta.go        事务性延迟提交（指标/事件/清理/上报）
                         metering.go     O(1) 活跃段计时与审计日志
internal/metrics       无锁 RCU 快照 Store + 有界基数保护（零导入 internal/render，直接注入 GPUResourceNames）
internal/webhook       极薄 Admission 适配层（仅转发 pkg/validation）
cmd/{manager,kubectl-training}  配置强校验、缓存裁剪、生命周期装配与独立发行 CLI
```

### 2.3 代码实现、接口设计与文档不一致全量修正表

| 编号 | 冲突双方 | 当前不一致现象 | 修正动作 |
| --- | --- | --- | --- |
| **I1** | `docs/deployment.md:47` ↔ `cmd/config.go:379` & `internal/render/scheduling.go:100` | 文档写 `tolerationByResource` 支持 `res=key[:effect]`，实际代码仅切分 `=` 并硬编码 `NoSchedule`，按文档配置 `:NoExecute` 会直接破坏污点匹配。 | 增强 `parseResourceTolerationMap` 与 `roleTolerations` 真实支持可选 `:NoSchedule\|:PreferNoSchedule\|:NoExecute`（默认 `NoSchedule`），并补单元测试。 |
| **I2** | `README.md:12`、`docs/architecture.md:12,26`、`docs/deployment.md:51` ↔ `internal/render/discovery.go:66` & `docs/crd.md:100` | PR #112 将 `script` 角色默认改为**主容器内启动 `sshd`**，仅 `docs/crd.md` 同步更新，其余 3 篇文档仍宣称始终注入 `training-sshd` 原生 Sidecar。 | 统一更新 `README.md`、`docs/architecture.md`、`docs/deployment.md`，准确说明容器内 `sshd` vs `training-sshd` 原生 Sidecar 的选择条件。 |
| **I3** | `docs/crd.md:225` ↔ `api/v1alpha1/traintask_types.go:58` & `pkg/validation/spec.go:1109` | 文档称 `podLabels` 与 `podAnnotations` 共同禁止 4 个保留前缀；实际 `podAnnotations` 仅禁止 `kueue.x-k8s.io/` 与 `training.scclabs.dev/`。 | 评估是否对 `podAnnotations` 同步封禁 `jobset.sigs.k8s.io/`，并在 `docs/crd.md` 分开精准说明二者禁止前缀。 |
| **I4** | `docs/crd.md:232` ↔ `api/v1alpha1/traintask_spec.go:275` | `SSHSpec` 字段表遗漏公开字段 `image`。 | 在 `docs/crd.md` 补齐 `ssh.image` 说明。 |
| **I5** | `docs/crd.md:205-208` ↔ `api/v1alpha1/traintask_types.go:59` & `pkg/validation/validation.go:338` | 文档未区分顶层 `spec.env` 与 `roles[].env`：即使所有角色设 `rendezvousScope: None`，顶层 `spec.env` 仍禁止设置 `NNODES`/`MASTER_*`/`PET_*`。 | 同步方案二选一（推荐放宽：当 `spec.roles.all(r, r.rendezvousScope == 'None')` 时 `spec.env` 也允许，或明确在 `docs/crd.md` 注明仅 `roles[].env` 豁免）。 |
| **I6** | `docs/deployment.md:5` & `charts/training/Chart.yaml:9` ↔ K8s Native Sidecar 特性版本 | 声明 `Kubernetes >= 1.28`，但原生 Sidecar（`initContainers[].restartPolicy: Always`）在 1.28 默认关闭，1.29 才 Beta 默认启用。 | 将 `Chart.yaml` `kubeVersion` 与 `docs/deployment.md` 统一更新为 `>= 1.29.0-0`（或显式注明 1.28 需开启 `SidecarContainers` Gate）。 |
| **I7** | `charts/training/templates/deployment.yaml:93` ↔ `cmd/main.go:159` & `docs/deployment.md:58` | Helm 使用 `(.Values.controller.deleteFinishedTasksAfterSeconds \| default -1)`，Sprig 中 `0` 为 falsy，导致 `0`（立即 GC）被静默吞成 `-1`。 | 改用 `{{- if and (hasKey .Values.controller "deleteFinishedTasksAfterSeconds") (ge (int .Values.controller.deleteFinishedTasksAfterSeconds) 0) }}` 并加 Helm 渲染单测。 |
| **I8** | `config/default/manager_metrics_patch.yaml` & `config/manager/manager.yaml` ↔ `cmd/config.go:88` | Kustomize 默认在 `8443` 端口暴露指标却未传 `--metrics-secure=true`（现默认 `false`），变成 `https` 端口跑明文 HTTP；且 `readOnlyRootFilesystem: true` 却无 `/tmp` `emptyDir` 挂载，开启自签 TLS 必崩。 | `manager_metrics_patch.yaml` 补齐 `--metrics-secure=true`；`config/manager/manager.yaml` 补齐 `sizeLimit: 64Mi` `/tmp` `emptyDir`。 |
| **I9** | `pkg/validation/*` ↔ `api/v1alpha1/*` CRD OpenAPI/CEL | Go 校验缺失 `ports[].name <= 15` / DNS-1123、各类切片长度与字符串上限及 `RunID == 0` 拒绝；CRD CEL 缺失 `checkpoint.dir` `//` 校验、`resources` 通用 `quantity() > 0`、`ssh.*KeyFile` 严格文件名正则、`topology` 键正则、`nodeSelector` 数量上限、`Status.Roles` `+listType=map`。 | 双向 1:1 补齐 Go 单源校验与 CRD OpenAPI/CEL，并在 `test/contract/consistency_test.go` 新增双向等价门禁测试。 |
| **I10** | `internal/metrics/metrics.go:114,124` ↔ `internal/metrics/store.go:130` | Metrics Help 文本写“currently Running TrainTasks”，实际包含 `DebugHolding`。 | 更新 Help 文本与 `docs/architecture.md` 为“Running and DebugHolding TrainTasks”。 |
| **I11** | `internal/metrics/metrics.go:146,148` & `cmd/kubectl-training/main.go:260` ↔ `--gpu-resource-names` | 传入空 `render.Options{}`，忽略自定义加速器资源名（如 `nvidia.com/mig-*`）。 | 向 `metrics.NewStore(gpuResourceNames)` 显式注入已配置列表，并在 `validation.IsAcceleratorResourceName` 增加 `nvidia.com/mig-` 识别。 |
| **I12** | `docs/architecture.md:52,55` ↔ `internal/controller/fault_diagnosis.go:818,873` | 灰故障虽排除节点却按 `ReasonExitCode` 扣 `maxRestarts`，与用户对“节点故障独立预算”的认知与文档描述不符。 | 见 **A2**：灰故障统一归类 `ReasonNodeFailure`（扣 `maxNodeFailures`），并在 `docs/architecture.md` 原因码表显式写明。 |
| **I13** | `internal/controller/fault_diagnosis.go:165-174` ↔ `api/v1alpha1/traintask_spec.go:602` | `roleStartupTimeout` 仅检查 `sc.LeaderOnly` 而忽略 `sc.Roles`，导致局部 Sidecar 延长无关角色超时。 | 改为调用统一谓词 `validation.SidecarAppliesToRole(*sc, role.Name, role.Name == leaderRole)`。 |
| **I14** | `cmd/config.go:244`、`charts/training/values.yaml:59,162` ↔ v0.10.0 代码 | 残留 `"RDMA mode is HostNetwork"` 与 `"Prometheus CA/token secrets"` 历史文案。 | 修正为准确描述当前语义的文案。 |
| **I15** | `docs/operations.md:34-41` ↔ `Makefile` / `release.yml` / `examples/verification/` | 文档推荐 `kubectl-training` 但无构建/发布物；`examples/verification/` 编号缺失 `09`/`11`。 | 补齐 CLI 构建发布目标；规整 `examples/verification/` 编号并在 `docs/quickstart.md` 同步链接。 |
| **I16** | `.github/workflows/{test,release}.yml` ↔ `AGENTS.md` | CI 执行 `make test` 未带 `-race`，且 `go mod tidy` 后未校验工作区干净。 | `Makefile` `test` 或 CI 显式加 `-race` 并在 `go mod tidy` 后执行 `git diff --exit-code go.mod go.sum`。 |

---

## 3. 极限性能与规模设计

### 3.1 吞吐、延迟、内存/CPU 与并发规模上限的 6 大根本瓶颈

| 瓶颈 | 代码定位 | 根本原因与复杂度退化 | 规模化后果量化 |
| --- | --- | --- | --- |
| **B1：API Server 无缓存 Event List 风暴** | `fault_diagnosis.go:568-667`, `lifecycle.go:332,555`, `fault_diagnosis.go:543` | 凡 `len(pods) < expected` 时，**每次 Reconcile**（每 5s 定时器 + 每个 Pod 创建/调度/拉镜/运行事件）均通过 `APIReader.List(EventList)` 绕过缓存直连 apiserver，单次最多发起 `1 + len(roles) <= 9` 次全量 Event LIST。 | 100 个 64-worker（4 角色）任务同时启动期间触发 `~10^5` 次直连 Event LIST，瞬时打爆 `KubeAPIQPS=50` 令牌桶，引发控制面队列积压与 `StartupTimeout` 雪崩。 |
| **B2：大任务热路径 $O(P^2)$ 级 CPU/堆分配风暴** | `reconcile.go:132`, `lifecycle.go:85,432`, `node_health.go:198` | 每次 Pod 事件必经 4 重重型操作：① 无条件 `task.DeepCopy()`（含最高 64KB `script`）；② 无条件重跑 1,200 行 `ValidateTrainTaskCreate`；③ 无条件重解析不可变 `JobSet.Spec` 重建 `status.roles[]`；④ 遍历全部 $P$ 个 Pod 调用 `r.Get(Node)`（触发 $P$ 次整颗 `Node` 深拷贝）。 | 256-worker 任务启动期约 1,000 次 Pod 事件，单次热路径分配 `>350 KB` / `>2,500 allocs`，总计执行 `>250,000` 次 `Node` 深拷贝与 `1,000` 次全量 Spec 重校验，CPU 与 GC 压力随 Pod 数平方级增长。 |
| **B3：跨租户索引热键碰撞 + `Pod` 值拷贝排序** | `indexes.go:58-82`, `queries.go:69-98` | ① `PodTaskRoundIndexField`(`task/round`)、`TaskLabelIndexField`(`task`)、`JobSetNameIndexField`(`jobSet`) 均**不含 `Namespace`**，controller-runtime 先查全集群索引桶再过滤命名空间，多租户同名任务退化为 $O(T_{\text{tenants}} \cdot P)$；② `ExtractPodNodeName` 索引了历史终态 Pod；③ `roundPods` 值拷贝过滤并按值排序 ~500B `corev1.Pod` 结构体（且 cached `List` 先深拷贝一遍）。 | 200 租户共用 `"train"` 任务名时单次 `List` 扫描放大 200 倍；256-worker 任务单次 `roundPods` 搬移 `>256 KB` 内存。 |
| **B4：Informer 缓存冗余与 `Store` 单锁串行** | `cmd/cache.go:62,105-141,183-237`, `metrics/store.go:45-52,98-120` | ① `DefaultTransform` 未剥离 `last-applied-configuration`，每条 `TrainTask` 堆内存翻倍；② `transformPod` 完整保留全部用户/Webhook `Labels`（`623 B/obj`）；③ `metrics.Store` 常驻全部 10 万终态任务结构，单把全局 `RWMutex` 串行化全部 Informer `Upsert`（连仅改 `workerSummary` 的热事件也加写锁重算）与 Prometheus `Collect`。 | 10,000 条含 16KB script 的 `TrainTask` 仅冗余注解就白占 `~320 MB` RSS；高频状态更新下 `Store` 写锁与采集读锁互相阻塞。 |
| **B5：渲染路径重复解析与重复构造** | `render/pod.go:61-70,532,580-602`, `mounts.go:43-46`, `scheduling.go:94`, `runtime.go:315-336` | 每轮每角色重复调用 `resource.ParseQuantity` 解析静态配置、重复 `sortedKeys` 排序、双遍拷贝 `baseLabels`、每角色双次 `mergeEnv` 分配临时 `map[string]int`。 | 8 角色任务单次 `JobSet` 渲染超 `100 µs / 210 KB / 700+ allocs`。 |
| **B6：高基数指标标签内存泄露** | `metrics/metrics.go:46-57,122-126` | 用户可控的 `nodeSelector["nvidia.com/gpu.product"]` 与 `queue-name` 直接作为 `StartupSeconds`（10 桶 Histogram = 12 序列/值）与 `activeGPUsByNamespace` 标签，无基数上限。 | 异常/恶意标签可令控制面常驻内存无界增长直至 OOMKill。 |

### 3.2 极限架构改造方案

#### 1. 算法复杂度降维（$O(P^2) \to O(P)$，$O(T \cdot P) \to O(P)$，$O(N_{\text{nodes}}) \to O(1)$）
- **命名空间感知稀疏索引（消灭 B3）**：
  - 所有 FieldIndex 键前缀化：`PodTaskRoundIndexField` 改为 `ns + "/" + task + "/" + runID + "/" + round`；`TaskLabelIndexField` 改为 `ns + "/" + task`；`JobSetNameIndexField` 改为 `ns + "/" + jobSetName`，彻底杜绝跨命名空间桶碰撞。
  - `ExtractPodNodeName` 仅索引非终态 Pod（`Phase != PodSucceeded && Phase != PodFailed`），节点故障扇出严格 $O(P_{\text{active\_on\_node}})$。
- **Generation 记忆化校验与稳态旁路（消灭 B2）**：
  - 在 `reconcile.go:142` 记录 `prevGen := task.Status.ObservedGeneration`；当 `prevGen == task.Generation && meta.FindStatusCondition(task.Status.Conditions, ConditionSpecValid) == nil` 时**直接跳过 `validateDefenseInDepth`**（稳态 Pod 事件校验成本降至 **0 ns / 0 B**）。
  - `syncRoleSpecsFromJobSet` 仅在 `len(task.Status.Roles) != len(task.Spec.Roles)` 或首次建轮次时执行，稳态 `observeRound` 零克隆 `JobSet.Spec`。
- **下游失败诊断零穿透 + 指数退避（消灭 B1）**：
  - `transformJob` 保留 `j.Status.Conditions` 与 `{Active, Succeeded, Failed}`，优先直接从内存 `Job` 缓存检测 `JobFailed` / `FailedCreate`（0 API 调用）。
  - 仅在 `now.Sub(StartingSince) >= 5s` 且无缓存线索时触发 `APIReader.List(EventList)`，并以有界分片 TTL 表（容量上限 `4096`，按 `(ns, task, round)` 索引）执行指数退避（`5s → 10s → 20s → 30s`），同时**仅查询 `Active == 0 && Succeeded == 0` 的缺 Pod 子 Job**。预计降低启动期 API Server Event List QPS **> 95%**。

#### 2. 并发无锁化与写时复制批处理（消灭 B2 / B4）
- **无锁 `UnhealthyNodeSnapshot`（替代 256× `r.Get(Node)`）**：
  - 在 `TrainTaskReconciler` 内维护 `unhealthyNodes atomic.Pointer[map[string]nodeFaultState]`（仅存放**当前不健康或 `Unknown` 宽限中**的节点，正常集群 map 为空！）。
  - Node Informer EventHandler 在节点状态切换时执行 Copy-on-Write 替换快照（极低频写）。
  - `observeRunningRound` 只需 `snap := r.unhealthyNodes.Load()`：健康集群 `len(*snap) == 0` **1 条原子指令直接返回 `false`（< 2 ns / 0 allocs）**；异常时 $O(P)$ 查只读哈希表，彻底消除 256 次 `r.Get(Node)` 深拷贝！
- **无锁 RCU 快照 `metrics.Store` + 无变更短路 + 终态压缩**：
  - `phaseCounts` 改为 `[9]int64` 定长数组；终态任务仅在紧凑表 `terminalPhase map[string]uint8` 存 1 字节相位（移除 `taskEntry` 中的 slice/map 引用），100k 终态任务内存降 **> 70%**。
  - `Upsert` 先提取轻量可比指纹（`phase`, `activeGPUs`, `excludedKey`, `gpuBuckets`），与前值一致时**不获取写锁直接返回**（过滤 80%+ 稳态 `workerSummary`/`startingStep` 更新带来的锁竞争）。
  - 维护 `snapshot atomic.Pointer[[]prometheus.Metric]`（脏标记惰性刷新或提交时重建），Prometheus `Collect()` 全程无锁发送。
  - 对 `gpu_type` 与 `queue` 标签实施有界基数上限（默认 `maxLabelCardinality = 64`，溢出归入 `"other"`），封死 OOM DoS。

#### 3. 内存零冗余分配与缓存极致裁剪（消灭 B2 / B3 / B4 / B5）
- **缓存只读零深拷贝（`UnsafeDisableDeepCopy`）+ 指针切片**：
  - 控制器对 `Pod`、`Node`、`Job`、`JobSet` 严格只读（绝不原地写回），在 `cmd/cache.go` 为这 4 类 `ByObject` 开启 `UnsafeDisableDeepCopy: true`（配套只读不变量单测门禁）。
  - `roundPods` 返回 `[]*corev1.Pod`，稳态无失败且无 DebugHold 候选时**完全跳过排序**；需排序时仅交换 8 字节指针而非 500 字节结构体。
- **惰性状态快照与极简 Status Patch**：
  - 取消 `reconcile.go:132` 入口处无条件 `origTask := task.DeepCopy()`，改为仅轻量克隆 `origStatus := *task.Status.DeepCopy()`；仅当 `!equalStatus(&origStatus, &task.Status)` 时才构造仅携带 `{ObjectMeta(Name, Namespace, ResourceVersion), Status}` 的最小化 `MergeFromWithOptimisticLock` 对象提交，避免稳态无变更 Reconcile 深拷贝 64KB `Spec`。
- **Informer 缓存深度瘦身**：
  - `DefaultTransform: stripReadOnlyMetadata` 剥离 `TrainTask` 的 `ManagedFields` + `kubectl.kubernetes.io/last-applied-configuration`（直降 ~45% `TrainTask` 堆占用）。
  - `transformPod` 白名单裁剪 `p.Labels` 仅保留控制器读取的 6 个键（`task`/`run-id`/`round`/`role`/`jobset-uid`/`job-completion-index`）。
  - `transformJobSet` 仅保留 `Limits`（对称 QoS）与 `GPULabels` 命中的 `NodeSelector` 键。
- **`render.CompileOptions` 预编译零解析渲染**：
  - 启动期一次解析 `DefaultWorkerCPU`、`DefaultWorkerMemory`、`DefaultSharedMemorySize` 为 `resource.Quantity`，预排序 `TolerationByResource` 与 `DefaultEnvByResource` 为切片；`rolePodLabels` 单遍构造；小规模 `mergeEnv`（`len(user) <= 8`）免分配 `map`。

### 3.3 可量化压测目标矩阵

#### A. 微基准目标（Apple M1 Pro, Go `1.27`）

| Benchmark（含新增规模基准） | 当前基线（`fbdc64f`） | 优化目标 | 预期收益 |
| --- | --- | --- | --- |
| `BenchmarkReconcileRunningSteady/P=256`（新增） | 估算 `~180 µs / ~350 KB / ~2,500 allocs` | **`< 8 µs / < 4 KB / < 25 allocs`** | **> 20x 提速，> 98% 减分配** |
| `BenchmarkUnhealthyNodeCheck/P=256`（新增） | 估算 `~45 µs / ~120 KB / ~1,000 allocs` | **`< 10 ns / 0 B / 0 allocs`（健康集群）** | **> 4,000x 提速，零分配** |
| `BenchmarkRoundPods/P=256`（新增，多租户冲突场景） | 估算 `~120 µs / ~260 KB`（含深拷贝+值排序） | **`< 3 µs / < 3 KB / < 5 allocs`** | **> 40x 提速，> 98% 省内存** |
| `BenchmarkMapNodeToTasks/N=10000`（95% 终态 Pod） | `11,125 ns / 62.9 KB / 14 allocs` | **`< 1,200 ns / < 4 KB / < 6 allocs`** | **> 9x 提速，> 93% 省内存** |
| `BenchmarkCacheTransformPod` 保留大小 | `623 B/obj`（`14 allocs`） | **`< 320 B/obj`（`< 8 allocs`）** | **~48% 缓存内存降低** |
| `BenchmarkCacheTransformTrainTask`（新增，16KB script） | `~34 KB/obj`（含 `last-applied-config`） | **`< 18 KB/obj`** | **~47% 堆内存降低** |
| `BenchmarkJobSet`（1 角色 64 env） | `12,798 ns / 26.4 KB / 93 allocs` | **`< 7,500 ns / < 16 KB / < 55 allocs`** | **~40% 提速与减分配** |
| `BenchmarkMetricsStoreUpsertNoop`（新增，并发写） | 估算 `~600 ns / ~400 B / 写锁阻塞` | **`< 50 ns / 0 B / 0 allocs`（零写锁）** | **> 12x 提速，零锁竞争** |
| `BenchmarkStoreCollectAggregateOnly/N=100000` | `4,529 ns / 7,688 B / 210 allocs` | **`< 1,200 ns / < 2,000 B / < 30 allocs`** | **> 3.5x 提速，无锁采集** |

#### B. 集群级大规模压测验收目标（单副本 `500m CPU / 256Mi–512Mi Mem`）
- **对象规模上限**：单集群承载 **`10,000` 历史 TrainTask + `500` 并发活跃任务 + `20,000` 活跃 Worker Pod + `1,000` GPU 节点**。
- **控制面吞吐与延迟**：`100` 个 64-worker 任务同时批量创建时，稳态 Reconcile **P99 < 50 ms**，无队列积压（`workqueue_depth` 60s 内归零）；API Server Event List 峰值 QPS **< 5 req/s**（较当前下降 **> 95%**）。
- **资源水位**：上述全规模负载下控制器常驻堆内存（RSS）**< 256 MiB**，稳态 CPU 占用 **< 150m**，零 Goroutine 泄露与零 `go test -race` 竞态告警。

---

## 4. 安全与健壮性审计清单

> 严重度分级：`[Critical]` 立即阻断发布 / `[High]` P0 必须修复 / `[Medium]` P1 计划修复 / `[Low]` P2 建议改进。

### 4.1 权限泄露与容器逃逸面审计

| 编号 | 级别 | 位置 | 风险与攻击/泄露场景 | 修复方案 |
| --- | --- | --- | --- | --- |
| **S1** | **High** | `internal/render/discovery.go:339-355` | **开启 `spec.ssh` 静默撤销主容器 `Capabilities.Drop: ["ALL"]`**：默认 UID 0 下 `sshdSecurityContext` 省略 `Drop: ["ALL"]`，导致主训练容器获得全部默认 Linux Capabilities（`NET_RAW`/`SETUID`/`SETGID`/`DAC_OVERRIDE`/`CHOWN`/`FOWNER`/`MKNOD`/`SYS_CHROOT`），显著扩大容器逃逸面。 | 所有容器始终设置 `Capabilities.Drop: ["ALL"]`；仅在非 `runAsNonRoot` 的 `sshd` 容器按需最小化追加 `CHROOT`/`SETUID`/`SETGID`/`DAC_OVERRIDE`（而非开放全部默认能力），并在文档推荐搭配 `securityContext.runAsNonRoot: true` 达成零额外 Capability。 |
| **S2** | **High** | `pkg/validation/spec.go:1175-1226`, `cmd/config.go:103`, `charts/training/values.yaml:60` | **租户级特权字段无策略门禁**：任意命名空间用户均可设置 `priorityClassName: system-cluster-critical`（跨租户驱逐集群核心组件）或任意 `runtimeClassName`/`schedulerName`；且默认 `allowHostNetwork: true`，租户仅声明 `rdma: true` 即可进入宿主机网络空间绕过 NetworkPolicy。 | 新增 `--denied-priority-classes`（默认封禁 `system-cluster-critical,system-node-critical`）、`--allowed-runtime-classes`、`--allowed-schedulers` 策略护栏；在 `values-production.yaml` 与安全文档明确提示多租户集群关闭 `allowHostNetwork` 或结合 Kyverno/VAP 限制。 |
| **S3** | **Medium** | `internal/render/discovery.go:196, 293-307, 414-421` | **辅助系统容器过度暴露业务卷与凭据**：`training-bootstrap`（可能运行第三方 `--bootstrap-image`）挂载了业务全部 `mounts`（含业务 PVC 与 Secret）；`training-sshd` Sidecar 注入了业务全部 `env`/`envFrom` 与全部卷；`sshd_config` 开启 `AcceptEnv *`（允许 SSH 客户端注入 `LD_PRELOAD` 等危险变量）与 `StrictHostKeyChecking no`。 | ① `training-bootstrap` 仅挂载 `training-runtime` 与按需只读 `training-ssh-key`；② `sshd_config` 收紧 `AcceptEnv` 白名单（如 `OMPI_* PMIX_* NCCL_* CUDA_* PET_* MASTER_* ROLE_* TASK_* RUN_* CHECKPOINT_DIR PATH LD_LIBRARY_PATH`）并默认对 `hostKeyFile` 启用已知主机校验（提供 `hostKeyFile` 时自动写入 `known_hosts` 启用 `StrictHostKeyChecking yes`）。 |
| **S4** | **Medium** | `charts/training/templates/webhook.yaml:45-51`, `config/default/manager_metrics_patch.yaml`, `charts/training/values.yaml:106` | **准入旁路与 Metrics 传输弱化**：① Webhook 仅拦截 `traintasks` 却排除 `kube-system` 与自身命名空间，无防死锁必要反而形成旁路；② Kustomize 默认 8443 跑明文 HTTP；③ Helm `serviceMonitor` 默认 `insecureSkipVerify: true`。 | ① 移除 Webhook `namespaceSelector` 排除（或仅保留用户显式配置）；② 修复 Kustomize `--metrics-secure=true`；③ 补齐 Metrics cert-manager `Certificate`，生产开启严格证书校验。 |

### 4.2 安全漏洞与敏感信息泄露审计

| 编号 | 级别 | 位置 | 漏洞详情 | 修复方案 |
| --- | --- | --- | --- | --- |
| **V1** | **High** | `pkg/naming/redact.go:68-73` | **JSON 凭据 100% 漏脱敏 + 新兴训练密钥漏匹配**：第 69-70 行正则要求键名后紧跟 `\s*[:=]`，对 JSON 日志 `{"api_key":"secret","password":"pw","token":"tok"}` 因键名后存在闭合双引号 `"` 而完全失配，**导致明文凭据泄露到 `status.lastFailureSummary`、Event 乃至集群级 `NodeReport`**！同时缺失 `github_pat_`、`nvapi-`（NVIDIA NGC）、`pypi-` 等凭据模式；另 `sig=` 误脱敏 Unix 信号（如 `sig=11`）。 | 将键值正则修正为允许键名两侧可选引号 `["']?\s*[:=]\s*["']?`；补充 `github_pat_` / `nvapi-` / `pypi-` 规则；将 `sig` 收紧为 `(?i)(?:x-amz-signature|signature|hmac[_-]?sig)` 避免误伤 `sig=9/11`；补齐 JSON/YAML/URL 全形态脱敏回归与 Fuzz 测试。 |
| **V2** | **High** | `api/v1alpha1/traintask_spec.go:277-293, 356, 759`、`traintask_types.go:49, 50` | **默认关闭 Webhook 时的 CRD CEL 绕过漏洞**：① `checkpoint.dir: "//dev/shm"` 绕过 `/dev` 保留路径校验；② `resources` 传入 `"0.00"`/`"0n"`/`"0Pi"` 绕过零值黑名单；③ `ssh.{privateKeyFile,authorizedKeysFile,hostKeyFile}` 无 `Pattern`，可输入含换行/空格/`%`/路径穿越字符串注入 `sshd_config`；④ `nodeSelector` 无 `MaxProperties` 上限可致 etcd 对象膨胀；⑤ 3+ 角色 `dependsOn` 环绕过 2-cycle CEL。 | ① `checkpoint.dir` CEL 补 `!contains('//')` 与 `.` 段校验；② `resources` 正值 CEL 改用 `quantity(string(...)).compareTo(quantity('0')) > 0`；③ `SSHSpec` 三个 key 文件名加严格 `Pattern: ^[A-Za-z0-9._-]+$`（同步收紧 `pkg/validation/spec.go:698`）；④ `NodeSelector` 增加 `MaxProperties=32` 与合法标签校验。 |
| **V3** | **Medium** | `internal/metrics/metrics.go:46-57,122-126`, `internal/controller/fault_diagnosis.go:399-409` | **控制面内存与跨租户故障报告 DoS**：① 用户可借随机 `nodeSelector["nvidia.com/gpu.product"]` 无限制造 Histogram/Gauge 时间序列打爆控制器内存；② 用户借 256-Pod 超时任务可在每轮触发 256 条集群级 `NodeReport` 与健康节点误排除。 | ① `metrics.Store` 与 `StartupSeconds`/`QueueWaitSeconds` 实施有界基数保护（溢出折叠 `"other"`）；② `detectStartupFailure` 实施 Straggler 多数派保护（见 **A5**）。 |
| **V4** | **Medium** | `internal/controller/lifecycle.go:376-381` | **非 UTF-8 安全字节截断**：`msg[:maxAdmissionMessageBytes-3] + "..."` 会在中文/多字节 UTF-8 字符中间切断，产生非法 UTF-8 串写入 `status.message` 与 `Condition.Message`。 | 统一替换为 `pkg/naming.TruncateUTF8`（按 `utf8.RuneStart` 对齐边界）。 |

### 4.3 并发竞态与状态机一致性审计

| 编号 | 级别 | 位置 | 竞态条件与后果 | 修复方案 |
| --- | --- | --- | --- | --- |
| **C1** | **High** | `internal/controller/reconcile.go:150-167`, `lifecycle.go:97-102` | **状态已提交但延迟删除失败导致的跨轮僵尸 JobSet**：`Status().Patch` 提交 `Round=N+1, Phase=Recovering` 后，若 `runDeferredDeletes` 遇 API 429/503，重试进入 `Recovering` 退避期，此后不再清理 Round `N`，旧 JobSet 与 GPU 永久泄露至任务终态。 | 见 **A1**：`prepareAndStartRound` 清理所有 `round != currentRound` 的旧 JobSet；终态/恢复态统一复用缓存自愈扫除。 |
| **C2** | **High** | `internal/controller/reconcile.go:135-139, 207-214` | **`beginRun` 先删旧资源后校验/提交状态**：新 `runID` 若 Spec 校验失败或 Status Patch 冲突，旧运行态已被不可逆删除。 | 将旧 Run 删除移入 `delta.deferDeleteAllJobSets()` + `delta.deferNetworkCleanup()`，待校验通过且状态提交后再执行。 |
| **C3** | **High** | `cmd/kubectl-training/main.go:265-330` | **CLI 并发写丢失**：`stop`/`continue`/`rerun`/`release-debug` 使用无乐观锁 `MergeFrom(orig)`，并发 `rerun` 会重复算出同一 `runID+1` 或覆盖并发 `suspend`/`excludedNodes` 变更。 | 全部写操作统一改为 `retry.RetryOnConflict` + `MergeFromWithOptimisticLock`。 |
| **C4** | **Medium** | `internal/controller/lifecycle.go:467-498` | **`startOrQueue` Patch 冲突后的虚假 Kueue 准入事件**：无队列任务建完 JobSet 后若首次 `Status().Patch` 409 Conflict，重试进入 `observeQueuedRound` 误将非队列任务标记为 `"admitted by Kueue"` 并记入 `QueueWaitSeconds`。 | `observeQueuedRound` 根据 `render.QueueName(task, r.Options) != ""` 区分队列模式与直跑模式文案及指标上报。 |
| **C5** | **Medium** | `cmd/main.go:140-151`, `charts/training/templates/services.yaml:33-36` | **HA 双副本指标双写双采竞态**：Standby 副本同步暴露集群态 Gauge，导致 Prometheus 双倍抓取与重复告警。 | 见 **A4**：`metrics.Store` 门控仅 Leader 暴露集群态 Gauge。 |
| **C6** | **Medium** | `internal/controller/indexes.go:164` | **`jobSetEventPredicate` 吞掉 `ReplicatedJobsStatus` 内部变更**：仅比较 `len(ReplicatedJobsStatus)` 而未比较各元素 `{Ready, Succeeded, Failed, Active}`，多角色 `dependsOn` 场景可能漏触发下游推进。 | 改为逐项比较 `Name/Ready/Succeeded/Failed/Active`（最多 8 个角色，零分配 `< 20 ns`）。 |

### 4.4 异常处理盲区与边界缺陷审计

| 编号 | 级别 | 位置 | 盲区描述 | 修复方案 |
| --- | --- | --- | --- | --- |
| **E1** | **High** | `internal/controller/node_health.go:162-170` | **`NodeReady=Unknown` 永不触发 Watch 重排**（详见 **A3**）。 | 放行首次 `Unknown` 转换并在调谐中安排 `nodeUnknownGrace` 剩余时长重入队。 |
| **E2** | **High** | `internal/render/network.go:81-85`, `internal/render/pod.go:160` | **Service 名称与容器端口名静默碰撞**：① 角色 `web`（`exposeTarget: All` → `web-all-svc`）与角色 `web-all`（`exposeTarget: Leader` → `web-all-svc`）生成相同 Service 名且无校验拦截；② `inContainerSSHD` 追加端口名 `"ssh"` 未检测用户是否已占名 `"ssh"`（不同端口号），导致 Pod 建不出来。 | ① 区分后缀（如 `-leader-svc` / `-all-svc`，或在 `pkg/validation` 检测生成 Service 名唯一性）；② `inContainerSSHD` 检测端口名冲突，自动改名 `training-ssh`（或在校验层禁止与系统 SSH 冲突）。 |
| **E3** | **Medium** | `internal/render/discovery.go:358-377`, `internal/render/pod.go:166` | **`inContainerSSHD` 启动失败被静默吞没 & 探针覆盖**：① Preamble 无 `set -e` 且未保证 `/run/sshd` 目录存在，`sshd` 失败退出后仍继续执行主脚本导致 MPI 卡死；② 角色同时设 `readyCheck` 时 `sshdStartupProbe` 被丢弃。 | Preamble 增加 `mkdir -p /run/sshd` 并检查 `/usr/sbin/sshd ... || exit $?`；当 `inContainerSSHD` 与自定义 `readyCheck` 并存时在校验层明确提示或由 `sshd` 启动成功后再执行主脚本保障端口先听。 |
| **E4** | **Medium** | `cmd/config.go:327-362`, `internal/render/pod.go:61-70` | **启动配置非法值静默降级**：`DefaultWorkerCPU`/`DefaultWorkerMemory` 拼写错误（如 `16Gii`）启动时不报错，运行期静默跳过注入导致无资源限制；`SharedMemoryRatio`/`DefaultMasterPort`/`RDMAPerWorker`/`DefaultCheckpointGraceSeconds` 均缺启动校验。 | `buildRenderOptions` 对全部数值与 Quantity 配置执行 Fail-Fast 强校验，非法配置拒绝启动。 |
| **E5** | **Medium** | `internal/controller/fault_diagnosis.go:166`, `pkg/validation/mounts.go:277` | **角色作用域漏判**：① `roleStartupTimeout` 忽略 `sidecars[].roles`；② `checkpointCoveredByWritablePVC` 忽略 `volumes[].roles`（仅挂在辅助角色的 PVC 也会静默抑制训练角色的 Checkpoint 非持久告警）。 | 分别接入 `validation.SidecarAppliesToRole` 与对目标角色列表的 PVC 覆盖检查。 |
| **E6** | **Medium** | `internal/controller/fault_diagnosis.go:48-77` | **`updateStartingStep` 依赖 Pod 顺序掩盖 `Unschedulable`**：若 Pod 0 处于 `Unschedulable` 而 Pod 1 已 `Running`，循环覆盖结果变成 `StartingContainers`，掩盖资源不足根因。 | 改为若存在任意 `PodScheduled=False(Unschedulable)` Pod 则优先固定展示 `AllocatingResources`（可附加缺口计数）。 |
| **E7** | **Medium** | `internal/controller/reconcile.go:331`, `internal/controller/delta.go:162` | **错误静默吞没**：`ensureTaskServices` 删除废弃 Service 吞掉 `_ = r.Delete` 错误；`delta.apply` 调用 `FaultSink.ReportSuspectedNode` 吞掉非幂等错误，仅记 `V(1)` 日志无告警暴露。 | `ensureTaskServices` 传播非 NotFound 删除错误；`PrometheusRule` 针对 `training_node_reports_total{result="error"}` 增加告警。 |
| **E8** | **Low** | `pkg/validation/spec.go:1006-1064`, `internal/render/pod.go:272-289` | **引用名校验偏松与无提醒**：`SecretKeyRef`/`ConfigMapKeyRef`/`EnvFrom`/`ImagePullSecrets` 的 `Name` 仅检查非空白，未调 `naming.ValidateResourceName`；外部 Webhook + `command` 模式下 `PET_NPROC_PER_NODE` 不自动注入且无 Warning。 | 统一使用 `naming.ValidateResourceName` 校验所有 K8s 资源引用名；在 `CollectWarnings` 对空 `resources` + 原生 `command` + `rendezvousScope != None` 给出友好提示。 |

---

## 5. 分阶段实施路线图与验收门禁

为控制变更风险、保证每阶段均可独立合并与灰度回滚，建议分 4 个里程碑推进：

| 阶段 | 核心目标 | 覆盖项 | 准出验收门禁 |
| --- | --- | --- | --- |
| **Phase 1：P0 安全、状态机与部署缺陷清零** | 修复会引发线上 GPU 泄露、误杀、凭据泄露与指标失真的高危问题 | **A1–A4**、**S1/S2/S4**、**V1/V2/V4**、**C1–C6**、**E1–E5**、**I1/I7/I8/I9/I12/I13/I16** | `make manifests generate fmt vet`、`make lint`、`go test -race ./...`、`make helm-lint`、`make test-contract`、`make test-e2e-suite` 全绿；新增跨轮删失败自愈、JSON 凭据脱敏、`NodeReady=Unknown` 60s 触发、Helm `deleteFinishedTasksAfterSeconds=0`、HA 非 Leader 零重复 Gauge 测试。 |
| **Phase 2：极限性能降维与内存零冗余改造** | 突破大集群并发与 256-worker 任务吞吐/内存上限 | **B1–B6** 全部改造（命名空间稀疏索引、无锁 `UnhealthyNodeSnapshot`、Generation 跳过校验、惰性 `origStatus`、`UnsafeDisableDeepCopy` + `[]*Pod`、事件诊断指数退避、`DefaultTransform` 剥离 `last-applied-config`、RCU 无锁 `metrics.Store` + 基数封顶、`render.CompileOptions`） | 新增并跑通第 3.3 节全部规模微基准，达成量化目标；在 `bz1-dev1` 集群开展 100 任务并发压测，验证 API Server Event List QPS 降 `> 95%`、单副本 RSS `< 256 MiB`。 |
| **Phase 3：模块极简化、死代码清理与文档/CLI 闭环** | 压缩架构层级、清零冗余与文档漂移、补齐 CLI 发行 | **A5–A9**、**R1–R11**（`R1` 按 API 兼容性策略择机删或先去校验豁免）、阶段 A 解耦（消除 `internal/core` 与 `nodehealth` 反向依赖）、拆分 `fault_diagnosis.go`、CLI 构建发布、**I2–I6/I10/I11/I14/I15** | 取消 `.golangci.yml` 中 `internal/*` 的 `dupl` 豁免后 `make lint` 全绿；`consistency_test.go` 新增 Go↔CRD 校验对齐门禁与零 `internal/core` 门禁；全套文档与示例逐项核对通过。 |
| **Phase 4：彻底零外部耦合（v1.0 演进）** | 将 `NodeReport` 桥接迁出至 `scclabs/nodehealth`，达成 100% 独立内核 | 阶段 B 解耦（移除 `internal/adapters/nodehealth`、`sync-nodehealth-crd`、`--enable-node-reporting` 与 Python RBAC 切块脚本），移除弃用字段 `spec.debug.release` | `training` 仓库零外部 `scclabs.dev` CRD 引用；在 `bz1-dev1` 联合 `nodehealth` 验证基于标准 `SuspectedNodeFault` Event 的端到端故障隔离闭环。 |
