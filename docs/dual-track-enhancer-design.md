# 双轨共享内核架构详细设计方案（`TrainTask` + 开源训练外置增强 `Enhancer`）

## 1. 背景与设计目标

Kubernetes 分布式 AI 训练生态已呈现分层收敛态势：
- **作业编排层**：**Kubeflow Trainer v2**（`TrainJob` → `JobSet`）、**原生 `JobSet`**、**KubeRay**（`RayJob`/`RayCluster` → `Pod`）、**Volcano**（`vcjob` → `Pod`）、存量 **Kubeflow Training Operator v1**（`PyTorchJob`/`MPIJob` → `Pod`）。
- **排队与成组调度层**：**Kueue**、**Volcano Scheduler**、**KAI Scheduler** 及 K8s 原生 WAS。
- **节点健康层**：NPD / GPU Operator / 节点健康系统，普遍缺少**作业级上下文**（分布式 NCCL/RDMA 灰故障、多节点就地预检与少数派反投毒归因）。

本方案在不引入任何外部平台/开源框架 CRD 依赖、不破坏现有 `TrainTask` 独立内核的前提下，采用**「一核两翼（双轨共享内核）」**架构：
1. **共享能力内核**：抽离与 `TrainTask` CRD 解耦的纯执行、注入、诊断、策略与指标引擎（`internal/runtimehelper`、`internal/inject`、`internal/diagnosis`、`pkg/policy`、`internal/metrics`）。
2. **模式 A — 开源外置增强（`Enhancer`）**：面向原生 `JobSet`（天然覆盖 **Kubeflow Trainer v2 `TrainJob`** 与原生 `JobSet`）及通用 `Pod`（覆盖 **KubeRay / Volcano / `PyTorchJob` / `MPIJob`**），通过零侵入 Webhook + 旁路只读 Controller 提供就地预检、内置纯 Go SSH/Hostfile、失败现场保活、`JobSet` FailurePolicy 增强、灰故障反投毒 `SuspectedNodeFault` 事件上报、受控端口暴露 Service、安全护栏与统一 O(1) 控制面指标。
3. **模式 B — `TrainTask` 完整托管内核**：继续直接编排原生 `JobSet`，提供 1:N 多轮强容错控制面（三本独立预算 + ±20% 抖动指数退避、任务级 `excludedNodes` 局部隔离、节点故障提权回补 `recoveryPriorityClass`、声明式 `runID`/`resumeToken`、扣除排队/恢复/预检的精确 `meteredSeconds` 计时与无模板动态异构多角色编排）。

### 严格遵守的架构红线

- **零外部 CRD / Go 依赖**：不引入 `trainer.kubeflow.org`、`ray.io`、`batch.volcano.sh`、`workspace.scclabs.dev`、`modeldock.scclabs.dev`、`nodehealth.scclabs.dev` 等任何外部 CRD/GVK 或 Go 模块依赖。仅基于标准 Kubernetes `core/v1`、`batch/v1`、`events.k8s.io/v1` 与 `jobset.x-k8s.io/v1alpha2`。
- **不劫持上游状态机**：`Enhancer` 对外部 `JobSet` / `Pod` 仅在准入阶段做幂等安全增强，调谐期严格只读观测 + 旁路发射 Event / 创建受控 Service / 盲写创建 SSH Secret，绝不改写外部 `JobSet.spec.suspend` 或强删重建上游对象，避免与 Kubeflow Trainer / Kueue 发生控制权冲突。
- **最小权限 RBAC**：延续无 `configmaps`、`pods/log`、`networking.k8s.io`、`finalizers` 权限；`secrets` 严格保持写盲创建（`create` only，受 `.Values.rbac.autoSSHSecret` 控制）；仅新增只读 `namespaces: [get, list, watch]` 用于读取命名空间级 Opt-in 标签。
- **防双处理隔离（Ownership Gate）**：所有携带 `training.scclabs.dev/task` 的 `JobSet`/`Pod` 由 `TrainTask` 独占管理，`Enhancer` 的 Webhook（`objectSelector` + handler 二次校验）与 Controller 均无条件跳过。
- **开箱零依赖默认**：Helm 默认 `values.yaml` 保持 `traintask.enabled: true`、`enhancer.enabled: false`、`webhook.enabled: false`，不增加独立安装的前置条件；新增 `values-enhancer.yaml` overlay 用于纯开源增强 Addon 部署。

---

## 2. 总体架构与模块边界

```text
                       ┌────────────────────────────────────────────────────┐
                       │                  单二进制 / 单 Helm Chart           │
                       │  --enable-traintask (default true)                 │
                       │  --enable-enhancer  (default false)                │
                       └─────────────┬────────────────────────┬─────────────┘
                                     │                        │
                  ┌──────────────────▼──────────┐  ┌──────────▼────────────────────┐
                  │  TrainTaskReconciler        │  │  Enhancer 模块                 │
                  │  (internal/controller)      │  │  (internal/enhancer)          │
                  │                             │  │                               │
                  │  • 1:N 多轮 JobSet 状态机    │  │  • JobSet Mutating/Validating │
                  │  • 三本独立预算 + 抖动退避   │  │    Webhook (CREATE + UPDATE)  │
                  │  • 任务级 excludedNodes     │  │  • Pod Mutating (CREATE) &    │
                  │  • 备机提权回补             │  │    Validating (CREATE+UPDATE) │
                  │  • runID / resumeToken      │  │  • 旁路只读 Controller：       │
                  │  • meteredSeconds 精准计时  │  │    - 自动 SSH Secret (盲写)   │
                  │                             │  │    - 灰故障/预检反投毒上报     │
                  │                             │  │    - 暴露端口 ClusterIP Svc   │
                  │                             │  │    - Enhancer 变更与故障指标   │
                  └──────────────┬──────────────┘  └──────────────┬────────────────┘
                                 │                                │
                                 └───────────────┬────────────────┘
                                                 ▼
      ┌────────────────────────────────────────────────────────────────────────────┐
      │                                共享核心包                                   │
      │                                                                            │
      │  • internal/runtimehelper & cmd/training-runtime                           │
      │    纯 Go 静态二进制：预检执行/探针、纯 Go ssh/sshd、hostfile/topology       │
      │  • internal/inject                                                         │
      │    框架无关 PodSpec / JobSet 注入原语：Preflight、SSH、Hostfile、DebugHold  │
      │    与 JobSet FailurePolicy / PodFailurePolicy 增强、自动 SSH Secret 构造    │
      │  • internal/diagnosis                                                      │
      │    无锁 NodeHealthSnapshot、NodeReady=Unknown 宽限期、灰故障正则引擎、      │
      │    多节点预检聚合与少数派反投毒归因（<=25% 且 <=4）、SuspectedNodeFault 构建 │
      │  • pkg/policy                                                              │
      │    框架无关 PodSpec 集群安全护栏（RequireNonRoot、DeniedPriorityClasses、   │
      │    AllowedRuntimeClasses、AllowedSchedulers、危险 HostPath/保留路径阻断）    │
      │  • internal/metrics                                                        │
      │    O(1) RCU 指标库 + 有界低基数标签（64 上限）+ Enhancer 指标扩展            │
      └────────────────────────────────────────────────────────────────────────────┘
```

### 包拆分与代码复用映射

| 包 | 职责 | 复用关系 |
| --- | --- | --- |
| `internal/diagnosis` | 从 `internal/controller/{diagnosis,preflight,node_health}.go` 抽离纯函数与结构体：`NodeConditionRule`、`NodeTaintRule`、`NodeHealthTracker`、`IsSuspectedHardwareOrCommFault`、`ExtractFirstFailure`、`EvaluatePreflightFailures`（支持按角色/分组副本数计算 `maxIsolate = min(max(1, replicas/4), 4)`、结算窗口与反投毒校验）、`BuildSuspectedNodeFaultEvent` | `TrainTaskReconciler` 与 `EnhancerReconciler` 共同消费，保证故障判定与反投毒逻辑完全单源 |
| `internal/inject` | 从 `internal/render/{preflight,discovery,debug}.go` 抽离与 `TrainTask` 解耦的 `PodSpec`/`JobSet` 注入原语：`WrapCommandWithPreflight`、`BuildPreflightStartupProbeForContainer`、`WrapCommandWithBuiltinSSHD`、`BuiltinBootstrapInitContainer`、`BuiltinSSHDSidecar`、`WrapContainerWithDebugHold`、`InjectJobSetFailurePolicy`、`EnsureAutoSSHSecret` | `internal/render`（`TrainTask` 渲染）与 `internal/enhancer`（外部 `JobSet`/`Pod` Webhook 注入）共同调用 |
| `pkg/policy` | 从 `pkg/validation` 抽离与 `TrainTask` 无关的 `PodSpec` 集群安全护栏校验器：`ValidatePodSpec(spec, path, opts)` | `TrainTask` Webhook/Controller 与 `Enhancer` Validating Webhook 共用 |
| `internal/enhancer` | 新增轻量外置增强模块：注解/Namespace 策略解析（`config.go`）、`JobSet` 准入 Webhook（`jobset_webhook.go`）、`Pod` 准入 Webhook（`pod_webhook.go`）、旁路只读观测与治理 Controller（`controller.go`）、端口 Service 渲染（`service.go`）、Webhook 注册（`webhook_setup.go`） | 仅在 `--enable-enhancer=true` 时注册到 Manager |

---

## 3. 开源增强协议规范（多级触发 + 注解表）

为兼顾**“用户一行 YAML/SDK 不改”**与**“单任务精细定制”**，采用四级策略合并（优先级：**对象 Annotation > 对象 Label > Namespace Label > 控制器默认配置**）：

### 3.1 触发与范围标识

| 键名 | 位置 | 取值 | 作用 |
| --- | --- | --- | --- |
| `enhance.training.scclabs.dev/enabled` | Namespace Label / JobSet Label & Annotation / Pod Label | `"true"` / `"false"` | 显式启用或禁用增强；Pod 层因 Kubernetes `objectSelector` 仅匹配标签，需使用 Pod Label `enabled=true` 或 Namespace Label `pod-enabled=true`；当命名空间或集群强制安全护栏时，对象级 `"false"` 仅退出注入，不可绕过安全护栏校验 |
| `enhance.training.scclabs.dev/pod-enabled` | Namespace Label | `"true"` | 允许该命名空间内所有非 `TrainTask`/非 `JobSet` Pod 自动进入 Pod 层增强 Webhook |
| `training.scclabs.dev/managed-by` | Webhook 自动写入（`JobSet`/`Pod`/`Service`） | `"training-enhancer"` | 与 `TrainTask`（`training-controller`）隔离，同时作为 Informer 精简标签选择器，保持 O(1) 内存占用 |
| `training.scclabs.dev/enhancer-applied` | Webhook 自动写入 Annotation | `"true"` | 标记已完成首次增强；用于 `JobSet` `UPDATE` 时保护注入字段免被 Kubeflow Trainer SSA Reconcile 回滚 |
| `enhance.training.scclabs.dev/workload-group` | Namespace Label / Pod Label & Annotation（命名空间配置由 Pod Mutating Webhook 自动透传至 Pod Annotation） | `<group-key>` | 独立增强 Pod 的稳定分组归因标识（供 `PodGroupReconciler` 按组聚合预检与灰故障诊断） |

### 3.2 `JobSet` 与 `Pod` 增强配置键

以下键均须保留完整的 `enhance.training.scclabs.dev/` 前缀，可作为 **JobSet/Pod Annotation** 或 **Namespace Label**（受 K8s Label 值 63 字符限制的复杂字段仅支持 Annotation）：

| Annotation 键 | 适用层 | 默认值 | 示例与语义 |
| --- | --- | --- | --- |
| `enhance.training.scclabs.dev/preflight` | JobSet / Pod / NS Label | `"off"`（或随集群默认阈值） | `"auto"`（按实际 GPU/RDMA/PVC 自动开启内置预检）、`"disabled"`（显式关闭）、或逗号分隔内置项 `"gpu,rdma,storage"` |
| `enhance.training.scclabs.dev/preflight-timeout` | JobSet / Pod / NS Label | `180` | 预检超时秒数（`10`–`1800`） |
| `enhance.training.scclabs.dev/preflight-min-rdma-ports` | JobSet / Pod / NS Label | `0` | 最小 ACTIVE RDMA 端口数（`1`–`32`） |
| `enhance.training.scclabs.dev/preflight-min-rdma-rate-gbps` | JobSet / Pod / NS Label | `0` | 最小 RDMA 端口速率 Gbps（`1`–`1600`） |
| `enhance.training.scclabs.dev/preflight-roles` | JobSet | 空（全部角色） | 逗号分隔的 `ReplicatedJob` 名称列表，如 `"worker"` |
| `enhance.training.scclabs.dev/preflight-script` | JobSet / Pod | 空 | 自定义 POSIX Shell 预检脚本（如 NCCL/集合通信自检，≤ 32KiB） |
| `enhance.training.scclabs.dev/preflight-command-roles` | JobSet | 同 `preflight-roles` | 限制自定义预检脚本仅在指定角色执行（如 MPI `"launcher"`） |
| `enhance.training.scclabs.dev/hostfile` | JobSet / NS Label | 空（关闭） | `"OpenMPI"` / `"Plain"` / `"Both"`；零 ConfigMap 生成 `/var/run/training/hostfile` 与 `topology.json` |
| `enhance.training.scclabs.dev/hostfile-roles` | JobSet | 空（全部角色） | 写入 hostfile 的角色白名单 |
| `enhance.training.scclabs.dev/ssh` | JobSet / NS Label | 空（关闭） | `"builtin"`（内置纯 Go `ssh`/`sshd`，无需镜像装 OpenSSH） |
| `enhance.training.scclabs.dev/ssh-secret` | JobSet | 空（自动盲写创建 Ed25519 Secret） | 显式指定同命名空间已有 SSH Secret 名 |
| `enhance.training.scclabs.dev/ssh-port` | JobSet / NS Label | `2222` | 非特权 SSH 监听端口（`1024`–`65535`） |
| `enhance.training.scclabs.dev/ssh-server-roles` | JobSet | 空（默认全部角色或除 `launcher` 外角色） | 运行 `sshd` 的角色列表 |
| `enhance.training.scclabs.dev/ssh-client-roles` | JobSet | 空（全部角色） | 注入纯 Go `ssh` 客户端与环境变量的角色列表 |
| `enhance.training.scclabs.dev/debug-hold-seconds` | JobSet / Pod / NS Label | `0`（关闭） | 失败后保活秒数（`60`–`14400`），注入独立 `readinessProbe`，兼容 `startupProbe` |
| `enhance.training.scclabs.dev/fast-fail-exit-codes` | JobSet / NS Label | 空 | 逗号分隔退出码（`1`–`255`，最多 16 个），自动注入 `PodFailurePolicy` + `JobSet.spec.failurePolicy`（`FailJobSet`） |
| `enhance.training.scclabs.dev/ignore-preemption-restarts` | JobSet / NS Label | `"false"` | `"true"` 时注入 `PodFailurePolicy(DisruptionTarget)` + `JobSet.spec.failurePolicy(RestartJobSetAndIgnoreMaxRestarts)` |
| `enhance.training.scclabs.dev/expose-ports` | JobSet | 空 | 逗号分隔 `<role>:<port>[:Leader\|All[:<name>[:<appProtocol>]]]`，自动创建/回收 `ClusterIP Service` |
| `enhance.training.scclabs.dev/container` | JobSet / Pod | 自动探测（优先 `node`，否则 `containers[0]`） | 指定要包装的主容器名 |
| `enhance.training.scclabs.dev/guardrails` | JobSet / Pod / NS Label | `"off"`（开启 `--enhancer-enforce-guardrails` 时默认 `"enforce"`） | 启用集群安全护栏校验；当集群或命名空间强制开启时，单对象不可降级为 `"off"` |
| `enhance.training.scclabs.dev/workload-group` | Pod | 自动推断 | 覆盖 Pod 层分组诊断归因键（默认按 `jobset.sigs.k8s.io/jobset-name` / `ray.io/cluster` / `volcano.sh/job-name` / `training.kubeflow.org/job-name` / `OwnerReference` 自动分组） |

---

## 4. 关键技术难点与防坑设计

### 4.1 Kubeflow Trainer v2 Server-Side Apply（SSA）重入保护
Kubeflow Trainer v2 使用 Server-Side Apply 持续调谐其拥有的 `JobSet`。若 Enhancer 仅在 `CREATE` 阶段注入容器/卷/命令，Trainer 下一次 SSA Reconcile 会提交未增强模板，导致 SSA 试图回滚被注入的不可变字段并被 JobSet `ValidateUpdate` 拒绝。

**解决方案（`JobSet` Mutating Webhook 同时处理 `CREATE` 与 `UPDATE`）**：
1. **`CREATE` 阶段**：校验非 `TrainTask` 且命中 Opt-in 后，执行完整注入，并写入 `training.scclabs.dev/managed-by: training-enhancer` 与 `training.scclabs.dev/enhancer-applied: "true"`（以及如开启自动 SSH 密钥则写入 `training.scclabs.dev/auto-ssh-secret: <deterministic-name>`）。
2. **`UPDATE` 阶段**：通过 `admission.Handler` 同时读取 `req.OldObject` 与 `req.Object`：
   - 若 `oldJS` 带有 `training.scclabs.dev/enhancer-applied: "true"`，且 `newJS` 丢失了 Enhancer 注入的标签、注解、`failurePolicy`、`podFailurePolicy`、或 `replicatedJobs[*].template.spec` 中由 Enhancer 注入的 `training-bootstrap`/`training-sshd`/卷/包装命令/探针：
   - **直接从 `oldJS` 无损还原不可变的增强片段**，同时**完整保留 `newJS` 的合法可变变更**（如 Kueue 切换 `spec.suspend`、`finalizers`、`status`、`annotations` 更新等）。
   - 效果：Kubeflow Trainer v2 的后续 SSA Reconcile 与 Kueue 的 `suspend` 切换均实现 **零冲突、零不可变字段漂移**，且在升级本 Operator `--runtime-image` 后也不会破坏运行中 JobSet！

### 4.2 自动生成 SSH Secret 的写盲创建与 UID 时序
`JobSet` 在 `CREATE` 准入阶段尚未获得 API Server 分配的 `metadata.uid`，因此 Webhook 无法直接写入 `OwnerReference`：
1. `JobSet` Mutating Webhook 生成随机 8 位 hex nonce，构造合法 DNS-1123 名称 `naming.AutoSSHSecretName(js.Name, js.Namespace+"/"+js.Name+"/"+nonce)`，写入 `JobSet` PodTemplate Secret Volume（`defaultMode: 0444`）及 `JobSet` Annotation `training.scclabs.dev/auto-ssh-secret`。
2. `JobSet` 落盘获得真实 `UID` 后，`EnhancerReconciler` 立即触发，使用与 `TrainTask` 共享的 `inject.EnsureAutoSSHSecret`（纯盲写 `secrets create`，`Immutable: true`）创建 Secret，并设置 `OwnerReference` 指向该 `JobSet`（`Controller: false`, `BlockOwnerDeletion: false`）。
3. 作业删除时 Kubernetes GC 自动回收 Secret；全流程严格维持写盲 `secrets create` 最小权限。

### 4.3 零死锁 Webhook 隔离与低内存 Informer 缓存
- **Webhook 安全边界**：
  - `JobSet` Webhook：`namespaceSelector` 排除 `kube-system`、`kube-public`、`kube-node-lease` 及 `{{ .Release.Namespace }}`；`objectSelector` 不排除 `training.scclabs.dev/task`（防止租户伪造标签绕过安全护栏），改为在 Handler 内结合真实 `TrainTask` Controller `OwnerReference` 与 APIReader 核验实现防双处理与防绕过；策略解析（`ResolvePolicyFor`）复用核验后的所有权结论，伪造 `TrainTask` OwnerReference 的对象按外部负载纳入护栏校验。
  - `Pod` Webhook：拆为两条精确规则（仅拦截显式打 `enhance.training.scclabs.dev/enabled=true` 标签的 Pod，或位于 `enhance.training.scclabs.dev/pod-enabled=true` 命名空间的 Pod）；Validating Webhook 同时覆盖 `CREATE` 与 `UPDATE` 且不在 `objectSelector` 中豁免 `jobset.sigs.k8s.io/jobset-name`（在 Handler 中查验真实 `JobSet` / `TrainTask` 所有权，防止租户伪造标签绕过校验），且 `enhancer.webhookFailurePolicy` 默认 `Ignore`（严格护栏场景可设为 `Fail`），杜绝集群级 Pod 死锁风险。
- **Informer 内存边界（[`cmd/cache.go`](../cmd/cache.go)）**：
  - 当 `--enable-enhancer=false` 时：缓存选择器与 Transform **100% 保持现状**，零额外内存。
  - 当 `--enable-enhancer=true` 时：
    - `Pod` / `Service` / `JobSet` 标签选择器调整为 `training.scclabs.dev/managed-by in (training-controller, training-enhancer)`（或纯 Enhancer 模式下仅 `training-enhancer`），绝不缓存集群无关业务 Pod；
    - `Pod` Transform 额外保留通用分组标签（`jobset.sigs.k8s.io/jobset-name`、`jobset.sigs.k8s.io/replicatedjob-name`、`jobset.sigs.k8s.io/job-index`、`ray.io/cluster`、`volcano.sh/job-name`、`training.kubeflow.org/job-name`、`job-name`、`enhance.training.scclabs.dev/workload-group`、`training.scclabs.dev/managed-by`）及精简 `OwnerReferences`；
    - `JobSet` Transform 保留 `Spec.Network` 及 Enhancer 所需的 `training.scclabs.dev/*`、`enhance.training.scclabs.dev/*` 注解与标签；
    - `Namespace` 缓存仅保留 `Name` 与 `enhance.training.scclabs.dev/*` 标签。

### 4.4 灰故障诊断与预检反投毒去重（防事件风暴）
`EnhancerReconciler` 旁路观测外部 `JobSet` 与独立增强 `Pod`：
- 复用 `internal/diagnosis` 引擎：
  1. 预检结构化失败（`TRAINING_PREFLIGHT_FAIL v1 ...`）聚合与结算窗口（`--preflight-settle-seconds`，默认 3s）；
  2. 少数派反投毒边界：`maxIsolate = min(max(1, targetReplicas/4), 4)`，仅隔离确认少数派故障节点，配置/多数派错误不发坏节点事件；
  3. 灰故障正则匹配（NVIDIA Xid/ECC、NCCL/RCCL/HCCL、IB/RDMA 及 `--extra-node-fault-patterns`）与无锁 `NodeHealthSnapshot`（含 `NodeReady=Unknown` 1 分钟宽限期）。
- **防重复发射 Event**：在控制器内存中维护有界去重缓存（key = `(workloadUID, nodeName, reason)`，上限 4096 条 FIFO 淘汰），保证同一故障节点在一次作业生命周期内只发一次 `SuspectedNodeFault` Warning Event（携带 `Related: Node`、`training.scclabs.dev/evidence-source=tenant-pod` 及来源 `jobset=<ns>/<name>` 或 `pod=<ns>/<name>`）。

### 4.5 隐式 ENTRYPOINT 容器安全处理
当外部 `JobSet` 或 `Pod` 主容器**未声明 `command`**（仅使用镜像隐式 `ENTRYPOINT` + `args`）时：
- `Preflight` 与 `DebugHold` 命令包装不强行覆写 `command`（避免未知 `ENTRYPOINT` 导致容器无法启动），转为发出清晰的 Admission Warning 并保留其他可用增强（如 `hostfile`、独立 `training-sshd` 原生 Sidecar、安全护栏、`JobSet` `failurePolicy`、灰故障诊断上报）。
- 显式声明 `command` 的容器（包括 Kubeflow Trainer `torch-distributed` 注入的 `torchrun`、自定义脚本 `sh -c`/`bash -c`、Ray/Volcano/MPI 任务）全部无缝支持就地预检、内置进程内 `sshd` 与 `DebugHold` 包装。

---

## 5. 可观测指标扩展（遵循 O(1) 有界基数规范）

在 [`internal/metrics/metrics.go`](../internal/metrics/metrics.go) 保留现有全部 `TrainTask` 指标不变，并新增 3 个固定低基数 Enhancer 指标：
- `training_enhancer_mutations_total{kind,feature}`：`kind` ∈ `{JobSet,Pod}`，`feature` ∈ `{preflight,ssh,hostfile,debug_hold,failure_policy,guardrails_denied}`。
- `training_enhancer_suspected_faults_total{kind,reason}`：`kind` ∈ `{JobSet,Pod}`，`reason` ∈ `{PreflightHardwareFault,PreflightCommFault,PreflightStorageFault,SuspectedHardwareOrCommFault,NodeUnhealthy}`。
- `training_enhancer_preflight_results_total{kind,result,class}`：统计外部增强作业的预检通过/失败分类。

---

## 6. 分阶段执行与验证计划

### Phase 1：共享内核抽离（零行为回退）
- 新建 `internal/diagnosis`：抽离 Node 健康规则/快照、灰故障正则、`ExtractFirstFailure`、多副本预检归因与 `SuspectedNodeFault` 事件构造；让 `internal/controller` 直接委托调用。
- 新建 `internal/inject`：抽离 `Preflight`、`BuiltinSSH`、`Hostfile`、`DebugHold`、`JobSetFailurePolicy` 与 `AutoSSHSecret` 注入原语；让 `internal/render` 与 `internal/controller/ssh.go` 直接复用。
- 新建 `pkg/policy`：抽离通用 `PodSpec` 安全护栏校验器（`RequireNonRoot`、`DeniedPriorityClasses`、`AllowedRuntimeClasses`、`AllowedSchedulers`、保留挂载路径与 HostPath 防护）。

### Phase 2：`internal/enhancer` 完整实现（覆盖 JobSet 层 + 通用 Pod 层）
- 实现三级配置解析（Annotation + Namespace Label + Operator 默认参数）与严格校验。
- 实现 `JobSet` Mutating & Validating Webhook（含 `CREATE` 完整增强、`UPDATE` Kubeflow Trainer SSA 重入保护、Kueue `suspend` 零冲突、隐式 `ENTRYPOINT` 安全降级）。
- 实现 `Pod` Mutating & Validating Webhook（覆盖 KubeRay / Volcano / `PyTorchJob` / `MPIJob` / 独立训练 Pod 的单机预检、失败保活与安全护栏）。
- 实现 `EnhancerReconciler`（旁路只读观察 `JobSet` + `Pod` + `Node`）：自动盲写创建 SSH Secret、预检与灰故障反投毒归因及 `SuspectedNodeFault` 事件发射、暴露端口 `ClusterIP Service` 管理、指标统计。

### Phase 3：双轨接入、Helm Chart、示例与全量测试
- 在 `cmd/config.go`、`cmd/cache.go`、`cmd/main.go` 接入 `--enable-traintask`、`--enable-enhancer`、`--enhancer-default-preflight`、`--enhancer-enforce-guardrails` 等参数，支持纯 `TrainTask`、纯 `Enhancer`、双轨共存三种运行态。
- 更新 Helm Chart（`values.yaml` 保持零依赖默认、`values-enhancer.yaml` 新增纯 Addon overlay、`webhook.yaml`、`deployment.yaml`、`rbac.yaml` 经 `make manifests` 自动生成）。
- 新增 `examples/enhancer/` 实战清单（Kubeflow Trainer v2 `ClusterTrainingRuntime` 增强模板、`TrainJob` 零改增强样例、原生 `JobSet` 预检/SSH/DebugHold/FailurePolicy 样例、Volcano/通用 Pod 增强样例）。
- 补齐单元测试、契约测试与 envtest 全栈 E2E 测试（含模拟 Kubeflow Trainer SSA Reconcile 测试、Kueue suspend 测试、反投毒多数派/少数派测试、防双处理测试）。

### Phase 4：开发集群 `bz1-dev1` 实测验证与合并 PR
- 构建并推送多架构/amd64 镜像到 `ghcr.io/scclabs/training`，升级部署至 `bz1-dev1`（双轨全开模式：`traintask.enabled=true` + `enhancer.enabled=true`）。
- 在 `bz1-dev1` 实测验证 5 类真实场景：
  1. 真实 **Kubeflow Trainer v2 `TrainJob`**（`torch-distributed`）：零改 `TrainJob` YAML，通过 Namespace 标签触发预检注入、SSA 重入无报错、正常跑通并记录预检指标；
  2. 真实 **原生 `JobSet`**：验证内置纯 Go SSH + Hostfile + 预检 + 端口 Service 暴露 + FastFail FailurePolicy；
  3. 真实 **灰故障 / 预检失败模拟**：验证少数派反投毒发射标准 `SuspectedNodeFault` Warning Event（含 `Related: Node`），多数派错误不误报；
  4. 真实 **Volcano `vcjob` / 独立标记 Pod**：验证 Pod 层就地预检与安全护栏拦截；
  5. 既有 **`TrainTask` 回归测试**：验证 `TrainTask` 与 `Enhancer` 并存零冲突、零双处理。
- 全量通过后更新文档与 `CHANGELOG.md`，提交 PR，等待 CI 全绿并完成合并。
