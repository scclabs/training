# Training 架构简化与演进实施方案（RFC）

- **状态**：Proposed（待 Phase 1 准出确认）
- **基线提交**：`6cf38f4`（`main` 分支，紧接 `v0.8.2` 标签，面向 `v0.9.0` 正式发布）
- **目标**：在不引入任何新增第三方 Go 依赖的前提下，完成 `training` 纯原生 JobSet 执行内核的**架构收敛与遗留清理 -> 热路径数量级性能/内存优化 -> 状态机缺陷清零与自愈 -> 零信任最小权限加固 -> 全场景 E2E 故障注入覆盖 -> `bz1-dev1` 集群验证与正式版本发布**。

---

## 0. 代码库与依赖树全景基线

### 0.1 模块边界与依赖树审查
- `go.mod` 直接依赖仅 8 个核心包（`k8s.io/{api,apimachinery,client-go}`、`sigs.k8s.io/controller-runtime`、`sigs.k8s.io/jobset`、`sigs.k8s.io/yaml`、`github.com/prometheus/{client_golang,client_model}`），无任何外部业务仓库依赖，亦无 Kubeflow Trainer 依赖。
- **架构红线复核**：外部生态适配已严格收敛至 `internal/adapters/{workspace,modelhub,nodehealth}` 并实现 `internal/core` SPI 接口；控制器未嵌入 Web UI，无外部 HTTP 推送。
- **开发集群基线（`bz1-dev1`）**：当前已部署 `training-0.9.0`（`ghcr.io/scclabs/training:0.9.0-dev`，2 副本，开启 `enableWorkspaceIntegration=true`、`enableNodeReporting=true`、`metrics.serviceMonitor.enabled=true`、`metrics.prometheusRule.enabled=true`、`webhook.failurePolicy=Fail`）。现场核查发现 `training-system` 中仅存在 `service/training-webhook`，**缺少 Metrics Service**，导致 `ServiceMonitor` 无法抓取任何指标。

### 0.2 基线测试与 Benchmark 数据（Apple M1 Pro, `go1.27.1`）
全量单元测试 `go test -race -count=1 ./...` 当前全部通过；关键热路径 Benchmark 基线如下：

| Benchmark | 当前耗时 | 当前内存分配 | 当前分配次数 |
| --- | ---: | ---: | ---: |
| `BenchmarkEqualStatus` | `2,207 ns/op` | `808 B/op` | `12 allocs/op` |
| `BenchmarkJobSet` | `14,622 ns/op` | `23,919 B/op` | `94 allocs/op` |
| `BenchmarkTasksForInstanceType/N=10000` | `43,410 ns/op` | `272,816 B/op` | `11 allocs/op` |
| `BenchmarkTasksForModelCache/N=10000` | `10,993 ns/op` | `68,944 B/op` | `12 allocs/op` |
| `BenchmarkMapNodeToTasks/N=10000` | `11,090 ns/op` | `62,872 B/op` | `14 allocs/op` |
| `BenchmarkRoundPods/N=10000` | `1,646 ns/op` | `6,128 B/op` | `13 allocs/op` |
| `BenchmarkCacheTransformNode` | `3,213 ns/op` | `7,120 B/op`（保留 `461 B/obj`） | `90 allocs/op` |
| `BenchmarkCacheTransformPod` | `1,986 ns/op` | `5,256 B/op`（保留 `623 B/obj`） | `14 allocs/op` |
| `BenchmarkStoreCollectAggregateOnly/N=100000` | `5,029 ns/op` | `7,688 B/op` | `210 allocs/op` |

---

## 1. 功能演进与裁剪清单

### 1.1 建议补齐的高价值核心能力与缺陷修复

| 编号 | 能力 / 修复项 | 必要性与现存缺陷 | 实现方式与成本 |
| --- | --- | --- | --- |
| **F1** | **补齐 Helm Metrics Service 与端点可观测闭环** | `charts/training/templates/servicemonitor.yaml` 选择标签 `app.kubernetes.io/component: metrics` 与端口 `metrics`，但 `templates/services.yaml` 完全缺失 Metrics `Service`，导致生产与 `bz1-dev1` 集群监控零采集。 | 低成本：在 `services.yaml` 条件渲染 Metrics `ClusterIP` Service（`metrics.enabled=true`），并在 `cmd/config_test.go` 与 `test/contract/consistency_test.go` 增加选择器对齐门禁。 |
| **F2** | **终态清理幂等重试与孤儿资源自愈** | `internal/controller/delta.go` 的 `runDeferredDeletes` 与 `cleanup.go` 静默吞没 `r.Delete` 错误（`_ = r.Delete(...)`），且 `StartedRound` 在删除前清零；一旦 API Server 出现瞬态 503/429，已终止任务的 JobSet、Service 或待 GC 的 CR 会永久泄露成孤儿。 | 中低成本：`runDeferredDeletes` 返回非 NotFound 删除错误触发 Reconcile 退避重试；终态（`Stopped`/`Failed`/`Interrupted` 及 TTL 到期 `Succeeded`）复用 O(1) 缓存索引自愈清理残留 Service/JobSet。 |
| **F3** | **运行中轮次对外部依赖抖动免疫 + 状态机完整闭环** | ① `lifecycle.go` 在 `GetRound` 和 `MaxRuntimeSeconds` 之前调用 `resolveFlavor`/`resolveModelMounts`，导致**运行中**任务若遇外部 `InstanceType`/`ModelCache` 临时不可用或被删，会直接卡死无法结算完成或触发 `MaxRuntimeSeconds`；② `CreateRound` 成功后若 `Status().Patch` 冲突，`StartedRound` 漏写导致后续失去消失检测与 TTL 清理；③ `observeDebugHoldingRound` 未将 `RequeueAfter` 限制在 `MaxRuntimeSeconds` 剩余时长内；④ `startRound` 先建 Service 后建 JobSet，准入拒绝时会泄露 Service 与假 `status.endpoints`；⑤ `enrichTerminalFailure` 未识别快速失败 JobSet 下的 `Pod.Status.Reason=Evicted/NodeShutdown`，导致误扣用户 `maxRestarts` 预算；⑥ `Recovering`/`Succeeded`/`Failed`/`Interrupted` 未将 `ConditionWorkersReady` 置为 `False`；⑦ `delta.deferEvent` 在状态未变时（如 `RoundNameBusy`/`ForeignWorkloadDeleted`）被静默丢弃。 | 中等成本：重构 `lifecycle.go` 执行顺序（仅在建新轮次或首次缺省时解析外部 SPI；`observeRound` 自愈补齐 `StartedRound`；先建 JobSet 再建 Service）；补齐 `enrichTerminalFailure` 的 `Evicted`/`NodeShutdown` 判定；`observeDebugHoldingRound` 合并 `MaxRuntimeSeconds` 截止时间；统一状态终态/恢复态的 `ConditionWorkersReady=False` 更新；区分状态绑定事件与瞬态事件。 |
| **F4** | **可观测性指标精度升级与新增控制面指标** | ① `internal/metrics/store.go` 对 `training_excluded_nodes` 按任务累加而非按唯一节点去重，多个任务排除同一故障节点时会误报 `TrainingExcludedNodesHigh` 告警；② `nodehealth.Sink` 上报失败仅打 `V(1)` 日志，无指标可告警；③ `AdmissionRejected` 无独立计数指标；④ `WorkerSummary` 缺少文档已声明的 `succeeded` 计数。 | 低成本：`Store` 维护 O(1) `excludedNodeRefs map[string]int` 精确计算唯一排除节点数；新增低基数 Counter `training_admission_rejections_total` 与 `training_node_reports_total{source,result}`；为 `WorkerSummary` 增量补齐 `Succeeded int32`（`omitempty`）。 |
| **F5** | **优雅退出、Webhook 就绪探针与 `kubectl-training` 健壮性** | ① `cmd/main.go` 未注册 `webhookServer.StartedChecker()` 到 `/readyz`，滚动升级期间 Pod 可能在 TLS 监听就绪前接流量；② `GracefulShutdownTimeout`（默认 30s）大于 Helm `terminationGracePeriodSeconds`（20s）及 Kustomize（10s），导致选主 Lease 与在途 Reconcile 被提前 SIGKILL；③ `kubectl-training` 缺信号中断处理（`signal.NotifyContext`）、`exclude-node` 缺乐观锁重试、多角色 `logs`/`report-worker` 未指定 `--role` 时 Pod 匹配非确定。 | 低成本：注册 Webhook `StartedChecker()`；对齐 `GracefulShutdownTimeout=20s` 与 `terminationGracePeriodSeconds=30s`；通过 Downward API 注入 `POD_NAMESPACE`；补强 `kubectl-training` 信号退出、默认 Leader 角色定位与列表补丁重试。 |

### 1.2 建议移除与清理项（Dead Code / 过渡抽象 / 冗余配置）

| 编号 | 位置 | 清理内容 | 原因 |
| --- | --- | --- | --- |
| **D1** | `internal/controller/backend.go` | 移除单实现过渡包装结构体 `roundBackend`、无操作方法 `ResolveJobSetUID`、恒定字段 `roundHandle.kind` 与多余的 `raw client.Object` 装箱，收敛为 `*TrainTaskReconciler` 的直接 JobSet 辅助方法。 | v0.8.x 双后端（Kubeflow Trainer + JobSet）历史遗留抽象，v0.9.0 已收敛为纯原生 JobSet 内核。 |
| **D2** | `internal/render/types.go` | 移除零调用死代码函数：`MasterAddr`、`RDMAEnabled`、`RDMAEnabledForTask`。 | 生产代码与核心路径均已统一使用 `RoleHostAddr` 与 `rdmaEnabledFor`，无任何外部引用。 |
| **D3** | `internal/webhook/v1alpha1/traintask_webhook.go` | 移除零调用死代码函数 `SetupTrainTaskWebhookWithManager`。 | 入口统一使用 `SetupTrainTaskWebhookWithValidator`。 |
| **D4** | `pkg/naming/naming.go` | 移除零生产调用的 `ShellSingleQuote`（及其孤立测试引用）。 | v0.8.x 预检脚本拼接时代遗留工具函数。 |
| **D5** | `internal/controller/scale_bench_test.go` | 移除未使用的常量 `testRunningPhase`。 | 冗余死常量。 |
| **D6** | `config/rbac/leader_election_role.yaml` | 移除过时的 `configmaps` 全量 CRUD 权限规则。 | 违反 `AGENTS.md` 严禁 `configmaps` 权限红线，且与 Helm Chart（仅 `leases`）不一致。 |
| **D7** | `config/manager/manager.yaml` | 清理 kubebuilder 脚手架 `# TODO(user)` 注释，补齐 `POD_NAMESPACE` 环境变量，对齐资源配额（`256Mi`）与退出宽限期（`30s`）。 | 历史脚手架残留配置与 Helm 漂移。 |
| **D8** | `pkg/naming/validate.go`、`examples/multi-node-allreduce.cu`、`examples/verification/*.yaml` | 清理残留的 `Trainer`、`status.failureSummary`、`计量按段落结算`、`15s vs 20s` 等过时注释。 | 消除迁移残留术语与文档歧义。 |

---

## 2. 解耦与一致性治理

### 2.1 外部项目耦合梳理与 SPI 边界加固
- **已隔离边界保持不变**：`workspace.scclabs.dev`、`modelhub.scclabs.dev`、`nodehealth.scclabs.dev` 全部收敛在 `internal/adapters/*`，核心包零外部 CRD 引用，默认开关全 `false`。
- **Workspace 适配器去全表扫描化**：当前 `internal/adapters/workspace/resolver.go` 在 `ResolveNamespaceDefaults` 中对非同名命名空间会回退 `Client.List(WorkspaceList)` 全量扫描。优化方案：在适配器内部通过 Informer EventHandler 维护受控只读内存索引（`namespace -> NamespaceDefaults`）与基于 `ResourceVersion` 的解析缓存（封顶防泄露），外部接口 `core.FlavorResolver` / `core.NamespaceDefaultsResolver` 签名保持极简零变更。
- **CI 门禁补齐**：当前 `.github/workflows/test.yml` 仅执行 `make test` 与 `make test-contract`，未在 PR 阶段执行 `make helm-lint` 与 `make test-e2e-suite`；本方案将在 CI 中补齐二者，使架构与一致性门禁全自动闭环。

### 2.2 代码 / 公开接口 / CRD / Helm / CLI / 文档一致性修正映射表

| 编号 | 差异对象 | 当前状态（不一致） | 修正目标（完全对齐） |
| --- | --- | --- | --- |
| **C1** | `charts/training/templates/services.yaml` ↔ `servicemonitor.yaml` | `ServiceMonitor` 引用不存在的 Metrics Service。 | 在 `services.yaml` 新增条件 Metrics Service，并在 `consistency_test.go` 校验选择器与端口名完全匹配。 |
| **C2** | `api/v1alpha1/traintask_status.go` ↔ `docs/crd.md:191` | 文档列出了 `workerSummary.succeeded`，但 CRD/Go 结构缺失该字段。 | `WorkerSummary` 新增 `Succeeded int32`（`omitempty`），`refreshWorkers` 统计 `PodSucceeded`，重新生成 CRD。 |
| **C3** | `pkg/validation/*` ↔ `api/v1alpha1/*` CRD CEL | Go 校验遗漏 `workers(1..256)`、`gpusPerWorker(>=0)`、`masterPort(1024..65535)`、`terminationGracePeriodSeconds(0..3600)`、`ttlSecondsAfterFinished(>=0)`、`faultTolerance` 范围、`capacityType`/`completionPolicy` 枚举、`role.name` DNS-1123（≤32）、`volumes[].secret/configMap.items[].key/mode`、`image`/`command` 控制字符；`ModelMountSpec` CEL 遗漏 `/proc`/`/sys`/`/dev`。 | 补齐 Go `pkg/validation` 与 CRD CEL 双向 1:1 对齐，确保 Webhook、CRD CEL 与控制器纵深校验语义完全一致。 |
| **C4** | `internal/controller/reconcile.go` RBAC ↔ 实际调用 | `traintasks` 多授予 `create;update;patch`；`jobsets` 多授予 `update;patch`；`services` 多授予 `update`。 | 收敛 RBAC 标记为真实最小集合：`traintasks(get;list;watch;delete)`、`jobsets(get;list;watch;create;delete)`、`services(get;list;watch;create;patch;delete)`，执行 `make manifests` 自动同步 Helm RBAC。 |
| **C5** | `config/rbac/leader_election_role.yaml` ↔ `charts/training/templates/rbac.yaml` | Kustomize 含 `configmaps` 权限，Helm 无。 | 同步移除 Kustomize `configmaps` 规则，仅保留 `coordination.k8s.io/leases` 与 `events`。 |
| **C6** | `cmd/main.go` ↔ `charts/training/templates/deployment.yaml` & `config/manager/manager.yaml` | `cmd/main.go` 读取 `POD_NAMESPACE` 但部署模板未注入；优雅关闭超时与宽限期倒挂。 | 模板统一通过 Downward API 注入 `POD_NAMESPACE`，统一 `terminationGracePeriodSeconds: 30` 与 `GracefulShutdownTimeout: 20s`。 |
| **C7** | `Makefile` ↔ `charts/training/Chart.yaml` | `Makefile` 默认 `VERSION/CHART_VERSION ?= 0.1.0`，与 Chart 版本脱节。 | 从 `charts/training/Chart.yaml` 自动读取默认版本（仍支持命令行覆写）。 |
| **C8** | `docs/architecture.md` / `docs/deployment.md` / `docs/operations.md` / `docs/crd.md` / `examples/verification/*` | 新增指标、RBAC 边界、CLI 默认行为、示例注释存在细微偏差。 | Phase 2 完成后全量同步更新所有文档与 Grafana 仪表盘/告警规则，并通过 `consistency_test.go` 自动校验。 |

---

## 3. 数量级性能与规模优化路径

### 3.1 核心瓶颈识别

| 瓶颈编号 | 位置与根因 | 复杂度 / 资源影响 |
| --- | --- | --- |
| **P1** | **`workspace.Resolver` 全集群 Workspace List + 高频 `FromUnstructured` 反射 + 双重 `DeepCopy`**（`internal/adapters/workspace/resolver.go:177-211,310` + `adapters_bridge.go:141,151` + `lifecycle.go:88-99`） | 开启 Workspace 集成后，非同名命名空间每次 Reconcile 都会 `Get(NotFound)` + **全量 `List(WorkspaceList)`**（$O(W)$ 拷贝），每次 Flavor 解析都会触发重反射转换 + **2 次全对象 `TrainTask.DeepCopy()`**，且在 `Running` 稳态 Pod 事件热路径上反复执行。 |
| **P2** | **历史终态任务污染 Flavor / ModelCache / Namespace 索引**（`internal/controller/indexes.go:47-70` & `queries.go:160-216`） | 当集群累计 10,000 个历史终态 `TrainTask`（仅 50 个活跃）时，单次 `InstanceType` / `ModelCache` / `Workspace` 变更会拉出并遍历全部历史对象（实测 `BenchmarkTasksForInstanceType/N=10000` 耗时 `43.4 µs`、单次分配 `272 KB`）。 |
| **P3** | **`equalStatus` 使用 `apiequality.Semantic.DeepEqual` 反射比对**（`internal/controller/reconcile.go:385-396`） | 每次 Reconcile 结束必经热路径，反射开销实测 `2,207 ns/op`、`808 B/op`、`12 allocs/op`。 |
| **P4** | **渲染热路径重复解析常量 Quantity 与重复构造标签/Slice**（`internal/render/pod.go`、`runtime.go`、`mounts.go`） | 每次 `render.JobSet` 重复调用 `resource.MustParse` 解析固定默认值（`"8"`、`"32Gi"`、`"100m"`、`"256Mi"`、`"2"`、`"4Gi"`），单次分配 `23.9 KB / 94 allocs`；`pkg/validation/mounts.go` 路径规范化每次 `strings.Split` 分配临时切片。 |
| **P5** | **Informer 缓存裁剪仍有优化空间**（`cmd/cache.go:88-135`） | `transformPod` 每次无条件分配 `make(map[string]string, 2)`，且保留未使用的 `ContainerStatus.{Image,ImageID,ContainerID,Resources,VolumeMounts}` 与非关键 `PodCondition`；`transformNode` 保留未使用的 `Condition.{Message,Reason}`。10,000 Pod / 1,000 Node 集群白白多占数十 MB 堆内存。 |
| **P6** | **`roundPods` 值拷贝整颗 `corev1.Pod` 结构体排序**（`internal/controller/queries.go:81-96`） | 大规模多机任务（如 128–256 workers）每次 Reconcile 复制并按值交换数百字节的 `corev1.Pod` 结构体。 |

### 3.2 架构级优化方案与可量化 Benchmark 对比目标

1. **热路径旁路外部 SPI + `Workspace` Watch 内存索引 + `InstanceType` RV 缓存（解决 P1）**：
   - `lifecycle.go` 仅在创建新轮次（`!found`）或首轮状态尚未回填时解析 Flavor/ModelMounts，稳态 `Running`/`Starting`/`DebugHolding` Reconcile 对外部 SPI 做到 **0 次查询、0 次反射、0 次 `TrainTask.DeepCopy()`**。
   - `adapters_bridge.go` 消除双重 `DeepCopy`（仅在需要改写副本时执行一次 `DeepCopy`）。
   - `workspace.Resolver` 在 `SetupNamespaceDefaultsWatch` 中挂载轻量 `ResourceEventHandler` 维护 O(1) `namespace -> NamespaceDefaults` 内存映射表（带 `synced` 标志与删除清理，无界增长风险为零），同时为 `ParseInstanceType` 增加按 `(name, resourceVersion)` 索引、有界上限（如 512 条，驱逐清理）的只读解析缓存。
2. **活跃任务稀疏索引降维（解决 P2）**：
   - `ExtractInstanceTypeRef`、`ExtractModelCacheRefs` 与新增的 `NamespaceActiveIndexField`（仅索引非终态 `TrainTask` 的 `Namespace`）对终态任务直接返回 `nil`，将 Watch 扇出查询复杂度从 $O(N_{\text{total}})$ 降至 **$O(N_{\text{active}})$**（10,000 任务下活跃 50 个时提升 **>10x–40x**，索引内存减少 **>95%**）。
3. **零分配类型化 `equalStatus`（解决 P3）**：
   - 以手写类型化字段比对替代 `apiequality.Semantic.DeepEqual`，并配套反射字段覆盖率单元测试确保未来新增 `TrainTaskStatus` 字段时测试立刻报警、绝不静默漏比。
4. **渲染与校验零冗余分配（解决 P4、P5、P6）**：
   - 预解析 `internal/render` 常量 `resource.Quantity` 避免热路径重复解析；优化 `propagatedLabels` 避免多角色场景重复计算基础标签；`pkg/validation/mounts.go` 使用 `strings.SplitSeq` 替代 `strings.Split` 消除切片分配。
   - 精细化 `cmd/cache.go` 的 `transformPod` / `transformNode`（懒分配注解 Map、裁剪未读 `ContainerStatus` 字段与未用 `NodeCondition.Message/Reason`）。
   - `roundPods` 先过滤筛选再原地压缩 `pods.Items` 切片避免额外分配与冗余结构体复制。

| 量化 Benchmark 指标 | 当前基线 | 目标优化值 | 预期提升 |
| --- | --- | --- | --- |
| `BenchmarkEqualStatus` | `2,207 ns/op` / `808 B` / `12 allocs` | **`< 40 ns/op` / `0 B` / `0 allocs`** | **> 50x 提速，0 分配** |
| `BenchmarkTasksForInstanceType/N=10000`（95%+ 终态） | `43,410 ns/op` / `272 KB` | **`< 2,500 ns/op` / `< 12 KB`** | **> 15x 提速，> 95% 省内存** |
| `BenchmarkTasksForModelCache/N=10000`（95%+ 终态） | `10,993 ns/op` / `68.9 KB` | **`< 1,500 ns/op` / `< 8 KB`** | **> 7x 提速，> 88% 省内存** |
| `BenchmarkWorkspaceResolveNamespaceDefaults`（新增，100 WS 非匹配 NS） | `~25,000 ns/op`（全量 List） | **`< 80 ns/op` / `0 B` / `0 allocs`** | **> 300x 提速，0 分配** |
| `BenchmarkJobSet` | `14,622 ns/op` / `23.9 KB` / `94 allocs` | **`< 10,500 ns/op` / `< 19 KB` / `< 72 allocs`** | **~25%–30% 提速与减分配** |
| `BenchmarkCacheTransformPod` 保留大小 | `623 B/obj` / `14 allocs` | **`< 450 B/obj` / `< 10 allocs`** | **~28% 缓存内存降低** |

---

## 4. 零信任安全与稳定性基线

### 4.1 认证鉴权与传输安全
- **Metrics 端点**：保持默认 HTTPS + `filters.WithAuthenticationAndAuthorization`（TokenReview/SAR），并补齐 Helm Metrics Service 使安全抓取端到端可用。
- **TLS 最低版本加固**：在 `cmd/main.go` 的 `tlsOpts` 中显式设置 `c.MinVersion = tls.VersionTLS12`（叠加默认禁用 HTTP/2 抵御 CVE-2023-44487），同时保护 Webhook 与 Metrics 服务。
- **证书文件权限最小化**：`charts/training/templates/deployment.yaml` 将 `webhook-certs` Secret 卷 `defaultMode` 从 `420`（`0644`）收紧为 `292`（`0444` 只读，去除写位并保持 `runAsNonRoot` UID `65532` 对 `root:root` Secret 卷可读）；为控制器 `/tmp` `emptyDir` 增加 `sizeLimit: 64Mi` 防止磁盘写满 DoS。

### 4.2 最小权限原则（RBAC）
- `traintasks`：`get;list;watch;delete`（移除永不使用的 `create;update;patch`，从权限层彻底保证控制器绝不篡改用户 Spec）。
- `jobsets`：`get;list;watch;create;delete`（移除未使用的 `update;patch`）。
- `services`：`get;list;watch;create;patch;delete`（移除未使用的 `update`）。
- `config/rbac/leader_election_role.yaml`：彻底删除 `configmaps`，对齐零 `secrets`/`configmaps`/`pods/log`/`networking.k8s.io`/`trainer.kubeflow.org` 红线。
- 外部适配器 RBAC 继续受 Helm 开关条件门控，默认零暴露。

### 4.3 敏感信息脱敏加固（`pkg/naming/redact.go` + `fault_diagnosis.go`）
- **修复前缀型环境变量密钥漏脱敏缺陷**：当前正则仅匹配裸键名（如 `TOKEN=...`），会漏过 `HF_TOKEN=...`、`WANDB_API_KEY=...`、`AWS_SECRET_ACCESS_KEY=...`、`OPENAI_API_KEY=...`、`DB_PASSWORD=...` 等高频训练凭据。扩展键名规则支持 `[A-Za-z0-9_.-]*[_-]` 前缀。
- **扩展 URI 凭据与云 Token 覆盖**：URI 协议头泛化为 `[a-z][a-z0-9+.-]*://user:pass@host`；补齐 Google API Key（`AIza...`）、Slack Token（`xox...`）等常见模式。
- **先脱敏后截断**：调整 `fault_diagnosis.go` 与 `nodehealth/sink.go` 顺序，先对原始诊断串执行 `RedactSecrets` 再做 UTF-8 安全尾部截断，杜绝截断切碎 PEM/Bearer 头尾导致的局部明文泄露。

### 4.4 输入校验与并发竞态防护
- **单源校验与 CEL 1:1 收口**：补全 `pkg/validation/` 全部数值、枚举、DNS-1123、items key/mode 及控制字符校验，并同步 `ModelMountSpec` CEL 禁止 `/proc`/`/sys`/`/dev`。
- **并发竞态与乐观锁安全**：
  - 保留 `Status().Patch(..., MergeFromWithOptimisticLock{})` + 延迟提交 `roundMetricDelta` 模式，保证状态写入冲突时指标与事件严格精确一次（Exactly-Once）。
  - 所有新增缓存/索引（`workspace.Resolver`、`metrics.Store`）全程通过 `go test -race` 严格验证零数据竞争、零无界内存增长。
  - 优雅退出与 `kubectl-training` 补丁并发安全覆盖至单元测试与 E2E 故障注入套件。

---

## 5. Phase 2–5 执行路线图

- **Phase 2（深度审查与重构落地）**：按上述清单实施清理、性能重构、状态机修复、安全加固、CRD/RBAC 重生成与文档同步，通过 `make manifests generate fmt vet`、`make lint`、`go test -race ./...`、`make helm-lint`、`make test-contract`。
- **Phase 3（全场景 E2E 与故障注入体系）**：扩展 `test/e2e/` 自动化测试套件，新增覆盖：
  - 运行中依赖失联/删除免疫（`InstanceType`/`ModelCache` 删除后运行中任务仍正常收敛与强制 `MaxRuntimeSeconds`）；
  - 瞬态 API 删对象故障注入与孤儿 JobSet/Service/CR 自愈回收；
  - `Evicted`/`NodeShutdown` 快速 JobSet 失败精准预算归类（不误扣 `maxRestarts`）；
  - `DebugHolding` 受 `MaxRuntimeSeconds` 封顶约束；
  - 带前缀密钥（`HF_TOKEN`/`AWS_SECRET_ACCESS_KEY`）在 `LastFailureSummary` 与 `NodeReport` 中完整脱敏；
  - `StartedRound` 冲突丢失自愈与无假抢占；
  - `kubectl-training` 多角色默认定位与并发 `exclude-node`；
  - 运行全量 `make test-e2e-suite` 与优化后 Benchmark 对比。
- **Phase 4（开发集群验证与 PR 闭环）**：构建镜像并部署至 `bz1-dev1`，验证 Metrics Service + ServiceMonitor 采集、全量核心场景与 `verify.sh`，提交清晰 Commit，发起 PR 待全部 CI 绿灯后合并至 `main`。
- **Phase 5（正式版本 `v0.9.0` 发布与全量终验）**：基于最新 `main` 生成 Changelog，打 `v0.9.0` 标签触发发布流水线（多架构镜像 + OCI Chart），将 `bz1-dev1` 升级至正式版 `v0.9.0`，逐项实测所有核心功能并输出《发布与核心功能验收报告》。
