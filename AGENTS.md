# training — Agent 研发红线

完整架构、CRD 参考、部署配置与开发指南见 [README.md](./README.md) 与 [docs/](./docs/)。本文件仅列出必须遵守的红线与常用校验命令。

## 核心规则

- **严禁手工修改自动生成文件**：`config/crd/bases/*.yaml`、`config/rbac/role.yaml`、`charts/training/templates/crd.yaml`、`charts/training/templates/rbac.yaml`、`charts/training/templates/metrics-auth-rbac.yaml`、`**/zz_generated.*.go`。修改 `*_types.go` 或 RBAC 标记后执行 `make manifests generate`（自动同步 Helm CRD 与按开关条件包裹的 RBAC）。
- **纯原生 JobSet 内核、零外部平台耦合与最小权限**：控制器直接编排 `sigs.k8s.io/jobset`（`jobset.x-k8s.io/v1alpha2`），严禁重新引入 Kubeflow Trainer 依赖；严禁在任何包内重新耦合 `workspace.scclabs.dev`、`modelhub.scclabs.dev` 等外部平台 CRD/GVK（机型展开、模型卷挂载由外部 Mutating Webhook 通过 `podLabels` / `volumes[]` 透明协作）；唯一可选外部适配器 `internal/adapters/nodehealth`（`--enable-node-reporting=true`）严格通过 `internal/core.FaultSink` 接口解耦且默认关闭，故障同时始终发送标准 K8s Warning Event（`SuspectedNodeFault`）。严禁内嵌 Web UI、严禁请求 `secrets`/`configmaps`/`pods/log`/`networking.k8s.io` 权限、严禁在控制器内做外部计费/通知 HTTP 推送或直接查询 Prometheus。
- **统一角色拓扑与原生 K8s 资源/命令语义**：所有作业统一以 `spec.roles[]`（1–8 角色）表达；资源使用 Kubernetes 原生 `ResourceList`（对称渲染 Requests == Limits，Guaranteed QoS，零外部机型硬编码）；`command`/`args` 为 K8s 原生 exec argv，`script` 为非登录 POSIX shell 脚本且与 `command`/`args` 互斥；框架特定需求一律抽象为可组合通用机制（`successPolicy`、`dependsOn`、`readyCheck`、`rendezvousScope`、`restartPolicy: Round|Pod`、`hostfile`、`ssh`、`fastFailExitCodes`、`topology`、`spreadPolicy`）。
- **单源校验与独立开箱默认**：所有 `TrainTask` 校验逻辑收敛在 `pkg/validation/`（Webhook 与 Controller 纵深防御共用）；新增 `TrainTaskSpec` 字段必须同步更新 `pkg/validation.FrozenSpecFields`/`MutableSpecFields` 与 CRD CEL（由 `test/contract/consistency_test.go` 反射门禁强校验）。Helm 默认 `values.yaml` 面向零外部依赖独立安装（`replicaCount: 1`、`webhook.enabled: false`、`metrics.secure: false`、`rdmaResourceName: ""`），生产与外部 Webhook 场景分别通过 `values-production.yaml` 与 `values-workspace.yaml` overlay 叠加。
- **Kueue `suspend` 语义**：Kueue 准入 Webhook 将初始 `JobSet.spec.suspend` 置为 `true` 时，`TrainTask` 必须保持或转换至 `PhaseQueued`，严禁误判为 `ReasonPreempted`。
- **队列选择与标签透传**：`render.QueueName` 读取 `metadata.labels["kueue.x-k8s.io/queue-name"]`，未设时回退 `--default-queue-name`；标签值 `"none"` 显式跳过队列；非 Kueue 标签仅按 `--passthrough-label-prefixes` 白名单透传（无平台硬编码）。
- **单一声明式生命周期控制与 O(1) 状态**：全部生命周期动作通过 `spec.suspend`、`spec.resumeToken`、`spec.runID`、`spec.excludedNodes` 与 `spec.debug.releaseToken`（兼容 `release`）声明式控制，禁止引入命令式注解；`TrainTaskStatus` 严禁写入随规模或轮次无限增长的列表（仅保留 `workerSummary`、有界 `roles[] <= 8` 实时规格回读与 `meteredSeconds` 标量）。
- **可选适配器契约**：
  - `internal/adapters/nodehealth`（`--enable-node-reporting=true`）：通过 `unstructured` 按需提交 `nodehealth.scclabs.dev/v1alpha1` `NodeReport`（强制 `naming.RedactSecrets` 脱敏），契约测试通过 `make sync-nodehealth-crd` 同步 Schema。
- **日志规范**：首字母大写、结尾不加句号、明确指明对象类型、键值对成对平衡。

## 提交前校验

```bash
make manifests generate fmt vet
make lint          # 若本机 Go 版本高于 go.mod，使用 GOTOOLCHAIN=go1.27.0 bin/golangci-lint run
go test -race ./...
make helm-lint     # 校验并渲染 charts/training
make test-contract # envtest 契约测试（真实 apiserver + JobSet / NodeReport CRD）
make test-e2e-suite
```
