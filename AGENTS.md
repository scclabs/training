# training — Agent 研发红线

完整架构、CRD 参考、部署配置与开发指南见 [README.md](./README.md) 与 [docs/](./docs/)。本文件仅列出必须遵守的红线与常用校验命令。

## 核心规则

- **严禁手工修改自动生成文件**：`config/crd/bases/*.yaml`、`config/rbac/role.yaml`、`charts/training/templates/crd.yaml`、`charts/training/templates/rbac.yaml`、`**/zz_generated.*.go`。修改 `*_types.go` 或 RBAC 标记后执行 `make manifests generate`（自动同步 Helm CRD 与按开关条件包裹的 RBAC）。
- **纯原生 JobSet 内核与 SPI 解耦边界**：控制器直接编排 `sigs.k8s.io/jobset`（`jobset.x-k8s.io/v1alpha2`），严禁重新引入 Kubeflow Trainer 依赖；核心包（`internal/core`、`internal/render`、`internal/controller`、`pkg/*`）严禁硬编码外部项目 GVK/CRD；所有外部生态适配（`workspace.scclabs.dev`、`modelhub.scclabs.dev`、`nodehealth.scclabs.dev`）严格收敛在 `internal/adapters/*` 并实现 `internal/core` SPI 接口，且默认全部关闭（opt-in）。严禁内嵌 Web UI、严禁请求 `secrets`/`configmaps`/`pods/log`/`networking.k8s.io` 权限、严禁在控制器内做外部计费/通知 HTTP 推送或直接查询 Prometheus。
- **单源校验与 Webhook 安全**：所有 `TrainTask` 校验逻辑收敛在 `pkg/validation/`（Webhook 与 Controller 纵深防御共用）；`config/default/kustomization.yaml` 默认注释 webhook 段落，Helm Chart 默认 `webhook.failurePolicy: Fail` 并排除 `kube-system` 与自身命名空间，无 cert-manager 时设 `webhook.enabled=false`。
- **Kueue `suspend` 语义**：Kueue 准入 Webhook 将初始 `JobSet.spec.suspend` 置为 `true` 时，`TrainTask` 必须保持或转换至 `PhaseQueued`，严禁误判为 `ReasonPreempted`。
- **队列选择与标签透传**：`render.QueueName` 读取 `metadata.labels["kueue.x-k8s.io/queue-name"]`，未设时回退 `--default-queue-name`；标签值 `"none"` 显式跳过队列；非 Kueue 标签仅按 `--passthrough-label-prefixes` 白名单透传（无平台硬编码）。
- **单一声明式生命周期控制与 O(1) 状态**：全部生命周期动作通过 `spec.suspend`、`spec.resumeToken`、`spec.runID`、`spec.excludedNodes` 与 `spec.debug.release` 声明式控制，禁止引入命令式字符串拼接注解；`TrainTaskStatus` 严禁写入随规模或轮次无限增长的列表（如每 Pod 列表或历史计费明细段，详细计量由外部 `metering` 组件独立采集）。
- **可选适配器契约**：
  - `internal/adapters/workspace`（`--enable-workspace-integration=true`）：只读展开集群级 `InstanceType`（仅写内存副本并回写 `status.instanceType`，绝不改写用户 spec）；RDMA 遵循单轨优先级 `spec.rdma` > `Flavor.rdma` > 独立任务自动规则。新增 `TrainTaskSpec` 字段必须同步更新 `pkg/validation.FrozenSpecFields`/`MutableSpecFields` 与 CRD CEL（由 `test/contract/consistency_test.go` 反射门禁强校验）。
  - `internal/adapters/modelhub`（`--enable-modelhub-integration=true`）：解析 `ModelCache` 的 `status.mountSpec`（仅在 `status.phase == Ready` 后回退 `spec.sharedFilesystem.pvcName`）为内存只读 `spec.volumes[]` 挂载，跨命名空间须经白名单，路径冲突显式拒绝。
  - `internal/adapters/nodehealth`（`--enable-node-reporting=true`）：通过 `unstructured` 按需提交 `nodehealth.scclabs.dev/v1alpha1` `NodeReport`（强制 `naming.RedactSecrets` 脱敏），契约测试通过 `make sync-nodehealth-crd` 同步 Schema。
- **日志规范**：首字母大写、结尾不加句号、明确指明对象类型、键值对成对平衡。

## 提交前校验

```bash
make manifests generate fmt vet
make lint          # 若本机 Go 版本高于 go.mod，使用 GOTOOLCHAIN=go1.27.0 bin/golangci-lint run
go test -race ./...
make helm-lint     # 校验并渲染 charts/training
make test-contract # envtest 契约测试（真实 apiserver + JobSet / Workspace / NodeReport CRD）
```
