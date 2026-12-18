# 开发、测试与发布

## 目录结构

```text
cmd/{main,config,cache}.go            training 控制器入口、YAML/CLI 配置加载与缓存裁剪（TrainTask + Webhook + Metrics）
cmd/kubectl-training/                 零外部耦合声明式 CLI 插件（list / stop / continue / rerun / report-worker / release-debug / logs）
api/v1alpha1/                         TrainTask（traintask_spec.go / traintask_status.go / traintask_types.go）Schema 与 CEL 校验
internal/core/                        零外部依赖故障上报 SPI 接口（FaultSink / SuspectedNodeEvent）
internal/adapters/nodehealth/         唯一可选外部生态适配器（NodeReport 脱敏上报，默认关闭）
internal/controller/                  模块化调谐器（reconcile / backend / lifecycle / observe / node_health / fault_diagnosis / cleanup / metering / indexes / delta / queries）
internal/render/                      模块化原生 JobSet 渲染引擎（types / runtime / pod / discovery / debug / mounts / scheduling / network）
internal/webhook/v1alpha1/            TrainTask 准入校验（复用 pkg/validation）
internal/metrics/                     精确 int64 O(1) 锁外发送与节点去重计数 Prometheus MetricsStore
pkg/{naming,validation}/              共享命名截断、凭据脱敏与模块化单源校验引擎
charts/training/                      Helm Chart（独立开箱默认 values.yaml + values-production.yaml / values-workspace.yaml overlay）
```

研发红线与自动生成文件规范见 [`AGENTS.md`](../AGENTS.md)。

## 常用校验命令

```bash
make manifests generate fmt vet  # 生成 CRD/RBAC（含 sync-helm-crd/rbac）与 DeepCopy
go test -race ./...              # 单元测试（含并发竞态检测）
make test-contract               # envtest 契约测试（真实 apiserver + JobSet / NodeReport CRD）
make test-e2e-suite              # envtest 全栈自动化 E2E（真实 manager + kubectl-training + Webhook + 故障注入）
make lint                        # golangci-lint（若本机 Go 高于 go.mod，用 GOTOOLCHAIN=go1.27.0 bin/golangci-lint run）
make helm-lint                   # 校验并渲染 charts/training
make build                       # 编译 bin/manager
make test-e2e                    # 针对 KUBECONFIG 集群跑 examples/verification 验收
```

## 发布

推送 `v<major>.<minor>.<patch>` 标签（或在 `main` 分支手动触发并传入 `version`）将运行 [`.github/workflows/release.yml`](../.github/workflows/release.yml)，构建并推送：

- 多架构镜像：`ghcr.io/scclabs/training:<version>`（及 `:latest`）
- OCI Helm Chart：`oci://ghcr.io/scclabs/charts/training:<version>`
