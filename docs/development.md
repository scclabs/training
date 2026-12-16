# 开发、测试与发布

## 目录结构

```text
cmd/{main,config,cache}.go            training 控制器入口、YAML/CLI 配置加载与缓存裁剪（TrainTask + TrainTaskGroup + TelemetryProber + Webhook + Metrics）
cmd/kubectl-training/                 零外部耦合声明式 CLI 插件（含 from-pod / release-debug / report-worker --role / logs）
api/v1alpha1/                         TrainTask（traintask_spec.go / traintask_status.go / traintask_types.go）、TrainTaskGroup Schema 与 CEL 校验
internal/core/                        零外部依赖 SPI 抽象接口（FlavorResolver / ModelMountResolver / FaultSink）
internal/adapters/{workspace,modelhub,nodehealth}/  可选外部生态适配器（默认全部关闭）
internal/controller/                  模块化调谐器（reconcile / backend / lifecycle / observe / node_health / fault_diagnosis / adapters_bridge / cleanup / prometheus_reader / stall_tracker / telemetry_prober / metering / indexes / delta / queries）与 TrainTaskGroup 控制器
internal/render/                      模块化渲染引擎（types / runtime / pod / preflight_debug / mounts / scheduling / network）
internal/webhook/v1alpha1/            TrainTask 与 TrainTaskGroup 准入校验（复用 pkg/validation）
internal/metrics/                     精确 int64 O(1) 锁外发送增量 Prometheus MetricsStore（含分片过滤与分档计量）
pkg/{naming,validation,batch}/        共享命名截断、凭据脱敏、模块化单源校验引擎与惰性批量成员展开
charts/training/                      Helm Chart（条件最小权限 RBAC、Fail 策略 Webhook、可选 PDB 与 extraVolumes）
```

研发红线与自动生成文件规范见 [`AGENTS.md`](../AGENTS.md)。

## 常用校验命令

```bash
make manifests generate fmt vet  # 生成 CRD/RBAC（含 sync-helm-crd/rbac）与 DeepCopy
go test -race ./...              # 单元测试（含并发竞态检测）
make test-contract               # envtest 契约测试（真实 apiserver + Trainer/Workspace/NodeReport CRD）
make lint                        # golangci-lint（若本机 Go 高于 go.mod，用 GOTOOLCHAIN=go1.27.0 bin/golangci-lint run）
make helm-lint                   # 校验并渲染 charts/training
make build                       # 编译 bin/manager
make test-e2e                    # 针对 KUBECONFIG 集群跑 examples/verification 验收
```

## 发布

推送 `v<major>.<minor>.<patch>` 标签（或在 `main` 分支手动触发并传入 `version`）将运行 [`.github/workflows/release.yml`](../.github/workflows/release.yml)，构建并推送：

- 多架构镜像：`ghcr.io/scclabs/training:<version>`（及 `:latest`）
- OCI Helm Chart：`oci://ghcr.io/scclabs/charts/training:<version>`
