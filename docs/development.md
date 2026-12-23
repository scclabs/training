# 开发、测试与发布

## 目录结构

```text
cmd/{main,config,cache}.go            training 控制器入口、YAML/CLI 配置加载与双轨缓存裁剪（TrainTask + Enhancer + Webhook + Metrics）
cmd/training-runtime/                 内置零 OpenSSH 纯 Go 运行时辅助二进制（bootstrap / ssh / sshd / preflight-run / probe）
cmd/kubectl-training/                 零外部耦合声明式 CLI 插件（list / status / stop / continue / rerun / exclude-node / report-worker / release-debug / logs）
api/v1alpha1/                         TrainTask（traintask_spec.go / traintask_status.go / traintask_types.go）Schema 与 CEL 校验
internal/controller/                  TrainTask 模块化调谐器（reconcile / backend / lifecycle / observe / node_health / startup / diagnosis / cleanup / metering / indexes / delta / queries）
internal/render/                      TrainTask 原生 JobSet 渲染引擎（types / runtime / pod / discovery / debug / mounts / scheduling / network / preflight）
internal/diagnosis/                   共享故障诊断内核（灰故障正则、无锁 NodeHealthTracker、预检静默期少数派反投毒判定、SuspectedNodeFault 事件构造）
internal/inject/                      共享运行时注入内核（就地预检、内置纯 Go ssh/sshd + hostfile、自动不可变 SSH Secret、失败保留现场、JobSet FailurePolicy 规则）
internal/enhancer/                    外置开源工作负载增强轨道（JobSet/Pod Mutating+Validating Webhook、Trainer v2 SSA 更新保护、旁路诊断与端点控制器）
internal/webhook/v1alpha1/            TrainTask 准入校验（复用 pkg/validation）
internal/metrics/                     精确 int64 O(1) 无锁 RCU 快照、HA Leader 门控与有界基数 Prometheus MetricsStore
pkg/{naming,policy,validation}/       共享命名截断、凭据脱敏、框架无关 PodSpec 安全护栏与单源校验引擎
charts/training/                      Helm Chart（独立开箱默认 values.yaml + values-production.yaml / values-workspace.yaml / values-enhancer.yaml overlay）
examples/enhancer/                    Kubeflow Trainer v2 / 原生 JobSet / KubeRay / Volcano 外置增强示例
```

研发红线与自动生成文件规范见 [`AGENTS.md`](../AGENTS.md)。

## 常用校验命令

```bash
make manifests generate fmt vet  # 生成 CRD/RBAC（含 sync-helm-crd/rbac）与 DeepCopy
go test -race ./...              # 单元测试（含并发竞态检测）
make test-contract               # envtest 契约测试（真实 apiserver + JobSet CRD）
make test-e2e-suite              # envtest 全栈自动化 E2E（真实 manager + kubectl-training + Webhook + 故障注入）
make lint                        # golangci-lint（若本机 Go 高于 go.mod，用 GOTOOLCHAIN=go1.27.0 bin/golangci-lint run）
make helm-lint                   # 校验并渲染 charts/training
make build build-cli             # 编译 bin/manager 与 bin/kubectl-training
make test-e2e                    # 针对 KUBECONFIG 集群跑 examples/verification 验收
```

## 发布

推送 `v<major>.<minor>.<patch>` 标签（或在 `main` 分支手动触发并传入 `version`）将运行 [`.github/workflows/release.yml`](../.github/workflows/release.yml)，构建并推送：

- 多架构镜像：`ghcr.io/scclabs/training:<version>`（及 `:latest`）
- OCI Helm Chart：`oci://ghcr.io/scclabs/charts/training:<version>`
- 跨平台 CLI 二进制：`kubectl-training-{linux,darwin}-{amd64,arm64}` 与 `SHA256SUMS`（随 GitHub Release 发布）
