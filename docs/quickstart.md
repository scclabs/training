# Training 快速入门

本文提供最短路径：**安装 → CPU 冒烟 → 多角色与可组合机制 → 声明式运维与排障**。字段全表见 [crd.md](crd.md)，部署 Overlay 见 [deployment.md](deployment.md)，运维细节见 [operations.md](operations.md)。

## 1. 安装前确认

```bash
# 唯一必需前提：JobSet
kubectl get crd -o name | grep 'jobset.x-k8s.io'

# 可选：Kueue（成组排队，启用 jobset.x-k8s.io/jobset）与 cert-manager（生产 Webhook TLS）
kubectl get crd -o name | grep -E 'kueue.x-k8s.io|certificates.cert-manager.io'
```

## 2. 安装

```bash
# 独立开箱安装（零外部依赖，仅需 JobSet）：
helm upgrade --install training oci://ghcr.io/scclabs/charts/training \
  -n training-system --create-namespace

# 生产环境（2 副本 HA + cert-manager Fail-closed Webhook + TLS Metrics）：
helm upgrade --install training oci://ghcr.io/scclabs/charts/training \
  -n training-system --create-namespace \
  -f charts/training/values-production.yaml
```

验证安装：

```bash
kubectl -n training-system rollout status deploy/training
kubectl get crd traintasks.training.scclabs.dev
```

## 3. 第一个任务：CPU 冒烟

```bash
kubectl get ns training-demo >/dev/null 2>&1 || kubectl create ns training-demo
kubectl -n training-demo apply -f examples/verification/01-basic.yaml
kubectl -n training-demo get traintasks -w
```

预期：`Starting → Running → Succeeded`，两个 worker 分别打印 `node_rank=0` 与 `node_rank=1`，`status.meteredSeconds > 0`。

## 4. 进阶特性实战

- **多角色拓扑与完成策略**：在 `spec.roles[]` 中定义任意异构角色，配合 `spec.successPolicy`（`operator: All|Any`、`targetRoles`）控制完成条件（示例见 [`examples/verification/07-multirole-sidecar-endpoints.yaml`](../examples/verification/07-multirole-sidecar-endpoints.yaml) 与 [crd.md](crd.md)）。
- **可组合通用机制**：组合原生 `command`/`args`、`dependsOn`（`Ready|Complete`）、`readyCheck`（`startupProbe`）、零 ConfigMap `hostfile`、内置纯 Go `ssh`/`sshd`（自动生成一次性密钥，业务镜像无需预装 OpenSSH）、`restartPolicy: Pod` 与 `fastFailExitCodes`（示例见 [`examples/verification/12-composable-mechanisms.yaml`](../examples/verification/12-composable-mechanisms.yaml) 与 [`examples/verification/13-builtin-ssh.yaml`](../examples/verification/13-builtin-ssh.yaml)）。
- **失败保留现场**：设置 `spec.debug.retainOnFailureSeconds: 600`，命令异常退出后容器停留在 `DebugHolding`，可直接 `kubectl exec` 排查，完毕后执行 `kubectl training release-debug <name>` 提前释放。
- **端口暴露与原生 Sidecar（如 TensorBoard）**：在 `roles[].ports[]` 或 `spec.sidecars[].ports[]` 设 `expose: true`，控制器自动创建 ClusterIP Service 并将地址写入 `status.endpoints[]`。

## 5. 声明式干预

```bash
# 暂停 / 恢复
kubectl -n training-demo patch traintask verify-basic --type=merge -p '{"spec":{"suspend":true}}'
kubectl -n training-demo patch traintask verify-basic --type=merge -p '{"spec":{"suspend":false}}'

# 从终态继续（保留 runID）
kubectl -n training-demo patch traintask verify-basic --type=merge -p "{\"spec\":{\"resumeToken\":\"r-$(date +%s)\"}}"

# 重跑（递增 runID）
kubectl -n training-demo patch traintask verify-basic --type=merge -p '{"spec":{"runID":2}}'
```

## 6. 端到端验收与清理

```bash
KUBECONFIG=/path/to/kubeconfig make test-e2e
```

清理：

```bash
kubectl -n training-demo delete traintask --all
helm uninstall training -n training-system
```
