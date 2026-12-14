# TrainJob 快速入门

本文提供最短路径：**安装 → CPU 冒烟 → 多角色与调试特性 → 声明式运维与排障**。字段全表见 [crd.md](crd.md)，运维细节见 [operations.md](operations.md)。

## 1. 安装前确认

```bash
# 必须存在：Kubeflow Trainer v2 与 JobSet
kubectl get crd -o name | grep -E 'trainer.kubeflow.org|jobset.x-k8s.io'

# 可选：Kueue（成组排队）与 cert-manager（Webhook TLS）
kubectl get crd -o name | grep -E 'kueue.x-k8s.io|certificates.cert-manager.io'
```

## 2. 安装

```bash
# 存在 cert-manager 与 selfsigned-cluster-issuer：
helm upgrade --install trainjob oci://ghcr.io/scclabs/charts/trainjob \
  -n trainjob-system --create-namespace

# 无 cert-manager 时（字段冻结仍由 CRD CEL 兜底）：
helm upgrade --install trainjob oci://ghcr.io/scclabs/charts/trainjob \
  -n trainjob-system --create-namespace \
  --set webhook.enabled=false
```

验证安装：

```bash
kubectl -n trainjob-system rollout status deploy/trainjob
kubectl -n trainjob-system get lease trainjob.scclabs.dev
kubectl get crd traintasks.trainjob.scclabs.dev traintaskgroups.trainjob.scclabs.dev
```

## 3. 第一个任务：CPU 冒烟

```bash
kubectl get ns trainjob-demo >/dev/null 2>&1 || kubectl create ns trainjob-demo
kubectl -n trainjob-demo apply -f examples/verification/01-basic.yaml
kubectl -n trainjob-demo get traintasks -w
```

预期：`Starting → Running → Succeeded`，两个 worker 分别打印 `node_rank=0` 与 `node_rank=1`，`status.meteredSeconds > 0`。

## 4. 进阶特性实战

- **多角色 Ray/RLHF**：在 `spec.roles[]` 中定义 `head`（0 GPU）与 `worker`（N GPU），设 `framework: Ray` 与 `completionPolicy: Leader`，头节点退出 0 后整个任务即成功并回收工作节点。
- **失败保留现场**：设置 `spec.debug.retainOnFailureSeconds: 600`，命令异常退出后容器停留在 `DebugHolding`，可直接 `kubectl exec` 排查，完毕后执行 `kubectl trainjob release-debug <name>` 提前释放。
- **端口暴露与原生 Sidecar**：在 `spec.ports[]` 或 `spec.sidecars[].ports[]` 设 `expose: true`，控制器自动创建 ClusterIP Service 并将地址写入 `status.endpoints[]`。
- **启动前预检与弹性缩容**：开启 `spec.preflightCheck.enabled: true` 在开跑前验证存储/GPU/RDMA；开启 `spec.elastic: {minWorkers: 2, maxWorkers: 4}` 在节点故障时自动缩容续跑。

## 5. 声明式干预

```bash
# 暂停 / 恢复
kubectl -n trainjob-demo patch traintask verify-basic --type=merge -p '{"spec":{"suspend":true}}'
kubectl -n trainjob-demo patch traintask verify-basic --type=merge -p '{"spec":{"suspend":false}}'

# 从终态继续（保留 runID 与计量）
kubectl -n trainjob-demo patch traintask verify-basic --type=merge -p "{\"spec\":{\"resumeToken\":\"r-$(date +%s)\"}}"

# 重跑（递增 runID）
kubectl -n trainjob-demo patch traintask verify-basic --type=merge -p '{"spec":{"runID":2}}'
```

## 6. 端到端验收与清理

```bash
KUBECONFIG=/path/to/kubeconfig make test-e2e
```

清理：

```bash
kubectl -n trainjob-demo delete traintask --all
helm uninstall trainjob -n trainjob-system
```
