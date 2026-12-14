# 运维与排障

## 常用检查命令

```bash
kubectl -n trainjob-system rollout status deploy/trainjob
kubectl -n trainjob-system get lease trainjob.scclabs.dev
kubectl -n trainjob-system logs deploy/trainjob --tail=200
kubectl -n <ns> get traintasks -o wide
kubectl -n <ns> describe traintask <name>
kubectl -n <ns> get trainingruntimes,trainjobs,pods,svc -l trainjob.scclabs.dev/task=<name> -o wide
```

## 声明式生命周期控制与 `kubectl-trainjob`

全部生命周期控制统一通过声明式 `spec` 字段完成（也可使用 `kubectl-trainjob` 插件简化操作）：

```bash
# 停止 / 恢复（保留 runID 与累计计量）
kubectl -n trainjob-demo patch traintask hello --type=merge -p '{"spec":{"suspend":true}}'
kubectl -n trainjob-demo patch traintask hello --type=merge -p '{"spec":{"suspend":false}}'

# 从终态（Failed/Interrupted/Succeeded）继续运行（重置预算与自动排除列表，保留 runID 与计量）
kubectl -n trainjob-demo patch traintask hello --type=merge -p "{\"spec\":{\"resumeToken\":\"resume-$(date +%s)\"}}"

# 重跑（递增 runID，清空预算/排除列表/计量，同时允许修改冻结字段）
kubectl -n trainjob-demo patch traintask hello --type=merge -p '{"spec":{"runID":2}}'

# 人工摘除故障或慢节点（若该节点正承载活跃 worker，将提交 Suspected NodeReport(source=user) 并重排）
kubectl -n trainjob-demo patch traintask hello --type=merge -p '{"spec":{"excludedNodes":["gn-01"]}}'

# 提前释放失败保留现场（DebugHolding）
kubectl -n trainjob-demo patch traintask hello --type=merge -p '{"spec":{"debug":{"release":true}}}'

# 使用 kubectl-trainjob 插件（等价于上述声明式 patch，并支持日志查看与从 Workspace 生成任务）
kubectl trainjob list -n trainjob-demo
kubectl trainjob stop hello -n trainjob-demo
kubectl trainjob continue hello -n trainjob-demo
kubectl trainjob rerun hello -n trainjob-demo
kubectl trainjob report-worker hello 0 -n trainjob-demo
kubectl trainjob release-debug hello -n trainjob-demo
kubectl trainjob logs hello --role head --rank 0 -f -n trainjob-demo
kubectl trainjob from-workspace dev-llm --command "torchrun train.py" --workers 2
kubectl trainjob from-devbox gpu-jupyter-dev --command "torchrun train.py" --workers 2 -n default
```

## 常见故障速查

- **一直停在 `Queued`**：确认 `metadata.labels["kueue.x-k8s.io/queue-name"]`（或 `defaultQueueName`）指向同命名空间存在的 `LocalQueue`，Kueue 已启用 `trainer.kubeflow.org/trainjob` 且 ClusterQueue 配额充足。
- **卡在 `Starting` / `PreflightFailed` / `StartupCheckFailed`**：查看 `status.startingStep`（`AllocatingResources` / `MountingStorage` / `PullingImage` / `PreflightCheck` / `StartingContainers`）。若 `PreflightFailed`，说明 `trainjob-preflight` 预检失败，控制器已自动排除该节点并计入 `maxNodeFailures`（不消耗 `maxRestarts`）。
- **停在 `DebugHolding`**：任务配置了 `spec.debug.retainOnFailureSeconds` 且容器非 0 退出。可通过 `kubectl exec -it <pod> -- sh` 排查现场，排查完毕执行 `kubectl trainjob release-debug <name>` 或设置 `spec.debug.release=true` 立即释放。
- **`GPUUtilizationLow` / `GPUIdleDetected`**：检查 DataLoader 瓶颈或通信死锁；确认 `--prometheus-url` 可正常查询 `DCGM_FI_DEV_GPU_UTIL`。
- **弹性任务 `status.currentWorkers` 小于 `maxWorkers`**：任务在 `NodeFailure`/`PreflightFailed`/`Preempted` 后自动缩容至 `>= minWorkers` 继续训练；下次 `continue` 或 `rerun` 会恢复至 `maxWorkers`。
- **编辑被 CEL/Webhook 拒绝**：同一 `runID` 内 worker 规格不可变，仅 `suspend`、`resumeToken`、`excludedNodes`、`debug.release`、`faultTolerance`、`ttlSecondsAfterFinished` 与 `description` 允许原地修改。
