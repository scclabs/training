# 运维与排障

## 常用检查命令

```bash
kubectl -n training-system rollout status deploy/training
kubectl -n training-system get lease training.scclabs.dev
kubectl -n training-system logs deploy/training --tail=200
kubectl -n <ns> get traintasks -o wide
kubectl -n <ns> describe traintask <name>
kubectl -n <ns> get jobsets,jobs,pods,svc -l training.scclabs.dev/task=<name> -o wide
```

## 声明式生命周期控制与 `kubectl-training`

全部生命周期控制统一通过声明式 `spec` 字段完成（也可使用 `kubectl-training` 插件简化操作）：

```bash
# 停止 / 恢复（保留 runID 与控制面累计运行秒数）
kubectl -n training-demo patch traintask hello --type=merge -p '{"spec":{"suspend":true}}'
kubectl -n training-demo patch traintask hello --type=merge -p '{"spec":{"suspend":false}}'

# 从终态（Failed/Interrupted/Succeeded）继续运行（重置预算与自动排除列表，保留 runID）
kubectl -n training-demo patch traintask hello --type=merge -p "{\"spec\":{\"resumeToken\":\"resume-$(date +%s)\"}}"

# 重跑（递增 runID，清空预算/排除列表/计时，同时允许修改冻结字段）
kubectl -n training-demo patch traintask hello --type=merge -p '{"spec":{"runID":2}}'

# 人工摘除故障或慢节点（若该节点正承载活跃 worker，将提交 Suspected NodeReport(source=user) 并重排）
kubectl -n training-demo patch traintask hello --type=merge -p '{"spec":{"excludedNodes":["gn-01"]}}'

# 提前释放失败保留现场（DebugHolding；使用边沿触发 releaseToken 避免影响后续轮次）
kubectl -n training-demo patch traintask hello --type=merge -p "{\"spec\":{\"debug\":{\"releaseToken\":\"rel-$(date +%s)\"}}}"

# 使用 kubectl-training 插件（等价于上述声明式 patch；支持乐观锁冲突重试、多角色默认定位 leader 角色与按 worker 索引上报故障节点）
kubectl training list -n training-demo
kubectl training stop hello -n training-demo
kubectl training continue hello -n training-demo
kubectl training rerun hello -n training-demo
kubectl training report-worker hello 0 --role worker -n training-demo
kubectl training release-debug hello -n training-demo
kubectl training logs hello --role head --rank 0 -f -n training-demo
```

## 常见故障速查

- **一直停在 `Queued`**：确认 `metadata.labels["kueue.x-k8s.io/queue-name"]`（或 `defaultQueueName`）指向同命名空间存在的 `LocalQueue`，Kueue 已启用 `jobset.x-k8s.io/jobset` 且 ClusterQueue 配额充足。若 `status.conditions` 显示 `Admitted=False(AdmissionRejected)`，直接检查 `status.message` 获取准入 Webhook 拒绝原因。
- **卡在 `Starting` / `StartupCheckFailed`**：查看 `status.startingStep`（`AllocatingResources` / `MountingStorage` / `PullingImage` / `StartingContainers`）、`status.lastFailureSummary` 以及对应 Pod/JobSet 事件（`kubectl -n <ns> get pods -l training.scclabs.dev/task=<name>`）。若下游 `batch/v1 Job` 或 Pod 创建被 `ValidatingAdmissionPolicy`/PSA 等确定性策略拒绝，控制器会在约 5s 内透出脱敏后的 `JobCreationFailed`/`FailedCreate` 摘要并快速失败；若是瞬态配额不足（`exceeded quota`），则在 `Starting` 阶段透出等待原因并继续等待配额释放。
- **停在 `DebugHolding`**：任务配置了 `spec.debug.retainOnFailureSeconds` 且容器非 0 退出。先通过 `kubectl -n <ns> get pods -l training.scclabs.dev/task=<name>` 找到 worker Pod，执行 `kubectl exec -it <pod> -c node -- sh` 排查现场，完毕后运行 `kubectl training release-debug <name>` 或设置新的 `spec.debug.releaseToken` 立即释放。
- **编辑被 CEL/Webhook 拒绝**：同一 `runID` 内 worker 规格不可变，仅 `suspend`、`resumeToken`、`excludedNodes`、`debug.releaseToken`/`debug.release`、`faultTolerance`、`ttlSecondsAfterFinished` 与 `description` 允许原地修改；如需调整镜像、命令、脚本、卷或资源，递增 `spec.runID` 即可。
