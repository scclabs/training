# 运维与排障

## 常用检查命令

```bash
kubectl -n training-system rollout status deploy/training
kubectl -n training-system logs deploy/training --tail=200
kubectl -n <ns> get traintasks -o wide
kubectl -n <ns> describe traintask <name>
kubectl -n <ns> get jobsets,jobs,pods,svc -l training.scclabs.dev/task=<name> -o wide
```

## 声明式生命周期控制与 `kubectl-training`

全部生命周期控制统一通过声明式 `spec` 字段完成（也可使用 `kubectl-training` 插件简化操作，全部写操作自带乐观锁冲突重试）：

```bash
# 停止 / 恢复（保留 runID 与控制面累计运行秒数）
kubectl -n training-demo patch traintask hello --type=merge -p '{"spec":{"suspend":true}}'
kubectl -n training-demo patch traintask hello --type=merge -p '{"spec":{"suspend":false}}'

# 从终态（Failed/Interrupted/Succeeded）继续运行（重置预算与自动排除列表，保留 runID）
kubectl -n training-demo patch traintask hello --type=merge -p "{\"spec\":{\"resumeToken\":\"resume-$(date +%s)\"}}"

# 重跑（递增 runID，清空预算/排除列表/计时，同时允许修改冻结字段）
kubectl -n training-demo patch traintask hello --type=merge -p '{"spec":{"runID":2}}'

# 人工摘除故障或慢节点（若该节点正承载活跃 worker，将发送 SuspectedNodeFault 事件并重排）
kubectl -n training-demo patch traintask hello --type=merge -p '{"spec":{"excludedNodes":["gn-01"]}}'

# 提前释放失败保留现场（DebugHolding；使用边沿触发 releaseToken 避免影响后续轮次）
kubectl -n training-demo patch traintask hello --type=merge -p "{\"spec\":{\"debug\":{\"releaseToken\":\"rel-$(date +%s)\"}}}"

# 使用 kubectl-training 插件（支持状态总览、多角色日志、-c 指定 Sidecar 容器及 Recovering 阶段自动回退上一轮日志）
kubectl training list -n training-demo
kubectl training status hello -n training-demo
kubectl training stop hello -n training-demo
kubectl training continue hello -n training-demo
kubectl training rerun hello -n training-demo
# 并发执行多次 rerun 均通过乐观锁重试成功，最后写入的 runID 生效
kubectl training exclude-node hello gn-01 -n training-demo
kubectl training report-worker hello 0 --role worker -n training-demo
kubectl training release-debug hello -n training-demo
kubectl training logs hello --role head --rank 0 -c node -f -n training-demo
```

## 常见故障速查

- **一直停在 `Queued`**：确认 `metadata.labels["kueue.x-k8s.io/queue-name"]`（或 `defaultQueueName`）指向同命名空间存在的 `LocalQueue`，Kueue 已启用 `jobset.x-k8s.io/jobset` 且 ClusterQueue 配额充足。若 `status.conditions` 显示 `Admitted=False(AdmissionRejected)`，直接检查 `status.message` 获取准入拒绝原因。
- **卡在 `Starting` / `StartupCheckFailed`**：查看 `status.startingStep`（`AllocatingResources` / `MountingStorage` / `PullingImage` / `StartingContainers` / `PreflightCheck`）、`status.lastFailureSummary` 及 Pod/JobSet 事件；若大镜像拉取或 `readyCheck` 初始化耗时超过默认 15 分钟，可在 `spec.faultTolerance.startupTimeoutSeconds` 调大上限。若下游 `batch/v1 Job` 或 Pod 创建被 `ValidatingAdmissionPolicy`/PSA 等确定性策略拒绝，控制器透出脱敏摘要并快速失败；若是瞬态配额不足（`exceeded quota`），则保持 `Starting` 等待配额释放。
- **命中 `FastFailExitCode` 直接失败**：非硬件故障退出码命中 `spec.faultTolerance.fastFailExitCodes`，属于确定性代码/配置错误，不消耗重试预算（若同时命中硬件/集合通信灰故障特征，优先归类为 `NodeFailure` 隔离节点重试）。
- **停在 `DebugHolding`**：任务配置了 `spec.debug.retainOnFailureSeconds` 且容器非 0 退出。执行 `kubectl exec -it <pod> -c node -- sh` 排查现场，完毕后运行 `kubectl training release-debug <name>` 或设置新的 `spec.debug.releaseToken` 立即释放。
- **编辑被 CEL/Webhook 拒绝**：同一 `runID` 内 worker 规格不可变，仅 `suspend`、`resumeToken`、`excludedNodes`、`debug.releaseToken`、`faultTolerance`、`ttlSecondsAfterFinished` 与 `description` 允许原地修改；如需调整镜像、命令、脚本、卷或资源，递增 `spec.runID` 即可。
