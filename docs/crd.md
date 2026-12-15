# CRD 参考与使用指南

## 使用指南

### 最小单角色任务

```yaml
apiVersion: trainjob.scclabs.dev/v1alpha1
kind: TrainTask
metadata:
  name: hello
  namespace: trainjob-demo
spec:
  image: busybox:1.36
  command: ["echo hello from ${NODE_RANK}/${NNODES}"]
  workers: 2
  resources:
    gpusPerWorker: 0
    cpu: "2"
    memory: 4Gi
```

### 多角色异构任务（Ray / RLHF + Leader 完成策略 + 端口与 Sidecar）

```yaml
apiVersion: trainjob.scclabs.dev/v1alpha1
kind: TrainTask
metadata:
  name: rlhf-posttrain
  namespace: trainjob-demo
spec:
  framework: Ray
  completionPolicy: Leader
  image: rayproject/ray:2.40.0
  roles:
    - name: head
      replicas: 1
      command: ["ray start --head --port=6379 && python run_rlhf.py"]
      resources: {gpusPerWorker: 0, cpu: "8", memory: 32Gi}
      ports:
        - name: dashboard
          containerPort: 8265
          expose: true
    - name: worker
      replicas: 2
      command: ["ray start --address=${RAY_HEAD_ADDR} --block"]
      instanceTypeRef: gpu-5090-8x
  sidecars:
    - name: tensorboard
      image: tensorflow/tensorflow:2.16.1
      command: ["tensorboard --logdir=/logs --bind_all"]
      leaderOnly: true
      ports:
        - name: tb
          containerPort: 6006
          expose: true
```

### 挂载数据、对象存储数据集与模型缓存

```yaml
spec:
  sharedStorage:
    - claimName: project-data
      mountPath: /data
  datasetMounts:
    - name: corpus
      uri: s3://ml-bucket/corpus/v1     # 通过 --dataset-csi-driver 挂载（默认只读，挂载至 /datasets/corpus）
      secretRef: s3-creds               # 仅传递给 CSI nodePublishSecretRef，控制器不读取 Secret
  modelMounts:
    - modelCache: qwen2-bf16-cache
      mountPath: /models/qwen2
```

### 预检、失败保留现场、弹性与 Spot 算力

```yaml
spec:
  capacityType: Spot                    # 映射 Spot 优先级与容忍，并在 status.segments[] 标注 Spot 计费档位
  elastic:
    minWorkers: 2
    maxWorkers: 4                       # 节点/预检/抢占失败时自动缩容至 >=2 继续训练
  preflightCheck:
    enabled: true
    timeoutSeconds: 120
  debug:
    retainOnFailureSeconds: 1800        # 失败后保持容器存活 30m 供 exec 排查
  faultTolerance:
    stallDetection:
      enabled: true
      logInactivitySeconds: 1800
      minGPUUtilizationPercent: 5       # 需控制器配置 --prometheus-url
      gpuIdleDurationSeconds: 1800
      action: Warn                      # Warn | Restart | Fail
```

### 平台保留环境变量

以下变量由平台自动注入，禁止在 `spec.env` 中覆盖：`TASK_ID`、`RUN_ID`、`RESTART_COUNT`、`NNODES`、`NODE_RANK`、`MASTER_ADDR`、`MASTER_PORT`、`CHECKPOINT_DIR`、`ROLE_NAME`、`ROLE_INDEX`、`ROLE_REPLICAS`、`TOTAL_WORKERS`、`LEADER_ADDR` 及 `PET_*`。

可由用户在 `spec.env` 覆盖的默认协调变量：`TORCH_NCCL_ASYNC_ERROR_HANDLING=1`（AMD/Ascend 自动切换对应变量）、`RAY_HEAD_ADDR`、`RAY_ROLE`、`MPI_MASTER_ADDR`、`MPI_WORLD_SIZE`、`MPI_HOSTLIST`、`RDZV_BACKEND`、`RDZV_ENDPOINT`、`MIN_WORKERS`、`MAX_WORKERS` 及多角色 `<ROLE>_HOST` / `<ROLE>_REPLICAS`。

## CRD 字段参考

### `TrainTask` (`trainjob.scclabs.dev/v1alpha1`, Namespaced)

**`spec` 主要字段**：

| 字段 | 类型 | 默认 | 约束 / 说明 |
| --- | --- | --- | --- |
| `framework` | enum | `PyTorch` | `PyTorch` / `Ray` / `MPI` / `Plain`（轻量分布式协调环境变量约定，非独立 KubeRay/MPIOperator 替代） |
| `completionPolicy` | enum | `All` | `All`（所有角色退出 0）或 `Leader`（首个角色退出 0 即成功） |
| `capacityType` | enum | `Guaranteed` | `Guaranteed` / `Spot`，用于 Kueue 优先级与 `RunSegment` 分档计量 |
| `image` / `command` | string / []string | 单角色必填 | 多角色时可作为默认值，或由每个 `role` 单独指定 |
| `imagePullPolicy` | enum | — | `Always` / `IfNotPresent` / `Never`（同 `runID` 内冻结） |
| `podAnnotations` | map[string]string | — | 自定义 worker Pod 注解（最多 32 项，禁止 `kueue.x-k8s.io/` 与 `trainjob.scclabs.dev/` 保留前缀，同 `runID` 内冻结） |
| `workers` | int32 | `1` | `1–256`（单角色静态规模） |
| `elastic` | *ElasticSpec | — | `{minWorkers, maxWorkers}`，与 `roles` 互斥；故障驱动降级缩容续跑（`continue`/`rerun` 恢复至 `maxWorkers`） |
| `roles` | []RoleSpec | — | 最多 8 个异构角色，与 `elastic` 互斥 |
| `resources` | WorkerResources | `{gpusPerWorker:1, cpu:"8", memory:"32Gi"}` | 每 worker 默认算力，可选 `ephemeralStorage`（如 `"50Gi"`），`/dev/shm` 按 `--shared-memory-ratio` 挂载 |
| `gpuType` / `instanceTypeRef` | string | — | 节点 GPU 标签筛选或集群级 `InstanceType` 只读展开 |
| `ports` | []ContainerPortSpec | — | 最多 16 个端口，`expose: true` 自动创建指向 Rank-0 的 ClusterIP Service |
| `sharedStorage` | []StorageMount | — | PVC 挂载（常规只读/读写 PVC 优先使用本字段） |
| `datasetMounts` | []DatasetMountSpec | — | CSI URI（需配置 `--dataset-csi-driver`，支持可选 `volumeAttributes` 适配不同 CSI 驱动）或兼容 PVC 数据集挂载，默认只读 |
| `modelMounts` | []ModelMountSpec | — | 可选 `ModelCache` 只读挂载（需开启 `--enable-modelhub-integration=true`） |
| `configMounts` / `scratchMounts` | []ConfigMount / []ScratchMount | — | ConfigMap/Secret 只读文件与 EmptyDir 临时盘 |
| `initContainers` / `sidecars` | []InitContainerSpec / []SidecarSpec | — | 最多各 4 个；`sidecars` 为 K8s 原生 Sidecar（`restartPolicy=Always`），支持 `leaderOnly` |
| `preflightCheck` | *PreflightCheckSpec | — | 启动前预检（GPU/RDMA/Storage/CustomCommand），失败计入 `maxNodeFailures` |
| `debug` | *DebugSpec | — | `{retainOnFailureSeconds, release}`，失败保留现场（`release` 在同 `runID` 内可变） |
| `topology` | *TopologySpec | — | `{required\|preferred}`（Kueue TAS / `podAffinity`） |
| `checkpoint` | *CheckpointSpec | — | `{dir, preStopCommand}`，注入 `CHECKPOINT_DIR` 并默认提升宽限期至 `120s` |
| `rdma` | *bool | 继承 | 单一优先级：`spec.rdma` > `InstanceType.rdma` > 独立多机 ≥8 卡自动开启 |
| `faultTolerance` | FaultTolerance | — | `autoRestart`、`maxRestarts`(10)、`maxPreemptions`(40)、`maxNodeFailures`(20)、`queueTimeoutSeconds`(86400)、`maxRuntimeSeconds`(604800)、`stallDetection`（日志 + DCGM GPU 利用率） |
| `excludedNodes` | []string | — | 声明式人工排除节点（同 `runID` 内可变）；命中活跃 worker 时上报 `NodeReport(source=user)` 并重排 |
| `resumeToken` | string | — | 声明式从终态继续运行（同 `runID` 内可变），保留累计计量并重置预算 |
| `suspend` | bool | `false` | 暂停/恢复任务 |
| `runID` | int32 | `1` | `>= 1`，单调不减；递增时解锁全部冻结字段并重新开跑 |

**`status` 关键字段**：`phase`（含 `DebugHolding`）、`startingStep`（含 `PreflightCheck`）、`message`、`reason`、`runID`、`round`、`startedRound`、`currentWorkers`、`resolvedTotalGPUs`、`workerSummary`（`{total, running, ready, failed}`）、`restartCount`、`preemptionCount`、`nodeFailureCount`、`lastFailureSummary`、`excludedNodes`、`observedResumeToken`、`debugHoldUntil`、`endpoints[]`、`segments[]`（含 `totalGPUs` 与 `capacityType`）、`meteredSeconds`、`meteredGPUSeconds`、`workers[]`（含 `role`，终态自动裁剪释放 etcd 空间）、`instanceType`、`modelMounts[]`、`conditions[]`。

### `TrainTaskGroup` (`trainjob.scclabs.dev/v1alpha1`, Namespaced)

- `spec`：`template`（`TrainTaskSpec`）、`members`（`[]{name, spec: TrainTaskSpecOverride}`，1–256 项，名称唯一、全指针无 CRD 默认值，绝不覆盖 `template`）、`maxParallelism`（`>= 1`）、`suspend`、`failurePolicy`（`{failFast, maxFailedTasks}`）。
- `status`：`phase`（`Pending` / `Running` / `Suspended` / `Succeeded` / `Failed`）、`totalTasks`、`queuedTasks`、`runningTasks`、`succeededTasks`、`failedTasks`、`conditions[]`。
