# CRD 参考与使用指南

## 使用指南

### 1. PyTorch 分布式任务（单角色，开箱即用 `torchrun`）

单角色任务自动注入 `PET_NNODES`、`PET_NODE_RANK`、`PET_MASTER_ADDR`、`PET_MASTER_PORT`、`PET_NPROC_PER_NODE` 与 `NNODES`/`NODE_RANK`/`MASTER_ADDR`/`MASTER_PORT`，可直接运行 `torchrun`：

```yaml
apiVersion: training.scclabs.dev/v1alpha1
kind: TrainTask
metadata:
  name: pytorch-ddp
  namespace: training-demo
spec:
  image: pytorch/pytorch:2.4.0-cuda12.4-cudnn9-runtime
  command:
    - |
      torchrun \
        --nnodes="${PET_NNODES}" \
        --nproc_per_node="${PET_NPROC_PER_NODE}" \
        --node_rank="${PET_NODE_RANK}" \
        --master_addr="${PET_MASTER_ADDR}" \
        --master_port="${PET_MASTER_PORT}" \
        train.py
  workers: 2
  resources:
    gpusPerWorker: 8
    cpu: "64"
    memory: 512Gi
```

### 2. Ray 多角色异构任务（Head + Worker + Leader 完成 + TensorBoard Sidecar）

通过 `spec.roles[]` + `completionPolicy: Leader` 编排 Ray 集群，头节点退出 0 后整个任务完成并自动回收 Worker 与原生 Sidecar：

```yaml
apiVersion: training.scclabs.dev/v1alpha1
kind: TrainTask
metadata:
  name: rlhf-ray
  namespace: training-demo
spec:
  completionPolicy: Leader
  image: rayproject/ray:2.40.0-py311-gpu
  roles:
    - name: head
      replicas: 1
      command:
        - |
          ray start --head --port=6379 --dashboard-host=0.0.0.0 --dashboard-port=8265
          python run_rlhf.py
      resources: {gpusPerWorker: 0, cpu: "8", memory: 32Gi}
      ports:
        - name: dashboard
          containerPort: 8265
          expose: true
    - name: worker
      replicas: 2
      command:
        - ray start --address="${LEADER_ADDR}:6379" --block
      instanceTypeRef: gpu-5090-8x
  volumes:
    - name: logs
      mountPath: /logs
      persistentVolumeClaim:
        claimName: train-logs-pvc
  sidecars:
    - name: tensorboard
      image: tensorflow/tensorflow:2.16.1
      command: ["tensorboard --logdir=/logs --bind_all --port=6006"]
      leaderOnly: true
      ports:
        - name: tb
          containerPort: 6006
          expose: true
```

访问暴露的 Dashboard / TensorBoard 服务：控制器会自动创建指向 Rank-0 的 ClusterIP Service 并将地址写入 `status.endpoints[]`，可直接通过 `kubectl -n training-demo port-forward svc/<service-name> 6006:6006` 或集群网关访问。

### 3. MPI 多机任务（Launcher + Worker 或原生 `sshd` Sidecar）

利用 `JOBSET_DNS_SUBDOMAIN` 与 JobSet Headless DNS，可在 `spec.roles[]` 中通过原生 Sidecar（或在 worker 主命令）托管 `sshd`，并用同命名空间 Secret 挂载免密 SSH 密钥：

```yaml
apiVersion: training.scclabs.dev/v1alpha1
kind: TrainTask
metadata:
  name: mpi-allreduce
  namespace: training-demo
spec:
  completionPolicy: Leader
  image: example/mpi-nccl:latest
  volumes:
    - name: ssh-keys
      mountPath: /etc/ssh-keys
      secret:
        secretName: mpi-ssh-key   # 自动以 0400 只读挂载
  roles:
    - name: launcher
      replicas: 1
      command:
        - |
          HOSTS=$(seq 0 $((WORKER_REPLICAS - 1)) | awk -v sub="${JOBSET_DNS_SUBDOMAIN}" '{printf "%s-worker-0-%d.%s:8\n", sub, $1, sub}' | paste -sd,)
          mpirun -np $((WORKER_REPLICAS * 8)) -H "${HOSTS}" ./allreduce
      resources: {gpusPerWorker: 0, cpu: "4", memory: 8Gi}
    - name: worker
      replicas: 2
      command:
        - /usr/sbin/sshd -D -p 2222 -h /etc/ssh-keys/host_key
      resources: {gpusPerWorker: 8, cpu: "64", memory: 512Gi}
```

### 4. 统一卷挂载（DevBox 风格 `spec.volumes[]`）与模型缓存

`spec.volumes[]` 与 `DevBox` 卷定义保持一致，每项必须且仅能指定 `persistentVolumeClaim`、`secret`、`configMap`、`emptyDir` 之一：

```yaml
spec:
  volumes:
    - name: project-data
      mountPath: /data
      persistentVolumeClaim:
        claimName: project-data-pvc
    - name: train-config
      mountPath: /etc/train
      configMap:
        name: train-hyperparams
    - name: api-creds
      mountPath: /etc/creds
      secret:
        secretName: training-creds      # 控制器不读取 Secret，默认 0400 只读挂载
    - name: local-scratch
      mountPath: /scratch
      emptyDir:
        sizeLimit: 50Gi
  checkpoint:
    dir: /data/checkpoints              # 必须位于可写 persistentVolumeClaim 挂载路径下
    preStopCommand: "kill -USR1 1 && sleep 10"
  modelMounts:
    - modelCache: qwen2-bf16-cache      # 可选 ModelHub SPI（--enable-modelhub-integration=true）
      mountPath: /models/qwen2
```

### 5. 失败保留现场与 Spot 算力

```yaml
spec:
  capacityType: Spot                    # 映射 Spot 优先级、Spot 容忍污点与 capacity-type 标签
  debug:
    retainOnFailureSeconds: 1800        # 非 0 退出后保持容器存活 30m 供 kubectl exec 排查
```

### 平台保留环境变量

以下变量由平台自动注入，禁止在 `spec.env` 中覆盖：`TASK_ID`、`RUN_ID`、`RESTART_COUNT`、`NNODES`、`NODE_RANK`、`MASTER_ADDR`、`MASTER_PORT`、`JOBSET_DNS_SUBDOMAIN`、`CHECKPOINT_DIR`、`ROLE_NAME`、`ROLE_INDEX`、`ROLE_REPLICAS`、`ROLE_LEADER_ADDR`、`TOTAL_WORKERS`、`LEADER_ADDR` 及 `PET_*`。

> 多角色拓扑下：`MASTER_ADDR` / `PET_MASTER_ADDR` / `LEADER_ADDR` 指向首个角色（`roles[0]`）的 rank-0（适用于 Ray Head / MPI Launcher）；若需要在某个多副本角色内部独立启动 `torchrun`，请使用该角色自身的 `ROLE_LEADER_ADDR`、`ROLE_REPLICAS` 与 `ROLE_INDEX`。角色名禁止与保留变量前缀碰撞（`role`、`pet`、`pet-*`）。

可由用户在 `spec.env` 覆盖的默认协调变量：`TORCH_NCCL_ASYNC_ERROR_HANDLING=1`（AMD/Ascend 自动切换对应变量）及多角色 `<ROLE>_HOST` / `<ROLE>_REPLICAS`。

## CRD 字段参考

### `TrainTask` (`training.scclabs.dev/v1alpha1`, Namespaced, shortName: `tt`)

**`spec` 主要字段**：

| 字段 | 类型 | 默认 | 约束 / 说明 |
| --- | --- | --- | --- |
| `completionPolicy` | enum | `All` | `All`（所有角色退出 0）或 `Leader`（首个角色退出 0 即成功）；亦可通过 `roles[].completionRequired` 指定任意成功角色子集（与 `Leader` 互斥） |
| `capacityType` | enum | `Guaranteed` | `Guaranteed` / `Spot`，用于 Kueue 优先级、Spot 容忍与标签标注 |
| `image` | string | 单角色必填 | 默认容器镜像；多角色时可由每个 `role` 单独覆盖 |
| `command` / `script` | []string / string | 单角色二选一 | 两者互斥；`command` 元素按换行拼接经 POSIX shell 执行（非 K8s argv，多行脚本推荐 `script`）；多角色时可按 `role` 覆盖 |
| `imagePullPolicy` | enum | — | `Always` / `IfNotPresent` / `Never`（同 `runID` 内冻结） |
| `podAnnotations` | map[string]string | — | 自定义 worker Pod 注解（最多 32 项，禁止 `kueue.x-k8s.io/` 与 `training.scclabs.dev/` 保留前缀，同 `runID` 内冻结） |
| `workers` | *int32 | `1`（渲染默认） | `1–256`（单角色静态规模，配置 `roles` 时禁止设置） |
| `roles` | []RoleSpec | — | 最多 8 个异构角色（支持 `script`、`workingDir`、`envFrom`、`completionRequired`、独立 `resources`/`instanceTypeRef`/`ports`） |
| `resources` | WorkerResources | 渲染默认 `{gpusPerWorker:1, cpu:"8", memory:"32Gi"}` | 每 worker 算力（`resource.Quantity` 类型，支持数值/语义等价比对，未填项不向 `spec` 写假默认值；`ephemeralStorage` 可覆盖机型默认） |
| `gpuType` / `instanceTypeRef` | string | — | 节点 GPU 标签筛选或集群级 `InstanceType` 只读展开（关闭 `--enable-workspace-integration` 时 Webhook 直接拒绝） |
| `ports` | []ContainerPortSpec | — | 最多 16 个端口（多角色时改写至 `roles[].ports`）；支持 `appProtocol`（写入 `ServicePort.appProtocol` 与 endpoint scheme）及 `exposeTarget`（`Leader` 默认或 `All` 全副本负载均衡） |
| `volumes` | []TrainTaskVolume | — | 与 DevBox 一致的统一卷列表（最多 32 项，每项一选一 `persistentVolumeClaim`/`secret`/`configMap`/`emptyDir`，禁止重复 `mountPath` 与内核保留路径，支持合法嵌套子挂载） |
| `modelMounts` | []ModelMountSpec | — | 可选 `ModelCache` 只读挂载（关闭 `--enable-modelhub-integration` 时 Webhook 直接拒绝） |
| `initContainers` / `sidecars` | []InitContainerSpec / []SidecarSpec | — | 最多各 4 个；`sidecars` 为 K8s 原生 Sidecar（`restartPolicy=Always`），`cpu`/`memory` 为 `resource.Quantity`，支持 `leaderOnly` 或 `roles[]` 定向绑定 |
| `debug` | *DebugSpec | — | `{retainOnFailureSeconds, releaseToken, release}`，失败保留现场；推荐边沿触发 `releaseToken` 提前释放单轮（兼容旧 `release`，同 `runID` 内可变） |
| `topology` | *TopologySpec | — | `{required\|preferred}`（Kueue TAS / `podAffinity`） |
| `checkpoint` | *CheckpointSpec | — | `{dir, preStopCommand}`，注入 `CHECKPOINT_DIR` 并默认提升宽限期至 `120s` |
| `rdma` | *bool | 继承 | 单一优先级：`spec.rdma` > `InstanceType.rdma` > 独立多机 ≥8 卡自动开启 |
| `faultTolerance` | FaultTolerance | — | 指针语义保留显式 `0`/`false`：`autoRestart`(true)、`maxRestarts`(10)、`maxPreemptions`(40)、`maxNodeFailures`(20)、`queueTimeoutSeconds`(86400，`0` 不限时)、`maxRuntimeSeconds`(604800，`0` 不限时) |
| `excludedNodes` | []string | — | 声明式人工排除节点（`+listType=set`，同 `runID` 内可变）；命中活跃 worker 时上报 `NodeReport(source=user)` 并重排 |
| `resumeToken` | string | — | 声明式从终态继续运行（同 `runID` 内可变），保留累计控制面计时并重置预算 |
| `suspend` | bool | `false` | 暂停/恢复任务（暂停不写 `completionTime`，不受 `deleteFinishedTasksAfterSeconds` GC 误删） |
| `runID` | int32 | `1` | `>= 1`，单调不减；递增时解锁全部冻结字段并重新开跑 |

**`status` 关键字段（O(1) 常数空间）**：`phase`（含 `DebugHolding`）、`startingStep`、`message`、`reason`、`runID`、`round`、`startedRound`、`resolvedTotalGPUs`、`workerSummary`（`{total, pending, running, ready, succeeded, failed}`）、`restartCount`、`preemptionCount`、`nodeFailureCount`、`lastFailureSummary`、`excludedNodes`、`observedResumeToken`、`observedDebugReleaseToken`、`debugHoldUntil`、`endpoints[]`、`meteredSeconds`（控制面累计运行秒数，用于 `maxRuntimeSeconds`）、`instanceType`、`resources`（单角色）、`roles[]`（多角色有界 `<=8` 规格摘要）、`modelMounts[]`、`conditions[]`（`Admitted`、`WorkersReady`、`Stopped`、`DebugHolding`、`SpecValid`、`InstanceTypeReady`、`ModelMountsReady`）。

## v0.8.x → v0.9.0 迁移指南

- **执行内核收敛为纯原生 `JobSet`**：不再依赖 Kubeflow Trainer v2，Kueue 仅需启用 `jobset.x-k8s.io/jobset`。
- **卷模型统一为 `spec.volumes[]`**：原 `sharedStorage`、`configMounts`、`scratchMounts`、`datasetMounts` 统一迁移至 DevBox 风格的 `spec.volumes[]`（`persistentVolumeClaim`/`configMap`/`secret`/`emptyDir`）；`modelMounts` 保持不变。
- **状态瘦身与计量解耦**：移除 `status.segments[]`、`status.workers[]`、`status.meteredGPUSeconds` 与任务级计量指标；Pod 实时列表请使用 `kubectl get pods -l training.scclabs.dev/task=<name>`，详细 GPU/存储账单交由外部 `metering` 组件采集。
- **精简非核心 Spec 与运维开关**：移除 `spec.framework`、`spec.elastic`、`spec.preflightCheck`、`spec.faultTolerance.stallDetection` 及控制器侧 `--execution-backend`、`--enable-task-network-policy`、`--prometheus-*`、`--shard-*` 等冗余参数。
