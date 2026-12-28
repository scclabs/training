# CRD 参考与使用指南

`TrainTask`（`training.scclabs.dev/v1alpha1`）采用**统一 `spec.roles[]` 拓扑 + Kubernetes 原生资源/命令语义 + 框架无关可组合机制**设计：无论单角色还是异构多角色，都使用同一套结构表达，不绑定任何外部平台 CRD 或 AI 框架。

## 使用指南

### 1. PyTorch 分布式任务（单角色，原生 `ResourceList` + `torchrun`）

单角色任务在 `spec.roles[]` 声明 1 个角色，默认 `rendezvousScope: Task` 自动注入 `PET_*` 与 `MASTER_ADDR`/`MASTER_PORT`/`NNODES`/`NODE_RANK`：

```yaml
apiVersion: training.scclabs.dev/v1alpha1
kind: TrainTask
metadata:
  name: pytorch-ddp
  namespace: training-demo
spec:
  image: pytorch/pytorch:2.4.0-cuda12.4-cudnn9-runtime
  rdma: true
  nodeSelector:
    nvidia.com/gpu.product: NVIDIA-H100-80GB
  roles:
    - name: worker
      replicas: 2
      script: |
        torchrun \
          --nnodes="${PET_NNODES}" \
          --nproc_per_node="${PET_NPROC_PER_NODE}" \
          --node_rank="${PET_NODE_RANK}" \
          --master_addr="${PET_MASTER_ADDR}" \
          --master_port="${PET_MASTER_PORT}" \
          train.py
      resources:
        nvidia.com/gpu: "8"
        cpu: "64"
        memory: 512Gi
```

> 也可直接使用 K8s 原生 `command` / `args`（不经 `/bin/sh -c` 包装，与 `script` 互斥），支持仅填 `args` 复用镜像 `ENTRYPOINT`。

### 2. Ray 多角色异构任务（`readyCheck` + `dependsOn` + `successPolicy` + 原生 Sidecar）

组合 `readyCheck`（渲染为 `startupProbe`）、`dependsOn: [{role: head, status: Ready}]`、`successPolicy.targetRoles: [submitter]` 与原生 Sidecar，无需硬编码 Ray 运行时：

```yaml
apiVersion: training.scclabs.dev/v1alpha1
kind: TrainTask
metadata:
  name: rlhf-ray
  namespace: training-demo
spec:
  image: rayproject/ray:2.40.0-py311-gpu
  successPolicy:
    operator: All
    targetRoles: [submitter]
  roles:
    - name: head
      replicas: 1
      script: ray start --head --port=6379 --dashboard-host=0.0.0.0 --dashboard-port=8265 --block
      resources: {cpu: "8", memory: 32Gi}
      readyCheck:
        tcpSocket: {port: 6379}
      ports:
        - name: dashboard
          containerPort: 8265
          expose: true
    - name: worker
      replicas: 2
      dependsOn:
        - role: head
          status: Ready
      script: ray start --address="${HEAD_HOST}:6379" --block
      resources: {nvidia.com/gpu: "8", cpu: "64", memory: 512Gi}
    - name: submitter
      replicas: 1
      dependsOn:
        - role: worker
          status: Ready
      rendezvousScope: None
      command: ["python", "run_rlhf.py"]
      resources: {cpu: "2", memory: 8Gi}
  volumes:
    - name: logs
      mountPath: /logs
      persistentVolumeClaim:
        claimName: train-logs-pvc
  sidecars:
    - name: tensorboard
      image: tensorflow/tensorflow:2.16.1
      command: ["tensorboard", "--logdir=/logs", "--bind_all", "--port=6006"]
      roles: [head]
      ports:
        - name: tb
          containerPort: 6006
          expose: true
```

### 3. MPI 多机任务（零 ConfigMap `hostfile` + 内置纯 Go `ssh`/`sshd` & 自动密钥）

按需开启 `spec.hostfile` 与 `spec.ssh`：省略 `secretName` 时，控制器通过盲写 `secrets create` 为任务自动生成一次性不可变 Ed25519 Secret（带 `OwnerReference` 随任务 GC 自动回收，也可显式传已有 `secretName`）。默认启用 `--runtime-image` 时，`training-bootstrap` 将纯 Go 静态二进制 `/training-runtime` 注入 `/var/run/training/bin/` 并写入 `hostfile`/`topology.json`/`ssh/config`，**业务镜像无需预装 `openssh-server` 或 `openssh-client`**：
- `serverRoles`（`script` 与原生 `command` 角色）由 `training-runtime run-with-sshd` 在主容器内以协程运行纯 Go `sshd`（零 Linux Capabilities，原生兼容 `runAsNonRoot` / PSA `restricted`，且 `mpirun`/`pdsh`/DeepSpeed 派生的远端进程直接共享主容器 GPU、RDMA、`/dev/shm` 与 cgroup）；仅使用隐式 `ENTRYPOINT`（只填 `args`）或显式指定 `ssh.image`/`--sshd-image` 时回退为原生 Sidecar。
- `clientRoles` 自动注入 `/var/run/training/bin/ssh`（自动对接 `OMPI_MCA_plm_rsh_agent`、`PRTE_MCA_plm_ssh_agent`、`HYDRA_LAUNCHER_EXEC`、`I_MPI_HYDRA_BOOTSTRAP_EXEC`、`PDSH_RCMD_TYPE` 并在脚本中前置 `PATH`）；启用 `spec.hostfile` 时同步注入默认主机列表变量（`OMPI_MCA_orte_default_hostfile`、`PRTE_MCA_prte_default_hostfile`，以及 `Plain`/`Both` 模式下的 `HYDRA_HOST_FILE`/`I_MPI_HYDRA_HOST_FILE`），严格安全模式下同步注入 `OMPI_MCA_hwloc_base_binding_policy=none` 与 `PRTE_MCA_hwloc_default_binding_policy=none` 以避免 `RuntimeDefault` seccomp 下的 NUMA 内存绑定告警——均可由用户通过 `spec.env` 或命令行参数覆盖，通常可直接运行 `mpirun --allow-run-as-root ./allreduce` 而无需显式指定 `--hostfile`。

```yaml
apiVersion: training.scclabs.dev/v1alpha1
kind: TrainTask
metadata:
  name: mpi-allreduce
  namespace: training-demo
spec:
  image: example/mpi-nccl:latest
  successPolicy:
    operator: All
    targetRoles: [launcher]
  hostfile:
    format: OpenMPI
    roles: [worker]
  ssh:
    # secretName 留空即自动生成一次性不可变 Ed25519 Secret；也可填写已有 Secret 名称
    port: 2222
    serverRoles: [worker]
    clientRoles: [launcher]
  roles:
    - name: launcher
      replicas: 1
      dependsOn:
        - role: worker
          status: Ready
      rendezvousScope: None
      script: |
        mpirun --allow-run-as-root ./allreduce
      resources: {cpu: "4", memory: 8Gi}
    - name: worker
      replicas: 2
      script: sleep infinity
      resources: {nvidia.com/gpu: "8", cpu: "64", memory: 512Gi}
```

### 4. RLHF / 异构解耦与分层爆炸半径（`restartPolicy: Pod` + `rendezvousScope` + `topology.unconstrained`）

不同角色可独立控制故障爆炸半径、通信组与拓扑约束——例如 `actor` 保持整轮重启（`Round`）与同机架 GPU 拓扑，`sandbox` 设为 `restartPolicy: Pod`（原地补齐单 Pod 不打断训练）、`rendezvousScope: None` 与 `topology: {unconstrained: true}`：

```yaml
spec:
  topology:
    preferred: topology.kubernetes.io/rack
  roles:
    - name: actor
      replicas: 2
      rendezvousScope: Role        # MASTER_ADDR 指向 actor-0
      resources: {nvidia.com/gpu: "8", cpu: "64", memory: 512Gi}
      script: torchrun --nnodes="${ROLE_REPLICAS}" --node_rank="${ROLE_INDEX}" --master_addr="${MASTER_ADDR}" actor.py
    - name: sandbox
      replicas: 16
      restartPolicy: Pod
      maxPodFailures: 20
      rendezvousScope: None
      spreadPolicy: None
      topology:
        unconstrained: true
      resources: {cpu: "4", memory: 8Gi}
      command: ["./env-server"]
```

### 5. 与外部 Mutating Webhook 协作（例如 Workspace 机型展开）

需要外部平台按机型模板自动注入资源、GPU 节点选择或 RDMA 时，在角色 `podLabels` 写入选择器标签并留空 `resources`（部署叠加 `charts/training/values-workspace.yaml` 关闭默认 CPU/Mem 填充）。控制器将自动从持久化后的 `JobSet` 回读最终资源与 GPU 型号到 `status.roles[]` 与 `status.resolvedTotalGPUs`；对于使用 `script` 的角色，控制器同时在容器入口按实际分配的加速器动态推导 `PET_NPROC_PER_NODE` 与 `--default-env-by-resource`（如 `TORCH_NCCL_ASYNC_ERROR_HANDLING=1`，且不覆盖用户显式设置的 `env`）：

```yaml
spec:
  roles:
    - name: worker
      replicas: 2
      podLabels:
        workspace.scclabs.dev/instance-type: gpu-h100-8x
        workspace.scclabs.dev/rdma: "true"   # 多机（≥2 副本）按需触发外部 Webhook 注入 Multus RDMA；单机切勿携带
      script: torchrun ...
```

> **Workspace 环境注意事项**：
> - **多机 RDMA**：需配合支持 RDMA 的满节点机型与 ≥2 副本并显式标注 `workspace.scclabs.dev/rdma: "true"`，外部 Webhook 才会注入 RDMA 扩展资源与 Multus 网络注解。
> - **镜像仓库白名单策略**：若命名空间启用了镜像准入策略（如 `workspace-workload-image-policy`），`image` 必须使用允许的完整仓库前缀（如 `docker.io/library/busybox:1.36` 而非裸 `busybox:1.36`）；被下游 VAP 拒绝时，控制器会捕获 `JobCreationFailed` 快速失败并在 `status.lastFailureSummary` 中回显拒绝原因。
> - **Kueue TAS 与 `spreadPolicy`**：当队列关联的 `ResourceFlavor` 开启 Kueue 拓扑感知调度（TAS，含 `kubernetes.io/hostname` 层级）时，非满卡多副本角色应保持默认 `spreadPolicy: Preferred`（或 `None`），避免 TAS 主机级 bin-packing 与 `spreadPolicy: Required` 硬反亲和发生调度死锁；准入 Webhook 也会在检测到队列任务显式声明 `spreadPolicy: Required` 时输出告警。

### 6. 统一卷挂载、Checkpoint 与失败保留现场

```yaml
spec:
  volumes:
    - name: project-data
      mountPath: /data
      persistentVolumeClaim:
        claimName: project-data-pvc
    - name: api-creds
      mountPath: /etc/creds
      roles: [worker]             # 可选：按角色定向挂载
      secret:
        secretName: training-creds
  checkpoint:
    dir: /data/checkpoints        # 支持本地路径或 s3:// / oss:// / gs:// / cos:// / az:// URI
  preStopCommand: "kill -USR1 1 && sleep 10"
  debug:
    retainOnFailureSeconds: 1800
  faultTolerance:
    fastFailExitCodes: [2, 127]   # 命中配置/语法错误码立即失败，不消耗重试预算
```

### 平台保留环境变量

以下变量由平台自动注入，禁止在 `spec.env` / `roles[].env` 中覆盖：
- 始终保留：`TASK_ID`、`RUN_ID`、`RESTART_COUNT`、`CHECKPOINT_DIR`、`ROLE_NAME`、`ROLE_INDEX`、`ROLE_REPLICAS`、`ROLE_LEADER_ADDR`、`TOTAL_WORKERS`、`LEADER_ADDR`、`JOBSET_DNS_SUBDOMAIN`、`TRAINING_HOSTFILE`、`TRAINING_TOPOLOGY_FILE`、`TRAINING_SSH_CONFIG`、`TRAINING_PREFLIGHT_RESULT_FILE`。
- 当 `rendezvousScope != None` 时保留：`NNODES`、`NODE_RANK`、`MASTER_ADDR`、`MASTER_PORT` 及 `PET_*`（若全部角色均设为 `rendezvousScope: None`，允许在 `spec.env` 中显式传递这些变量）。

> 角色名需符合 DNS-1035 标签规范（`^[a-z]([-a-z0-9]*[a-z0-9])?$`，以小写字母开头），且禁止与保留变量前缀碰撞（`role`、`pet`、`pet-*`）。多角色场景还会按角色注入可覆盖变量 `<ROLE>_HOST` 与 `<ROLE>_REPLICAS`。

## CRD 字段参考

### `TrainTask` (`training.scclabs.dev/v1alpha1`, Namespaced, shortName: `tt`, `metadata.name` ≤ 63 字符)

**`spec` 主要字段**：

| 字段 | 类型 | 默认 | 约束 / 说明 |
| --- | --- | --- | --- |
| `roles` | `[]RoleSpec` | 必填（1–8） | 统一角色列表；每项含 `name`（DNS-1035 标签，字母开头）、`replicas`(1–256)、`image`、`workingDir`、`command`/`args`/`script`、`resources`(K8s 原生 `ResourceList`)、`rdma`、`ports`、`env`/`envFrom`、`podLabels`/`podAnnotations`、`nodeSelector`/`tolerations`、`topology`、`spreadPolicy`、`dependsOn`、`readyCheck`、`rendezvousScope`、`restartPolicy`(`Round\|Pod`)、`maxPodFailures`(1–100)、`preStopCommand`、`slots` |
| `leaderRole` | string | `roles[0].name` | 指定任务级默认 leader 角色（影响 `LEADER_ADDR`、`rendezvousScope: Task`、`sidecars[].leaderOnly`） |
| `successPolicy` | `*SuccessPolicySpec` | `{operator: All}` | `{operator: All\|Any, targetRoles: []string}`，直接映射至 JobSet `SuccessPolicy` |
| `image` / `imagePullPolicy` / `imagePullSecrets` | string / enum / list | — | 顶层默认镜像（`roles[].image` 未设时必填）、镜像拉取策略（`Always\|IfNotPresent\|Never`）与拉取凭据 Secret 引用列表（最多 8 项） |
| `workingDir` | string | — | 顶层默认工作目录（绝对路径，可由 `roles[].workingDir` 覆盖） |
| `command` / `args` / `script` | `[]string` / `[]string` / `string` | — | 顶层默认执行入口；`command`/`args` 为原生 exec argv，与 `script`（POSIX shell）互斥；角色级声明任一项即原子替换顶层入口 |
| `env` / `envFrom` | `[]EnvVar` / `[]EnvFromSource` | — | 顶层默认环境变量（最多 128 项，禁止覆盖平台保留变量）与 ConfigMap/Secret 批量注入（最多 16 项），可与角色级合并/覆盖 |
| `resources` | `ResourceList` | — | 顶层默认 K8s `ResourceList`（最多 12 项，正值，禁止 `hugepages-*`），按 key 与 `roles[].resources` 合并后对称渲染 Requests == Limits |
| `sharedMemorySize` | `*Quantity` | 按 `sharedMemoryRatio` 推导 | 显式覆盖 `/dev/shm` 内存 `emptyDir` 的 `sizeLimit`（须 > 0 且不超过有效内存上限） |
| `masterPort` | `int32` | `29500` | 分布式集合通信主端口（`1024`–`65535`，启用内置 SSH 时不可与 `ssh.port` 冲突） |
| `podLabels` / `podAnnotations` | `map[string]string` | — | 透传至全部角色 PodTemplate（最多 32 项，须命中 `--passthrough-label-prefixes` 白名单，未命中键会在准入时输出 Warning 并触发控制器 `PassthroughFiltered` Warning Event；`podLabels` 禁止 `kueue.x-k8s.io/`、`training.scclabs.dev/`、`app.kubernetes.io/`、`jobset.sigs.k8s.io/` 保留前缀，`podAnnotations` 禁止 `kueue.x-k8s.io/`、`training.scclabs.dev/`、`jobset.sigs.k8s.io/` 保留前缀） |
| `nodeSelector` / `tolerations` | map / list | — | 原生节点筛选（最多 32 项）与污点容忍（最多 32 项，按角色合并/追加） |
| `schedulerName` / `priorityClassName` / `runtimeClassName` / `serviceAccountName` | string | — | 原生调度器名（受 `--allowed-schedulers` 护栏约束）、Pod 优先级类（受 `--denied-priority-classes` 护栏约束）、容器运行时类（受 `--allowed-runtime-classes` 护栏约束）与自定义 ServiceAccount（受 `--allow-custom-service-account` 控制） |
| `securityContext` | `*PodSecurityContextSpec` | — | 受控 Pod 级 UID/GID（`runAsUser`、`runAsGroup`、`fsGroup`、`runAsNonRoot`；受 `--require-non-root` 护栏约束） |
| `volumes` | `[]TrainTaskVolume` | — | 最多 32 项，每项一选一 `persistentVolumeClaim`/`secret`/`configMap`/`emptyDir`（`emptyDir.sizeLimit` 须 > 0），支持 `roles[]` 定向挂载，禁止重叠 `/dev/shm`、`/var/run/training` 及内核路径 |
| `initContainers` / `sidecars` | list | — | 最多各 4 个，名称需符合 DNS-1123 标签规范，原生 `ResourceList`（最多 6 项，单容器上限 `cpu <= 16`、`memory <= 64Gi`、`ephemeral-storage <= 200Gi`）与 `command`/`args`/`script`，支持 `leaderOnly` / `roles[]`；`sidecars[]` 渲染为 K8s 原生 Sidecar 且支持 `readyCheck` |
| `hostfile` | `*HostfileSpec` | — | `{format: OpenMPI\|Plain\|Both, roles: []string}`，通过 `training-bootstrap` initContainer 写入 `/var/run/training/hostfile` 与 `topology.json` |
| `ssh` | `*SSHSpec` | — | `{secretName(可选，留空自动生成不可变 Ed25519 Secret), port(1024-65535, 默认 2222), serverRoles, clientRoles, image, privateKeyFile, authorizedKeysFile, hostKeyFile}`（文件名仅限 `[A-Za-z0-9._-]`，禁止路径穿越；默认注入纯 Go `ssh`/`sshd`，镜像无需预装 OpenSSH；仅填 `args` 的隐式 `ENTRYPOINT` 服务端角色自动使用业务镜像运行零特权 `training-sshd` 原生 Sidecar） |
| `preflight` | `*PreflightSpec` | — | 作业级就地预检（`disabled`、`roles[]`、`checks.{gpu,rdma,minRDMAPorts,minRDMARateGbps,storage}`、`command`/`args`/`script`、`commandRoles[]`、`timeoutSeconds`(10–1800, 默认 180)、`failurePolicy`(`IsolateAndRetry\|FailFast`)），通过内置 `/training-runtime` 在主容器内共享真实 GPU/RDMA/挂载执行，失败不计 `meteredSeconds`、跳过 `DebugHolding` |
| `topology` | `*TopologySpec` | — | `{required \| preferred \| unconstrained}`（Kueue TAS 注解，无队列降级为 `podAffinity`） |
| `spreadPolicy` | enum | `Preferred` | `Preferred` / `Required` / `None`（主机级反亲和打散策略；在开启 Kueue TAS 的队列中，非满节点多副本角色请保持 `Preferred` 或 `None`，避免与 TAS 主机级 bin-packing 死锁） |
| `checkpoint` / `preStopCommand` / `terminationGracePeriodSeconds` | struct / string / `*int64` | — | `checkpoint.dir` 注入 `CHECKPOINT_DIR`（非可写 PVC 本地路径在准入时返回 Warning），配置 `checkpoint` 或 `preStopCommand` 时默认宽限期提升至 `120s`，也可由 `terminationGracePeriodSeconds`（`0`–`3600`）显式指定 |
| `rdma` | `*bool` | — | `true` 按 `--rdma-resource-name`/`--rdma-per-worker` 补齐设备资源与 `IPC_LOCK`；`false` 显式关闭 |
| `debug` | `*DebugSpec` | — | `{retainOnFailureSeconds, releaseToken}`，失败保留现场（`retainOnFailureSeconds` 同 `runID` 冻结，`releaseToken` 边沿触发可变；兼容 `readyCheck` 与就地预检） |
| `faultTolerance` | `FaultTolerance` | — | `autoRestart`(true)、`maxRestarts`(10)、`maxPreemptions`(40)、`maxNodeFailures`(20)、`queueTimeoutSeconds`(86400)、`maxRuntimeSeconds`(604800)、`startupTimeoutSeconds`(900，可按大镜像调整)、`fastFailExitCodes` |
| `ttlSecondsAfterFinished` | `*int32` | 控制器默认值 | 任务进入终态后保留最后一轮 `JobSet` 的秒数（`0`–`604800`，同 `runID` 可变） |
| `excludedNodes` / `resumeToken` / `suspend` / `runID` | mutable | — | 声明式生命周期控制（`excludedNodes` 最多 64 项合法节点名，同 `runID` 内仅可变字段可原地修改；递增 `runID` 解锁全部冻结字段） |

**`status` 关键字段（O(1) 常数空间）**：`phase`、`startingStep`、`message`、`reason`、`runID`、`round`、`startedRound`、`currentWorkers`、`resolvedTotalGPUs`、`workerSummary`、`roles[]`（有界 `<=8`，实时回读落盘 JobSet 后的有效 `resources`/`gpus`/`gpuType` 与副本计数）、`restartCount`、`preemptionCount`、`nodeFailureCount`、`lastFailureSummary`、`excludedNodes`、`observedResumeToken`、`observedDebugReleaseToken`、`debugHoldUntil`、`endpoints[]`（仅在 `Running` 期间可见，任务进入终态后自动回收清空）、`meteredSeconds`、`conditions[]`（`SpecValid`、`Admitted`、`WorkersReady`、`Stopped`、`DebugHolding`）。

## v0.9.x → v0.10.0 迁移指南

- **单角色统一并入 `spec.roles[]`**：移除 `spec.workers` 与 `spec.ports`，统一写为 `spec.roles: [{name: worker, replicas: N, ...}]`。
- **Kubernetes 原生 `ResourceList` 与 `command`/`args`/`script`**：
  - `resources: {gpusPerWorker: 8, cpu: "64", memory: 512Gi}` → `resources: {nvidia.com/gpu: "8", cpu: "64", memory: 512Gi}`（CPU-only 省略 GPU key）。
  - 旧 `command: ["echo hi"]`（shell 拼接）→ 改写为 `script: "echo hi"`；原生 exec argv 直接使用 `command: ["/bin/echo", "hi"]` 或 `args`。
- **移除外部平台耦合字段**：
  - `spec.gpuType` → 改用原生 `spec.nodeSelector: {"nvidia.com/gpu.product": "..."}`。
  - `spec.instanceTypeRef` / `roles[].instanceTypeRef` → 改用 `roles[].podLabels: {"workspace.scclabs.dev/instance-type": "..."}` 由外部 Mutating Webhook 注入，或直接声明 `resources`。
  - `spec.modelMounts` → 改用原生 `spec.volumes[]`（PVC）或外部 Mutating Webhook 注入。
  - `spec.capacityType` → 改用 Kueue 标签 `kueue.x-k8s.io/queue-name` / `kueue.x-k8s.io/priority-class` 或原生 `spec.priorityClassName` + `spec.tolerations`。
- **完成策略统一为 `spec.successPolicy`**：`completionPolicy: Leader` → `successPolicy: {operator: All, targetRoles: [<leaderRole>]}`；`roles[].completionRequired` → `successPolicy.targetRoles`。
- **`checkpoint.preStopCommand` 提升至 `spec.preStopCommand` / `roles[].preStopCommand`**。
