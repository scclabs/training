# TrainTask v1alpha1 统一演进实施方案（机制化、零框架/外部应用耦合与独立运行）

- **状态**：Proposed（完整可执行定稿蓝图）
- **基线提交**：`f75bf40`（`main` 分支）
- **上游内核依赖**：`sigs.k8s.io/jobset v0.13.0`（`jobset.x-k8s.io/v1alpha2`，无新增第三方 Go 依赖）
- **适用阶段**：`v1alpha1` API 破坏性演进（建议作为 `v0.10.0` 一次收敛落地）

---

## 1. 背景、核心哲学与架构边界

### 1.1 现存问题诊断
综合现网代码审计、多框架（PyTorch / MPI / Ray / vLLM-RL / 异步强化学习）编排实践及独立项目运行审视，当前 `TrainTask` 存在四类根因问题：

1. **拓扑、容器与资源接口未对齐 K8s 原生习惯**：
   - `spec.workers`/`spec.ports` 与 `spec.roles[]` 互斥、`status.{instanceType,resources,gpuType}` 与 `status.roles[]` 并存，双形态分支散落各处；
   - `spec.completionPolicy` 与 `spec.roles[].completionRequired` 拆在两处且不支持 `Any` 语义；缺少 `dependsOn` 与显式 `leaderRole`；
   - 资源与选节点使用了自定义 `WorkerResources`（“未填 `gpusPerWorker` 默认申请 1 卡”反直觉）与单一 `--gpu-resource-name`/`--gpu-node-label`；`Sidecar` 使用自定义 `cpu`/`memory`，`InitContainer` 写死 `2c/4Gi`（且不等额 Request/Limit 会把整个 GPU Pod 从 Guaranteed QoS 降级为 Burstable）；
   - `command: []string` 并非 K8s 原生 `argv`（反而用换行拼接经 `bash -lc` 执行），既违背 K8s 直觉、又会因 login shell 重写 `PATH` 冲掉 conda/CUDA，且无法直接沿用 `vllm` 等镜像内置 `ENTRYPOINT + args` 或运行无 shell 镜像；
   - `volumes[]` 与 `initContainers[]` 缺少角色作用域，轻量 CPU 角色被迫挂载仅 GPU 节点存在的存储卷或执行权重预热。
2. **隐式硬件、框架与调度魔数破坏独立集群开箱体验**：
   - `internal/render/types.go` 硬编码“多机且 ≥8 卡自动注入 `rdma/hca` + `hostNetwork`”，在普通以太网/云集群直接导致 2×8 卡任务 Pending；
   - `internal/render/scheduling.go` 无条件给所有角色（含纯 CPU 角色）注入 `nvidia.com/gpu` 污点容忍，且无 Kueue 模式下对 GPU 角色强制主机硬反亲和（导致单台 8 卡机跑 2×4 卡或 8×1 卡副本直接死锁）；
   - `internal/render/pod.go` 对所有 Pod 无条件注入 `PET_*` 与 `TORCH_NCCL_ASYNC_ERROR_HANDLING=1`，并在 Go 代码中写死 `ascend`/`amd`/`nvidia` 厂商通信变量；
   - 缺少独立集群所需的 `schedulerName`（对接 Volcano/YuniKorn/Coscheduling/KAI）、`priorityClassName`、受控 `securityContext`、`startupTimeoutSeconds` 及可扩展节点故障正则；Helm 默认强依赖 `cert-manager` 与特定 `ClusterIssuer`，无法在纯 JobSet 集群一条命令安装。
3. **外部平台业务概念侵入内核 CRD**：
   - `spec.capacityType` 与 Kueue 队列职责重叠造成双源漂移；
   - `spec.instanceTypeRef`（`workspace.scclabs.dev`）与 `spec.modelMounts`（`modelhub.scclabs.dev`）将上游平台业务 CRD 概念固化进 `TrainTask` API，引发双份解析、跨角色污染与额外 RBAC/Watch 复杂度；
   - `spec.checkpoint` 强绑本地可写 PVC 且 `preStopCommand` 无法按角色差异化配置。
4. **缺少零框架耦合的通用编排原语**：
   - 缺少受控 `readyCheck`（补齐 `dependsOn: Ready` 闭环）、角色级拓扑覆盖与独立模式隔离、角色级故障爆炸半径（`Round`/`Pod`）、快失败退出码、零权限 `hostfile`/`ssh` 机制以及 63 字符 DNS-1035 安全名称预算。

### 1.2 核心设计目标（四大纯粹支柱）

| 支柱 | 核心落地项 | 落地档位 |
| --- | --- | --- |
| **支柱一：JobSet 拓扑原语与 K8s 原生执行/资源模型** | ① 统一 `spec.roles[]` 拓扑（顶层仅保留共享基线）；② 统一 `spec.successPolicy`（`All`/`Any` + `targetRoles`）；③ 角色启动依赖 `roles[].dependsOn`（`Ready`/`Complete` + 稳定拓扑排序 + 分阶段状态机）；④ 显式 `spec.leaderRole`；⑤ **K8s 原生单层 `corev1.ResourceList`**（主容器/Sidecar/InitContainer 统一对称 Guaranteed QoS，移除 `WorkerResources` 与 `gpuType`，由原生 `nodeSelector` 选节点）；⑥ **`command`+`args` 回归 K8s 原生 `argv`**，`script` 专职非登录 shell 脚本（去掉 `bash -lc`）；⑦ `volumes[].roles`、`initContainers[].roles`、`spec.podLabels`/`roles[].podLabels`/`roles[].podAnnotations`；⑧ 角色级 `topology`（含 `unconstrained: true` 且无 Kueue 下按 `topology-group` 隔离防反拉）、`restartPolicy: Round\|Pod` + `maxPodFailures`、`spreadPolicy: Preferred\|Required\|None`、`preStopCommand`；⑨ `fastFailExitCodes`、63 字符 DNS-1035 名称预算与落库 `JobSet` 回读 `status.roles[]`。 | 第一档（核心必选） |
| **支柱二：彻底去外部平台耦合（零 `workspace` / `modelhub` CRD 依赖）** | 彻底删除 `spec.capacityType`、`spec.instanceTypeRef`/`roles[].instanceTypeRef`、`spec.modelMounts`、`internal/adapters/workspace/`、`internal/adapters/modelhub/`、`FlavorResolver`/`NamespaceDefaultsResolver`/`ModelMountResolver` SPI、相关 CLI 开关/RBAC/测试夹具（在 `consistency_test.go` Gate 4 永久禁止 `workspace.scclabs.dev` 与 `modelhub.scclabs.dev`）。<br>• 算力档位归位 **Kueue 队列标签**（或独立集群原生 `priorityClassName`）；<br>• 外部机型目录通过通用 **`role.podLabels`** 交由 **外部 Mutating Webhook 单一真相源** 展开，`training` 从落库 `JobSet` 零耦合回读真实资源与卡数；<br>• 模型/数据缓存统一归位标准 `spec.volumes[]`（PVC / CSI Driver）或 `initContainers[]`；<br>• 节点故障以**结构化标准 Kubernetes Event（`SuspectedNodeFault` + `Related: Node`）** 作为独立一等契约（`internal/adapters/nodehealth` 保持默认关闭、零 CRD 侵入并标记可独立拆出）。 | 第一档（核心必选） |
| **支柱三：正交、零权限、框架中立的通用编排机制** | 不引入 `runtime.type` 框架枚举，提供 4 个可自由组合的原语并消除框架/硬件硬编码：<br>① **`readyCheck`**（Role & Sidecar 渲染为 `startupProbe`，与 `DebugHolding` 正交）；<br>② **`role.rendezvousScope: Task\|Role\|None`**（支持子角色独立通信域，或非 DDP 角色完全跳过 `MASTER_*`/`PET_*` 注入）；<br>③ **取消 `>=8` 卡静默 RDMA、按资源名映射容忍（`--toleration-by-resource`）与默认通信环境变量（`defaultEnvByResource`）**，彻底删除 Go 层厂商硬编码；<br>④ **`spec.hostfile` + `spec.ssh`**（零 `ConfigMap`/`Secret` 权限，通过系统合成轻量 `initContainer: training-bootstrap` 写入 `/var/run/training/` + 非特权原生 Sidecar `training-sshd`，不破坏主容器原生 `command`/`args` 甚至无 shell 镜像）。 | ①②③ 第一档；<br>④ 第二档（Phase 4 独立模块，可同版或紧随交付） |
| **支柱四：独立项目零门槛运行与调度器无关性** | ① 补齐 `spec.schedulerName`（零耦合对接 Volcano / YuniKorn / Coscheduling / KAI 等 Gang 调度器）、`spec.priorityClassName`、受控 `spec.securityContext`（`runAsUser`/`runAsGroup`/`fsGroup`/`runAsNonRoot`）、`faultTolerance.startupTimeoutSeconds` 与 `--extra-node-fault-patterns`；<br>② 解除 `spec.checkpoint.dir` 强绑本地 PVC 的假设（支持对象存储 URI）；<br>③ Helm Chart 默认面向纯独立集群（仅需 `JobSet` CRD，零 `cert-manager` 前置即可一条 `helm install` 跑通），另附 `values-production.yaml` 与 `values-workspace.yaml` 生产/集成模板。 | 第一档（核心必选） |

### 1.3 严格遵守的架构红线（Non-Goals）
- **物理零外部业务 CRD 侵入**：全仓库核心与部署模板严禁引入 `workspace.scclabs.dev`、`modelhub.scclabs.dev` 或 Kubeflow Trainer 依赖；`TrainTask` CRD 不包含任何上游业务平台专属字段。
- **严禁暴露 `batchv1.JobTemplateSpec`、`corev1.PodTemplateSpec`、`corev1.VolumeSource`、完整 `corev1.Affinity`、`corev1.ResourceRequirements`（双层）或提权 `SecurityContext`**：守住安全沙箱、Guaranteed QoS、反亲和/拓扑/`excludedNodes` 可控性、同 `runID` 冻结与 O(1) 状态空间。
- **严禁引入强耦合框架枚举编译器（`runtime.type: pytorch|mpi|ray`）**：控制器**严禁请求 `secrets`/`configmaps`/`pods/log`/`networking.k8s.io` 权限**。
- **严禁放弃“每轮新建 JobSet（`JobSet.failurePolicy.maxRestarts=0`）”机制**：保留动态 `excludedNodes` 排节点、三本独立容错预算与抖动退避。
- **不引入已弃用的 `JobSet.spec.startupPolicy`**，**不填充 `JobSet.spec.coordinator`**（规避 63 字符 Label 溢出），**不增设 `spec.scheduling.queueName`**（保持标准 Kueue 标签单源）。

---

## 2. 目标 API Schema 与配置面变更

### 2.1 新增与核心演进类型（`api/v1alpha1/traintask_spec.go`）

```go
// --- 拓扑完成策略、启动依赖与主机分散策略 ---

// +kubebuilder:validation:Enum=All;Any
type SuccessPolicyOperator string

const (
	SuccessPolicyOperatorAll SuccessPolicyOperator = "All"
	SuccessPolicyOperatorAny SuccessPolicyOperator = "Any"
)

type SuccessPolicySpec struct {
	// +optional
	// +kubebuilder:default=All
	Operator SuccessPolicyOperator `json:"operator,omitempty"`

	// TargetRoles lists role names evaluated by Operator. Empty means all roles in spec.roles[].
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=8
	TargetRoles []string `json:"targetRoles,omitempty"`
}

// +kubebuilder:validation:Enum=Ready;Complete
type RoleDependencyStatus string

const (
	RoleDependencyReady    RoleDependencyStatus = "Ready"
	RoleDependencyComplete RoleDependencyStatus = "Complete"
)

type RoleDependencySpec struct {
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=24
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Role   string               `json:"role"`
	Status RoleDependencyStatus `json:"status"`
}

// +kubebuilder:validation:Enum=Preferred;Required;None
type SpreadPolicy string

const (
	// SpreadPolicyPreferred prefers placing replicas of the same role on distinct hosts (default).
	SpreadPolicyPreferred SpreadPolicy = "Preferred"
	// SpreadPolicyRequired enforces at most one replica of the role per host (forced when hostNetwork=true).
	SpreadPolicyRequired SpreadPolicy = "Required"
	// SpreadPolicyNone disables anti-affinity so replicas can bin-pack onto shared hosts.
	SpreadPolicyNone SpreadPolicy = "None"
)

// --- 角色级爆炸半径、拓扑豁免、通信域与受控安全上下文 ---

// +kubebuilder:validation:Enum=Round;Pod
type RoleRestartPolicy string

const (
	RoleRestartPolicyRound RoleRestartPolicy = "Round"
	RoleRestartPolicyPod   RoleRestartPolicy = "Pod"
)

// +kubebuilder:validation:Enum=Task;Role;None
type RendezvousScope string

const (
	// RendezvousScopeTask points MASTER_ADDR / PET_MASTER_ADDR to spec.leaderRole rank-0 (default).
	RendezvousScopeTask RendezvousScope = "Task"
	// RendezvousScopeRole points MASTER_ADDR / PET_MASTER_ADDR to this role's own rank-0 (ROLE_LEADER_ADDR).
	RendezvousScopeRole RendezvousScope = "Role"
	// RendezvousScopeNone omits MASTER_* / NNODES / NODE_RANK / PET_* injection for non-collective roles.
	RendezvousScopeNone RendezvousScope = "None"
)

// +kubebuilder:validation:XValidation:rule="((has(self.required) && size(self.required) > 0) ? 1 : 0) + ((has(self.preferred) && size(self.preferred) > 0) ? 1 : 0) + ((has(self.unconstrained) && self.unconstrained) ? 1 : 0) <= 1",message="topology.required, topology.preferred, and topology.unconstrained are mutually exclusive"
type TopologySpec struct {
	// +optional
	// +kubebuilder:validation:MaxLength=253
	Required string `json:"required,omitempty"`
	// +optional
	// +kubebuilder:validation:MaxLength=253
	Preferred string `json:"preferred,omitempty"`
	// +optional
	Unconstrained bool `json:"unconstrained,omitempty"`
}

// PodSecurityContextSpec exposes only safe UID/GID identity controls (compatible with PSA restricted).
type PodSecurityContextSpec struct {
	// +optional
	// +kubebuilder:validation:Minimum=0
	RunAsUser *int64 `json:"runAsUser,omitempty"`
	// +optional
	// +kubebuilder:validation:Minimum=0
	RunAsGroup *int64 `json:"runAsGroup,omitempty"`
	// +optional
	// +kubebuilder:validation:Minimum=0
	FSGroup *int64 `json:"fsGroup,omitempty"`
	// +optional
	RunAsNonRoot *bool `json:"runAsNonRoot,omitempty"`
}

// --- 通用机制一：受控就绪探针（渲染为 startupProbe，与 DebugHolding 正交） ---

type TCPSocketProbeSpec struct {
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port"`
}

type HTTPGetProbeSpec struct {
	// +optional
	// +kubebuilder:default="/"
	// +kubebuilder:validation:MaxLength=256
	// +kubebuilder:validation:Pattern=`^/[^ ]*$`
	Path string `json:"path,omitempty"`
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port"`
	// +optional
	// +kubebuilder:validation:Enum=HTTP;HTTPS
	Scheme corev1.URIScheme `json:"scheme,omitempty"`
}

type ExecProbeSpec struct {
	// Command is executed directly as argv (not joined via shell).
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=16
	Command []string `json:"command"`
}

// +kubebuilder:validation:XValidation:rule="(has(self.tcpSocket) ? 1 : 0) + (has(self.httpGet) ? 1 : 0) + (has(self.exec) ? 1 : 0) == 1",message="readyCheck must specify exactly one of tcpSocket, httpGet, or exec"
type ReadyCheckSpec struct {
	// +optional
	TCPSocket *TCPSocketProbeSpec `json:"tcpSocket,omitempty"`
	// +optional
	HTTPGet *HTTPGetProbeSpec `json:"httpGet,omitempty"`
	// +optional
	Exec *ExecProbeSpec `json:"exec,omitempty"`
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=600
	InitialDelaySeconds int32 `json:"initialDelaySeconds,omitempty"`
	// +optional
	// +kubebuilder:default=5
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=60
	PeriodSeconds int32 `json:"periodSeconds,omitempty"`
	// +optional
	// +kubebuilder:default=5
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=30
	TimeoutSeconds int32 `json:"timeoutSeconds,omitempty"`
	// +optional
	// +kubebuilder:default=30
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=360
	FailureThreshold int32 `json:"failureThreshold,omitempty"`
}

// --- 通用机制二（第二档）：零 ConfigMap 权限的确定性主机清单 ---

// +kubebuilder:validation:Enum=OpenMPI;Plain;Both
type HostfileFormat string

const (
	HostfileFormatOpenMPI HostfileFormat = "OpenMPI" // "<host> slots=<N>"
	HostfileFormatPlain   HostfileFormat = "Plain"   // "<host>"
	HostfileFormatBoth    HostfileFormat = "Both"
)

type HostfileSpec struct {
	// +optional
	// +kubebuilder:default=OpenMPI
	Format HostfileFormat `json:"format,omitempty"`
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=8
	Roles []string `json:"roles,omitempty"`
}

// --- 通用机制三（第二档）：零 Secret 权限的受控 SSH 通道与非特权 sshd 原生 Sidecar ---

type SSHSpec struct {
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	SecretName string `json:"secretName"`
	// +optional
	// +kubebuilder:default=2222
	// +kubebuilder:validation:Minimum=1024
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port,omitempty"`
	// ServerRoles lists roles running the non-privileged sshd native sidecar.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=8
	// +listType=set
	ServerRoles []string `json:"serverRoles"`
	// ClientRoles lists roles receiving /var/run/training/ssh/config; empty defaults to all roles in spec.roles[]
	// (supporting both launcher->worker and symmetric worker-0->worker-N MPI topologies).
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=8
	ClientRoles []string `json:"clientRoles,omitempty"`
	// Image optionally overrides the sshd sidecar image (falls back to --sshd-image, then the role's own image).
	// +optional
	Image string `json:"image,omitempty"`
	// +optional
	// +kubebuilder:default="id_rsa"
	// +kubebuilder:validation:MaxLength=128
	PrivateKeyFile string `json:"privateKeyFile,omitempty"`
	// +optional
	// +kubebuilder:default="authorized_keys"
	// +kubebuilder:validation:MaxLength=128
	AuthorizedKeysFile string `json:"authorizedKeysFile,omitempty"`
	// +optional
	// +kubebuilder:validation:MaxLength=128
	HostKeyFile string `json:"hostKeyFile,omitempty"`
}
```

### 2.2 CRD 字段增删改总表

| 位置 | 动作 | 字段 / 符号 | 说明 |
| --- | --- | --- | --- |
| `TrainTaskSpec` | **必填** | `roles` (`[]RoleSpec`) | `MinItems=1`, `MaxItems=8`，唯一拓扑声明入口 |
| `TrainTaskSpec` | **新增** | `leaderRole` (`string`, optional) | 显式协调角色（≤24，须存在于 `roles[]`）；留空默认 `roles[0].name` |
| `TrainTaskSpec` | **新增** | `successPolicy` (`*SuccessPolicySpec`, optional) | 统一完成策略；留空等价 `{operator: All, targetRoles: []}` |
| `TrainTaskSpec` | **升级 / 新增** | `command` (`[]string`) + `args` (`[]string`) + `script` (`string`) | **`command`+`args` 回归 K8s 原生 `argv`**（允许仅传 `args` 复用镜像 `ENTRYPOINT`）；`script` 专职非登录 shell 脚本（与 `command`/`args` 互斥） |
| `TrainTaskSpec` | **升级（原生资源）** | `resources` (`corev1.ResourceList`, optional) | K8s 原生单层资源映射（≤16 项），对称展开为 `Requests == Limits`（Guaranteed QoS）；不写 GPU 即纯 CPU |
| `TrainTaskSpec` | **新增（通用注入与调度）** | `podLabels` (`map[string]string`), `spreadPolicy` (`SpreadPolicy`), `schedulerName` (`string`), `priorityClassName` (`string`), `securityContext` (`*PodSecurityContextSpec`), `preStopCommand` (`string`) | 支撑零耦合外部 Webhook（如 Workspace 机型标签）、任意 Gang 调度器（Volcano/YuniKorn/Coscheduling/KAI）、独立抢占优先级、NFS/PSA `restricted` 身份与优雅退出钩子 |
| `TrainTaskSpec` | **新增（第二档）** | `hostfile` (`*HostfileSpec`), `ssh` (`*SSHSpec`) | 零 `ConfigMap`/`Secret` 权限；由系统 `initContainer: training-bootstrap` 物化 `/var/run/training/` 文件，并按需拉起非特权原生 Sidecar `training-sshd` |
| `TrainTaskSpec` | **泛化** | `checkpoint` (`*CheckpointSpec`) | 移除 `checkpoint.preStopCommand`（收口至通用 `preStopCommand`）；`checkpoint.dir` 解除“必须落在本地 PVC”的硬限制，兼容 `s3://`/`oss://`/`gs://` 对象存储 URI |
| `TrainTaskSpec` | **移除** | `workers`、`ports`、`completionPolicy`、`capacityType`、`gpuType`、`instanceTypeRef`、`modelMounts`、`WorkerResources`、`CapacityType*`、`ModelMountSpec` | 彻底瘦身并切断 `workspace` / `modelhub` 业务耦合 |
| `TrainTaskSpec` | **保留（共享基线）** | `image`、`workingDir`、`rdma`、`topology`、`podAnnotations`、`env`、`envFrom`、`nodeSelector`、`tolerations` | 所有角色的共享模板默认值；各角色独立继承并合并/覆盖 |
| `RoleSpec` | **收紧** | `name` (`MaxLength=24`) | 为 JobSet 63 字符 DNS-1035 Pod 名预留空间 |
| `RoleSpec` | **升级 / 新增** | `command`/`args`/`script`、`resources` (`corev1.ResourceList`)、`podLabels`/`podAnnotations`、`dependsOn`、`readyCheck`、`rendezvousScope` (`Task\|Role\|None`)、`topology`、`spreadPolicy`、`restartPolicy` (`Round\|Pod`) + `maxPodFailures`、`preStopCommand`、（第二档 `slots`） | 全功能异构角色覆盖；`rendezvousScope: None` 跳过集合通信变量；`spreadPolicy` 解决单机多副本 GPU 死锁；`preStopCommand` 支持差异化优雅退出 |
| `RoleSpec` | **移除** | `completionRequired`、`gpuType`、`instanceTypeRef` | 分别收口至 `successPolicy`、`nodeSelector` 与 `podLabels` |
| `TrainTaskVolume` | **新增** | `roles` (`[]string`, optional) | `+listType=set`, `MaxItems=8`，留空挂载到全部角色；允许互斥角色复用同一 `mountPath` |
| `InitContainerSpec` | **升级 / 新增** | `command`+`args`+`script`、`resources` (`corev1.ResourceList`)、`roles` (`[]string`)、`leaderOnly` (`bool`) | 摆脱固定 `2c/4Gi` 硬上限与全角色强制运行；对称渲染 `Requests == Limits` 保持整 Pod Guaranteed QoS |
| `SidecarSpec` | **升级 / 新增** | `command`+`args`+`script`、`resources` (`corev1.ResourceList`)、`readyCheck` (`*ReadyCheckSpec`) | 移除自定义 `cpu`/`memory`，统一 `corev1.ResourceList` 并对称渲染保持整 Pod Guaranteed QoS |
| `FaultTolerance` | **新增** | `fastFailExitCodes` (`[]int32`, ≤16, `1..255`)、`startupTimeoutSeconds` (`*int64`, 默认 `900`, `60..7200`) | 均同 `runID` 可变；启动超时自动与 `readyCheck` 窗口取最大值 |
| `TrainTaskStatus` | **升级** | `roles` (`[]RoleStatus`) | 合并从落库 `JobSet` 回读的真实规格（`name`/`replicas`/`gpuType`[自动推导]/`gpus`/`resources: corev1.ResourceList`）与实时 `{pending,running,ready,succeeded,failed}` 计数（有界 ≤ 8，O(1)） |
| `TrainTaskStatus` | **移除** | `instanceType`、`resources`、`gpuType`、`modelMounts`、`ConditionInstanceTypeReady`、`ConditionModelMountsReady` | 统一从 `status.roles[]` 读取；彻底移除外部平台 Condition |
| `TrainTaskStatus` | **新增常量** | `ReasonFastFailExitCode = "FastFailExitCode"` | 标识快失败退出码直转 `Failed` |

### 2.3 控制器配置、Helm Chart、RBAC 与代码瘦身对照

| 层级 | 彻底移除项 | 新增 / 保留项 |
| --- | --- | --- |
| 代码目录与 SPI | 删除整个 `internal/adapters/workspace/` 与 **`internal/adapters/modelhub/`**；删除 `internal/core/spi.go` 中 `ComputeFlavor`/`RDMAProfile`/`FlavorResolver`/`NamespaceDefaults`/`NamespaceDefaultsResolver`/`ResolvedModelMount`/`ModelMountResolver`/`RDMAMode*`；删除 `internal/controller/adapters_bridge.go`、`internal/controller/instancetype_test.go`、`internal/controller/modelmounts_test.go`、`internal/render/instancetype_test.go`、`test/contract/testdata/workspace.scclabs.dev_*.yaml`、`Makefile` `sync-workspace-crd` | `internal/core/spi.go` 仅保留可选的 `FaultSink`（零 CRD 侵入、默认 `NoopFaultSink`；配合标准 `SuspectedNodeFault` Event 契约可随时独立拆出） |
| CLI / `cmd/config.go` / `charts/training` | 移除 `--enable-workspace-integration`、`--enable-modelhub-integration`、`--allowed-model-namespaces`、`--spot-toleration-keys`、`--spot-priority-class`、`--guaranteed-priority-class`、`--gpu-resource-name`、`--gpu-node-label`、`--gpu-toleration-keys`；从 `hack/sync-helm-rbac.sh` 与 RBAC 彻底移除 `workspace.scclabs.dev` 与 `modelhub.scclabs.dev` | 新增：<br>• `--gpu-resource-names`（默认 `"nvidia.com/gpu"`）与 `--gpu-node-labels`（默认 `"nvidia.com/gpu.product"`，仅只读观测）；<br>• `--default-worker-cpu` / `--default-worker-memory`（默认 `"8"` / `"32Gi"`；对接外部 Mutating Webhook 设为 `""`）；<br>• `--toleration-by-resource`（默认 `"nvidia.com/gpu=nvidia.com/gpu"`，仅对申请对应资源的角色注入）；<br>• `defaultEnvByResource`（YAML 配置，默认 `nvidia.com/gpu: {TORCH_NCCL_ASYNC_ERROR_HANDLING: "1"}`，消除 Go 厂商硬编码）；<br>• `--default-scheduler-name`、`--bootstrap-image` / `--sshd-image`（可选，留空复用角色镜像）、`--extra-node-fault-patterns`；<br>• `--rdma-resource-name` 默认改为空 `""`（不假设独立集群存在 `rdma/hca` 插件）；<br>• **Helm 默认独立零门槛**（`replicaCount: 1`, `webhook.enabled: false`, `metrics.secure: false`, `metrics.port: 8080`，且 `metrics-auth-rbac.yaml` 仅在 `metrics.secure=true` 时渲染），另附 `values-production.yaml` 与 `values-workspace.yaml` |
| `internal/render` | 移除全部 Flavor / `capacityType` / `gpuType` / `inferAcceleratorVendor` / `>=8` 卡静默自动 RDMA / `bash -lc` 包装 / `WorkerResources` 辅助函数 | 新增原生 `command`+`args` vs 非登录 `script` 渲染、`EffectiveLeaderRole`、`topoSortRoles`、`JobSetName`（动态 DNS-1035 截断）、按 `topology-group` 隔离的无 Kueue `PodAffinity`、精准资源容忍与 `defaultEnvByResource`、`spreadPolicy`、`ExtractRoleGPUs`、`InferRoleGPUType`、`buildStartupProbe`、系统 `initContainer: training-bootstrap`（零权限 `hostfile`+`ssh_config`）与 `training-sshd` 原生 Sidecar |
| `internal/webhook/v1alpha1` | 移除 `DisallowInstanceTypeRef`（零外部依赖，纯静态单源校验） | — |
| `internal/controller` | 移除全部 Flavor / `ModelMount` 解析、索引与 Watch 代码 | 新增 `syncRoleSpecsFromJobSet`（从落库 `JobSet` 回读真实规格）、可配置 `startupTimeoutSeconds` 与 `extraNodeFaultPatterns`、结构化标准 `SuspectedNodeFault` Event（附 `Related: Node`） |
| `internal/metrics` & CLI | `StartupSeconds` 标签由 `instance_type` 改为 `gpu_type`（同步 `docs/dashboards/training-overview.json`）；`metering.go` 移除 `capacityType` 改记 `"queue"`；`kubectl-training` `TIER` 改 `QUEUE` | `taskEntry` 按角色 `gpuByType` 精准分桶统计 `training_active_gpus_by_namespace` |

### 2.4 目标 YAML 组合范例

#### 范例 A：独立集群开箱运行（原生 `ResourceList` + 原生 `command`/`args` + `nodeSelector` + 角色级卷 + 任意 Gang 调度器）
```yaml
apiVersion: training.scclabs.dev/v1alpha1
kind: TrainTask
metadata:
  name: standalone-h800-ddp
  namespace: training-demo
spec:
  image: pytorch/pytorch:2.4.0-cuda12.4-cudnn9-runtime
  schedulerName: volcano                                  # 可选：零耦合对接任意 K8s Gang 调度器
  priorityClassName: high-priority                        # 可选：无 Kueue 时使用原生优先级
  securityContext:
    runAsUser: 1000
    runAsGroup: 1000
    fsGroup: 1000
  checkpoint:
    dir: s3://ml-bucket/runs/h800-ddp                     # 不再强绑本地 PVC，支持对象存储 URI
  volumes:
    - name: local-dataset
      mountPath: /data
      roles: ["worker"]                                   # 仅挂载到 GPU worker，不影响纯 CPU 角色
      persistentVolumeClaim:
        claimName: lustre-dataset
        readOnly: true
  faultTolerance:
    startupTimeoutSeconds: 1800                           # 应对大镜像拉取，不再写死 15m
    fastFailExitCodes: [2, 126, 127]
  roles:
    - name: worker
      replicas: 2
      spreadPolicy: Required                              # 显式要求跨机分散（不写则默认 Preferred，单机多副本不死锁）
      nodeSelector:
        nvidia.com/gpu.product: NVIDIA-H800               # 原生 K8s 选节点，支持任意品牌加速卡
      podAnnotations:
        k8s.v1.cni.cncf.io/networks: roce-net
      resources:                                          # 对称渲染 requests == limits (Guaranteed QoS)
        cpu: "64"
        memory: 512Gi
        ephemeral-storage: 200Gi
        nvidia.com/gpu: "8"                               # 按 --toleration-by-resource 自动注入对应容忍
        rdma/roce_gdr: "2"                                # 显式声明 RDMA 资源，零隐式魔数
      preStopCommand: "kill -USR1 1 && sleep 15"
      command: ["torchrun"]                               # K8s 原生 argv，零 shell 包装、不冲 PATH
      args:
        - "--nnodes=$(PET_NNODES)"
        - "--nproc_per_node=$(PET_NPROC_PER_NODE)"
        - "--node_rank=$(PET_NODE_RANK)"
        - "--master_addr=$(PET_MASTER_ADDR)"
        - "--master_port=$(PET_MASTER_PORT)"
        - "train.py"
```

#### 范例 B：对接外部平台（Workspace Webhook + Kueue，异构 RLHF，零业务耦合）
```yaml
apiVersion: training.scclabs.dev/v1alpha1
kind: TrainTask
metadata:
  name: rlhf-verl
  namespace: team-alpha
  labels:
    kueue.x-k8s.io/queue-name: reserved
spec:
  image: example/verl-ray:v1
  leaderRole: head
  topology:
    required: cloud.provider.com/nvlink-domain
  successPolicy:
    operator: All
    targetRoles: ["head"]
  sidecars:
    - name: ray-head
      image: example/verl-ray:v1
      roles: ["head"]
      resources:                                          # 统一原生 ResourceList，保持整 Pod Guaranteed QoS
        cpu: "2"
        memory: 4Gi
      command: ["ray", "start", "--head", "--port=6379", "--dashboard-host=0.0.0.0", "--dashboard-port=8265", "--block"]
      readyCheck:
        tcpSocket: { port: 6379 }
        failureThreshold: 30
      ports:
        - name: dashboard
          containerPort: 8265
          expose: true
  roles:
    - name: head
      replicas: 1
      podLabels:
        workspace.scclabs.dev/instance-type: cpu-8c32g    # 交由外部 Mutating Webhook 展开
      topology:
        unconstrained: true                               # 有/无 Kueue 均不与 GPU 角色互相拉扯
      rendezvousScope: None                               # 非集合通信角色，不注入 MASTER_*/PET_*
      readyCheck:
        httpGet: { path: /api/gcs_healthz, port: 8265 }
      command: ["python", "run_grpo.py"]
    - name: actor
      replicas: 4
      podLabels:
        workspace.scclabs.dev/instance-type: gpu-h800-8x
        workspace.scclabs.dev/rdma: "true"
      rendezvousScope: Role                               # MASTER_ADDR/PET_* 指向 actor-0
      dependsOn:
        - role: head
          status: Ready
      script: |
        exec ray start --address="${LEADER_ADDR}:6379" --block
    - name: sandbox
      replicas: 8
      podLabels:
        workspace.scclabs.dev/instance-type: cpu-16c64g
      topology:
        unconstrained: true
      rendezvousScope: None
      restartPolicy: Pod                                  # 单沙箱崩溃原地重建，不拉崩 32 卡 actor
      maxPodFailures: 50
      dependsOn:
        - role: head
          status: Ready
      args: ["--head=$(LEADER_ADDR):6379"]                # 仅传 args，直接复用镜像内置 ENTRYPOINT
```

#### 范例 C：MPI 多机任务（零权限 `spec.hostfile` + `spec.ssh` + `training-bootstrap` InitContainer）
```yaml
apiVersion: training.scclabs.dev/v1alpha1
kind: TrainTask
metadata:
  name: mpi-nccl-allreduce
  namespace: team-alpha
spec:
  image: example/mpi-nccl:latest
  hostfile:
    format: OpenMPI
    roles: ["worker"]                                     # 由系统 initContainer training-bootstrap 生成（零 ConfigMap 权限）
  ssh:
    secretName: mpi-ssh-key                               # kubelet 0400 挂载，控制器零 Secret 权限
    port: 2222
    serverRoles: ["worker"]                               # 自动拉起非特权 sshd 原生 Sidecar + TCP 2222 startupProbe
  successPolicy:
    operator: All
    targetRoles: ["launcher"]
  roles:
    - name: worker
      replicas: 2
      slots: 8
      resources:
        cpu: "64"
        memory: 512Gi
        nvidia.com/gpu: "8"
        rdma/roce_gdr: "2"
      command: ["sleep", "infinity"]
    - name: launcher
      replicas: 1
      topology:
        unconstrained: true
      rendezvousScope: None
      resources:
        cpu: "4"
        memory: 8Gi
      dependsOn:
        - role: worker
          status: Ready                                   # 等全部 worker 的 sshd:2222 就绪后再跑 mpirun
      script: |
        mpirun --hostfile "${TRAINING_HOSTFILE}" -np 16 ./allreduce
```

---

## 3. 校验与 CRD CEL 完整规则清单

遵循单源校验原则（`pkg/validation/` 与 CRD CEL 1:1 对齐，Webhook 与 Controller 纵深防御共用，零外部依赖）：

| 校验项 | CRD CEL 规则 | Go 单源校验（`pkg/validation/`） |
| --- | --- | --- |
| `spec.roles` 非空与上限 | `MinItems=1`, `MaxItems=8` | `len(spec.Roles) < 1 \|\| len(spec.Roles) > 8` |
| 角色名唯一、DNS-1123、≤24、非保留前缀 | `MaxLength=24`、排除 `role`/`pet`/`pet-*` + `+listMapKey=name` | 更新 `validateRoleIdentity` 上限为 24 |
| `command`+`args` 与 `script` 互斥与原子继承（顶层/Role/InitContainer/Sidecar 共用） | `!(has(self.script) && size(self.script) > 0 && ((has(self.command) && size(self.command) > 0) \|\| (has(self.args) && size(self.args) > 0)))`；每个角色自身或顶层至少提供 `command`/`args`/`script` 之一 | 校验无 NUL 字节、`command` ≤64 项、`args` ≤128 项、`script` ≤64KiB；角色一旦设置 `{command, args, script}` 中任一字段即**作为整体原子替换**顶层执行声明（未设任何一项时整体继承顶层），杜绝顶层 `command` 与角色 `args` 意外拼接 |
| `resources`（`corev1.ResourceList`） | 主容器 ≤16 项、Sidecar/InitContainer ≤8 项；禁止 `hugepages-*`；所有值严格 `> 0` | 键名合法；主容器单角色至多一种加速卡且为整数；显式 RDMA 资源禁止与 `rdma: false` 同设；Sidecar/InitContainer 禁止加速卡/RDMA 并校验安全上限（如 `cpu<=16`, `memory<=64Gi`, `ephemeral-storage<=200Gi`） |
| `podLabels` / `podAnnotations`（顶层与角色级） | 各 `MaxProperties=32`；禁止 `kueue.x-k8s.io/`、`training.scclabs.dev/`（`podLabels` 额外禁止 `app.kubernetes.io/` 与 `jobset.sigs.k8s.io/`） | 校验 K8s Label/Annotation 键/值规范且无保留前缀 |
| `volumes[].roles` & `mountPath` 冲突 | `volumes[].roles` 全部匹配 `spec.roles[].name`；两卷角色作用域有交集（任一留空或有公共角色）时 `mountPath` 禁止相等或嵌套 | 按角色维度检查 `mountPath` 重叠及保留路径（`/dev/shm`、`/var/run/training`、`/proc`、`/sys`、`/dev`） |
| `initContainers[]` / `sidecars[]` 作用域 | `leaderOnly` 与 `roles` 互斥；`roles` 全部匹配 `spec.roles[].name`；名称禁止保留容器名 `"node"`、`"training-bootstrap"`、`"training-sshd"` | 同左 |
| `spec.leaderRole` & `spec.successPolicy` | `leaderRole` 与 `successPolicy.targetRoles` 均匹配 `spec.roles[].name` | 校验 `Operator` 属于 `""\|All\|Any`、无重复且均存在 |
| `roles[].dependsOn` 与 DAG 无环 | `RoleSpec`: `MaxItems=5`、禁止自依赖；`TrainTaskSpec`: 引用存在 + 2-cycle 检测 | 上限 5、`status` 属于 `Ready\|Complete`、无重复、引用存在、**Kahn 算法完整 DAG 环检测** |
| `TopologySpec` 与 `SpreadPolicy` | `required`/`preferred`/`unconstrained=true` 至多一项；`spreadPolicy` 枚举 `Preferred\|Required\|None` | `validateTopology` 作用于顶层与每个 role；若角色最终启用 `hostNetwork: true` 且显式 `spreadPolicy: None` 则拒绝 |
| `roles[].restartPolicy` / `maxPodFailures` | `maxPodFailures` 仅 `restartPolicy == 'Pod'` 允许且 `1..100` | 同左 |
| `roles[].rendezvousScope` & 分级保留环境变量 | `rendezvousScope` 枚举 `Task\|Role\|None`；`CoreReservedEnvNames` 全部位置禁覆写；`RendezvousReservedEnvNames`（`NNODES`/`NODE_RANK`/`MASTER_ADDR`/`MASTER_PORT`/`PET_*`）仅在 `rendezvousScope != None` 时禁覆写 | `pkg/naming` 拆分 `CoreReservedEnvNames()` 与 `RendezvousReservedEnvNames()`，与 CRD CEL 1:1 同步（受 `consistency_test.go` Gate 2 校验） |
| `spec.schedulerName` / `priorityClassName` / `securityContext` / `preStopCommand` / `checkpoint` | `schedulerName` DNS-1123 ≤63；`priorityClassName` DNS-1123 子域名 ≤253；`runAsUser`/`runAsGroup`/`fsGroup >= 0`；`preStopCommand` ≤512；`checkpoint.dir` 允许绝对路径（非 `/` 及保留路径）或对象存储 URI（`s3://`/`oss://`/`gs://`/`cos://`/`az://`） | 同左；本地路径 `checkpoint.dir` 未命中可写 PVC 时改为 `CollectWarnings` 告警而非硬拒绝 |
| `readyCheck`（Role & Sidecar 共用） | `tcpSocket`/`httpGet`/`exec` 三选一；端口 `1..65535`；HTTP path `/` 开头无空格；`exec.command` 1–16 项无 NUL；`failureThreshold` `1..360` | 复用统一 `validateReadyCheck` |
| `spec.hostfile` / `spec.ssh` | `hostfile.format` 枚举、角色存在；`ssh.serverRoles` 非空且均存在、`port` `1024..65535`、key 文件名安全；`role.slots >= 1` | 同左；保留卷名 `"training-runtime"`/`"training-ssh-key"` 与保留路径 `/var/run/training` 校验 |
| `faultTolerance` | `fastFailExitCodes` ≤16 项 `1..255`；`startupTimeoutSeconds` `60..7200` | 同左（均同 `runID` 可变） |
| DNS-1035 任务名首字符 | 对象级 CEL：`self.metadata.name.matches('^[a-z].*')` | `validateMetadata` 校验 `task.Name` 首字符 `[a-z]` |
| `runID` 冻结与 Gate 1 反射一致 | 移除旧字段，纳入 `args`/`leaderRole`/`successPolicy`/`podLabels`/`spreadPolicy`/`schedulerName`/`priorityClassName`/`securityContext`/`preStopCommand`/`hostfile`/`ssh`；**所有 4 处 `ResourceList`（`spec.resources`、`roles[].resources`、`initContainers[].resources`、`sidecars[].resources`）在更新 CEL 中均采用 `quantity(string(...)).compareTo(...) == 0` 语义等价比较**（禁止对含 `ResourceList` 的列表直接用 `self.roles == oldSelf.roles`，否则 `"1000m"` 与 `"1"` 会在 CEL 与 Go 间产生分歧） | `FrozenSpecFields` / `MutableSpecFields` 与 `ValidateRunIDImmutability` 同步（`rolesEqual`/`volumesEqual`/`initContainersEqual`/`sidecarsEqual` 全部使用 `resourceListSemanticEqual` 覆盖所有子字段） |

---

## 4. 渲染层、原生机制与外部 Webhook 协同设计（`internal/render/`）

### 4.1 原生资源、Guaranteed QoS、自适应 `/dev/shm`、精准容忍与零隐式 RDMA

1. **角色资源合并与默认注入开关（主容器 / Sidecar / InitContainer 统一 Guaranteed QoS）**：
   - 主容器按 key 合并 `spec.resources` 与 `role.resources`（角色优先）：
     - 当合并结果非空，或配置了非空 `--default-worker-cpu`/`--default-worker-memory`：按配置补齐缺省 `cpu`/`memory` 并**对称写入 `Requests` 和 `Limits`**（Guaranteed QoS）；
     - **对接外部 Mutating Webhook（如 Workspace）时**，设置 `--default-worker-cpu=""`、`--default-worker-memory=""`：若角色未显式写 `resources`，渲染空 `ResourceRequirements`，交由外部 Webhook 注入，彻底避免假默认值冲突；
     - 未显式声明加速卡即 `0` GPU（纯 CPU）。
   - **Sidecar 与 InitContainer（含系统 `training-bootstrap` 与 `training-sshd`）**：全部按 `Requests == Limits` 对称渲染（如 `training-bootstrap` `100m/128Mi`，`training-sshd` `100m/128Mi`，用户自定义 Sidecar 默认 `500m/1Gi`、InitContainer 默认 `1/2Gi`），确保添加 Sidecar/InitContainer 后**整 Pod 依然维持真正的 Guaranteed QoS**，绝不意外降级为 Burstable。
2. **自适应 `/dev/shm` `sizeLimit`**：
   - 角色最终渲染的 `limits.memory > 0` 时，按 `memory * sharedMemoryRatio` 设置 `dshm` `emptyDir.SizeLimit`；
   - `limits.memory` 为空（交由外部 Webhook 注入）时，渲染**不写死 `sizeLimit` 的 `emptyDir{Medium: Memory}`**（受容器最终 cgroup memory limit 严格约束，既防打爆宿主机，也消除 8×H800 被 16Gi 卡死的风险）。
3. **取消 `>=8` 卡静默自动 RDMA 魔数**：
   - `rdmaOn` 仅在以下两种**显式条件**下为 `true`：
     1. 角色最终 `resources` 包含显式 RDMA 扩展资源（`rdma/*` 或非空 `--rdma-resource-name`）；
     2. 用户显式设置了 `role.rdma: true` 或 `spec.rdma: true`（此时若 `resources` 未声明且 `--rdma-resource-name != ""`，按 `--rdma-resource-name` × `--rdma-per-worker` 补齐）。
   - `rdma == nil` 且未声明 RDMA 资源时**不再静默注入 `rdma/hca` 或 `hostNetwork`**，独立以太网/公有云集群 2×8 卡零阻塞开箱即跑。
4. **按资源名精准注入容忍（`--toleration-by-resource`）与通信默认变量（`defaultEnvByResource`）**：
   - 仅当角色最终 `resources` 包含 `tolerationByResource` 映射中的资源键（如 `nvidia.com/gpu`）时，才自动追加对应的 `<taintKey>:NoSchedule` 容忍；纯 CPU 角色绝不自动容忍 GPU 污点。
   - 删除 Go 硬编码的 `inferAcceleratorVendor`；改为遍历 `opts.DefaultEnvByResource`，仅当角色最终 `resources` 命中对应资源键时注入相应默认环境变量（用户 `spec.env`/`role.env` 可覆盖）。

### 4.2 原生 `command`+`args`、非登录 `script`、`preStopCommand` 与系统 `training-bootstrap`

1. **执行语义分离与原子继承**：
   - 继承规则：若角色未设置 `role.command`、`role.args`、`role.script` 中的任何一项，则整体继承顶层 `{spec.command, spec.args, spec.script}`；只要角色设置了其中任一项，即**整体替换**顶层执行配置，不跨层混拼 `command` 与 `args`。
   - 角色最终选择 `command` / `args`（未设 `script`）且未启用 `debug.retainOnFailureSeconds` 时：**直接透传为 `Container.Command` 与 `Container.Args`**，零 shell 包装，兼容 distroless 镜像、镜像原生 `ENTRYPOINT` 与 PID 1 信号直达。
   - 选择 `script` 时：使用**非登录 shell**执行 `if command -v bash >/dev/null 2>&1; then exec bash -c "$0"; fi; exec sh -c "$0"`（去掉 `-l` 避免 `/etc/profile` 重写 conda/CUDA `PATH`）。
   - 启用 `debug.retainOnFailureSeconds > 0`（且 `restartPolicy != Pod`）时：`script` 模式沿用现有捕获包装；`command`/`args` 模式使用 `/bin/sh -c '<trap+wait+hold> "$@"' _ <cmd> <args...>` 转发 `argv`（要求容器含 `/bin/sh`；若角色仅设置 `args` 而未设置 `command` 则校验提示开启 `debugHold` 需显式指定 `command` 或改用 `script`）。
   - `PET_NPROC_PER_NODE` 注入：渲染期已知加速卡数 `> 0` 直接静态注入；若 `resources` 留空交由外部 Webhook 注入，则 `script` 模式在引导段动态探测（优先保留环境已有值，依次探测设备环境变量、`/dev/nvidia*`/`/dev/davinci*`、`nvidia-smi -L`，兜底 `1`），原生 `command`/`args` 模式不伪造错误的 `1`（由用户使用 `torchrun --nproc_per_node=gpu` 或外部 Webhook 注入）。
2. **角色级 `preStopCommand`**：优先取 `role.preStopCommand`，其次 `spec.preStopCommand`；任意角色有 `preStopCommand` 或配置了 `spec.checkpoint` 时，默认 `terminationGracePeriodSeconds` 抬升至 `120s`（可由 `spec.terminationGracePeriodSeconds` 覆盖）。
3. **零权限 `spec.hostfile` 与 `spec.ssh` 解耦主容器及非 root `sshd` 兼容细节**：
   - 启用 `spec.hostfile` 或 `spec.ssh` 时，挂载内部 `emptyDir` `training-runtime`（`sizeLimit: 16Mi`）至 `/var/run/training`，由系统自动合成的轻量普通 `initContainer: training-bootstrap`（镜像优先 `--bootstrap-image`，留空复用该角色镜像；**注意：若主容器为无 `/bin/sh` 的 distroless 镜像且启用了 `hostfile`/`ssh`，运维需配置 `--bootstrap-image` 指向极简 POSIX shell 镜像**；资源 `100m/128Mi` Guaranteed QoS）在主容器启动前物化：
     - `/var/run/training/hostfile`、`hostfile.<role>` 与 `topology.json`（`slots` 优先 `role.slots`，其次渲染期已知加速卡数或 CPU 核数，均未知兜底 `1`；搭配外部 Webhook 按 `podLabels` 注入 GPU 时建议显式填 `role.slots`）；
     - `ssh.clientRoles`（留空默认 `spec.roles[]` 全部角色，同时支持 `launcher -> worker` 与对称 `worker-0 -> worker-N` 拓扑）的非交互 `/var/run/training/ssh/config`（`StrictHostKeyChecking=no`、`UserKnownHostsFile=/dev/null`、`Port=<port>`、`IdentityFile=/var/run/training/ssh-keys/<privateKeyFile>`，并注入 `TRAINING_SSH_CONFIG`/`OMPI_MCA_plm_rsh_args`/`PDSH_SSH_ARGS_APPEND`）；
     - `ssh.serverRoles` 的 `/var/run/training/ssh/sshd_config` 与临时 HostKey（若 `ssh.hostKeyFile` 未指定，在 `training-bootstrap` 内自动调用 `ssh-keygen -t ed25519 -N "" -f /var/run/training/ssh/ssh_host_ed25519_key` 生成，否则引用 Secret 中的 `hostKeyFile`）；**关键非 root 兼容参数**：`sshd_config` 必须显式写入 `Port <port>`、`PidFile /var/run/training/ssh/sshd.pid`、`UsePAM no`、`StrictModes no`（规避 K8s Secret 卷 `root:root` 属主导致非 root `runAsUser` 下 OpenSSH 拒绝 `authorized_keys` 的经典故障）、`PasswordAuthentication no`、`PubkeyAuthentication yes`；
   - 参与 `ssh`（服务端或客户端）的角色均以 `0400` 只读挂载用户 Secret 至 `/var/run/training/ssh-keys`；`ssh.serverRoles` 自动合成非特权原生 Sidecar `training-sshd`（镜像优先 `ssh.image` → `--sshd-image` → 角色自身镜像，执行 `/usr/sbin/sshd -D -e -f /var/run/training/ssh/sshd_config`，`100m/128Mi` Guaranteed QoS + TCP `port` `startupProbe`）。
   - **收益**：主容器即便使用原生 `command`/`args` 或无 shell 镜像，也能直接消费 `/var/run/training/*`，兼容非 root `securityContext`，且控制器全程零 `ConfigMap`/零 `Secret` 权限。

### 4.3 调度、无 Kueue 拓扑隔离、`podLabels` 合并、依赖拓扑排序与 63 字符名称预算

1. **`podLabels` / `podAnnotations` 分层合并**：
   - `PodTemplate.Labels`：`passthrough(TrainTask.Labels)` → `spec.podLabels` → `role.podLabels` → 平台保留控制标签（`ObjectLabels`、`RoleLabel`、可选 `TopologyGroupLabel`）；
   - `PodTemplate.Annotations`：`propagatedAnnotations(TrainTask)` → `spec.podAnnotations` → `role.podAnnotations` → 平台注解（`DebugHoldAnnotation`、Kueue TAS 拓扑注解）。
2. **`spreadPolicy` 与无 Kueue `topology-group` 隔离**：
   - 主机反亲和按 `effectiveSpreadPolicy(task, rr, useHostNetwork)` 决定：`useHostNetwork == true` 强制 `Required`；否则取 `role.spreadPolicy` > `spec.spreadPolicy` > 默认 **`Preferred`**（`weight: 100`）；`None` 不生成 `PodAntiAffinity`。
   - 拓扑亲和：`effectiveTopology(task, rr)` 优先级 `role.topology` > `spec.topology`：
     - 有 Kueue：`required`/`preferred`/`unconstrained: true` 分别渲染对应 `kueue.x-k8s.io/podset-*-topology` 注解；
     - 无 Kueue（独立模式）：对参与非空拓扑约束的角色打标签 `training.scclabs.dev/topology-group: <sha256_8(topoKey)>`，`PodAffinity` 仅匹配同一 `round` + 同一 `topology-group` 的 Pod；`unconstrained: true` 或无约束角色不打标签、不建 `PodAffinity`，彻底杜绝 CPU 角色与 GPU 角色互相拉扯。
3. **独立集群原生调度与身份字段**：
   - `PodSpec.SchedulerName`：`spec.schedulerName` > `opts.DefaultSchedulerName`；
   - `PodSpec.PriorityClassName`：`spec.priorityClassName`；
   - `PodSpec.SecurityContext`：在强制保留 `SeccompProfile: RuntimeDefault` 的基础上合并 `spec.securityContext.{runAsUser, runAsGroup, fsGroup, runAsNonRoot}`。
4. **稳定拓扑排序与 JobSet 映射**：
   - `topoSortRoles(roles)` 执行入度为 0 且原下标最小的稳定 Kahn 排序（≤8 项，零堆分配），满足上游 `jobset v0.13.0` Webhook 前置依赖约束；
   - `DependsOn` 1:1 映射；`BackoffLimit` 在 `restartPolicy == Pod` 时设为 `*maxPodFailures`（默认 `10`），否则 `0`；`SuccessPolicy` 映射 `OperatorAll`/`OperatorAny` 与 `TargetReplicatedJobs`；`Coordinator` 保持 `nil`；
   - `applyQueueMetadata` 仅保留 `kueue.x-k8s.io/queue-name` + `spec.suspend: true` 与显式 `kueue.x-k8s.io/priority-class` 透传；
   - `rolePlatformEnv` 按 `rendezvousScope` 渲染：`Task` 指向 `EffectiveLeaderRole(task)`，`Role` 指向本角色 rank-0，`None` 跳过 `MASTER_*`/`NNODES`/`NODE_RANK`/`PET_*`；
   - `ReadyCheck`（Role & Sidecar）渲染为 `StartupProbe`；
   - `naming.QualifiedNameWithLimit` + `render.JobSetName(task, round)` 按各角色最大后缀开销（≤37）动态截断 `jobSetName` 至 `<= 63 - maxRoleOverhead`，确保所有生成的 Job/Pod 名恒 ≤ 63 字符且满足 DNS-1035。

---

## 5. 控制器状态机、落库回读、标准故障事件与缓存改造

### 5.1 缓存保留项（`cmd/cache.go`）
1. **`transformJobSet`**：保留 `js.Spec.Suspend`、`js.Status.Conditions`、`js.Status.ReplicatedJobsStatus`（≤8 项），以及每个 `ReplicatedJob` 极精简规格摘要（`{Name, Template.Spec.Completions, MainContainer.Resources.Limits, PodSpec.NodeSelector}`），支持控制器零额外 API 调用回填 `status.roles[]`。
2. **`trimContainerStatuses`**：保留 `Started: s.Started`（`*bool`），供 `detectDebugHoldPod` 精准区分 `startupProbe` 进行中与 `DebugHolding`。

### 5.2 零耦合落库 `JobSet` 回读与 0-GPU 任务热路径修复（`lifecycle.go` & `reconcile.go`）
彻底删除全部 `FlavorResolver` / `ModelMountResolver` 逻辑，新增 **`syncRoleSpecsFromJobSet(task, js, opts)`**：
- 在 `r.Create(ctx, js)` 成功后（此时 `js` 已包含外部 Mutating Webhook 注入的真实 `Resources` 与 `NodeSelector`）以及后续 `observeRound` 中，按 `task.Spec.Roles` 顺序对齐 `js.Spec.ReplicatedJobs`（保留已有的实时副本计数 `{Pending,Running,Ready,Succeeded,Failed}`）：
  - 回读主容器 `node` 的 `Resources.Limits`（回退 `Requests`）写入 `status.roles[i].resources`；
  - 按 `--gpu-resource-names` 计算 `status.roles[i].gpus` 并汇总 `status.resolvedTotalGPUs`；
  - 按 `--gpu-node-labels` 从 `PodSpec.NodeSelector` 推导只读 `status.roles[i].gpuType`（无加速卡为空）；
- **修复现有 0-GPU 重复回填缺陷**：不再用 `task.Status.ResolvedTotalGPUs > 0` 判断是否已同步（纯 CPU 任务 `ResolvedTotalGPUs == 0` 会导致旧逻辑每轮 reconcile 重复计算）；直接基于缓存中已裁剪的 `h.obj` 零 API 开销幂等对齐，并在 `reconcile.go` 的 `equalRoleStatuses` 中使用 `resourceListSemanticEqual` 比较 `Resources`、覆盖全部新增计数字段（通过 `invariants_test.go` 的 `TestEqualStatusCoversAllFields` 反射门禁）。

### 5.3 状态机增强、自适应启动超时与标准故障信号（`observe.go`、`fault_diagnosis.go` & `delta.go`）
1. **`DebugHolding` 与 `ReadyCheck` 正交**：`detectDebugHoldPod` 在 `cs.Started != nil && !*cs.Started`（执行 `startupProbe` 中）时绝不误触发 `DebugHolding`。
2. **可配置与自适应启动超时（含下游 `dependsOn` 精确计时锚点）**：
   - 基础超时读 `task.Spec.EffectiveStartupTimeoutSeconds()`（默认 `900s`），若角色配了 `readyCheck`，该角色窗口 `roleStartupTimeout(task, role)` 取 `max(baseTimeout, initialDelay + period * failureThreshold + 60s)`（封顶 `7200s`）；
   - **下游角色超时锚点**：进入 `PhaseRunning` 后 `task.Status.StartingSince` 已清空，且下游 `Pending/Unschedulable` Pod 的 `Status.StartTime` 为 `nil`；因此在 `observeRunningRound` 守护下游角色时，以 **`Pod.CreationTimestamp`**（Pod 尚未创建时取子 `Job.CreationTimestamp`）作为启动超时起算点，确保下游角色因资源不足或镜像拉取卡死时同样能精准触发超时保护。
3. **Pod 归一化与分阶段启动（`dependsOn`）**：
   - `latestPodsPerIndex(pods)` 在无重复 index 热路径零分配；存在 `restartPolicy: Pod` 重建 Pod 时按 `(role, index)`（以 `CreationTimestamp` + `UID` 决胜）取最新 Pod，供 `refreshWorkers`（单遍填充 `status.workerSummary` 与 `status.roles[i]` 5 项计数）、`allRunning`、`detectStartupFailure` 与 `detectWorkerFailure` 使用；
   - 存在 `dependsOn` 时，根角色（`len(dependsOn) == 0`）全部最新 Pod `Running && Ready` 或 `Succeeded` 即转 `PhaseRunning` 并开启 `SegmentStartedAt`；运行期在 `observeRunningRound` 中持续守护下游未就绪角色（镜像/配置错误、按 `expectedReadyJobs` 检测 `JobCreationFailed` 与基于 `CreationTimestamp` 的单角色启动超时）。
4. **`FastFailExitCodes`、`restartPolicy: Pod` 竞态保护与 `successPolicySatisfied`**：
   - **`FastFailExitCodes` 完整闭环**：`detectWorkerFailure` 与 `enrichTerminalFailure` 在排除节点不健康（`NodeFailure`）与驱逐抢占（`Preempted`）后，若首个失败容器的 `ExitCode` 命中 `task.Spec.FaultTolerance.FastFailExitCodes`（含 `DebugHolding` 释放/到期后退出的容器），直接返回 `trainingv1alpha1.ReasonFastFailExitCode`；`finishRound` 遇到 `ReasonFastFailExitCode` 时直接调用 `r.terminal(task, now, trainingv1alpha1.PhaseFailed, reason, ...)`，**不递增 `RestartCount`、不进入 `PhaseRecovering`**；
   - **`restartPolicy: Pod` 重建窗口竞态保护**：当 `Pod` 模式角色的某个副本异常退出（`PodFailed`）而 K8s Job 控制器尚未创建出替代 Pod 的短暂窗口内，`latestPodsPerIndex` 返回的仍是该 `PodFailed` 对象；`detectStartupFailure` 与 `detectWorkerFailure` **必须豁免 `restartPolicy == Pod` 角色的普通容器退出与 `PodFailed`**（仅保留 `InvalidImageName`/`CreateContainerConfigError` 等确定性配置错误快速拦截），交由子 `Job.spec.backoffLimit`（`maxPodFailures`）驱动原地重建，仅当重试耗尽导致底层 `JobSet` 自身进入 `Failed` 时才结束本轮；
   - `successPolicySatisfied(task, pods)` 完整覆盖 `All`/`Any`/`targetRoles`，防止 JobSet 清理非目标角色被误判为 `ReasonPreempted`。
5. **可扩展硬件故障检测与事务一致的标准 `SuspectedNodeFault` Event 契约**：
   - 启动时加载 `--extra-node-fault-patterns` 编译校验并追加到内置 `greyFaultPatterns`；
   - 在 `internal/controller/delta.go` 中为 `deferredEvent` 增加可选 `related runtime.Object` 字段（传入 `r.Recorder.Eventf(task, ev.related, ...)` 的第二个参数），并将 `FaultSink.ReportSuspectedNode` 同样推迟到 `roundMetricDelta.apply`（即 **`Status().Patch` 乐观锁提交成功之后**）再执行，彻底消除状态冲突重试导致的重复 Event 与重复 `NodeReport`；
   - 节点隔离统一发出标准 `SuspectedNodeFault` Event（携带 `Related: &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: nodeName}}` 与脱敏证据），供任意外部节点治理系统（NVSentinel / NPD / 自研组件）零适配订阅；`internal/adapters/nodehealth` 保持默认关闭且标记为可独立拆出的外挂适配。

---

## 6. 指标、审计日志与 CLI 配套改造

1. **控制面指标（`internal/metrics/metrics.go` & `store.go`）**：
   - `taskActiveGPUs` 优先读 `ResolvedTotalGPUs`，其次累加 `status.roles[i].Replicas * status.roles[i].GPUs`；
   - `taskEntry` 按角色 `gpuByType map[string]int64` 精确分桶统计 `training_active_gpus_by_namespace{namespace,gpu_type}`；
   - `StartupSeconds` 标签由 `instance_type` 统一改为 `gpu_type`（同步更新 `docs/dashboards/training-overview.json`）。
2. **审计日志（`internal/controller/metering.go`）**：`closeSegment` 将 `"capacityType"` 替换为 `"queue", render.QueueName(task, r.Options)`。
3. **`kubectl-training`（`cmd/kubectl-training/main.go`）**：`cmdList` 将 `TIER` 替换为 `QUEUE`；`displayTaskGPUs` 读取 `ResolvedTotalGPUs` / `status.roles[].GPUs`；`findWorkerPod` 默认定位 `EffectiveLeaderRole(task)` 并优先选中最新 Pod。

---

## 7. 独立运行与外部生态（Workspace / Kueue / Gang 调度器）协同契约

### 7.1 纯独立集群开箱部署（零前置依赖）
- **唯一前置依赖**：Kubernetes 集群 + `sigs.k8s.io/jobset` CRD/Controller（无需 Kueue、cert-manager、Workspace、ModelHub、NodeHealth）。
- **Helm 默认配置（`charts/training/values.yaml`）**：
  - `replicaCount: 1`、`leaderElection: false`、`webhook.enabled: false`（依靠 1:1 CRD CEL + Controller 纵深防御）、`metrics.secure: false`、`metrics.port: 8080`（同时 `hack/sync-helm-rbac.sh` 生成的 `metrics-auth-rbac.yaml` 仅在 `metrics.enabled && metrics.secure` 时启用，避免独立模式创建多余的集群级 `tokenreviews`/`subjectaccessreviews` RBAC）、`controller.rdmaResourceName: ""`、`controller.tolerationByResource: "nvidia.com/gpu=nvidia.com/gpu"`、`controller.defaultEnvByResource: {"nvidia.com/gpu": {"TORCH_NCCL_ASYNC_ERROR_HANDLING": "1"}}`。
- 另提供 **`charts/training/values-production.yaml`**（开启 `replicaCount: 2`、`leaderElection: true`、`podDisruptionBudget`、`webhook.enabled: true` + `certManager`、`metrics.secure: true`、`metrics.port: 8443`）与 **`charts/training/values-workspace.yaml`**（对接 Workspace Webhook 模板）。
- **无 Kueue 的 Gang 调度**：通过 `spec.schedulerName`（或 `--default-scheduler-name`）+ `spec.podLabels`/`podAnnotations` 零耦合接入 Volcano / YuniKorn / scheduler-plugins Coscheduling / KAI Scheduler。

### 7.2 对接 Workspace + Kueue 协同契约
1. **Workspace Mutating Webhook 前置确认（`workspace` 仓库）**：
   - 拦截 `JobSet` 创建时，按每个 `spec.replicatedJobs[i].template.spec.template.metadata.labels["workspace.scclabs.dev/instance-type"]` 独立展开 CPU/Memory/GPU/EphemeralStorage/NodeSelector/Tolerations/RDMA（未设时回退 `JobSet` 标签或 `Workspace` 默认机型）；
   - 依据 `kueue.x-k8s.io/queue-name` 统一管控队列与 `WorkloadPriorityClass`；
   - 若开启 `hostNetwork: true`，需同步补齐主机硬反亲和（PSA `baseline` 集群则无冲突）。
2. **`charts/training/values-workspace.yaml` 推荐配置**：
   ```yaml
   controller:
     defaultWorkerCPU: ""
     defaultWorkerMemory: ""
     gpuResourceNames: "nvidia.com/gpu,amd.com/gpu,huawei.com/Ascend910"
     gpuNodeLabels: "workspace.scclabs.dev/gpu-model,nvidia.com/gpu.product"
     passthroughLabelPrefixes: "workspace.scclabs.dev/"
     allowHostNetwork: false
     allowRDMAIPCLock: false
   ```
3. **模型与数据集缓存对接**：模型缓存统一通过标准 CSI Driver（Fluid / JuiceFS / ModelHub CSI）以原生 `spec.volumes[]` 挂载，或由上层编排器 / `initContainers[]` 预热；Kueue 短超时 `waitForPodsReady` 与长耗时 `dependsOn: Complete` 的交互边界写入 `docs/crd.md` 与 `docs/operations.md`。

---

## 8. 分阶段实施路线与文件级改动清单

### Phase 1：API Schema、CRD CEL、单源校验与命名工具（第一档）
- [ ] `api/v1alpha1/traintask_spec.go`：
  - 移除 `WorkerResources`、`CapacityType*`、`ModelMountSpec`、`TrainTaskSpec.{Workers,Ports,CompletionPolicy,CapacityType,GPUType,InstanceTypeRef,ModelMounts}`、`RoleSpec.{CompletionRequired,GPUType,InstanceTypeRef}`、`CheckpointSpec.PreStopCommand`、`SidecarSpec.{CPU,Memory}`；
  - `command`+`args` 回归原生 `argv` 并保留 `script`（顶层/Role/InitContainer/Sidecar 统一）；`resources` 全部升级为单层 `corev1.ResourceList`；`Roles` 必填（1–8）、`RoleSpec.Name` ≤ 24；
  - 新增 `LeaderRole`、`SuccessPolicy*`、`PodLabels`（顶层+角色）、`RoleSpec.PodAnnotations`、`SpreadPolicy`（顶层+角色）、`SchedulerName`、`PriorityClassName`、`SecurityContext`（`PodSecurityContextSpec`）、`PreStopCommand`（顶层+角色）、`RoleDependency*`、`RoleRestartPolicy`、`RendezvousScope`（`Task|Role|None`）、`ReadyCheckSpec`（Role & Sidecar）、`TopologySpec.Unconstrained`、`TrainTaskVolume.Roles`、`InitContainerSpec.{Roles,LeaderOnly}`、`FaultTolerance.{FastFailExitCodes,StartupTimeoutSeconds}`（及第二档 `HostfileSpec`、`SSHSpec`、`RoleSpec.Slots`）。
- [ ] `api/v1alpha1/traintask_types.go`：更新全量创建/更新 CEL 规则（含原生 `command`/`args`/`script`、分级保留环境变量、角色级卷冲突、单层 `ResourceList` 等价冻结、依赖 2-cycle、DNS-1035 任务名首字符、新冻结字段清单）；删除 `EffectiveWorkers()`、`EffectiveCapacityType()`；新增 `EffectiveStartupTimeoutSeconds()`。
- [ ] `api/v1alpha1/traintask_status.go`：升级 `RoleResourceSummary` → `RoleStatus`（移除 `InstanceType`，升级 `Resources: corev1.ResourceList`、新增 `GPUs` 与 5 项实时副本计数）；移除顶层 `InstanceType`/`Resources`/`GPUType`/`ModelMounts`/`ResolvedModelMount` 与 `ConditionInstanceTypeReady`/`ConditionModelMountsReady`；新增 `ReasonFastFailExitCode`。
- [ ] `pkg/naming/naming.go` & `validate.go`：新增 `QualifiedNameWithLimit`；拆分 `CoreReservedEnvNames()` 与 `RendezvousReservedEnvNames()`；新增保留容器名 `"training-bootstrap"`/`"training-sshd"` 与保留路径/卷名常量。
- [ ] `pkg/validation/validation.go`、`spec.go` & `mounts.go`：移除 `DisallowInstanceTypeRef`、`DisallowModelMounts`、`SkipModelMountPaths`、`CollectNonModelMountPaths`、`LabelInstanceType`、`CapacityType`、`ModelMounts` 校验；同步 `FrozenSpecFields`/`MutableSpecFields` 与 `ValidateRunIDImmutability`（含 `resourceListSemanticEqual`）；补齐全部新增字段的单源校验（含按角色作用域的 `volumes[].mountPath` 冲突检查）与 `CollectWarnings`（含本地 `checkpoint.dir` 提示）。
- [ ] 执行 `make manifests generate` 同步 CRD 与 DeepCopy。

### Phase 2：拆除外部业务适配层与渲染层全面机制化重构（第一档）
- [ ] **拆除 `workspace` 与 `modelhub` 耦合**：删除 `internal/adapters/workspace/`、`internal/adapters/modelhub/`、`internal/controller/adapters_bridge.go`、`internal/controller/instancetype_test.go`、`internal/controller/modelmounts_test.go`、`internal/render/instancetype_test.go`、`test/contract/testdata/workspace.scclabs.dev_*.yaml`；清理 `internal/core/spi.go`、`Makefile`（`sync-workspace-crd`）、`hack/sync-helm-rbac.sh`、`cmd/main_test.go` 中全部 `workspace.scclabs.dev` 与 `modelhub.scclabs.dev` 引用；执行 `make manifests` 重新生成最简 RBAC。
- [ ] `internal/render/types.go`、`runtime.go`、`pod.go`、`scheduling.go`、`mounts.go`、`network.go`、`debug.go`：
  - 废除全部 Flavor / `capacityType` / `gpuType` / `inferAcceleratorVendor` / `>=8` 卡静默 RDMA / `bash -lc` 逻辑；
  - 实现全容器 Guaranteed QoS（主容器/Sidecar/InitContainer 统一 `corev1.ResourceList`）、可空默认资源、自适应 `dshm` `sizeLimit`、精准 `--toleration-by-resource` 与 `defaultEnvByResource`、显式 RDMA 规则；
  - 实现原生 `command`+`args` 透传、非登录 `script` 执行（`bash -c`/`sh -c`）、`debugHold` `argv` 包装、`preStopCommand`、`volumes[].roles`、`initContainers[].{roles,leaderOnly}`、`schedulerName`、`priorityClassName`、受控 `securityContext`；
  - 实现 `podLabels`/`podAnnotations` 合并、`spreadPolicy`、无 Kueue `topology-group` 隔离、`EffectiveLeaderRole`、`topoSortRoles`、`JobSetName` 动态 DNS-1035 截断、`DependsOn`、`SuccessPolicy(All/Any)`、`BackoffLimit`、`RendezvousScope(Task|Role|None)`、`ReadyCheck → StartupProbe`；统一 Service 命名。
- [ ] 更新 `internal/render/*_test.go`。

### Phase 3：控制器状态机、落库回读、标准故障事件、配置与独立 Helm Chart（第一档）
- [ ] `cmd/cache.go`：`transformJobSet` 保留 `ReplicatedJobsStatus` 与精简 `ReplicatedJobs` 规格摘要；`trimContainerStatuses` 保留 `Started`。
- [ ] `cmd/config.go`、`cmd/main.go`：移除 `workspace`/`modelhub`/`spot`/`priority` 旧开关，落地 `gpuResourceNames`/`gpuNodeLabels`/`defaultWorkerCPU`/`defaultWorkerMemory`/`tolerationByResource`/`defaultEnvByResource`/`defaultSchedulerName`/`bootstrapImage`/`sshdImage`/`extraNodeFaultPatterns`（并将 `rdmaResourceName` 默认改为空）。
- [ ] `charts/training/` & `hack/sync-helm-rbac.sh`：调整 `values.yaml` 为纯独立集群零门槛默认配置（`metrics.secure: false`, `metrics.port: 8080`, `webhook.enabled: false`），为 `metrics-auth-rbac.yaml` 增加 `metrics.secure` 条件包裹，新增 `values-production.yaml` 与 `values-workspace.yaml`，更新 `templates/{deployment,rbac,metrics-auth-rbac}.yaml`。
- [ ] `internal/webhook/v1alpha1/traintask_webhook.go`：移除 `DisallowInstanceTypeRef` 与 `DisallowModelMounts`（零外部依赖）。
- [ ] `internal/controller/{indexes,queries,lifecycle,backend,observe,fault_diagnosis,reconcile,delta,metering}.go`：
  - 删除 `adapters_bridge.go` 及全部 Flavor / ModelMount 索引与 `effective *TrainTask` 内存克隆链路（`prepareAndStartRound`/`createRoundJobSet` 直接零拷贝传入 `task`）；实现 `syncRoleSpecsFromJobSet` 回读真实规格并修复 0-GPU 重复同步缺陷；
  - 实现 `latestPodsPerIndex`、`detectDebugHoldPod` 兼容 `StartupProbe`、可配置+自适应启动超时（下游角色锚定 `Pod.CreationTimestamp`）；
  - 实现分阶段启动（`dependsOn`）与下游守护、`expectedReadyJobs`、`FastFailExitCodes`（`finishRound` 直转 `Failed` 不递增 `RestartCount`）、`restartPolicy: Pod` 重建窗口竞态豁免、`successPolicySatisfied`；
  - 在 `delta.go` 支持 `related runtime.Object` 与延迟 `FaultSink` 提交，加载 `extraNodeFaultPatterns` 并统一发送结构化标准 `SuspectedNodeFault` Event（关联 `Related: Node`）；单遍更新 `status.roles[]`、`equalStatus`（通过 `TestEqualStatusCoversAllFields`）与 `closeSegment` 队列审计。
- [ ] `internal/metrics/{metrics,store}.go`、`docs/dashboards/training-overview.json`、`cmd/kubectl-training/main.go`：同步 `gpu_type` 指标、异构分桶与 CLI 更新。

### Phase 4：零权限 `spec.hostfile` & `spec.ssh`（`training-bootstrap`）、契约/E2E 测试与文档（第二档 + 收口）
- [ ] `internal/render/discovery.go`（新增）：实现系统 `initContainer: training-bootstrap`（零 `ConfigMap` 权限物化 `hostfile`+`topology.json`+`ssh/config`，支持原生无 shell 主容器）与零 `Secret` 权限的 `training-sshd` 原生 Sidecar 渲染及单测。
- [ ] `test/contract/{contract_test,consistency_test}.go` & `test/e2e/*_e2e_test.go`：
  - 在 `consistency_test.go` Gate 4 将 **`workspace.scclabs.dev` 与 `modelhub.scclabs.dev`** 加入 `forbidden` RBAC 永久门禁，同时从 `condGuard` 移除已删除的 `enableWorkspaceIntegration` 与 `enableModelHubIntegration`（仅保留 `enableNodeReporting`）；Gate 2 覆盖 `CoreReservedEnvNames` + `RendezvousReservedEnvNames`；
  - 清理旧夹具，补齐全部契约与实集群 E2E 测试（含零依赖纯独立集群安装验证与模拟 Mutating Webhook 改写回读测试）。
- [ ] `config/samples/`、`examples/verification/`、`examples/nccl-*.yaml`：全量迁移并新增独立原生 DDP、RLHF 与 MPI 验收示例。
- [ ] `docs/{crd,architecture,deployment,quickstart,operations}.md`、`README.md`、`AGENTS.md`：全量同步独立零耦合架构、新机制文档与迁移指南。

---

## 9. 测试矩阵与提交前门禁

### 9.1 必增专项测试清单

| 层级 | 测试用例 | 验证目标 |
| --- | --- | --- |
| Validation 单测 | `TestValidateCommandArgsScriptAndVolumesByRole` | `command`+`args` 与 `script` 互斥与覆盖、仅 `args` 放行；互斥角色 `volumes[].roles` 复用同一 `mountPath` 放行、交叉角色冲突拦截；`initContainers[].roles`/`leaderOnly` 与保留容器名校验 |
| Validation 单测 | `TestValidateResourceListPodLabelsSpreadAndScheduling` | `ResourceList`（主容器/Sidecar/InitContainer 上限与禁用项）、`podLabels`/`podAnnotations` 保留前缀、`hostNetwork` 与 `spreadPolicy: None` 冲突、`schedulerName`/`priorityClassName`/`securityContext`、对象存储 `checkpoint.dir`、同 `runID` 语义等价冻结 |
| Validation 单测 | `TestValidateDependsOnDAGReadyCheckRendezvousAndHostfileSSH` | DAG 环检测、拓扑三互斥、`maxPodFailures`、`fastFailExitCodes`、`startupTimeoutSeconds`、`rendezvousScope: None` 放行 `MASTER_*`/`PET_*` 覆写、`readyCheck`/`hostfile`/`ssh` 校验 |
| Render 单测 | `TestNativeCommandArgsNonLoginScriptAndGuaranteedQoS` | `command`+`args` 零 shell 原生透传；`script` 非登录 `bash -c`/`sh -c`；主容器+Sidecar+InitContainer+系统容器全量 `Requests == Limits` 保持整 Pod Guaranteed QoS |
| Render 单测 | `TestNoImplicitRDMAExactTolerationsAndResourceEnv` | 2×8 卡未显式设 `rdma` 时不静默注入 `rdma/hca`/`hostNetwork`；纯 CPU 不注入 GPU 容忍与 `TORCH_NCCL_*`；按 `tolerationByResource`/`defaultEnvByResource` 精准匹配多厂商加速卡；`DefaultWorkerCPU=""` 时空资源不覆写外部 Webhook 且 `dshm` 无固定 `sizeLimit` |
| Render 单测 | `TestSpreadPolicyStandaloneTopologyGroupAndTopoSort` | 默认 `Preferred` 反亲和允许单机多副本 GPU；无 Kueue 下 `unconstrained` 角色不打 `topology-group` 标签不被 GPU 亲和拉偏；逆序依赖稳定拓扑重排；`podLabels` 分层合并与 `rendezvousScope: Task/Role/None` |
| Render 单测 | `TestBootstrapHostfileSSHReadyCheckAndDNS1035Budget` | `training-bootstrap` InitContainer 物化 `hostfile`/`topology.json`/`ssh_config` 不污染原生 `command`/`args` 主容器；`training-sshd` 原生 Sidecar + TCP 探针；长名+角色+256 副本生成的 Pod 名 ≤ 63 字符 |
| Controller 单测 | `TestSyncRoleSpecsFromMutatedJobSet` | 模拟外部 Mutating Webhook 按 `role.podLabels` 注入资源/选择器后，控制器精确回读填充 `status.roles[]`、`status.resolvedTotalGPUs` 与 `gpuType` |
| Controller 单测 | `TestDebugHoldingStartupProbeAndCustomStartupTimeout` | `StartupProbe` 期间不误入 `DebugHolding`；`faultTolerance.startupTimeoutSeconds` 与 `readyCheck` 自适应超时窗口生效 |
| Controller 单测 | `TestDependsOnCompletePodRestartFastFailAndSuccessPolicyAny` | 根角色就绪转 `Running` + 下游守护；`Pod` 模式单 Pod 自愈与最新 Pod 归一化；`fastFailExitCodes` 直转 `Failed`；`Any`/`targetRoles` 收敛不误判 `ReasonPreempted` |
| Controller 单测 | `TestExtraNodeFaultPatternsAndStandardSuspectedNodeEvent` | 自定义 `--extra-node-fault-patterns` 命中新厂商加速卡报错并隔离节点，发出含 `Related: Node` 的标准 `SuspectedNodeFault` Event |
| Metrics 单测 | `TestStoreHeterogeneousMultiRoleActiveGPUsByNamespace` | 多角色异构 `GPUType` 精准分桶，`StartupSeconds` 使用 `gpu_type` 标签 |
| Contract (envtest) | `TestRenderedFeaturesPassRealJobSetCRDAndZeroExternalRBAC` | 真实 apiserver + `jobset v0.13.0` CRD 通过全部新特性校验；`consistency_test.go` Gate 1–5（含禁止 `workspace.scclabs.dev` 与 `modelhub.scclabs.dev`）全绿 |
| E2E（实集群） | `TestE2EStandaloneHelmInstallAndComposableMechanisms` | 纯独立集群（无 cert-manager/Kueue/Workspace）默认 `helm install` 一键跑通原生 DDP、单机多副本 GPU、RLHF `readyCheck+dependsOn+Pod重启`、MPI `hostfile+ssh` 及 Webhook 回读用例 |

### 9.2 零残留检查与提交前强制门禁
```bash
# 确认 capacityType、workspace.scclabs.dev 与 modelhub.scclabs.dev 彻底零残留
grep -rn "capacityType\|CapacityType\|capacity-type\|spot-toleration\|spot-priority-class\|guaranteed-priority-class\|SkipDefaultPriorityClass\|QueuePriorityManaged\|instanceTypeRef\|InstanceTypeRef\|FlavorResolver\|enableWorkspaceIntegration\|enable-workspace-integration\|workspace\.scclabs\.dev\|modelMounts\|ModelMount\|enableModelHubIntegration\|enable-modelhub-integration\|modelhub\.scclabs\.dev" \
  api/ cmd/ internal/ pkg/ charts/ config/ hack/

# 确认零 secrets/configmaps/workspace/modelhub RBAC 红线
grep -rn "secrets\|configmaps\|workspace\.scclabs\.dev\|modelhub\.scclabs\.dev" config/rbac/ charts/training/templates/rbac.yaml

# 标准全套门禁
make manifests generate fmt vet
make lint          # 若本机 Go 版本高于 go.mod，执行 GOTOOLCHAIN=go1.27.0 bin/golangci-lint run
go test -race ./...
make helm-lint
make test-contract
```
集群实测（`bz1-dev1`）：
```bash
KUBECONFIG=/path/to/bz1-dev1-kubeconfig make test-e2e
```

---

## 10. 破坏性变更升级检查表与迁移指南（`v0.9.x` → 目标版本）

### 10.1 高风险升级检查项
1. **控制器启动参数与 `--config` YAML 严格校验**：`cmd/config.go` 使用 `yaml.UnmarshalStrict` 与 `flag.Parse`，升级前必须移除旧配置中的 `enableWorkspaceIntegration`、`enableModelHubIntegration`、`allowedModelNamespaces`、`spotTolerationKeys`、`spotPriorityClass`、`guaranteedPriorityClass`、`gpuTolerationKeys`（迁移为 `tolerationByResource`），并将 `gpuResourceName`/`gpuNodeLabel` 迁移为 `gpuResourceNames`/`gpuNodeLabels`。
2. **Helm 默认值切换为独立零门槛**：原生产依赖 HA、Webhook、`cert-manager` 或 HTTPS metrics 的部署，升级时需显式叠加 `values-production.yaml`（对接 Workspace 需叠加 `values-workspace.yaml` 并升级 Workspace Mutating Webhook 支持按 `ReplicatedJob` 粒度展开 `podLabels`）。
3. **`command` 语义回归原生 `argv`（高注意）**：原写为单行 shell 命令字符串的 `command: ["torchrun ... && python ..."]` **必须迁移为 `script: |`** 或拆分为原生 `command: ["torchrun"]` + `args: [...]`。
4. **RDMA 显式声明**：原依赖“多机 ≥8 卡静默注入 `rdma/hca`”的任务，升级后需在 `resources` 中显式声明 RDMA 扩展资源（或配 `rdma: true` + 运维设置 `--rdma-resource-name`）。
5. **外部 `metering` 与监控看板**：`metering` 切换读取生效队列/Workspace 标签；Prometheus/Grafana 同步 `training_startup_seconds` 的 `gpu_type` 标签；存量旧 `TrainTask` CR 需在升级前完成或清理。

### 10.2 YAML 迁移对照表

| 旧写法（`v0.9.x`） | 新写法（目标版本） |
| --- | --- |
| `spec.workers: N` + 顶层 `ports` | `spec.roles: [{name: worker, replicas: N, ports: [...]}]` |
| `command: ["python train.py --lr 1e-4"]`（shell 行） | `script: "python train.py --lr 1e-4"` 或原生 `command: ["python", "train.py"]` + `args: ["--lr", "1e-4"]` |
| `spec.instanceTypeRef: gpu-h800-8x` / `role.instanceTypeRef` | `role.podLabels: {"workspace.scclabs.dev/instance-type": "gpu-h800-8x"}` |
| `spec.modelMounts: [{modelCache: llama3, mountPath: /models/llama3}]` | 标准 `spec.volumes`（PVC / CSI Driver + 可选 `roles: [...]`）或 `initContainers` 预热 |
| `spec.resources: {gpusPerWorker: 8, cpu: "64", memory: 512Gi}` | `resources: {cpu: "64", memory: 512Gi, nvidia.com/gpu: "8"}`（纯 CPU 省略 GPU 键） |
| `sidecars[i].{cpu, memory}` | `sidecars[i].resources: {cpu: "1", memory: 2Gi}`（`initContainers` 同理） |
| `spec.gpuType: NVIDIA-H800` / `role.gpuType` | `nodeSelector: {"nvidia.com/gpu.product": "NVIDIA-H800"}` |
| `spec.capacityType: Spot` | `metadata.labels["kueue.x-k8s.io/queue-name"]: spot`（无 Kueue 用 `spec.priorityClassName` + `tolerations`） |
| `spec.completionPolicy: Leader` / `role.completionRequired: true` | `spec.successPolicy: {operator: All, targetRoles: [...]}` |
| `spec.checkpoint.preStopCommand` | `spec.preStopCommand` 或 `roles[i].preStopCommand` |
| 依赖 2×8 卡静默自动 RDMA | 显式声明 `resources["rdma/roce_gdr"]: "2"` 或 `rdma: true`（或 Workspace `podLabels`） |
| 手写 MPI `sshd`/hostfile、等待 Ray/vLLM、手改 `--master_addr` | 按需启用 `spec.hostfile` + `spec.ssh`、`readyCheck` + `dependsOn`、`rendezvousScope: Role\|None` |
| `status.{instanceType,resources,gpuType,modelMounts}` | `status.roles[i].{resources,gpus,gpuType,pending,running,ready,succeeded,failed}`（由落库 `JobSet` 自动回读） |
| 单角色 Service `<task>-svc` | `<task>-<role>-svc`（统一消费 `status.endpoints[]`） |
