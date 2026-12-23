# Changelog

All notable changes to `training` are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [v0.12.0] - 2026-12-23

### Added
- **In-place job preflight checks & anti-poisoning attribution** (#121):
  - Added configurable in-place preflight checks (`spec.preflight`) executed via `training-runtime preflight-run` before main workload startup (GPU, RDMA, storage/PVC, `/dev/shm`, and custom scripts with process-group timeout enforcement and structured termination envelopes).
  - Added minority-failure anti-poisoning (`<=25% && <=4`) with configurable settle window (`--preflight-settle-seconds`) and cross-node suspect attribution so cluster-wide outages never poison healthy nodes.
- **Optional recovery priority class for node failure rebuilds** (#122):
  - Added `--recovery-priority-class` (`controller.recoveryPriorityClass`) to boost Kueue workload priority (`kueue.x-k8s.io/priority-class`) exclusively on `NodeFailure`-triggered recovery rounds while keeping normal restarts (`ExitCode`) at standard priority.
- **Dual-track shared kernel & external open-source workload Enhancer** (#123):
  - Extracted framework-agnostic core packages shared by both `TrainTask` and `Enhancer` with zero external framework CRD/Go dependencies:
    - `pkg/policy`: reusable PodSpec security guardrails (`requireNonRoot`, `deniedPriorityClasses`, `allowedRuntimeClasses`, `allowedSchedulers`, `allowHostNetwork`, `allowCustomServiceAccount`, sensitive host-path checks allowing `/dev/shm` and `/var/run/training`).
    - `internal/diagnosis`: shared grey hardware/comm fault pattern matching, lock-free `NodeHealthTracker` (`NodeReady=Unknown` 1-minute grace, pre-existing condition filtering), minority preflight anti-poisoning evaluation (`<=25% && <=4`), and sanitized `SuspectedNodeFault` Warning Event builders.
    - `internal/inject`: shared runtime injection primitives for in-place preflight, built-in pure-Go `ssh`/`sshd` + zero-ConfigMap `hostfile`, blind write-only auto immutable Ed25519 SSH Secret creation, `debug` hold-on-failure wrapping, and JobSet `FailurePolicy` (`TrainingFastFail` / `TrainingIgnorePreemption`) injection.
  - Added `internal/enhancer` for zero-modification enhancement of **Kubeflow Trainer v2** (`TrainJob` → `JobSet`), native `JobSet`, and **KubeRay / Volcano / `PyTorchJob` / `MPIJob` / standalone GPU Pods** via `enhance.training.scclabs.dev/*` labels and annotations:
    - `JobSetMutator` & `JobSetValidator`: handles both `CREATE` injection and `UPDATE` preservation for Kubeflow Trainer v2 Server-Side Apply (preserving Kueue `spec.suspend` and immutable `spec.failurePolicy` ordering) while strictly skipping `TrainTask`-owned objects.
    - `PodMutator` & `PodValidator`: tightly scoped opt-in webhooks for non-JobSet/non-TrainTask Pods.
    - Side-channel `Reconciler` & `PodGroupReconciler`: creates immutable auto SSH Secrets once external `JobSet` UID exists, manages `Leader`/`All` ClusterIP endpoint Services with terminal auto-GC, and emits standard `SuspectedNodeFault` Warning Events for minority preflight hardware faults, grey faults, and unhealthy nodes.
  - Added dual-track CLI flags (`--enable-traintask`, `--enable-enhancer`, `--enhancer-default-preflight`, `--enhancer-enforce-guardrails`, `--concurrent-enhancer-reconciles`), O(1) mode-aware informer cache scoping (`cmd/cache.go`), Prometheus enhancer metrics (`training_enhancer_mutations_total`, `training_enhancer_suspected_faults_total`, `training_enhancer_preflight_results_total`), Helm `values-enhancer.yaml` zero-CRD overlay, runnable examples under `examples/enhancer/`, and design doc `docs/dual-track-enhancer-design.md`.
- **Comprehensive dual-track automated E2E suite** (#126):
  - Expanded envtest E2E suite to 35 top-level full-stack tests (115 test & subtest cases) covering pure-enhancer mode, all 6 production enhancer webhooks, security guardrail & anti-spoofing matrices, API disconnect/503/SIGKILL recovery, `TrainTask` hardening boundaries, compiled `training-runtime` binary (`bootstrap`, `run-with-sshd`, `preflight-run`, `probe`), `kubectl-training` CLI, and dual-track manager fail-fast validation.

### Changed
- Updated residual `modelhub` references to `modeldock` and added repository guardrails against external platform domain leakage (#120).

### Security
- **Tenant isolation, admission & guardrails hardening** (#119, #124, #125, #126):
  - Hardened tenant isolation and in-pod SSH verification (`known_hosts` enforcement, `SendEnv`/`AcceptEnv` allowlisting) (#119).
  - Enforced monotonic guardrails (rejecting `enhance.training.scclabs.dev/guardrails=off` when operator/namespace enforcement is active, and ensuring `enabled=false` only opts out of mutation, never guardrails).
  - Replaced label-only ownership trust with authoritative live `OwnerReferences` checks for `TrainTask` JobSets and Pods, rejecting spoofed `training.scclabs.dev/task` / `training.scclabs.dev/managed-by` / `jobset.sigs.k8s.io/jobset-name` labels and excluding verified `JobSet`-owned Pods from standalone Pod webhooks.
  - Hardened `pkg/policy/guardrails.go`: removed reserved-container non-root bypass (distroless helper containers run as non-root UID 65532 with `RuntimeDefault` seccomp), fixed symmetric sensitive path overlap (`/dev` vs `/dev/shm`), and blocked `hostPath`, `DeprecatedServiceAccount`, dangerous Linux capabilities (case-insensitive, preserving `IPC_LOCK` for RDMA), `hostPort`, SELinux `spc_t`, and `ProcMount: Unmasked`.
  - Removed `reinvocationPolicy: IfNeeded` from `mjobset`, enforced internal marker immutability on `vjobset`/`vpod` UPDATE, updated `restoreJobSetEnhancements` to restore only absent SSA markers so explicit non-empty tampering is denied with 403 (#126), stripped untrusted internal markers on `CREATE`, validated auto-SSH Secret naming format, and enforced fail-closed namespace label lookups.
  - Prevented foreign `JobSet` deletion in `TrainTaskReconciler` (`canDeleteForeignJobSet` + `WorkloadNameCollision` event) and added SHA-256 disambiguation in `naming.QualifiedNameWithLimit`.
  - Hardened secret/credential redaction (`pkg/naming/redact.go`) and enforced strict track-scoped least-privilege RBAC sync (`charts/training`) (#125).

### Fixed
- **Controller, Enhancer, Cache & Runtime reliability** (#124, #125, #126):
  - Preserved `CompletionMode` in `makeTransformJobSet` (`cmd/cache.go`) so `NonIndexed` JobSet Leader Services omit `batch.kubernetes.io/job-completion-index` in live clusters (#126).
  - Fixed `TrainTask` `prepareAndStartRound` / `deleteOwnedJobSetsExcept` to wait until terminating stale-run JobSets (held by finalizers such as Kueue `resource-in-use`) disappear before creating the next `runID`/round JobSet, preventing GPU double-booking and redundant `Delete` calls (#126).
  - Fixed typed-nil `*metrics.Store` panic on `/metrics` scrape in pure-enhancer mode (`--enable-traintask=false --enable-enhancer=true`) and cleared leader metrics on HA shutdown.
  - Fixed `nodeTracker` lazy-init data race (`sync.Once`), separated `PodGroupReconciler` watch-only predicates, preserved `RestartCount` + `LastTerminationState` in cache trimming, and fixed multi-replica `rj.Replicas > 1` / custom subdomain hostfile, suspect indexing, and Leader Service selectors.
  - Fixed `TrainTask` `successPolicy` vs `PodFailed` precedence, `PhaseStarting` progression when a fast peer exits 0, readiness grace window anchoring & `PhaseDebugHolding` self-healing, `spec.excludedNodes` active-round enforcement and queued JobSet recreation, `MaxRuntimeSeconds` enforcement under `SpecValid=False`, `PhaseRecovering` recovery and endpoint clearing, and `restartPolicy: Pod` eviction/preflight isolation.
  - Fixed `training-runtime` double-`SIGTERM` forwarding, SSHD shutdown grace decoupling, process-group timeout cleanup for custom preflight scripts, pure-Go SSH/SSHD handshake deadlines and idle connection shutdown, and storage preflight handling for non-existent checkpoint subdirectories / `subPath` mounts.
  - Fixed `fast-fail-exit-codes` sorting for Kubernetes `batch/v1` Job validation, unknown `enhance.training.scclabs.dev/*` annotation rejection, `pod-enabled=false` opt-in handling, SSA UPDATE mutable-field preservation, stale enhancer Service auto-GC, `kubectl-training` rank-0 pod selection, and Helm webhook/metrics/config/monitoring parity.

---

## [v0.11.2] - 2026-12-20

### Fixed
- **Pre-existing unhealthy node condition handling** (#118): Avoid proactively aborting already-running pods on pre-existing unhealthy node conditions when a controller starts or restarts.

---

## [v0.11.1] - 2026-12-18

### Added
- **Zero-flag MPI default hostfile & strict-security binding policy env vars** (#116):
  - When `spec.hostfile` is configured, automatically inject `OMPI_MCA_orte_default_hostfile` and `PRTE_MCA_prte_default_hostfile` (`/var/run/training/hostfile`), plus `HYDRA_HOST_FILE` and `I_MPI_HYDRA_HOST_FILE` for `Plain` (`/var/run/training/hostfile`) and `Both` (`/var/run/training/hostfile.plain`) formats—omitted for `OpenMPI` (`slots=N`) format so MPICH/Intel MPI never fail parsing.
  - Under strict worker security (`!RelaxedWorkerSecurity`, where `RuntimeDefault` seccomp blocks `mbind`/`set_mempolicy`), automatically inject `OMPI_MCA_hwloc_base_binding_policy=none` and `PRTE_MCA_hwloc_default_binding_policy=none` when `spec.hostfile` is set or for SSH client roles, eliminating spurious hwloc NUMA memory-binding warnings while remaining overridable via `spec.env`, `roles[].env`, or CLI flags.

---

## [v0.11.0] - 2026-12-18

### Added
- **Built-in pure-Go `ssh`/`sshd` runtime (`training-runtime`)** (#115):
  - Bundled a static, zero-OpenSSH pure-Go helper binary (`/training-runtime`, `CGO_ENABLED=0`, built on `golang.org/x/crypto/ssh`) into the operator image (`--runtime-image`, defaulting to the operator image via Helm `controller.runtimeImage`).
  - `training-bootstrap` now materializes `hostfile`, `topology.json`, `ssh/config`, and `sshd_config` in pure Go and installs `/var/run/training/bin/training-runtime` + `ssh` symlink into a 32Mi EmptyDir volume, eliminating any OpenSSH requirement in user container images.
  - `serverRoles` run pure-Go `sshd` in-process inside the main container (`training-runtime run-with-sshd`) for both `script` and native `command` roles—sharing GPU/RDMA/`/dev/shm` and cgroups with zero extra Linux capabilities (PSA `restricted` / `runAsNonRoot` compatible)—while falling back to a zero-privilege pure-Go `training-sshd` native sidecar for `args`-only roles and preserving custom OpenSSH sidecars when `spec.ssh.image` or `--sshd-image` is configured.
  - `clientRoles` receive `/var/run/training/bin` on `PATH` and pre-wired launcher environment variables (`OMPI_MCA_plm_rsh_agent`, `PRTE_MCA_plm_ssh_agent`, `HYDRA_LAUNCHER_EXEC`, `I_MPI_HYDRA_BOOTSTRAP_EXEC`, `PDSH_RCMD_TYPE`), with OpenMPI/MPICH/Intel MPI/DeepSpeed/`pdsh` flag compatibility, stdin half-close (EOF), `SendEnv`/`AcceptEnv` allowlisting, and remote exit code / signal propagation.
- **Auto-generated immutable SSH Secrets with write-only RBAC** (#115):
  - Made `spec.ssh.secretName` optional; when omitted, the controller generates an ephemeral Ed25519 keypair in memory (`id_rsa`, `id_ed25519`, `authorized_keys`, `ssh_host_ed25519_key`) and creates an `Immutable: true` per-task Secret carrying a short UID hash suffix and `OwnerReference` (`BlockOwnerDeletion: false`) for automatic garbage collection.
  - Enforced strict least-privilege RBAC: `secrets` grants **blind write-only `create`** (no `get`/`list`/`watch`/`update`/`patch`/`delete`), toggleable via Helm `rbac.autoSSHSecret` and `controller.autoSSHSecret` (`--auto-ssh-secret`, default `true`) and guarded by contract tests.
- **Dynamic `--default-env-by-resource` fallback for external Mutating Webhooks** (#114):
  - When `spec.roles[].resources` is omitted for external webhook expansion (`defaultWorkerCPU=""` / `defaultWorkerMemory=""`), `script` roles receive a lightweight POSIX startup preamble that probes allocated NVIDIA/AMD/Ascend accelerators at runtime and exports configured `--default-env-by-resource` defaults (e.g. `TORCH_NCCL_ASYNC_ERROR_HANDLING=1`) without overriding explicit `env`/`envFrom`/webhook variables or falsely triggering on CPU pods using CUDA base images.
- **Kueue TAS `spreadPolicy: Required` admission warning** (#114):
  - Added a non-fatal ValidatingWebhook warning when a Kueue-queued multi-replica role configures `spreadPolicy: Required`, alerting operators to potential hostname bin-packing deadlocks under Kueue Topology-Aware Scheduling (TAS) and recommending default `spreadPolicy: Preferred`.

### Fixed
- **Live E2E `targetRoles` log collection race** (#117): Updated `test/e2e/verify.sh` (`logs_have`) to filter by `training.scclabs.dev/role` for `targetRoles` scenarios (`s12_mechanisms`, `s13_builtin_ssh`) and read `-c node` logs per pod so asynchronous JobSet termination of non-target pods never triggers a false `pipefail` failure.
- **Webhook default queue wiring & Workspace documentation** (#114, #115): Wired `--default-queue-name` into `TrainTaskWebhook`, expanded `docs/crd.md`, `docs/deployment.md`, `docs/architecture.md`, and `docs/quickstart.md` with built-in SSH runtime, auto SSH Secret, Workspace RDMA, and TAS guidance, and added live-cluster verification scenario `examples/verification/13-builtin-ssh.yaml` plus unit/contract/envtest E2E coverage.

---

## [v0.10.0] - 2026-12-18

### Breaking Changes
- **Unified multi-role topology & native Kubernetes resources** (#111): All workloads now express 1–8 roles via `spec.roles[]` using native Kubernetes `ResourceList` (`Requests == Limits`, Guaranteed QoS), native `command`/`args` exec argv mutually exclusive with POSIX `script`, and composable framework-agnostic primitives (`successPolicy`, `dependsOn`, `readyCheck`, `rendezvousScope`, `restartPolicy: Round|Pod`, `hostfile`, `ssh`, `fastFailExitCodes`, `topology`, `spreadPolicy`).
- **Complete external CRD decoupling** (#111, #113): Removed all in-tree external platform CRD dependencies (`workspace.scclabs.dev`, `modelhub.scclabs.dev`, and `nodehealth.scclabs.dev` / `internal/adapters/nodehealth`, `internal/core`, `--enable-node-reporting`, `training_node_reports_total`, and `nodereports` RBAC). External webhooks collaborate transparently via `podLabels`/`volumes[]` with automatic `status.roles[]` readback; suspected node faults emit standard Kubernetes Warning Events (`SuspectedNodeFault` with `Related: Node`).
- **Removed deprecated `spec.debug.release`** (#113): Early release from `DebugHolding` now uses exclusively the edge-triggered `spec.debug.releaseToken` field.
- **Standalone out-of-the-box Helm defaults** (#111, #113): `charts/training/values.yaml` defaults to zero external dependencies (`replicaCount: 1`, `webhook.enabled: false`, `metrics.secure: false`, `rdmaResourceName: ""`, `kubeVersion: ">=1.29.0-0"`), with production and external webhook overlays in `values-production.yaml` and `values-workspace.yaml`. Removed default `training.scclabs.dev/webhook-skip` namespace bypass from `ValidatingWebhookConfiguration`.

### Added
- **Cluster-wide security guardrails** (#113): Added `--require-non-root`, `--denied-priority-classes`, `--allowed-runtime-classes`, and `--allowed-schedulers`, enforced identically in the ValidatingWebhook and controller defense-in-depth validator.
- **Composable distributed mechanisms & ergonomics** (#110, #111, #112, #113):
  - `spec.hostfile`, `spec.ssh` (in-container `sshd` for script roles or isolated native sidecar with `NVIDIA_VISIBLE_DEVICES=void`), `readyCheck`, `dependsOn`, `successPolicy` (`All`/`Any` + `targetRoles`), `restartPolicy: Pod`, and `fastFailExitCodes`.
  - Explicit taint effects in `--toleration-by-resource` (`resourceName=taintKey[:NoSchedule|PreferNoSchedule|NoExecute]`) and NVIDIA MIG (`nvidia.com/mig-*`) accelerator recognition.
  - Custom `MASTER_ADDR`/`MASTER_PORT` allowed in `spec.env` when all roles configure `rendezvousScope: None`.
  - Default `/dev/shm` fallback `sizeLimit` (`--default-shared-memory-size`) when memory limits are omitted.
- **Observability & CLI enhancements** (#113):
  - Added `kubectl-training status <name>`, `logs -c/--container`, `Recovering` previous-round log fallback, conflict-immune single-field patches (`stop`, `release-debug`), and jittered optimistic-lock retries on read-modify-write commands (`continue`, `rerun`, `report-worker`).
  - Added `training_queue_wait_seconds` and `training_startup_seconds` Prometheus histograms, HA `max(...)` PrometheusRule alerts, optional cert-manager metrics TLS (`metrics.certManager.enabled`), and cross-compiled `kubectl-training` release binaries + `SHA256SUMS`.

### Performance & Scalability
- **Metrics Store (`internal/metrics`)** (#113): O(1) `[9]int64` phase counters, 1-byte terminal task entries, zero-alloc steady-state `Upsert`, lock-free RCU scrape snapshots (**~9× faster, 0 B/op, 0 allocs/op**), 64-value bounded label cardinality (`other`), and HA standby leader gating (`SetLeader(false)` until elected).
- **Informer Cache & Reconcile Hot Paths** (#113): `DefaultTransform` strips `managedFields`/`last-applied-configuration`; `UnsafeDisableDeepCopy` enabled on read-only Pod/Node/Job/JobSet caches; 6-label Pod whitelist; sparse `PodNodeName` index excluding terminal Pods; pointer-slice `roundPods` (no struct copies or sorting); lock-free `sync.Map` node health snapshot; cached `Job.Status.Conditions` zero-API fast path with exponential Event backoff (`5s→30s`); generation-memoized defense-in-depth validation; minimal `Status().Patch`; and pre-compiled `render.Options.Compile()`.

### Security & Bug Fixes
- **Hardened CRD CEL & Container Isolation** (#110, #112, #113): Blocked zero/float resource quantities (`0m`/`0.0`), `jobset.sigs.k8s.io/` podAnnotations, path traversal in `workingDir`/`checkpoint.dir`/`ssh.*KeyFile`, cross-role exposed Service suffix collisions, and port names > 15 chars; `training-sshd` always drops `ALL` capabilities (minimal privsep caps only for UID 0); `training-bootstrap` mounts only runtime & ssh-key volumes; narrowed `sshd_config` `AcceptEnv`; fixed JSON, fine-grained PAT, NGC, PyPI, and signed-URL `?sig=` secret redaction without false-matching `sig=11`.
- **Fault Diagnosis & Lifecycle Fixes** (#109, #112, #113):
  - Surfaced downstream `JobCreationFailed`/`FailedCreate` warnings and fast-failed deterministic policy rejections (#109).
  - Preserved `OOMKilled` diagnostics in failure summaries (#112).
  - Fixed `NodeReady=Unknown` 1-minute grace transition and requeue timer, grey hardware fault precedence over `fastFailExitCodes` (`NodeFailureCount`), `StartupTimeout` minority straggler heuristic vs global outage, atomic `beginRun` validation & stale-round JobSet cleanup, `jobSetEventPredicate` counter diffs, `updateStartingStep` `Unschedulable` priority, `roleStartupTimeout` sidecar role scoping, standalone no-queue fake `Admitted` Event suppression, `ssh` port name deduplication, and Helm `0 | default -1` TTL rendering bug.

### Full-Stack E2E Expansion
- Expanded automated envtest E2E suite to 27 full-stack tests (#113), adding cluster policy guardrails, 2-process HA Leader Election & standby metrics gating failover, local TLS fault-injecting API server proxy (TCP disconnect + Watch reconnect + HTTP `503`/`429`/`403`), `NodeReady=Unknown` grace, grey-fault vs fast-fail, startup straggler heuristic, cached `JobFailed` fast path, `DebugHolding` expiry, and cross-round zero-orphan verification.

---

## [v0.9.0] - 2026-12-17
- Migrated core execution kernel directly to native `sigs.k8s.io/jobset` (`jobset.x-k8s.io/v1alpha2`), unified volumes, slimmed O(1) `TrainTaskStatus`, optimized hot paths, hardened security, and expanded E2E coverage (#107, #108).

## [v0.8.2] - 2026-12-17
- Resolved workspace `defaultInstanceType` fallback, surfaced admission rejections, and aligned Kueue workload priority-class labels (#106).

## [v0.8.1] - 2026-12-17
- Real-cluster hardening, GPU-idle & preflight fixes, JobSet cache visibility, and 17-scenario E2E suite.

## [v0.8.0] - 2026-12-17
- Pure training kernel improvements, multi-role foundations, debug hold-on-failure, and security hardening.

[v0.11.1]: https://github.com/scclabs/training/compare/v0.11.0...v0.11.1
[v0.11.0]: https://github.com/scclabs/training/compare/v0.10.0...v0.11.0
[v0.10.0]: https://github.com/scclabs/training/compare/v0.9.0...v0.10.0
[v0.9.0]: https://github.com/scclabs/training/compare/v0.8.2...v0.9.0
[v0.8.2]: https://github.com/scclabs/training/compare/v0.8.1...v0.8.2
[v0.8.1]: https://github.com/scclabs/training/compare/v0.8.0...v0.8.1
[v0.8.0]: https://github.com/scclabs/training/releases/tag/v0.8.0
