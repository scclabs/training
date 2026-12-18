# Changelog

All notable changes to `training` are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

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

[v0.10.0]: https://github.com/scclabs/training/compare/v0.9.0...v0.10.0
[v0.9.0]: https://github.com/scclabs/training/compare/v0.8.2...v0.9.0
[v0.8.2]: https://github.com/scclabs/training/compare/v0.8.1...v0.8.2
[v0.8.1]: https://github.com/scclabs/training/compare/v0.8.0...v0.8.1
[v0.8.0]: https://github.com/scclabs/training/releases/tag/v0.8.0
