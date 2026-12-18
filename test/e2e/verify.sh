#!/usr/bin/env bash
# End-to-end acceptance for examples/verification/*.yaml against a live cluster.
#
# Needs a cluster with the operator, JobSet and (for 05/06) Kueue.
# KUBECONFIG has no default on purpose: the script must never run against an
# unintended cluster. Not wired into CI; run it through `make test-e2e`.
#
#   KUBECONFIG=... make test-e2e                 # all scenarios
#   KUBECONFIG=... E2E_ONLY=02 make test-e2e     # one scenario
set -euo pipefail
cd "$(dirname "$0")/../.."

: "${KUBECONFIG:?set KUBECONFIG to the target cluster}"
NS=${E2E_NS:-training-demo}
ONLY=${E2E_ONLY:-}
V=examples/verification
FAILS=0

k() { kubectl -n "$NS" "$@"; }
field() { k get traintask "$1" -o "jsonpath=$2" 2>/dev/null || true; }
has_phase() { [[ "$(field "$1" '{.status.phase}')" == "$2" ]]; }
not_queued() { local p; p=$(field "$1" '{.status.phase}'); [[ -n "$p" && "$p" != "Queued" ]]; }
# Not `grep -q`: it exits on the first match, which SIGPIPEs kubectl and, under
# pipefail, turns a found line into a failed check.
logs_have() {
  local task=$1 pattern=$2 role=${3:-}
  local sel="training.scclabs.dev/task=$task"
  [[ -n "$role" ]] && sel="$sel,training.scclabs.dev/role=$role"
  local out="" p
  for p in $(k get pods -l "$sel" -o jsonpath='{.items[*].metadata.name}' 2>/dev/null); do
    out+="$(k logs "$p" -c node --tail=-1 2>/dev/null || true)"$'\n'
  done
  printf '%s\n' "$out" | grep -- "$pattern" >/dev/null
}

# wait_for TIMEOUT CMD...: poll CMD until it succeeds or the timeout passes.
wait_for() {
  local timeout=$1; shift
  local end=$((SECONDS + timeout))
  until "$@" >/dev/null 2>&1; do
    ((SECONDS < end)) || return 1
    sleep 3
  done
}

# check DESC CMD...: record one assertion.
check() {
  local desc=$1; shift
  if "$@"; then
    echo "  PASS $desc"
  else
    echo "  FAIL $desc"
    FAILS=$((FAILS + 1))
  fi
}

# expect TASK DESC TIMEOUT CMD...: wait for CMD, then record it as an assertion.
expect() {
  local task=$1 desc=$2 timeout=$3; shift 3
  if wait_for "$timeout" "$@"; then
    echo "  PASS $task: $desc"
  else
    echo "  FAIL $task: $desc (timed out after ${timeout}s, phase=$(field "$task" '{.status.phase}'))"
    FAILS=$((FAILS + 1))
    return 1
  fi
}

delete_tasks() { k delete traintask "$@" --ignore-not-found --wait=false >/dev/null; }

# reset_namespace: start each scenario from an empty namespace. Same-named child
# objects still terminating from an earlier run make the operator observe a
# round it did not start and charge it as a preemption.
reset_namespace() {
  k delete traintask --all --wait=true --timeout=180s >/dev/null 2>&1 || true
  local left
  for _ in $(seq 1 60); do
    left=$(k get jobset,job,pod,svc,workloads.kueue.x-k8s.io -l training.scclabs.dev/managed-by=training-controller --no-headers 2>/dev/null | wc -l | tr -d ' ')
    local pods
    pods=$(k get jobset,job,pod,workloads.kueue.x-k8s.io --no-headers 2>/dev/null | wc -l | tr -d ' ')
    [[ "$left" == 0 && "$pods" == 0 ]] && return 0
    sleep 5
  done
  echo "  WARN namespace $NS still has leftover objects after reset"
}

assert_zero_orphans() {
  local task=$1
  wait_for 120 bash -c "
    left=\$(kubectl -n '$NS' get jobset,pod,svc -l 'training.scclabs.dev/task=$task' --no-headers 2>/dev/null | wc -l | tr -d ' ')
    [[ \"\$left\" == 0 ]]
  "
}

selected() { [[ -z "$ONLY" || "$1" == "$ONLY" ]]; }

ensure_namespace() {
  kubectl get ns "$NS" >/dev/null 2>&1 || kubectl create ns "$NS" >/dev/null
}

s01_basic() {
  echo "== 01 basic: 2 workers exit cleanly (JobSet + PET_*)"
  k apply -f "$V/01-basic.yaml" >/dev/null
  if expect verify-basic "Succeeded" 300 has_phase verify-basic Succeeded; then
    check "meteredSeconds > 0" test "$(field verify-basic '{.status.meteredSeconds}')" -gt 0
    check "worker 0 got NODE_RANK=0" logs_have verify-basic "node_rank=0"
    check "worker 1 got NODE_RANK=1" logs_have verify-basic "node_rank=1"
  fi
  delete_tasks verify-basic
}

s02_restart() {
  echo "== 02 restart: round 1 fails, round 2 succeeds"
  k apply -f "$V/02-restart.yaml" >/dev/null
  if expect verify-restart "Succeeded" 600 has_phase verify-restart Succeeded; then
    check "restartCount = 1" test "$(field verify-restart '{.status.restartCount}')" = 1
    check "round = 2" test "$(field verify-restart '{.status.round}')" = 2
    check "runID unchanged (1)" test "$(field verify-restart '{.spec.runID}')" = 1
  fi
  delete_tasks verify-restart
}

s03_budget() {
  echo "== 03 budget: maxRestarts=2 exhausted"
  k apply -f "$V/03-budget.yaml" >/dev/null
  if expect verify-budget "Failed" 600 has_phase verify-budget Failed; then
    check "reason = RestartsExhausted" test "$(field verify-budget '{.status.reason}')" = RestartsExhausted
    check "restartCount = 3" test "$(field verify-budget '{.status.restartCount}')" = 3
  fi
  delete_tasks verify-budget
}

s04_max_runtime() {
  echo "== 04 max runtime: maxRuntimeSeconds=120"
  k apply -f "$V/04-max-runtime.yaml" >/dev/null
  if expect verify-max-runtime "Failed" 600 has_phase verify-max-runtime Failed; then
    check "reason = MaxRuntimeExceeded" test "$(field verify-max-runtime '{.status.reason}')" = MaxRuntimeExceeded
    check "meteredSeconds >= 120" test "$(field verify-max-runtime '{.status.meteredSeconds}')" -ge 120
  fi
  delete_tasks verify-max-runtime
}

# Gang queueing: the first task is admitted, the others stay Queued until a
# slot frees. Kueue admits on quota, so this holds even on clusters without GPU
# nodes; pods of an admitted GPU task then stay Pending and the phase stops at
# Starting. Admission is what is asserted here, not Running.
queue_scenario() { # queue_scenario LABEL QUEUE_FILE TASK1 TASK2 TASK3
  local label=$1 file=$2 t1=$3 t2=$4 t3=$5
  echo "== $label: gang queueing through Kueue"
  kubectl apply -f "$file" >/dev/null
  k apply -f "$V/$label.yaml" >/dev/null
  # All 3 tasks are created in one apply (same second), so Kueue may admit any one first.
  local admitted="" q1="" q2=""
  if expect "$t1/$t2/$t3" "one task admitted (not Queued)" 300 bash -c \
    "for t in '$t1' '$t2' '$t3'; do p=\$(kubectl -n '$NS' get traintask \"\$t\" -o jsonpath='{.status.phase}' 2>/dev/null); [[ -n \"\$p\" && \"\$p\" != Queued ]] && exit 0; done; exit 1"; then
    for t in "$t1" "$t2" "$t3"; do
      if not_queued "$t"; then
        admitted=$t
      elif [[ -z "$q1" ]]; then
        q1=$t
      else
        q2=$t
      fi
    done
    expect "$q1" "Queued while $admitted holds quota" 120 has_phase "$q1" Queued || true
    expect "$q2" "Queued while $admitted holds quota" 120 has_phase "$q2" Queued || true
    sleep 15
    check "$q1 still Queued after settling" has_phase "$q1" Queued
    check "$q2 still Queued after settling" has_phase "$q2" Queued
    k delete traintask "$admitted" --wait=false >/dev/null
    expect "$q1/$q2" "one queued task admitted after $admitted released quota" 300 bash -c \
      "for t in '$q1' '$q2'; do p=\$(kubectl -n '$NS' get traintask \"\$t\" -o jsonpath='{.status.phase}' 2>/dev/null); [[ -n \"\$p\" && \"\$p\" != Queued ]] && exit 0; done; exit 1" || true
  fi
  delete_tasks "$t1" "$t2" "$t3"
}

s05_queue() { queue_scenario 05-queue examples/kueue/queues-gpu-small.yaml verify-queue-1 verify-queue-2 verify-queue-3; }
s06_queue_cpu() { queue_scenario 06-queue-cpu examples/kueue/queues-cpu.yaml verify-queue-cpu-1 verify-queue-cpu-2 verify-queue-cpu-3; }

s07_multirole() {
  echo "== 07 multi-role + targetRoles SuccessPolicy + endpoints + native sidecar"
  k apply -f "$V/07-multirole-sidecar-endpoints.yaml" >/dev/null
  if expect verify-multirole "Running" 300 has_phase verify-multirole Running; then
    local eps
    eps=$(field verify-multirole '{.status.endpoints[*].port}')
    check "endpoints expose 8080 and 8081" bash -c "echo '$eps' | grep -q 8080 && echo '$eps' | grep -q 8081"
  fi
  if expect verify-multirole "Succeeded (targetRoles completion)" 300 has_phase verify-multirole Succeeded; then
    check "meteredSeconds > 0" test "$(field verify-multirole '{.status.meteredSeconds}')" -gt 0
  fi
  delete_tasks verify-multirole
}

s08_debug_hold() {
  echo "== 08 debug hold-on-failure + live exec + declarative release"
  k apply -f "$V/08-debug-hold.yaml" >/dev/null
  if expect verify-debug-hold "DebugHolding" 300 has_phase verify-debug-hold DebugHolding; then
    local pod
    pod=$(k get pods -l "training.scclabs.dev/task=verify-debug-hold" -o jsonpath='{.items[0].metadata.name}')
    check "kubectl exec reads exit code 42" bash -c "test \"\$(kubectl -n '$NS' exec '$pod' -c node -- cat /tmp/.training-debug-holding)\" = 42"
    k patch traintask verify-debug-hold --type=merge -p '{"spec":{"debug":{"releaseToken":"rel-1"}}}' >/dev/null
    if expect verify-debug-hold "Failed after release" 180 has_phase verify-debug-hold Failed; then
      check "reason = RestartsExhausted" test "$(field verify-debug-hold '{.status.reason}')" = RestartsExhausted
      check "observedDebugReleaseToken = rel-1" test "$(field verify-debug-hold '{.status.observedDebugReleaseToken}')" = rel-1
    fi
  fi
  delete_tasks verify-debug-hold
}

s10_node_exclusion() {
  echo "== 10 declarative excludedNodes recovery + fault event"
  k apply -f "$V/10-node-exclusion.yaml" >/dev/null
  if expect verify-node-exclude "Running round 1" 300 has_phase verify-node-exclude Running; then
    local bad_node
    bad_node=$(k get pods -l "training.scclabs.dev/task=verify-node-exclude" -o jsonpath='{.items[0].spec.nodeName}')
    k patch traintask verify-node-exclude --type=merge -p "{\"spec\":{\"excludedNodes\":[\"$bad_node\"]}}" >/dev/null
    if expect verify-node-exclude "Succeeded after node exclusion" 300 has_phase verify-node-exclude Succeeded; then
      check "nodeFailureCount = 1" test "$(field verify-node-exclude '{.status.nodeFailureCount}')" = 1
      check "bad node excluded" bash -c "test \"\$(kubectl -n '$NS' get traintask verify-node-exclude -o jsonpath='{.status.excludedNodes[0]}')\" = '$bad_node'"
    fi
  fi
  delete_tasks verify-node-exclude
}

s11_lifecycle_and_negative() {
  echo "== 11 declarative suspend/resume/continue/rerun + invalid input rejection + zero-orphan cleanup"
  # 1. Invalid inputs rejected by Webhook / CRD CEL.
  check "reject reserved env TASK_ID" bash -c "! kubectl -n '$NS' apply -f - >/dev/null 2>&1 <<'EOF'
apiVersion: training.scclabs.dev/v1alpha1
kind: TrainTask
metadata:
  name: verify-invalid-env
spec:
  image: busybox:1.36
  roles:
    - name: worker
      replicas: 1
      script: 'echo hi'
      resources: {cpu: '250m', memory: 256Mi}
  env: [{name: TASK_ID, value: spoof}]
EOF"
  check "reject /dev/shm mount overlap" bash -c "! kubectl -n '$NS' apply -f - >/dev/null 2>&1 <<'EOF'
apiVersion: training.scclabs.dev/v1alpha1
kind: TrainTask
metadata:
  name: verify-invalid-shm
spec:
  image: busybox:1.36
  roles:
    - name: worker
      replicas: 1
      script: 'echo hi'
      resources: {cpu: '250m', memory: 256Mi}
  volumes: [{name: bad, mountPath: /dev/shm/x, persistentVolumeClaim: {claimName: p}}]
EOF"
  check "reject role command + script conflict" bash -c "! kubectl -n '$NS' apply -f - >/dev/null 2>&1 <<'EOF'
apiVersion: training.scclabs.dev/v1alpha1
kind: TrainTask
metadata:
  name: verify-invalid-exec
spec:
  image: busybox:1.36
  roles:
    - name: worker
      replicas: 1
      command: ['/bin/echo', 'hi']
      script: 'echo hi'
EOF"
  check "reject dependsOn cycle" bash -c "! kubectl -n '$NS' apply -f - >/dev/null 2>&1 <<'EOF'
apiVersion: training.scclabs.dev/v1alpha1
kind: TrainTask
metadata:
  name: verify-invalid-cycle
spec:
  image: busybox:1.36
  roles:
    - name: a
      replicas: 1
      script: 'echo a'
      dependsOn: [{role: b, status: Ready}]
    - name: b
      replicas: 1
      script: 'echo b'
      dependsOn: [{role: a, status: Ready}]
EOF"

  # 2. Live suspend -> zero orphan workloads (and empty CompletionTime) -> resume -> Succeeded -> rerun -> delete cleanup.
  kubectl -n "$NS" apply -f - >/dev/null <<'EOF'
apiVersion: training.scclabs.dev/v1alpha1
kind: TrainTask
metadata:
  name: verify-lifecycle
spec:
  image: busybox:1.36
  roles:
    - name: worker
      replicas: 1
      script: |
        if [ "${RESTART_COUNT}" = "0" ] && [ "${RUN_ID}" = "1" ]; then
          echo running-r1
          sleep 180
        fi
        echo done-run-${RUN_ID}
        sleep 2
      resources: {cpu: "250m", memory: 256Mi}
      ports: [{name: metrics, containerPort: 9090, appProtocol: http, expose: true}]
  volumes:
    - {name: scratch, mountPath: /tmp/work, emptyDir: {}}
    - {name: nested, mountPath: /tmp/work/sub, emptyDir: {}}
  faultTolerance: {autoRestart: true, maxRestarts: 2, maxRuntimeSeconds: 300}
EOF
  if expect verify-lifecycle "Running round 1" 300 has_phase verify-lifecycle Running; then
    check "Admitted condition is True" bash -c "test \"\$(kubectl -n '$NS' get tt verify-lifecycle -o jsonpath='{.status.conditions[?(@.type==\"Admitted\")].status}')\" = True"
    k patch traintask verify-lifecycle --type=merge -p '{"spec":{"suspend":true}}' >/dev/null
    if expect verify-lifecycle "Stopped after suspend" 180 has_phase verify-lifecycle Stopped; then
      check "zero orphan resources while Stopped" assert_zero_orphans verify-lifecycle
      check "CompletionTime empty while Stopped" test -z "$(field verify-lifecycle '{.status.completionTime}')"
    fi
    # Frozen field update rejected within same runID.
    check "reject frozen image change in same runID" bash -c "! kubectl -n '$NS' patch traintask verify-lifecycle --type=merge -p '{\"spec\":{\"image\":\"busybox:1.37\"}}' >/dev/null 2>&1"
    # Rerun (runID=2, suspend=false) runs cleanly to Succeeded.
    k patch traintask verify-lifecycle --type=merge -p '{"spec":{"runID":2,"suspend":false}}' >/dev/null
    if expect verify-lifecycle "Succeeded on runID=2" 300 has_phase verify-lifecycle Succeeded; then
      check "runID = 2" test "$(field verify-lifecycle '{.status.runID}')" = 2
      check "Service cleaned on Succeeded" wait_for 120 bash -c "
        left=\$(kubectl -n '$NS' get svc -l 'training.scclabs.dev/task=verify-lifecycle' --no-headers 2>/dev/null | wc -l | tr -d ' ')
        [[ \"\$left\" == 0 ]]
      "
    fi
  fi
  k delete traintask verify-lifecycle --wait=true --timeout=120s >/dev/null 2>&1 || true
  check "zero orphan resources after delete" assert_zero_orphans verify-lifecycle
}

s12_mechanisms() {
  echo "== 12 composable mechanisms: native command + dependsOn + readyCheck + hostfile + restartPolicy:Pod + fastFailExitCodes"
  k apply -f "$V/12-composable-mechanisms.yaml" >/dev/null
  if expect verify-mechanisms "Succeeded" 300 has_phase verify-mechanisms Succeeded; then
    check "driver logs show mechanisms-ok" logs_have verify-mechanisms "mechanisms-ok" driver
    check "driver logs show hostfile entry" logs_have verify-mechanisms "slots=" driver
  fi
  delete_tasks verify-mechanisms

  # FastFailExitCodes skips retries immediately.
  kubectl -n "$NS" apply -f - >/dev/null <<'EOF'
apiVersion: training.scclabs.dev/v1alpha1
kind: TrainTask
metadata:
  name: verify-fastfail
spec:
  image: busybox:1.36
  roles:
    - name: worker
      replicas: 1
      script: "echo fatal config error; exit 2"
      resources: {cpu: "250m", memory: 256Mi}
  faultTolerance:
    autoRestart: true
    maxRestarts: 3
    fastFailExitCodes: [2]
    maxRuntimeSeconds: 300
EOF
  if expect verify-fastfail "Failed (FastFailExitCode)" 180 has_phase verify-fastfail Failed; then
    local rc
    rc=$(field verify-fastfail '{.status.restartCount}')
    check "reason = FastFailExitCode" test "$(field verify-fastfail '{.status.reason}')" = FastFailExitCode
    check "restartCount = 0" test "${rc:-0}" = 0
  fi
  delete_tasks verify-fastfail
}

s13_builtin_ssh() {
  echo "== 13 built-in pure-Go ssh/sshd + auto SSH secret (bare busybox, non-root)"
  k apply -f "$V/13-builtin-ssh.yaml" >/dev/null
  if expect verify-builtin-ssh "Succeeded" 300 has_phase verify-builtin-ssh Succeeded; then
    check "auto SSH Secret created and immutable" bash -c "
      sec=\$(kubectl -n '$NS' get secret -l 'training.scclabs.dev/task=verify-builtin-ssh' -o jsonpath='{.items[0].metadata.name}')
      imm=\$(kubectl -n '$NS' get secret -l 'training.scclabs.dev/task=verify-builtin-ssh' -o jsonpath='{.items[0].immutable}')
      [[ -n \"\$sec\" && \"\$imm\" == true ]]
    "
    check "launcher used injected /var/run/training/bin/ssh" logs_have verify-builtin-ssh "ssh_bin=/var/run/training/bin/ssh" launcher
    check "worker-0 remote exec + non-root uid=1000 + SendEnv passed" logs_have verify-builtin-ssh "worker-0-0 uid=1000 env=builtin-ssh-env-ok" launcher
    check "worker-1 remote exec + non-root uid=1000 + SendEnv passed" logs_have verify-builtin-ssh "worker-0-1 uid=1000 env=builtin-ssh-env-ok" launcher
    check "remote exit code 42 propagated" logs_have verify-builtin-ssh "remote_exit_code=42" launcher
    check "builtin-ssh-ok logged" logs_have verify-builtin-ssh "builtin-ssh-ok" launcher
  fi
  k delete traintask verify-builtin-ssh --wait=true --timeout=120s >/dev/null 2>&1 || true
  check "auto SSH Secret GC cleaned after task delete" wait_for 120 bash -c "
    left=\$(kubectl -n '$NS' get secret -l 'training.scclabs.dev/task=verify-builtin-ssh' --no-headers 2>/dev/null | wc -l | tr -d ' ')
    [[ \"\$left\" == 0 ]]
  "
}

main() {
  ensure_namespace
  selected 01 && { reset_namespace; s01_basic; }
  selected 02 && { reset_namespace; s02_restart; }
  selected 03 && { reset_namespace; s03_budget; }
  selected 04 && { reset_namespace; s04_max_runtime; }
  selected 05 && { reset_namespace; s05_queue; }
  selected 06 && { reset_namespace; s06_queue_cpu; }
  selected 07 && { reset_namespace; s07_multirole; }
  selected 08 && { reset_namespace; s08_debug_hold; }
  selected 10 && { reset_namespace; s10_node_exclusion; }
  selected 11 && { reset_namespace; s11_lifecycle_and_negative; }
  selected 12 && { reset_namespace; s12_mechanisms; }
  selected 13 && { reset_namespace; s13_builtin_ssh; }
  echo
  if ((FAILS > 0)); then
    echo "RESULT: $FAILS assertion(s) failed"
    exit 1
  fi
  echo "RESULT: all assertions passed"
}

main "$@"
