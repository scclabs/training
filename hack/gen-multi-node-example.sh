#!/usr/bin/env bash
# Regenerates examples/nccl-multi-node.yaml by embedding
# examples/multi-node-allreduce.cu into the TrainTask script, so the two can
# never drift apart.
set -euo pipefail
cd "$(dirname "$0")/.."

src=examples/multi-node-allreduce.cu
out=examples/nccl-multi-node.yaml
tmp=$(mktemp)
trap 'rm -f "$tmp"' EXIT

sed 's/^/        /' "$src" >"$tmp"

cat >"$out" <<'YAML'
# Two workers x 8 GPUs across two nodes: verifies multi-node rendering
# (NNODES / NODE_RANK / MASTER_ADDR, hostNetwork, rdma/hca) with a real
# cross-node NCCL all-reduce. The CUDA source is embedded so the pod needs
# nothing but the nccl-tests devel image.
#
# Regenerate with: make example-multi-node
apiVersion: training.scclabs.dev/v1alpha1
kind: TrainTask
metadata:
  name: nccl-multi
  namespace: training-demo
spec:
  description: 双节点 16 卡 NCCL all_reduce（跨节点 RoCE）
  image: mir.blsc.cn/library/coreweave/nccl-tests:12.9.1-devel-ubuntu22.04-nccl2.27.6-1-7c12c62
  rdma: true
  nodeSelector:
    nvidia.com/gpu.product: NVIDIA-A100-SXM4-80GB
  roles:
    - name: worker
      replicas: 2
      script: |
        set -eux
        nvidia-smi -L
        cat >/tmp/allreduce.cu <<'CU'
YAML

cat "$tmp" >>"$out"

cat >>"$out" <<'YAML'
        CU
        nvcc -O2 -Xcompiler -pthread -o /tmp/allreduce /tmp/allreduce.cu -lnccl
        # PET_NPROC_PER_NODE is injected by the Training controller with the exact GPU count.
        NODE_RANK="${NODE_RANK:-0}" GPUS_PER_NODE="${PET_NPROC_PER_NODE}" /tmp/allreduce
      resources:
        nvidia.com/gpu: "8"
        cpu: "32"
        memory: 128Gi
  faultTolerance:
    autoRestart: true
    maxRestarts: 3
    maxRuntimeSeconds: 3600
  tolerations:
    - key: nvidia.com/gpu
      operator: Exists
      effect: NoSchedule
YAML

echo "wrote $out"
