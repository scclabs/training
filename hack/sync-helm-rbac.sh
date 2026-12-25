#!/usr/bin/env bash
set -euo pipefail

# Regenerate charts/training/templates/rbac.yaml from controller-gen's
# config/rbac/role.yaml with strictly minimal per-track core permissions.
# - TrainTask-only rules (traintasks, traintasks/status, batch/jobs, jobsets create/delete)
#   are guarded by .Values.traintask.enabled so pure-enhancer mode has read-only JobSet RBAC.
# - Enhancer-only rules (namespaces get/list/watch) are guarded by .Values.enhancer.enabled.
# - Write-only secrets create (for auto-generated SSH keypair Secrets) is isolated
#   behind .Values.rbac.autoSSHSecret so strict clusters can opt out cleanly.
src="config/rbac/role.yaml"
dst="charts/training/templates/rbac.yaml"

extract_rules() {
  local category="$1"
  awk -v want="$category" '
    /^rules:/ { in_rules=1; next }
    !in_rules { next }
    /^- apiGroups:/ {
      if (buf != "") emit(buf)
      buf = $0 "\n"
      next
    }
    { buf = buf $0 "\n" }
    END {
      if (buf != "") emit(buf)
    }
    function classify(b) {
      if (b ~ /- apiGroups:\n  - ""\n  resources:\n  - events\n/) return "core_events"
      if (b ~ /\n  - secrets\n/) return "secrets"
      if (b ~ /\n  - traintasks\n/ || b ~ /\n  - traintasks\/status\n/ || b ~ /\n  - jobs\n/) return "traintask"
      if (b ~ /\n  - jobsets\n/) return "jobsets"
      return "common"
    }
    function emit(b,    c, without_ns, ns_only) {
      # controller-gen merges core resources sharing identical verbs (e.g. namespaces, nodes, pods).
      # Split namespaces out into the enhancer-only track so nodes and pods always stay common.
      if (b ~ /\n  - namespaces\n/ && (b ~ /\n  - nodes\n/ || b ~ /\n  - pods\n/)) {
        without_ns = b
        sub(/\n  - namespaces\n/, "\n", without_ns)
        ns_only = b
        sub(/resources:\n(  - [^\n]+\n)+/, "resources:\n  - namespaces\n", ns_only)
        if (want == "common") printf "%s", without_ns
        if (want == "enhancer") printf "%s", ns_only
        return
      }
      if (b ~ /\n  - namespaces\n/) {
        if (want == "enhancer") printf "%s", b
        return
      }
      c = classify(b)
      if (c == want) printf "%s", b
    }
  ' "$src" | sed 's/^/  /'
}

common_rules="$(extract_rules common)"
core_events_rules="$(extract_rules core_events)"
traintask_rules="$(extract_rules traintask)"
jobsets_rules="$(extract_rules jobsets)"
enhancer_rules="$(extract_rules enhancer)"
secret_rules="$(extract_rules secrets)"

if [ -n "$secret_rules" ]; then
  if printf '%s\n' "$secret_rules" | grep -Eq '^\s*-\s*(get|list|watch|update|patch|delete|\*)\s*$'; then
    echo "ERROR: config/rbac/role.yaml grants forbidden non-create verb on secrets" >&2
    exit 1
  fi
fi

{
  cat <<'EOF'
{{- if .Values.rbac.create }}
{{- $traintaskEnabled := true }}
{{- if and .Values.traintask (hasKey .Values.traintask "enabled") }}
{{- $traintaskEnabled = .Values.traintask.enabled }}
{{- end }}
{{- $enhancerEnabled := false }}
{{- if and .Values.enhancer (hasKey .Values.enhancer "enabled") }}
{{- $enhancerEnabled = .Values.enhancer.enabled }}
{{- end }}
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: {{ printf "%s-manager" (include "training.fullname" .) | trunc 63 | trimSuffix "-" }}
  labels:
    {{- include "training.labels" . | nindent 4 }}
rules:
EOF
  printf '%s\n' "$common_rules"
  if [ -n "$core_events_rules" ]; then
    cat <<'EOF'
  {{- if $traintaskEnabled }}
EOF
    printf '%s\n' "$core_events_rules"
    cat <<'EOF'
  {{- else }}
  - apiGroups:
    - ""
    resources:
    - events
    verbs:
    - create
    - patch
  {{- end }}
EOF
  fi
  if [ -n "$jobsets_rules" ]; then
    cat <<'EOF'
  {{- if $traintaskEnabled }}
EOF
    printf '%s\n' "$jobsets_rules"
    cat <<'EOF'
  {{- else }}
  - apiGroups:
    - jobset.x-k8s.io
    resources:
    - jobsets
    verbs:
    - get
    - list
    - watch
  {{- end }}
EOF
  fi
  if [ -n "$traintask_rules" ]; then
    cat <<'EOF'
  {{- if $traintaskEnabled }}
EOF
    printf '%s\n' "$traintask_rules"
    cat <<'EOF'
  {{- end }}
EOF
  fi
  if [ -n "$enhancer_rules" ]; then
    cat <<'EOF'
  {{- if $enhancerEnabled }}
EOF
    printf '%s\n' "$enhancer_rules"
    cat <<'EOF'
  {{- end }}
EOF
  fi
  if [ -n "$secret_rules" ]; then
    cat <<'EOF'
  {{- if and .Values.rbac.autoSSHSecret (or (not (hasKey .Values.controller "autoSSHSecret")) .Values.controller.autoSSHSecret) }}
EOF
    printf '%s\n' "$secret_rules"
    cat <<'EOF'
  {{- end }}
EOF
  fi
  cat <<'EOF'
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: {{ printf "%s-manager" (include "training.fullname" .) | trunc 63 | trimSuffix "-" }}
  labels:
    {{- include "training.labels" . | nindent 4 }}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: {{ printf "%s-manager" (include "training.fullname" .) | trunc 63 | trimSuffix "-" }}
subjects:
  - kind: ServiceAccount
    name: {{ include "training.serviceAccountName" . }}
    namespace: {{ .Release.Namespace }}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: {{ printf "%s-leader-election" (include "training.fullname" .) | trunc 63 | trimSuffix "-" }}
  namespace: {{ .Release.Namespace }}
  labels:
    {{- include "training.labels" . | nindent 4 }}
rules:
  - apiGroups: ["coordination.k8s.io"]
    resources: ["leases"]
    verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
  - apiGroups: [""]
    resources: ["events"]
    verbs: ["create", "patch"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: {{ printf "%s-leader-election" (include "training.fullname" .) | trunc 63 | trimSuffix "-" }}
  namespace: {{ .Release.Namespace }}
  labels:
    {{- include "training.labels" . | nindent 4 }}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: {{ printf "%s-leader-election" (include "training.fullname" .) | trunc 63 | trimSuffix "-" }}
subjects:
  - kind: ServiceAccount
    name: {{ include "training.serviceAccountName" . }}
    namespace: {{ .Release.Namespace }}
{{- end }}
EOF
} > "${dst}.tmp"
mv "${dst}.tmp" "$dst"

# Mirror metrics-auth TokenReview/SubjectAccessReview RBAC into Helm chart,
# enabled only when secure metrics serving is turned on.
metrics_src="config/rbac/metrics_auth_role.yaml"
metrics_reader_src="config/rbac/metrics_reader_role.yaml"
metrics_dst="charts/training/templates/metrics-auth-rbac.yaml"
metrics_rules="$(sed -n '/^rules:/,$p' "$metrics_src" | tail -n +2 | sed 's/^/  /')"
metrics_reader_rules="$(sed -n '/^rules:/,$p' "$metrics_reader_src" | tail -n +2 | sed 's/^/  /')"

{
  cat <<'EOF'
{{- if and .Values.rbac.create .Values.metrics.enabled .Values.metrics.secure }}
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: {{ printf "%s-metrics-auth" (include "training.fullname" .) | trunc 63 | trimSuffix "-" }}
  labels:
    {{- include "training.labels" . | nindent 4 }}
rules:
EOF
  printf '%s\n' "$metrics_rules"
  cat <<'EOF'
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: {{ printf "%s-metrics-auth" (include "training.fullname" .) | trunc 63 | trimSuffix "-" }}
  labels:
    {{- include "training.labels" . | nindent 4 }}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: {{ printf "%s-metrics-auth" (include "training.fullname" .) | trunc 63 | trimSuffix "-" }}
subjects:
  - kind: ServiceAccount
    name: {{ include "training.serviceAccountName" . }}
    namespace: {{ .Release.Namespace }}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: {{ printf "%s-metrics-reader" (include "training.fullname" .) | trunc 63 | trimSuffix "-" }}
  labels:
    {{- include "training.labels" . | nindent 4 }}
rules:
EOF
  printf '%s\n' "$metrics_reader_rules"
  cat <<'EOF'
{{- end }}
EOF
} > "${metrics_dst}.tmp"
mv "${metrics_dst}.tmp" "$metrics_dst"
