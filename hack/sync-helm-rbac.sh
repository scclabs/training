#!/usr/bin/env bash
set -euo pipefail

# Regenerate charts/training/templates/rbac.yaml from controller-gen's
# config/rbac/role.yaml with strictly minimal core permissions.
# Write-only secrets create (for auto-generated SSH keypair Secrets) is isolated
# behind .Values.rbac.autoSSHSecret so strict clusters can opt out cleanly.
src="config/rbac/role.yaml"
dst="charts/training/templates/rbac.yaml"

extract_rules() {
  local want_secrets="$1"
  awk -v want="$want_secrets" '
    /^rules:/ { in_rules=1; next }
    !in_rules { next }
    /^- apiGroups:/ {
      if (buf != "") {
        is_sec = (buf ~ /\n  - secrets\n/) ? 1 : 0
        if (is_sec == want) printf "%s", buf
      }
      buf = $0 "\n"
      next
    }
    { buf = buf $0 "\n" }
    END {
      if (buf != "") {
        is_sec = (buf ~ /\n  - secrets\n/) ? 1 : 0
        if (is_sec == want) printf "%s", buf
      }
    }
  ' "$src" | sed 's/^/  /'
}

core_rules="$(extract_rules 0)"
secret_rules="$(extract_rules 1)"

if [ -n "$secret_rules" ]; then
  if printf '%s\n' "$secret_rules" | grep -Eq '^\s*-\s*(get|list|watch|update|patch|delete|\*)\s*$'; then
    echo "ERROR: config/rbac/role.yaml grants forbidden non-create verb on secrets" >&2
    exit 1
  fi
fi

{
  cat <<'EOF'
{{- if .Values.rbac.create }}
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: {{ printf "%s-manager" (include "training.fullname" .) | trunc 63 | trimSuffix "-" }}
  labels:
    {{- include "training.labels" . | nindent 4 }}
rules:
EOF
  printf '%s\n' "$core_rules"
  if [ -n "$secret_rules" ]; then
    cat <<'EOF'
  {{- if .Values.rbac.autoSSHSecret }}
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
metrics_dst="charts/training/templates/metrics-auth-rbac.yaml"
metrics_rules="$(sed -n '/^rules:/,$p' "$metrics_src" | tail -n +2 | sed 's/^/  /')"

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
{{- end }}
EOF
} > "${metrics_dst}.tmp"
mv "${metrics_dst}.tmp" "$metrics_dst"
