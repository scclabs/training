#!/usr/bin/env bash
set -euo pipefail

src="config/rbac/role.yaml"
dst="charts/trainjob/templates/rbac.yaml"

# Regenerate charts/trainjob/templates/rbac.yaml from controller-gen's
# config/rbac/role.yaml, wrapping optional external/feature API groups in Helm
# conditionals so standalone installs grant strictly minimal core permissions.
python3 - "$src" "$dst" <<'PYEOF'
import sys

src_path, dst_path = sys.argv[1], sys.argv[2]
with open(src_path, "r", encoding="utf-8") as f:
    lines = f.readlines()

rules_start = next(i for i, l in enumerate(lines) if l.strip() == "rules:") + 1
blocks = []
cur = []
for line in lines[rules_start:]:
    if line.startswith("- "):
        if cur:
            blocks.append("".join(cur))
        cur = [line]
    else:
        cur.append(line)
if cur:
    blocks.append("".join(cur))

CONDITIONS = {
    "workspace.scclabs.dev": ".Values.controller.enableWorkspaceIntegration",
    "modelhub.scclabs.dev": ".Values.controller.enableModelHubIntegration",
    "nodehealth.scclabs.dev": ".Values.controller.enableNodeReporting",
    "networking.k8s.io": ".Values.controller.enableTaskNetworkPolicy",
    "trainer.kubeflow.org": 'ne (.Values.controller.executionBackend | default "trainer") "jobset"',
}

def indent(block: str) -> str:
    return "".join(("  " + l) if l.strip() else l for l in block.splitlines(True))

rendered = []
for blk in blocks:
    cond = None
    for group, expr in CONDITIONS.items():
        if f"- {group}\n" in blk:
            cond = expr
            break
    if "- jobset.x-k8s.io\n" in blk:
        blk = blk.replace(
            "  verbs:\n",
            '  verbs:\n  {{- if eq (.Values.controller.executionBackend | default "trainer") "jobset" }}\n'
            "  - create\n  - delete\n  - patch\n  - update\n  {{- end }}\n",
            1,
        )
    ind = indent(blk)
    if cond:
        rendered.append(f"  {{{{- if {cond} }}}}\n{ind}  {{{{- end }}}}\n")
    else:
        rendered.append(ind)

header = """{{- if .Values.rbac.create }}
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: {{ printf "%s-manager" (include "trainjob.fullname" .) | trunc 63 | trimSuffix "-" }}
  labels:
    {{- include "trainjob.labels" . | nindent 4 }}
rules:
"""

footer = """---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: {{ printf "%s-manager" (include "trainjob.fullname" .) | trunc 63 | trimSuffix "-" }}
  labels:
    {{- include "trainjob.labels" . | nindent 4 }}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: {{ printf "%s-manager" (include "trainjob.fullname" .) | trunc 63 | trimSuffix "-" }}
subjects:
  - kind: ServiceAccount
    name: {{ include "trainjob.serviceAccountName" . }}
    namespace: {{ .Release.Namespace }}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: {{ printf "%s-leader-election" (include "trainjob.fullname" .) | trunc 63 | trimSuffix "-" }}
  namespace: {{ .Release.Namespace }}
  labels:
    {{- include "trainjob.labels" . | nindent 4 }}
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
  name: {{ printf "%s-leader-election" (include "trainjob.fullname" .) | trunc 63 | trimSuffix "-" }}
  namespace: {{ .Release.Namespace }}
  labels:
    {{- include "trainjob.labels" . | nindent 4 }}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: {{ printf "%s-leader-election" (include "trainjob.fullname" .) | trunc 63 | trimSuffix "-" }}
subjects:
  - kind: ServiceAccount
    name: {{ include "trainjob.serviceAccountName" . }}
    namespace: {{ .Release.Namespace }}
{{- end }}
"""

with open(dst_path, "w", encoding="utf-8") as f:
    f.write(header + "".join(rendered) + footer)
PYEOF

# Mirror metrics-auth TokenReview/SubjectAccessReview RBAC into Helm chart.
metrics_src="config/rbac/metrics_auth_role.yaml"
metrics_dst="charts/trainjob/templates/metrics-auth-rbac.yaml"
metrics_rules="$(sed -n '/^rules:/,$p' "$metrics_src" | tail -n +2 | sed 's/^/  /')"

{
  cat <<'EOF'
{{- if .Values.rbac.create }}
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: {{ printf "%s-metrics-auth" (include "trainjob.fullname" .) | trunc 63 | trimSuffix "-" }}
  labels:
    {{- include "trainjob.labels" . | nindent 4 }}
rules:
EOF
  printf '%s\n' "$metrics_rules"
  cat <<'EOF'
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: {{ printf "%s-metrics-auth" (include "trainjob.fullname" .) | trunc 63 | trimSuffix "-" }}
  labels:
    {{- include "trainjob.labels" . | nindent 4 }}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: {{ printf "%s-metrics-auth" (include "trainjob.fullname" .) | trunc 63 | trimSuffix "-" }}
subjects:
  - kind: ServiceAccount
    name: {{ include "trainjob.serviceAccountName" . }}
    namespace: {{ .Release.Namespace }}
{{- end }}
EOF
} > "${metrics_dst}.tmp"
mv "${metrics_dst}.tmp" "$metrics_dst"
