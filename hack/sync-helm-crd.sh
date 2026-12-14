#!/usr/bin/env bash
set -euo pipefail

dst="charts/trainjob/templates/crd.yaml"
crds=(
  "config/crd/bases/trainjob.scclabs.dev_traintasks.yaml:traintasks.trainjob.scclabs.dev"
  "config/crd/bases/trainjob.scclabs.dev_traintaskgroups.yaml:traintaskgroups.trainjob.scclabs.dev"
)

{
  echo '{{- if .Values.crds.install }}'
  first=1
  for entry in "${crds[@]}"; do
    src="${entry%%:*}"
    crd_name="${entry##*:}"
    if [ "$first" -eq 0 ]; then
      echo '---'
    fi
    first=0
    ver="$(sed -n 's/^    controller-gen\.kubebuilder\.io\/version: //p' "$src" | head -n1)"
    ver="${ver:-v0.22.0}"
    cat <<EOF
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: ${crd_name}
  labels:
    app.kubernetes.io/name: trainjob
    app.kubernetes.io/part-of: trainjob
  annotations:
    controller-gen.kubebuilder.io/version: ${ver}
    {{- if .Values.crds.keep }}
    helm.sh/resource-policy: keep
    {{- end }}
EOF
    sed -n '/^spec:/,$p' "$src"
  done
  echo '{{- end }}'
} > "$dst"
