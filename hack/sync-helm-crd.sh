#!/usr/bin/env bash
set -euo pipefail

dst="charts/training/templates/crd.yaml"
crds=(
  "config/crd/bases/training.scclabs.dev_traintasks.yaml:traintasks.training.scclabs.dev"
  "config/crd/bases/training.scclabs.dev_traintaskgroups.yaml:traintaskgroups.training.scclabs.dev"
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
    app.kubernetes.io/name: training
    app.kubernetes.io/part-of: training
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
