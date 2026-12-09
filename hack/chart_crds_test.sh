#!/usr/bin/env bash
# Chart CRDs under charts/xr-rollout-controller/crds/ must stay byte-identical to
# config/crd/bases/. Agents and humans were told to copy after API changes
# (AGENTS.md, CONTRIBUTING.md); this check fails when that step is skipped.
# Fix: make sync-chart-crds
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
bases="${root}/config/crd/bases"
chart_crds="${root}/charts/xr-rollout-controller/crds"

fail() {
  echo "FAIL $*" >&2
  exit 1
}

pairs=(
  "xp.kanzifucius.io_compositionrollouts.yaml:compositionrollouts.yaml"
  "xp.kanzifucius.io_promotionpipelines.yaml:promotionpipelines.yaml"
)

for pair in "${pairs[@]}"; do
  base_name="${pair%%:*}"
  chart_name="${pair##*:}"
  base_file="${bases}/${base_name}"
  chart_file="${chart_crds}/${chart_name}"
  if [[ ! -f "${base_file}" ]]; then
    fail "missing generated CRD ${base_file}; run make manifests"
  fi
  if [[ ! -f "${chart_file}" ]]; then
    fail "missing chart CRD ${chart_file}; run make sync-chart-crds"
  fi
  if ! diff -q "${base_file}" "${chart_file}" >/dev/null; then
    fail "chart CRD ${chart_name} differs from ${base_name}; run make sync-chart-crds (Helm and config/crd must stay aligned)"
  fi
done

# A stray CRD in the chart that has no mapped base is also drift.
shopt -s nullglob
for chart_file in "${chart_crds}"/*.yaml; do
  name="$(basename "${chart_file}")"
  matched=0
  for pair in "${pairs[@]}"; do
    if [[ "${pair##*:}" == "${name}" ]]; then
      matched=1
      break
    fi
  done
  if [[ "${matched}" -ne 1 ]]; then
    fail "unexpected chart CRD ${name}; add a sync pair in hack/chart_crds_test.sh and make sync-chart-crds"
  fi
done

echo "chart CRDs match config/crd/bases"
