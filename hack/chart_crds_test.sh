#!/usr/bin/env bash
# helm template must render both CRDs. This does not pass --include-crds:
# that flag only prints files in crds/, which this chart no longer uses.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
chart="${root}/charts/xr-rollout-controller"

if ! command -v helm >/dev/null 2>&1; then
  echo "helm is required to check chart CRDs (the test workflow installs v3.22.1)" >&2
  exit 1
fi

fail() {
  echo "FAIL $*" >&2
  exit 1
}

work="$(mktemp -d)"
trap 'rm -rf "${work}"' EXIT

require_file() {
  local file="$1" text="$2"
  if ! grep -F -q -- "${text}" "${file}"; then
    fail "${file} missing: ${text}"
  fi
}

count_exact() {
  local file="$1" text="$2" want="$3"
  local got
  got="$(grep -F -c -- "${text}" "${file}" || true)"
  if [[ "${got}" -ne "${want}" ]]; then
    fail "${file}: $(printf '%q' "${text}") count ${got}, want ${want}"
  fi
}

helm template xr-rollout-controller "${chart}" > "${work}/rendered.yaml"
require_file "${work}/rendered.yaml" "kind: CustomResourceDefinition"
require_file "${work}/rendered.yaml" "name: compositionrollouts.xp.kanzifucius.io"
require_file "${work}/rendered.yaml" "name: promotionpipelines.xp.kanzifucius.io"
require_file "${work}/rendered.yaml" "group: xp.kanzifucius.io"
require_file "${work}/rendered.yaml" "helm.sh/resource-policy: keep"
if grep -F -q -- "rollouts.platform.example.org" "${work}/rendered.yaml"; then
  fail "rendered chart still uses rollouts.platform.example.org"
fi
count_exact "${work}/rendered.yaml" "kind: CustomResourceDefinition" 2
count_exact "${work}/rendered.yaml" "helm.sh/resource-policy: keep" 2

helm package "${chart}" --destination "${work}" >/dev/null
tgz="$(echo "${work}"/xr-rollout-controller-*.tgz)"
test -s "${tgz}"
# files/crds/ is the source the template reads. Helm only auto-installs
# a top-level crds/ directory, and that copy would be created twice.
if tar -tzf "${tgz}" | grep '^xr-rollout-controller/crds/' >/dev/null; then
  fail "packaged chart still has a crds/ directory; helm install would create the CRDs twice"
fi

helm template xr-rollout-controller "${tgz}" > "${work}/packaged.yaml"
require_file "${work}/packaged.yaml" "name: compositionrollouts.xp.kanzifucius.io"
require_file "${work}/packaged.yaml" "name: promotionpipelines.xp.kanzifucius.io"
if grep -F -q -- "rollouts.platform.example.org" "${work}/packaged.yaml"; then
  fail "packaged chart still uses rollouts.platform.example.org"
fi
count_exact "${work}/packaged.yaml" "kind: CustomResourceDefinition" 2
count_exact "${work}/packaged.yaml" "helm.sh/resource-policy: keep" 2

diff -q \
  "${root}/config/crd/bases/xp.kanzifucius.io_compositionrollouts.yaml" \
  "${chart}/files/crds/compositionrollouts.yaml"
diff -q \
  "${root}/config/crd/bases/xp.kanzifucius.io_promotionpipelines.yaml" \
  "${chart}/files/crds/promotionpipelines.yaml"

echo "chart CRDs render in helm template"
