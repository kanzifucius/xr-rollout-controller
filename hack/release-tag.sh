#!/usr/bin/env bash
# Classify a release git tag for .github/workflows/release.yml and docs.yml.
#
# Source this file from a workflow step and call the functions. The
# pre-release versus stable decision lives here so both workflows share it
# and hack/release-tag_test.sh can check it.
#
#   source hack/release-tag.sh
#   classify_release_tag "${GITHUB_REF_NAME}"
#   release_image_tag_list "${RELEASE_IMAGE_REPOSITORY}"
#   release_chart_version
#   release_github_create_flags
#   release_github_edit_flags
#   release_docs_alias
#
# Running it prints that decision:
#   hack/release-tag.sh v1.2.3-rc.1
#
# A tag is accepted when it is vMAJOR.MINOR.PATCH with an optional
# pre-release suffix and an optional build suffix. That covers the historical
# release regex (one suffix) and a pre-release that also has build metadata
# (v1.2.3-rc.1+exp.sha), which the single-suffix pattern rejected.
# Pre-release is not "any hyphen". Build metadata, the suffix after +, may
# contain hyphens and is still stable. A hyphen before + is a pre-release.
#
# Release tags never move the image latest tag. Pushes to main do that in
# release.yml and do not call this script. Stable tags move the mike latest
# alias. Pre-releases do not, and their GitHub Release is created with
# --prerelease and --latest=false.

# ghcr.io image repository. release.yml reads this; it is not a tag.
RELEASE_IMAGE_REPOSITORY="ghcr.io/kanzifucius/xr-rollout-controller"

classify_release_tag() {
  local tag without_build

  RELEASE_KIND=
  RELEASE_TAG=
  CHART_VERSION=
  IMAGE_LATEST=
  GITHUB_PRERELEASE=
  GITHUB_LATEST=
  DOCS_ALIAS_LATEST=
  CHART_RETAG_LATEST=

  if [[ $# -ne 1 || -z "${1}" ]]; then
    echo "::error::usage: classify_release_tag <git-tag>" >&2
    return 1
  fi
  tag="${1}"

  # Literal + is written as [+]. In bash =~ (ERE), a bare + is a quantifier.
  if [[ ! "${tag}" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?([+][0-9A-Za-z.-]+)?$ ]]; then
    echo "::error::Tag ${tag} is not a vMAJOR.MINOR.PATCH semver tag" >&2
    return 1
  fi

  RELEASE_TAG="${tag}"
  # Leading v only. Pre-release identifiers and build metadata stay.
  CHART_VERSION="${tag#v}"
  # Drop build metadata before looking for a pre-release hyphen.
  without_build="${CHART_VERSION%%+*}"
  # A release tag is the image tag. :latest moves on main, not here.
  IMAGE_LATEST=false
  # Never copy this chart onto a stable version or a latest chart tag.
  CHART_RETAG_LATEST=false

  if [[ "${without_build}" == *-* ]]; then
    RELEASE_KIND=prerelease
    GITHUB_PRERELEASE=true
    # Do not take GitHub's Latest badge from the last stable release.
    GITHUB_LATEST=false
    DOCS_ALIAS_LATEST=false
  else
    RELEASE_KIND=stable
    GITHUB_PRERELEASE=false
    # Stable keeps GitHub's automatic Latest selection.
    GITHUB_LATEST=auto
    DOCS_ALIAS_LATEST=true
  fi
}

require_classified() {
  if [[ -z "${RELEASE_KIND:-}" || -z "${RELEASE_TAG:-}" ]]; then
    echo "::error::classify_release_tag was not called" >&2
    return 1
  fi
}

# One image tag, the git tag. Refuses to add :latest.
release_image_tag_list() {
  local image

  require_classified || return 1
  if [[ $# -ne 1 || -z "${1}" ]]; then
    echo "::error::usage: release_image_tag_list <image-repository>" >&2
    return 1
  fi
  image="${1}"
  if [[ "${image}" == *:* ]]; then
    echo "::error::image repository must not include a tag" >&2
    return 1
  fi
  if [[ "${IMAGE_LATEST}" != "false" ]]; then
    echo "::error::Refusing to also tag ${RELEASE_TAG} as latest" >&2
    return 1
  fi
  printf '%s:%s\n' "${image}" "${RELEASE_TAG}"
}

# Chart version is the git tag with the leading v removed.
# Refuses a latest version and any retag of a stable or latest chart.
release_chart_version() {
  local core

  require_classified || return 1
  if [[ "${CHART_RETAG_LATEST}" != "false" ]]; then
    echo "::error::Refusing to retag a stable or latest chart for ${RELEASE_TAG}" >&2
    return 1
  fi
  if [[ -z "${CHART_VERSION}" || "${CHART_VERSION}" == "latest" ]]; then
    echo "::error::Refusing chart version '${CHART_VERSION}'" >&2
    return 1
  fi
  if [[ "v${CHART_VERSION}" != "${RELEASE_TAG}" ]]; then
    echo "::error::Chart version ${CHART_VERSION} is not ${RELEASE_TAG} without the leading v" >&2
    return 1
  fi
  core="${CHART_VERSION%%+*}"
  if [[ "${RELEASE_KIND}" == "prerelease" && "${core}" != *-* ]]; then
    echo "::error::Pre-release chart version ${CHART_VERSION} lost its pre-release suffix" >&2
    return 1
  fi
  printf '%s\n' "${CHART_VERSION}"
}

# Extra flags for `gh release create`, after --generate-notes.
# Stable: none (current GitHub Latest behaviour).
# Pre-release: --prerelease and --latest=false.
release_github_create_flags() {
  require_classified || return 1
  GITHUB_CREATE_FLAGS=()
  if [[ "${GITHUB_PRERELEASE}" == "true" ]]; then
    GITHUB_CREATE_FLAGS+=(--prerelease)
  elif [[ "${GITHUB_PRERELEASE}" != "false" ]]; then
    echo "::error::GITHUB_PRERELEASE must be true or false" >&2
    return 1
  fi
  if [[ "${GITHUB_LATEST}" == "false" ]]; then
    GITHUB_CREATE_FLAGS+=(--latest=false)
  elif [[ "${GITHUB_LATEST}" != "auto" ]]; then
    echo "::error::GITHUB_LATEST must be auto or false" >&2
    return 1
  fi
}

# Extra flags for `gh release edit` when the Release already exists.
# Pre-release marks the existing Release. Stable edits nothing.
release_github_edit_flags() {
  require_classified || return 1
  GITHUB_EDIT_FLAGS=()
  if [[ "${GITHUB_PRERELEASE}" == "true" ]]; then
    GITHUB_EDIT_FLAGS+=(--prerelease)
  elif [[ "${GITHUB_PRERELEASE}" != "false" ]]; then
    echo "::error::GITHUB_PRERELEASE must be true or false" >&2
    return 1
  fi
}

# Sets DOCS_ALIAS to "latest" for a stable tag, or empty for a pre-release.
# Empty means mike publishes the version and leaves the latest alias alone.
release_docs_alias() {
  require_classified || return 1
  if [[ "${DOCS_ALIAS_LATEST}" == "true" ]]; then
    DOCS_ALIAS=latest
  elif [[ "${DOCS_ALIAS_LATEST}" == "false" ]]; then
    DOCS_ALIAS=
  else
    echo "::error::DOCS_ALIAS_LATEST must be true or false (got ${DOCS_ALIAS_LATEST})" >&2
    return 1
  fi
}

# Print every candidate release tag, one per line. When RELEASE_TAG_LIST is
# set (tests), use that newline-separated list. Otherwise list local git tags.
list_release_git_tags() {
  if [[ -n "${RELEASE_TAG_LIST+x}" ]]; then
    printf '%s' "${RELEASE_TAG_LIST}"
    [[ "${RELEASE_TAG_LIST}" == *$'\n' || -z "${RELEASE_TAG_LIST}" ]] || printf '\n'
    return 0
  fi
  git tag -l 'v*' 2>/dev/null || true
}

# True when $1 is a stable vMAJOR.MINOR.PATCH tag (optional +build).
is_stable_release_tag() {
  [[ "${1}" =~ ^v[0-9]+\.[0-9]+\.[0-9]+([+][0-9A-Za-z.-]+)?$ ]]
}

# True when $1 is vMAJOR.MINOR.PATCH-rc.N (optional +build). Auto-bump only
# understands this numeric -rc.N form; other pre-releases need an override.
is_rc_release_tag() {
  [[ "${1}" =~ ^v[0-9]+\.[0-9]+\.[0-9]+-rc\.[0-9]+([+][0-9A-Za-z.-]+)?$ ]]
}

# Compare two X.Y.Z cores. Prints -1, 0, or 1 (left <, =, or > right).
cmp_semver_core() {
  local a_major a_minor a_patch b_major b_minor b_patch

  IFS=. read -r a_major a_minor a_patch <<<"${1}"
  IFS=. read -r b_major b_minor b_patch <<<"${2}"
  if ((a_major != b_major)); then
    if ((a_major > b_major)); then
      printf '1\n'
    else
      printf -- '-1\n'
    fi
    return 0
  fi
  if ((a_minor != b_minor)); then
    if ((a_minor > b_minor)); then
      printf '1\n'
    else
      printf -- '-1\n'
    fi
    return 0
  fi
  if ((a_patch > b_patch)); then
    printf '1\n'
  elif ((a_patch < b_patch)); then
    printf -- '-1\n'
  else
    printf '0\n'
  fi
}

# Highest stable X.Y.Z among list_release_git_tags (ignore build metadata).
# Prints 0.0.0 when none.
highest_stable_core() {
  local tag core best="0.0.0" cmp
  local -a tags=()

  mapfile -t tags < <(list_release_git_tags)

  for tag in "${tags[@]}"; do
    [[ -n "${tag}" ]] || continue
    is_stable_release_tag "${tag}" || continue
    core="${tag#v}"
    core="${core%%+*}"
    cmp="$(cmp_semver_core "${core}" "${best}")"
    if [[ "${cmp}" == "1" ]]; then
      best="${core}"
    fi
  done
  printf '%s\n' "${best}"
}

# Next stable SemVer without v from the highest stable tag.
# bump is patch or minor. There is no major bump in workflow_dispatch.
next_stable_version() {
  local bump core major minor patch

  if [[ $# -ne 1 || -z "${1}" ]]; then
    echo "::error::usage: next_stable_version <patch|minor>" >&2
    return 1
  fi
  bump="${1}"

  core="$(highest_stable_core)"
  IFS=. read -r major minor patch <<<"${core}"

  case "${bump}" in
    patch)
      patch=$((patch + 1))
      ;;
    minor)
      minor=$((minor + 1))
      patch=0
      ;;
    *)
      echo "::error::bump must be patch or minor (got ${bump})" >&2
      return 1
      ;;
  esac
  printf '%s.%s.%s\n' "${major}" "${minor}" "${patch}"
}

# Next RC SemVer without v (X.Y.Z-rc.N).
# Prefer an open RC line: highest vX.Y.Z-rc.N where stable vX.Y.Z does not
# exist, then N+1. If none, open next_stable(bump)-rc.1. Only numeric -rc.N
# tags participate; use version override for alpha or other forms.
next_rc_version() {
  local bump tag core n best_core="" best_n=-1 cmp has_stable
  local -a tags=() stables=()

  if [[ $# -ne 1 || -z "${1}" ]]; then
    echo "::error::usage: next_rc_version <patch|minor>" >&2
    return 1
  fi
  bump="${1}"

  mapfile -t tags < <(list_release_git_tags)

  for tag in "${tags[@]}"; do
    [[ -n "${tag}" ]] || continue
    is_stable_release_tag "${tag}" || continue
    core="${tag#v}"
    core="${core%%+*}"
    stables+=("${core}")
  done

  for tag in "${tags[@]}"; do
    [[ -n "${tag}" ]] || continue
    is_rc_release_tag "${tag}" || continue
    core="${tag#v}"
    core="${core%%+*}"
    n="${core##*-rc.}"
    core="${core%-rc.*}"
    has_stable=false
    for s in "${stables[@]+"${stables[@]}"}"; do
      if [[ "${s}" == "${core}" ]]; then
        has_stable=true
        break
      fi
    done
    if [[ "${has_stable}" == "true" ]]; then
      continue
    fi
    if [[ -z "${best_core}" ]]; then
      best_core="${core}"
      best_n="${n}"
      continue
    fi
    cmp="$(cmp_semver_core "${core}" "${best_core}")"
    if [[ "${cmp}" == "1" ]]; then
      best_core="${core}"
      best_n="${n}"
    elif [[ "${cmp}" == "0" ]] && ((n > best_n)); then
      best_n="${n}"
    fi
  done

  if [[ -n "${best_core}" ]]; then
    printf '%s-rc.%s\n' "${best_core}" "$((best_n + 1))"
    return 0
  fi

  core="$(next_stable_version "${bump}")" || return 1
  printf '%s-rc.1\n' "${core}"
}

# Resolve workflow_dispatch inputs into RELEASE_TAG and classify it.
# kind must be release-candidate or stable. bump is patch or minor and is
# used when version is empty. version is optional SemVer without the leading
# v; empty means derive the next tag from list_release_git_tags (set
# RELEASE_TAG_LIST in tests). release-candidate requires a pre-release
# classification; stable requires a stable classification.
resolve_dispatch_release() {
  local kind bump version tag

  if [[ $# -lt 2 || $# -gt 3 || -z "${1}" || -z "${2}" ]]; then
    echo "::error::usage: resolve_dispatch_release <release-candidate|stable> <patch|minor> [version-without-v]" >&2
    return 1
  fi
  kind="${1}"
  bump="${2}"
  version="${3-}"

  case "${bump}" in
    patch | minor) ;;
    *)
      echo "::error::bump must be patch or minor (got ${bump})" >&2
      return 1
      ;;
  esac

  case "${kind}" in
    release-candidate | stable) ;;
    *)
      echo "::error::kind must be release-candidate or stable (got ${kind})" >&2
      return 1
      ;;
  esac

  if [[ -z "${version}" ]]; then
    if [[ "${kind}" == "stable" ]]; then
      version="$(next_stable_version "${bump}")" || return 1
    else
      version="$(next_rc_version "${bump}")" || return 1
    fi
    echo "Auto-calculated ${kind} version ${version} (bump ${bump})"
  fi

  if [[ "${version}" == v* ]]; then
    echo "::error::version must not include a leading v (got ${version})" >&2
    return 1
  fi

  tag="v${version}"
  classify_release_tag "${tag}" || return 1

  case "${kind}" in
    release-candidate)
      if [[ "${RELEASE_KIND}" != "prerelease" ]]; then
        echo "::error::kind release-candidate needs a pre-release version (got ${tag}, classified ${RELEASE_KIND})" >&2
        return 1
      fi
      ;;
    stable)
      if [[ "${RELEASE_KIND}" != "stable" ]]; then
        echo "::error::kind stable needs a stable version (got ${tag}, classified ${RELEASE_KIND})" >&2
        return 1
      fi
      ;;
  esac
}

if [[ "${BASH_SOURCE[0]}" == "${0}" ]]; then
  set -euo pipefail
  if [[ $# -ne 1 ]]; then
    echo "usage: hack/release-tag.sh <git-tag>" >&2
    exit 2
  fi
  classify_release_tag "${1}"
  release_github_create_flags
  release_github_edit_flags
  release_docs_alias
  printf 'RELEASE_TAG=%s\n' "${RELEASE_TAG}"
  printf 'RELEASE_KIND=%s\n' "${RELEASE_KIND}"
  printf 'CHART_VERSION=%s\n' "$(release_chart_version)"
  printf 'IMAGE_LATEST=%s\n' "${IMAGE_LATEST}"
  printf 'GITHUB_PRERELEASE=%s\n' "${GITHUB_PRERELEASE}"
  printf 'GITHUB_LATEST=%s\n' "${GITHUB_LATEST}"
  printf 'DOCS_ALIAS_LATEST=%s\n' "${DOCS_ALIAS_LATEST}"
  printf 'CHART_RETAG_LATEST=%s\n' "${CHART_RETAG_LATEST}"
  printf 'IMAGE_TAGS=%s\n' "$(release_image_tag_list "${RELEASE_IMAGE_REPOSITORY}")"
  printf 'GITHUB_CREATE_FLAGS=%s\n' "${GITHUB_CREATE_FLAGS[*]-}"
  printf 'GITHUB_EDIT_FLAGS=%s\n' "${GITHUB_EDIT_FLAGS[*]-}"
  printf 'DOCS_ALIAS=%s\n' "${DOCS_ALIAS-}"
fi
