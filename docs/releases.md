# Releases

This page is for a maintainer publishing a tag. To install a chart that is already published, use [Install](install.md). The version dropdown on this site is listed on [Home](index.md). The root currently redirects to `dev`. `latest` is not published yet.

A maintainer cuts a release by pushing an annotated semver tag. Do not create the GitHub Release in the UI first; the Release workflow creates it.

```bash
git checkout main && git pull
git tag -a v1.2.3 -m "v1.2.3"
git push origin v1.2.3
```

A pre-release uses the same flow:

```bash
git tag -a v1.2.3-rc.1 -m "v1.2.3-rc.1"
git push origin v1.2.3-rc.1
```

You can also cut a release from the Actions UI. Run the **Release** workflow with `workflow_dispatch`:

| Input | Values |
|-------|--------|
| `kind` | `release-candidate` (pre-release) or `stable` (full release) |
| `bump` | `patch` or `minor` (used when `version` is empty) |
| `version` | Optional SemVer **without** a leading `v`. Leave empty to auto-calculate. |

Bump rules when `version` is empty (from existing git tags):

| `kind` | Result |
|--------|--------|
| `stable` | Next version from the highest stable tag: `patch` bumps PATCH, `minor` bumps MINOR and resets PATCH to 0. With no stable tags, the base is `0.0.0` (so patch → `0.0.1`, minor → `0.1.0`). |
| `release-candidate` | If an **open** `vX.Y.Z-rc.N` line exists (no stable `vX.Y.Z` yet), emit `X.Y.Z-rc.(N+1)` (for example `v0.1.0-rc.9` → `0.1.0-rc.10`). If none, open `next_stable(bump)-rc.1`. Only numeric `-rc.N` tags are auto-bumped; use `version` for `alpha` or other forms. |

There is no `major` bump in the UI; pass an explicit `version` for a major. An explicit `version` still wins over `bump`.

That run creates the annotated tag on the selected ref, then publishes the image, GitHub Release, and chart. Because `GITHUB_TOKEN` cannot start a second workflow from that tag push, publish docs next by running the **docs** workflow with the same tag (for example `v0.1.0-rc.10`), or leave the tag input empty to refresh `dev`.

The tag must match `vMAJOR.MINOR.PATCH`, with an optional pre-release suffix and optional build metadata (`v1.2.3-rc.1`, `v1.2.3-alpha.1`, `v1.2.3-rc.1+exp.1`). Build metadata on its own (`v1.2.3+sha`) is still a stable release. A hyphen only inside the build metadata does not make a pre-release.

Image registries reject `+` in a tag. Publish a pre-release you want to pull without build metadata (`v1.2.3-rc.1`). When the git tag includes `+build`, the chart version and the docs version keep that suffix.

## What the tag publishes

Two workflows run on that push. [Release](https://github.com/kanzifucius/xr-rollout-controller/blob/main/.github/workflows/release.yml) publishes the artefacts. [docs](https://github.com/kanzifucius/xr-rollout-controller/blob/main/.github/workflows/docs.yml) publishes the site. They do not call each other. Both ask `hack/release-tag.sh` whether the tag is stable or a pre-release.

| Artefact | Where | Name |
|----------|--------|------|
| Controller image | `ghcr.io/kanzifucius/xr-rollout-controller` | the git tag. The `latest` image tag is published from `main` only. |
| Helm chart | `oci://ghcr.io/kanzifucius/charts/xr-rollout-controller` | tag without `v` (`1.2.3` or `1.2.3-rc.1`). `appVersion` is the git tag. A pre-release stays on that version. It is not copied onto a stable version or `latest`. |
| GitHub Release | this repository | `install.yaml`, `compositionrollouts.crd.yaml`, and the `xr-rollout` CLI binaries, with generated notes. A pre-release is created with `--prerelease` and `--latest=false`. |
| Docs version | GitHub Pages (mike tree on `gh-pages`) | tag without `v`. Stable tags also move the `latest` alias. Pre-releases leave `latest` on the last stable version. |

Pushes to `main` publish the image as the short SHA and as `latest`. They do not push a Helm chart or a CLI binary. They do publish docs version `dev`.

The `xr-rollout` binary is attached to that same GitHub Release. There is no separate tag. A pre-release tag publishes the binary on the pre-release and does not mark it Latest.

## How a release shows up in the docs

The site is built with Material for MkDocs and deployed with [mike](https://github.com/jimporter/mike) onto the `gh-pages` branch. GitHub Pages serves that branch (folder `/`). There is no custom domain. The site URL is [https://kanzifucius.github.io/xr-rollout-controller/](https://kanzifucius.github.io/xr-rollout-controller/).

| Push | mike version | Alias |
|------|----------------|-------|
| `main` | `dev` | `dev` is the default only until the first release sets one |
| tag `v1.2.3` | `1.2.3` | `latest` is updated, and `latest` becomes the default |
| tag `v1.2.3+sha` | `1.2.3+sha` | `latest` is updated (build metadata is not a pre-release) |
| tag `v1.3.0-rc.1` | `1.3.0-rc.1` | `latest` stays on the last stable version |
| tag `v1.3.0-alpha.1` | `1.3.0-alpha.1` | `latest` stays on the last stable version |

After `v1.2.3` is pushed, the version dropdown lists `1.2.3` and `latest` points at those pages. The next stable tag moves `latest`. A later pre-release publishes its own version beside that alias. Older versions stay addressable, for example `/1.2.3/` beside `/latest/`, `/1.3.0-rc.1/`, and `/dev/`.

The first successful docs deploy on `main` creates `gh-pages`. Pages must be set once to **Deploy from a branch**, branch `gh-pages`, folder `/` (root). The workflow does not use the `github-pages` environment: that environment only allows deployments from `gh-pages`, and this job runs on `main`.
