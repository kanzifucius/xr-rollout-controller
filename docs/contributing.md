# Contributing

Source and pull requests live in the GitHub repository:

**[https://github.com/kanzifucius/xr-rollout-controller](https://github.com/kanzifucius/xr-rollout-controller)**

Build, test, lint, run, and opening a pull request are in [CONTRIBUTING.md](https://github.com/kanzifucius/xr-rollout-controller/blob/main/CONTRIBUTING.md). This page is the documentation site.

## Local checks

```bash
make test
make verify   # TLA+ / TLC (needs Java 17+)
make docker-build IMG=xr-rollout-controller:dev
```

`make test` runs unit tests. The envtest suite skips cleanly when the Kubebuilder binaries are absent. `make verify` downloads a pinned `tla2tools.jar` and runs the CompositionRollout TLC models; see [Formal verification](verification.md).

## Documentation site

```bash
python3 -m pip install -r requirements-docs.txt
mkdocs build --strict
mkdocs serve   # http://127.0.0.1:8000
```

Site tabs: **Home → Getting started (Local mode, Remote mode, Hub mode) → Install → CLI → CompositionRollout → Architecture → Releases → Contributing**.

- Theme tokens and Archify iframe styles: `docs/stylesheets/extra.css`
- Architecture diagrams: standalone HTML under `docs/architecture/` plus caption pages that embed them
- Versioned deploys use [mike](https://github.com/jimporter/mike) on the `gh-pages` branch, which GitHub Pages serves (see `.github/workflows/docs.yml`)

Prefer editing Markdown under `docs/` and `mkdocs.yml` on a feature branch. CI builds the site on pull requests that touch the docs toolchain, and publishes a version on pushes to `main` and on semver tags, including pre-releases. A pre-release publishes its own version and leaves the `latest` alias on the last stable version.

Design notes that are not part of the published site:

- [`docs/xr-rollout-controller-plan.md`](https://github.com/kanzifucius/xr-rollout-controller/blob/main/docs/xr-rollout-controller-plan.md)
- [`docs/IMPLEMENTATION.md`](https://github.com/kanzifucius/xr-rollout-controller/blob/main/docs/IMPLEMENTATION.md)

Agent conventions for this repository are in [`AGENTS.md`](https://github.com/kanzifucius/xr-rollout-controller/blob/main/AGENTS.md). Package layout and where to change behaviour: [Code map](code-map.md).

## Conventions

- British English in user-facing docs.
- Document the public GHCR image and OCI chart. Do not invent a custom docs domain.
- Regenerate Archify HTML when the runtime, rollout flow, or trigger sequence changes. Candidates live under `.archify/` and are not committed. Pin evidence with `--repo-root` and `--quality showcase`.
