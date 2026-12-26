# Agent guide

Rules for every coding agent and contributor working in this repository. Codex, Claude
Code (v2.1.277 or later) and other agents read this file directly. Do not add a
`CLAUDE.md` or `CLAUDE.local.md`: Claude Code would then stop reading this file.
[docs/verification.md](docs/verification.md) is the detailed reference for each gate.

## Repository map

- `packages/core`, `packages/api`, `packages/workers`: the uv workspace. `core` holds
  the domain, adapters and repositories; `api` is the control API; `workers` holds the
  Python workers and the telemetry ingest logic. Each has its own settings, image and
  composition root.
- `packages/stream`: the telemetry stream job (ADR-023), a PyFlink job that reads the
  Kinesis stream fed by AWS IoT Core, the only device ingress (ADR-022). It has its own
  uv lock and image, outside the workspace.
- `cmd/` and `internal/`: the Go worker roles, one executable per role (ADR-020).
- `formal/tla`: TLA+ specs. `tests/formal`: TLC conformance tests and z3 proofs.
- `testdata/`: contract vectors shared by the Go and Python suites.
- `tests/`: `unit`, `contracts`, `api`, `formal`, `influx`, `ingestion`, `integration`,
  with shared helpers in `tests/support`.
- `frontend/`: React and Vite. `compose/`: local emulator config for `compose.yaml`.
  `ops/workers/roles.yaml`: the worker role table that `limnopulse-gitops` reads.
  `scripts/`: tooling.
- Cloud infrastructure and host roles live in `limnopulse-infra`; it checks them against
  the vectors in `testdata/infra/` (`scripts/dev/export_infra_contract.py`).

## Gates

Every job in `.github/workflows/verify.yml` blocks the merge.

| Practice | Local command | CI job |
|---|---|---|
| Lint, including commented-out code (ruff `ERA`) | `make lint` | `lint` |
| Strict typing | `make typecheck`, `make go-lint`, `npm run typecheck` | `typecheck`, `go-lint`, `frontend` |
| Import boundaries and architecture tests | `make verify-python` | `python` |
| Dead code | `make deadcode`, `npm run knip` | `deadcode`, `frontend` |
| Unused dependencies | `make deps`, `npm run knip` | `deps`, `frontend` |
| Contract tests | `make verify-python`, `make verify-go` | `python`, `go` |
| Property-based tests | `make verify-python`, `make verify-go`, `npm test` | `python`, `go`, `frontend` |
| Sensor simulation scenarios | `make verify-ingestion` | `ingestion` |
| Telemetry stream job end to end (PyFlink) | `make verify-stream` | `ingestion` |
| TLA+ model checking and z3 proofs | `make formal` | `formal` |

`make verify` aggregates `verify-python`, `verify-go`, `verify-compose`, `lint`
and `formal`. Run the other targets on their own.

## Practices

Each rule reads "when you change X, do Y in the same change".

### Type-driven design

- Model domain values as types: enums, frozen pydantic models or dataclasses,
  `Annotated` constraints, Go named types. Parse untrusted input once at the boundary
  (HTTP handler, queue consumer, CLI) into typed values; inner code never re-validates
  raw dicts or strings.
- Keep `mypy --strict` and staticcheck clean. A `# type: ignore` names its error code.
- **Import boundaries.** Every Python package has a rule in
  `tests/unit/test_import_boundaries.py` and every Go internal package has one in
  `tests/unit/test_go_import_boundaries.py`. A new package adds its rule. Provider names
  stay out of the domain and API v2 (ADR-001).
- **Dead code.** Delete it. Whitelist only framework entrypoints in `[tool.vulture]`
  or `frontend/knip.json`. Never keep commented-out code.
- **Unused dependencies.** Remove them. Declare a dependency in the workspace package
  that imports it, not in the root project.

### Architecture enforcement

Structural decisions are executable tests, not prose. When an ADR or design decision
limits who may import, call, scan, sleep, or link an SDK, add or extend a test in
`tests/unit` or `tests/contracts` that fails on the violation. Add a planted-violation
case that proves the checker catches it. Existing examples:
`tests/unit/test_adr020_go_entrypoints.py`, `tests/unit/test_no_scan_guard.py`,
`tests/contracts/test_api_has_no_provider_client.py`.

### Contract testing

- A format shared by Go and Python lives as vectors in `testdata/` that both suites
  assert. Regenerate vectors with the matching `scripts/dev/export_*.py` exporter and
  check them with its `--check` flag; never edit vectors by hand.
- An HTTP API change updates `tests/contracts/openapi/v1.json` through
  `scripts/dev/export_v1_openapi.py`.
- Fakes and real adapters pass the same contract kits in `tests/support`.

### Sensor simulation

A change to ingestion, telemetry parsing, deduplication, health rules or alert evaluation
adds or extends a scenario driven by `scripts/dev/sensor_sim.py` (seeded, with a fault
model) and runs it under `make verify-ingestion`. Property tests use the simulator's
hypothesis strategy instead of hand-built payloads.

### Health rules

Health is derived on read from received evidence (ADR-026). Changing a limit in
`limnopulse_core.domain.health` is a new policy version, never an edit of
`health-policy@1`. Nothing that writes telemetry imports the health rules, and missing or
truncated evidence never reads as `healthy`.

### Property-based testing

New pure functions, parsers, serializers, comparators and key or identity derivations
get properties: round-trip, idempotence, determinism, totality, and invariants mirrored
from the TLA+ specs. Use hypothesis in Python (the `ci` profile loads when `CI=true`),
`pgregory.net/rapid` in Go and fast-check in frontend `*.test.ts` files. Keep
example-based tests for named regressions.

### TLA+ and model checking

A new or changed protocol, state machine, lease, retry, idempotency or lifecycle rule
gets a spec in `formal/tla` with a safety `.cfg` and a `.Liveness.cfg`. It also gets
expect-fail mutants in `formal/tla/expect-fail` (first line `\* expect: <Name>`) and a
conformance test in `tests/formal` that ties the code to the spec. Authorization and
policy logic gets a z3 proof with mutants, following
`tests/formal/test_device_policy_smt.py`.

## Authoring rules

- **AI-written documents need the operator.** An agent commits a new or changed
  document (any `*.md`, anything under `docs/`, ADRs, runbooks, this file) only when the
  operator requested that document in the current task or approved its diff. Otherwise
  plans, specs, evidence and drafts go in the GitHub issue or pull request body.
- **No comments in code (soft rule).** New and changed code carries no comments and no
  docstrings; names, types and tests carry the meaning. Allowed: tool pragmas
  (`# noqa`, `# type: ignore[code]`, `//go:build`, `//go:embed`, `//nolint`,
  `// @ts-expect-error`), shebangs, and comments the operator asks for. Leave existing
  comments alone unless the code they describe changes.

## Local execution

- Serialize heavy gates with `flock ~/.cache/limnopulse-heavy.lock`.
- Throttle local Go with `GOMAXPROCS=1 GOFLAGS=-p=1`, keep `GOTMPDIR` and `GOCACHE` under
  `$HOME`, and leave `-race` to CI.
- The integration gates need local emulators; [docs/verification.md](docs/verification.md)
  lists the runner scripts.

## Delivery

- Conventional commits: `type(scope): sentence`.
- One worktree per agent session; push early.
- Pull requests target `main` and need every CI job green. The operator merges.
