# ADR-021 — Delivery is GitOps on a single-node k3s; images are built in the cluster and promoted by one reviewed pull request.

**Status:** Accepted. [ADR-023](ADR-023-telemetry-streams-through-kinesis-and-flink.md) added the `telemetry-stream` image, so delivery builds and promotes five images where this record says four.

## Context

Delivery was GitHub Actions publishing images, a manual `deploy.yml`, an SSH forced command that ran Docker Compose and a root helper that activated an ADR-020 systemd workers bundle. Release state lived in files on the VPS, secrets were written by hand, and the Caddy routing was edited by hand. Epic [#180](https://github.com/VINIClUS/limnopulse/issues/180) replaces this path.

## Decision

**Runtime.** A single-node k3s runs on the VPS beside Docker. The shared Caddy keeps terminating TLS and proxies to the Traefik NodePort `30080`, reachable only on `172.16.3.1`. The Hostinger firewall allows only TCP 22, 80 and 443.

**Delivery.** Argo CD manages itself and the platform as an app-of-apps from `limnopulse-infra`. The runtime desired state lives in `limnopulse-gitops`. Both repositories are bounded to Limnopulse. `limnopulse-infra` is private and writable only by the owner. `limnopulse-gitops` is public, because GitHub Free offers no branch protection for private repositories and it holds no secrets, only SSM references; its `main` is protected by a ruleset that requires a pull request, linear history and the `yamllint`, `policy-tests`, `manifests` and `promotion` checks on an up-to-date branch. There is a write boundary: the build pipeline writes only to `limnopulse-gitops`, and only through a pull request.

**Builds.** An Argo Workflows CronWorkflow builds the four images (`api`, `frontend`, `python-workers`, `go-workers`; ADR-022 removed `ingress`) with rootless BuildKit inside the cluster, without a self-hosted runner. GHCR stays the registry. Images carry provenance and an SBOM and are signed with cosign using an AWS KMS key, without Rekor. Only commits of `main` with a green `verify` push run are built.

**Source access.** Argo CD, the build pipeline and the `limnopulse-gitops` CI read `limnopulse` over SSH with read-only deploy keys, so the repository can become private at any time. The gitops CI checks ancestry with `git merge-base --is-ancestor` and reads `roles.yaml` with `git show`. The only token-based read is the build pipeline's `SOURCE_READ_TOKEN`, a read-only fine-grained token for the GitHub Actions runs API, which has no git equivalent.

**Promotion.** One pull request on the fixed branch `promote/production` moves all four images to one `main-<sha>` tag, and the overlay pins each image by digest. The owner's merge is the human gate. The gitops CI blocks a downgrade unless the pull request carries the `rollback` label, enforces the `ops/workers/roles.yaml` rollback floor, verifies the signature of every image by digest, requires one tag for the four images and checks the overlay against the `roles.yaml` workloads at the promoted sha.

**Secrets.** External Secrets Operator reads AWS SSM Parameter Store parameters under `/limnopulse/cloud/` through two identities and two stores. The runtime identity reads the workload parameters and is explicitly denied `build/*` and `bootstrap/*`. The delivery identity reads only `build/*`. Neither can read `bootstrap/*`, which holds the secrets Ansible places by hand (the Argo CD deploy keys and the External Secrets IAM keys).

**Workers.** Each Go role runs as a CronJob or a Deployment, with `CREDENTIALS_DIRECTORY` mounted from a Secret, `LIMNOPULSE_SUPERVISOR=kubernetes`, a liveness stamp and a `healthcheck` subcommand for the continuous roles. `worker-monitor` reads the Kubernetes API. The host enable switches become `replicas` and `suspend` in Git. The `workload` block of each role in `ops/workers/roles.yaml` is the contract the gitops CI checks.

## Consequences

Write credentials for GHCR, for `limnopulse-gitops` and for the KMS signer live in the cluster. Rootless BuildKit needs user namespaces and a privileged build namespace. The platform and the build share a 2 vCPU, 8 GB host with the cnesdata stack and no swap. ADR-020 is superseded: its units, bundle, activation helper and Compose production path are removed. A telemetry-ingest cutover from the Compose consumer to the cluster consumer must keep at most one consumer of the ingest queue active.

## V4 traceability

V4 §7 keeps one Go module and the Python ingest worker; the role boundaries and exit codes of ADR-020 are unchanged. §23.2 queue and unit-health metrics keep their CloudWatch names. §30 keeps one repository for application code.

## Implementation gate

Every promotion and rollback must move all four images to one release tag that is published and signed before any pull request or merge references it.

The production tag must only move forward along the history of `main`, unless the merge is labelled `rollback`, and never below the rollback floor.

At most one consumer of the telemetry ingest queue may be active during the cutover from Compose to the cluster.

Each independently operated worker role must keep its own workload, failure boundary, IAM principal and observability.

## Non-goals

This record does not add a public Argo CD or Argo Workflows endpoint, multi-node or high-availability Kubernetes, a second environment, automatic promotion without the owner's merge, or any change to notification, evaluator or ingest semantics.
