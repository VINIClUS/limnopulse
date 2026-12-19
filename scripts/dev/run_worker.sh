#!/usr/bin/env bash
# Build one worker executable and run it against the local emulators.
#
#   scripts/dev/run_worker.sh <role> [arguments...]
#
# <role> names a role in ops/workers/roles.yaml that has local settings in
# scripts/dev/workers/<role>.env. For a Go role the script builds ./cmd/<role> into
# ${XDG_CACHE_HOME:-$HOME/.cache}/limnopulse/workers/bin with `${GO:-go} build`; a Python
# role runs `python -m limnopulse_workers.<role>` through `${UV:-uv} run`, and telemetry-stream
# runs `python -m limnopulse_stream` in the packages/stream environment
# (`uv sync --project packages/stream`, then scripts/dev/fetch_flink_connector.sh). It exports
# each local setting the caller has not set already, and runs the worker with the
# remaining arguments. Production runs the same Go executables in the go-workers image on
# Kubernetes; Compose never runs a Go worker.
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd -P)"
GO="${GO:-go}"
UV="${UV:-uv}"
BIN_DIR="${XDG_CACHE_HOME:-$HOME/.cache}/limnopulse/workers/bin"

fail() {
  printf 'run_worker: %s\n' "$1" >&2
  exit 2
}

[[ $# -ge 1 ]] || fail "usage: scripts/dev/run_worker.sh <role> [arguments...]"
role="$1"
shift
env_file="$ROOT/scripts/dev/workers/$role.env"
if [[ ! "$role" =~ ^[a-z][a-z0-9-]*$ || ! -f "$env_file" ]]; then
  fail "no local settings for role '$role' (scripts/dev/workers/<role>.env)"
fi

module="${role//-/_}"
if [[ -d "$ROOT/cmd/$role" ]]; then
  mkdir -p "$BIN_DIR"
  (cd -- "$ROOT" && "$GO" build -trimpath -o "$BIN_DIR/$role" "./cmd/$role")
  command=("$BIN_DIR/$role")
elif [[ "$role" == "telemetry-stream" ]]; then
  : "${TELEMETRY_STREAM_CONNECTOR_JAR:=$("$ROOT/scripts/dev/fetch_flink_connector.sh")}"
  export TELEMETRY_STREAM_CONNECTOR_JAR
  : "${TELEMETRY_STREAM_CHECKPOINT_DIR:=${XDG_CACHE_HOME:-$HOME/.cache}/limnopulse/checkpoints}"
  export TELEMETRY_STREAM_CHECKPOINT_DIR
  command=("$UV" run --locked --no-sync --project "$ROOT/packages/stream" python -m limnopulse_stream)
elif [[ -f "$ROOT/packages/workers/src/limnopulse_workers/$module.py" ]]; then
  command=("$UV" run --locked --no-sync --project "$ROOT" python -m "limnopulse_workers.$module")
else
  fail "role '$role' is neither cmd/$role nor limnopulse_workers.$module"
fi

# A shell inside a pod or a CI runner must not make a local run look supervised: with
# these set, the worker would wait for mounted credentials.
unset NOTIFY_SOCKET WATCHDOG_USEC WATCHDOG_PID CREDENTIALS_DIRECTORY LIMNOPULSE_SUPERVISOR

while IFS= read -r line || [[ -n "$line" ]]; do
  [[ -z "$line" || "$line" == \#* ]] && continue
  key="${line%%=*}"
  [[ "$key" =~ ^[A-Z][A-Z0-9_]*$ && "$line" == *=* ]] || fail "malformed line in $env_file: $line"
  # The caller's environment wins, so one run can point at another queue or table.
  [[ -v "$key" ]] || export "${line?}"
done <"$env_file"

exec "${command[@]}" "$@"
