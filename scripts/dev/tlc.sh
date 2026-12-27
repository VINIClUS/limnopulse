#!/usr/bin/env bash
set -euo pipefail

TLA_DIR="${1:-formal/tla}"
JAR_URL="https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar"
JAR_SHA256="28db9aefb82351b746c3d87cfab58a9c82ae704ebcc9ee7544b79e68462d6f1b"
CACHE_DIR="${HOME}/.cache/limnopulse"
JAR_PATH="${CACHE_DIR}/tla2tools.jar"
RUN_ROOT="${RUNNER_TEMP:-${CACHE_DIR}}"
PASS_MARKER="Model checking completed. No error has been found."
VIOLATION_KINDS="(Invariant|Action property|Temporal property|Property)"
VIOLATION_TAIL="(is|was) violated( by the initial state:|\\.)"
IDENTIFIER="[A-Za-z_][A-Za-z0-9_]*"
TLC_JOBS="${TLC_JOBS:-1}"
DOWNLOAD_DIR=""
RUN_DIR=""

cleanup() {
  local running_pids pids
  trap '' HUP INT TERM
  running_pids="$(jobs -pr)"
  if [[ -n "${running_pids}" ]]; then
    mapfile -t pids <<<"${running_pids}"
    kill -KILL "${pids[@]}" || true
    wait "${pids[@]}" || true
  fi
  if [[ -n "${DOWNLOAD_DIR}" ]]; then rm -rf "${DOWNLOAD_DIR}"; fi
  if [[ -n "${RUN_DIR}" ]]; then rm -rf "${RUN_DIR}"; fi
}
trap cleanup EXIT

if [[ ! "${TLC_JOBS}" =~ ^[1-9][0-9]?$ ]]; then
  echo "TLC_JOBS must be a whole number from 1 to 99" >&2
  exit 1
fi

module_of() {
  local stem
  stem="$(basename "$1" .cfg)"
  echo "${TLA_DIR}/${stem%%.*}.tla"
}

shopt -s nullglob
specs=("${TLA_DIR}"/*.tla)
passing_cfgs=("${TLA_DIR}"/*.cfg)
failing_cfgs=("${TLA_DIR}"/expect-fail/*.cfg)
shopt -u nullglob

layout_ok=1
for spec in "${specs[@]}"; do
  if [[ ! -f "${spec%.tla}.cfg" ]]; then
    echo "layout error: ${spec} has no ${spec%.tla}.cfg" >&2
    layout_ok=0
  fi
done
for cfg in "${passing_cfgs[@]}" "${failing_cfgs[@]}"; do
  if [[ ! -f "$(module_of "${cfg}")" ]]; then
    echo "layout error: ${cfg} has no module $(module_of "${cfg}")" >&2
    layout_ok=0
  fi
done
expected_name() {
  local first_line
  first_line="$(head -n 1 "$1")"
  if [[ "${first_line}" =~ ^\\\*[[:space:]]*expect: ]]; then
    if [[ "${first_line}" =~ ^\\\*[[:space:]]*expect:[[:space:]]*(${IDENTIFIER})[[:space:]]*$ ]]; then
      echo "${BASH_REMATCH[1]}"
    else
      return 1
    fi
  fi
}
for cfg in "${failing_cfgs[@]}"; do
  if ! expected_name "${cfg}" >/dev/null; then
    echo "layout error: ${cfg} has a malformed expect header: $(head -n 1 "${cfg}")" >&2
    layout_ok=0
  fi
done
if [[ "${layout_ok}" -eq 0 ]]; then
  exit 1
fi

if [[ "$((${#passing_cfgs[@]} + ${#failing_cfgs[@]}))" -eq 0 ]]; then
  echo "tlc: no TLC configs under ${TLA_DIR}"
  exit 0
fi

if ! command -v java >/dev/null 2>&1; then
  echo "java is required on PATH to run TLC" >&2
  exit 1
fi

jar_verified() {
  [[ -f "$1" ]] && echo "${JAR_SHA256}  $1" | sha256sum -c --status
}

if ! jar_verified "${JAR_PATH}"; then
  mkdir -p "${CACHE_DIR}"
  DOWNLOAD_DIR="$(mktemp -d "${CACHE_DIR}/.tla2tools.XXXXXX")"
  curl --proto "=https" --tlsv1.2 -fsSL --retry 5 --retry-delay 2 --retry-all-errors \
    -o "${DOWNLOAD_DIR}/tla2tools.jar" "${JAR_URL}"
  if ! jar_verified "${DOWNLOAD_DIR}/tla2tools.jar"; then
    echo "sha256 checksum mismatch for ${JAR_URL}; refusing to use it" >&2
    exit 1
  fi
  mv "${DOWNLOAD_DIR}/tla2tools.jar" "${JAR_PATH}"
fi

trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM
mkdir -p "${RUN_ROOT}"
RUN_DIR="$(mktemp -d "${RUN_ROOT}/tlc-run.XXXXXX")"
failures=()
checked=0
declare -A cfg_of=() label_of=()

launch() {
  local cfg="$1" label="$2"
  echo "tlc: START ${label}"
  java -XX:+UseParallelGC -cp "${JAR_PATH}" tlc2.TLC -workers 1 \
    -metadir "${RUN_DIR}/tlc-${label}" -noGenerateSpecTE -checkpoint 0 \
    -config "${cfg}" "$(module_of "${cfg}")" >"${RUN_DIR}/${label}.log" 2>&1 &
  cfg_of[$!]="${cfg}"
  label_of[$!]="${label}"
}

reports_violation() {
  local log="$1" name="$2"
  if [[ -n "${name}" ]]; then
    grep -qE "^Error: ${VIOLATION_KINDS} ${name} ${VIOLATION_TAIL}$" "${log}"
  else
    grep -qE "^Error: (${VIOLATION_KINDS} ${IDENTIFIER} ${VIOLATION_TAIL}|Deadlock reached\\.)$" "${log}"
  fi
}

judge_passing() {
  local label="$1"
  if [[ "${TLC_STATUS}" -eq 0 ]] && grep -qF "${PASS_MARKER}" "${TLC_LOG}"; then
    echo "tlc: PASS ${label} (${TLC_DISTINCT:-?} distinct states)"
  else
    echo "tlc: FAIL ${label} (exit ${TLC_STATUS}, expected a clean run)" >&2
    failures+=("${label}")
  fi
}

judge_failing() {
  local cfg="$1" label="$2" name
  name="$(expected_name "${cfg}")"
  case "${TLC_STATUS}" in
    11|12|13)
      if reports_violation "${TLC_LOG}" "${name}"; then
        echo "tlc: PASS ${label} (violation ${name:-found} as expected, exit ${TLC_STATUS}, ${TLC_DISTINCT:-?} distinct states)"
      else
        echo "tlc: FAIL ${label} (exit ${TLC_STATUS}, but TLC did not report the expected violation ${name:-line})" >&2
        failures+=("${label}")
      fi
      ;;
    *)
      echo "tlc: FAIL ${label} (exit ${TLC_STATUS}, expected a TLC violation exit 11, 12 or 13)" >&2
      failures+=("${label}")
      ;;
  esac
}

finish_one() {
  local pid cfg label
  TLC_STATUS=0
  wait -n -p pid "${!cfg_of[@]}" || TLC_STATUS=$?
  if [[ -z "${pid:-}" ]]; then
    local unreported=("${!cfg_of[@]}")
    pid="${unreported[0]}"
    TLC_STATUS=0
    wait "${pid}" || TLC_STATUS=$?
  fi
  cfg="${cfg_of[${pid}]}"
  label="${label_of[${pid}]}"
  unset "cfg_of[${pid}]" "label_of[${pid}]"
  TLC_LOG="${RUN_DIR}/${label}.log"
  TLC_DISTINCT="$(sed -n 's/.* \([0-9][0-9,]*\) distinct states found.*/\1/p' "${TLC_LOG}" | tail -n 1)"
  echo "tlc: ${cfg} against $(module_of "${cfg}")"
  cat "${TLC_LOG}"
  if [[ "${label}" == expect-fail.* ]]; then
    judge_failing "${cfg}" "${label}"
  else
    judge_passing "${label}"
  fi
  checked=$((checked + 1))
}

for cfg in "${passing_cfgs[@]}" "${failing_cfgs[@]}"; do
  label="$(basename "${cfg}" .cfg)"
  if [[ "${cfg}" == */expect-fail/* ]]; then
    label="expect-fail.${label}"
  fi
  if [[ "${#cfg_of[@]}" -ge "${TLC_JOBS}" ]]; then
    finish_one
  fi
  launch "${cfg}" "${label}"
done
while [[ "${#cfg_of[@]}" -gt 0 ]]; do
  finish_one
done

if [[ "${#failures[@]}" -gt 0 ]]; then
  echo "tlc: ${#failures[@]} config(s) failed: ${failures[*]}" >&2
  exit 1
fi
if [[ "${checked}" -ne "$((${#passing_cfgs[@]} + ${#failing_cfgs[@]}))" ]]; then
  echo "tlc: only ${checked} config(s) were checked" >&2
  exit 1
fi
echo "tlc: all ${checked} config(s) passed"
