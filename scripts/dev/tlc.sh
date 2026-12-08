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
DOWNLOAD_DIR=""
RUN_DIR=""

cleanup() {
  if [[ -n "${DOWNLOAD_DIR}" ]]; then rm -rf "${DOWNLOAD_DIR}"; fi
  if [[ -n "${RUN_DIR}" ]]; then rm -rf "${RUN_DIR}"; fi
}
trap cleanup EXIT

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

mkdir -p "${RUN_ROOT}"
RUN_DIR="$(mktemp -d "${RUN_ROOT}/tlc-run.XXXXXX")"
failures=()

run_tlc() {
  local cfg="$1" label="$2" log="${RUN_DIR}/$2.log"
  echo "tlc: ${cfg} against $(module_of "${cfg}")"
  if java -XX:+UseParallelGC -cp "${JAR_PATH}" tlc2.TLC -workers 1 \
    -metadir "${RUN_DIR}/tlc-${label}" -noGenerateSpecTE -checkpoint 0 \
    -config "${cfg}" "$(module_of "${cfg}")" 2>&1 | tee "${log}"; then
    TLC_STATUS=0
  else
    TLC_STATUS="${PIPESTATUS[0]}"
  fi
  TLC_DISTINCT="$(sed -n 's/.* \([0-9][0-9,]*\) distinct states found.*/\1/p' "${log}" | tail -n 1)"
  TLC_LOG="${log}"
}

for cfg in "${passing_cfgs[@]}"; do
  label="$(basename "${cfg}" .cfg)"
  run_tlc "${cfg}" "${label}"
  if [[ "${TLC_STATUS}" -eq 0 ]] && grep -qF "${PASS_MARKER}" "${TLC_LOG}"; then
    echo "tlc: PASS ${label} (${TLC_DISTINCT:-?} distinct states)"
  else
    echo "tlc: FAIL ${label} (exit ${TLC_STATUS}, expected a clean run)" >&2
    failures+=("${label}")
  fi
done

reports_violation() {
  local log="$1" name="$2"
  if [[ -n "${name}" ]]; then
    grep -qE "^Error: ${VIOLATION_KINDS} ${name} ${VIOLATION_TAIL}$" "${log}"
  else
    grep -qE "^Error: (${VIOLATION_KINDS} ${IDENTIFIER} ${VIOLATION_TAIL}|Deadlock reached\\.)$" "${log}"
  fi
}

for cfg in "${failing_cfgs[@]}"; do
  label="expect-fail.$(basename "${cfg}" .cfg)"
  name="$(expected_name "${cfg}")"
  run_tlc "${cfg}" "${label}"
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
done

if [[ "${#failures[@]}" -gt 0 ]]; then
  echo "tlc: ${#failures[@]} config(s) failed: ${failures[*]}" >&2
  exit 1
fi
echo "tlc: all $((${#passing_cfgs[@]} + ${#failing_cfgs[@]})) config(s) passed"
