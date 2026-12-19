#!/usr/bin/env bash
set -euo pipefail

JAR="flink-sql-connector-aws-kinesis-streams-6.1.0-2.2.jar"
JAR_SHA256="204d13acc347dd70a385d2b0e384d7a2cdb3d7731ce31bfea5bd5f9b7466e515"
DOWNLOAD_URL="https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-aws-kinesis-streams/6.1.0-2.2/${JAR}"
CACHE_DIR="${XDG_CACHE_HOME:-$HOME/.cache}/limnopulse/flink"
JAR_PATH="${CACHE_DIR}/${JAR}"
WORK_DIR=""

cleanup() {
  if [[ -n "${WORK_DIR}" ]]; then rm -rf "${WORK_DIR}"; fi
}
trap cleanup EXIT

mkdir -p "${CACHE_DIR}"
if [[ ! -f "${JAR_PATH}" ]] || ! echo "${JAR_SHA256}  ${JAR_PATH}" | sha256sum -c --status; then
  WORK_DIR="$(mktemp -d "${CACHE_DIR}/.tmp.XXXXXX")"
  curl --proto "=https" --tlsv1.2 -fsSL --retry 6 --retry-all-errors --retry-delay 10 -o "${WORK_DIR}/${JAR}" "${DOWNLOAD_URL}"
  if ! echo "${JAR_SHA256}  ${WORK_DIR}/${JAR}" | sha256sum -c --status; then
    echo "sha256 checksum mismatch for ${JAR}; refusing to install it" >&2
    exit 1
  fi
  mv "${WORK_DIR}/${JAR}" "${JAR_PATH}"
fi
echo "${JAR_PATH}"
