#!/usr/bin/env bash
set -euo pipefail

IMAGE="ghcr.io/etspaceman/kinesis-mock:0.4.13@sha256:244b8b16b63a8d387c5aeb2b7cb7371d98dd42056c3c65b16f4417642bc34132"
NAME="limnopulse-kinesis-mock"
PORT="${KINESIS_MOCK_PORT:-4568}"
BASE_URL="http://127.0.0.1:${PORT}"

if ! command -v docker >/dev/null 2>&1; then
  echo "docker is required to run kinesis-mock" >&2
  exit 1
fi

ready() {
  curl -fsS --max-time 2 -o /dev/null "${BASE_URL}/healthcheck" 2>/dev/null
}

wait_ready() {
  for _ in $(seq 1 60); do
    if ready; then
      return 0
    fi
    sleep 1
  done
  return 1
}

if [[ "$(docker inspect --format '{{.State.Running}}' "${NAME}" 2>/dev/null || true)" == "true" ]]; then
  echo "Reusing ${NAME} on ${BASE_URL}"
  if ! wait_ready; then
    echo "kinesis-mock does not answer on ${BASE_URL}; see: docker logs ${NAME}" >&2
    exit 1
  fi
  exit 0
fi

if ready; then
  echo "another server already answers on ${BASE_URL}; stop it or set KINESIS_MOCK_PORT" >&2
  exit 1
fi

docker rm -f "${NAME}" >/dev/null 2>&1 || true
docker run -d --name "${NAME}" \
  -p "127.0.0.1:${PORT}:4568" \
  -e LOG_LEVEL=WARN \
  -e INITIALIZE_STREAMS="${KINESIS_MOCK_STREAMS:-lp-local-telemetry:1}" \
  "${IMAGE}" >/dev/null
if ! wait_ready; then
  docker rm -f "${NAME}" >/dev/null 2>&1 || true
  echo "kinesis-mock did not start on ${BASE_URL}" >&2
  exit 1
fi
echo "Started kinesis-mock 0.4.13 (${NAME}) on ${BASE_URL}"
