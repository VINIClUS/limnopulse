#!/usr/bin/env bash
set -euo pipefail

IMAGE="motoserver/moto:5.2.7@sha256:9d6a02f85c40484818cece7a5f54cb27ca4a5eabcfe395c8da1462dcd4997219"
NAME="limnopulse-s3-emulator"
PORT="${S3_EMULATOR_PORT:-5000}"
BASE_URL="http://127.0.0.1:${PORT}"

if ! command -v docker >/dev/null 2>&1; then
  echo "docker is required to run the moto S3 emulator" >&2
  exit 1
fi

ready() {
  curl -fsS --max-time 2 -o /dev/null "${BASE_URL}/moto-api/" 2>/dev/null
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
    echo "the S3 emulator does not answer on ${BASE_URL}; see: docker logs ${NAME}" >&2
    exit 1
  fi
  exit 0
fi

if ready; then
  echo "another server already answers on ${BASE_URL}; stop it or set S3_EMULATOR_PORT" >&2
  exit 1
fi

docker rm -f "${NAME}" >/dev/null 2>&1 || true
docker run -d --name "${NAME}" -p "127.0.0.1:${PORT}:5000" "${IMAGE}" >/dev/null
if ! wait_ready; then
  docker rm -f "${NAME}" >/dev/null 2>&1 || true
  echo "the S3 emulator did not start on ${BASE_URL}" >&2
  exit 1
fi
echo "Started moto 5.2.7 S3 emulator (${NAME}) on ${BASE_URL}"
