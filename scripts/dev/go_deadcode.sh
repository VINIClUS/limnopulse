#!/usr/bin/env bash
set -euo pipefail

output="$(go run golang.org/x/tools/cmd/deadcode@v0.53.0 -test ./...)"
if [[ -n "${output}" ]]; then
  printf '%s\n' "${output}"
  exit 1
fi
