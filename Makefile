UV ?= uv
STATICCHECK ?= honnef.co/go/tools/cmd/staticcheck@2026.2.2
TLA_DIR ?= formal/tla

.PHONY: verify verify-python verify-go verify-compose verify-influx verify-ingestion verify-stream lint typecheck go-lint tla formal deadcode deps

verify: verify-python verify-go verify-compose lint formal

verify-python:
	$(UV) lock --check
	$(UV) lock --check --project packages/stream
	$(UV) sync --locked --extra dev
	jar="$$(scripts/dev/fetch_flink_connector.sh)" && TELEMETRY_STREAM_CONNECTOR_JAR="$$jar" $(UV) run --locked --no-sync python -m pytest -q

verify-go:
	go test -race ./...

verify-compose:
	docker compose config --quiet

lint:
	$(UV) sync --locked --extra dev
	$(UV) run --locked --no-sync ruff check

typecheck:
	$(UV) sync --locked --extra dev
	$(UV) run --locked --no-sync mypy

go-lint:
	go vet ./...
	go run $(STATICCHECK) ./...

deadcode:
	$(UV) sync --locked --extra dev
	$(UV) run --locked --no-sync vulture
	scripts/dev/go_deadcode.sh

deps:
	$(UV) sync --locked --extra dev
	$(UV) run --locked --no-sync deptry packages/core/src --config packages/core/pyproject.toml
	$(UV) run --locked --no-sync deptry packages/api/src --config packages/api/pyproject.toml
	$(UV) run --locked --no-sync deptry packages/workers/src --config packages/workers/pyproject.toml
	$(UV) run --locked --no-sync deptry packages/stream/src --config packages/stream/pyproject.toml --package-module-name-map apache-flink=pyflink --optional-dependencies-dev-groups dev --per-rule-ignores 'DEP002=limnopulse-core'
	go mod tidy -diff

tla:
	scripts/dev/tlc.sh $(TLA_DIR)

formal: tla
	$(UV) sync --locked --extra dev
	$(UV) run --locked --no-sync python -m pytest -q tests/formal

verify-influx:
	$(UV) sync --locked --extra dev
	RUN_INFLUX_INTEGRATION=1 $(UV) run --locked --no-sync python -m pytest -q tests/influx
	RUN_INFLUX_INTEGRATION=1 go test -race -count=1 -run 'TestInfluxIntegration' ./...

# Needs kinesis-mock, an S3 emulator (moto), DynamoDB Local and InfluxDB running first; locally, start
# them with scripts/dev/run_local_kinesis.sh, scripts/dev/run_local_s3.sh,
# scripts/dev/run_local_dynamodb.sh and scripts/dev/run_local_influxd.sh. ElasticMQ
# (scripts/dev/run_local_elasticmq.sh) is only for the provisioning tests. Both flags are set so the
# Influx-backed tests never skip.
verify-ingestion:
	$(UV) sync --locked --extra dev
	RUN_INGESTION_INTEGRATION=1 RUN_INFLUX_INTEGRATION=1 $(UV) run --locked --no-sync python -m pytest -q tests/ingestion

# Runs the real PyFlink job in its own environment (packages/stream has its own lock); needs the same
# emulators as verify-ingestion, minus ElasticMQ, and Java 17 or newer on PATH.
verify-stream:
	$(UV) lock --check --project packages/stream
	$(UV) sync --locked --project packages/stream --extra dev
	jar="$$(scripts/dev/fetch_flink_connector.sh)" && TELEMETRY_STREAM_CONNECTOR_JAR="$$jar" RUN_STREAM_INTEGRATION=1 RUN_INGESTION_INTEGRATION=1 RUN_INFLUX_INTEGRATION=1 $(UV) run --locked --no-sync --project packages/stream python -m pytest -q --confcutdir=tests/stream tests/stream
