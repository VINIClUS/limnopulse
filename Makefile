UV ?= uv
TOFU ?= tofu
STATICCHECK ?= honnef.co/go/tools/cmd/staticcheck@2026.2.2
TLA_DIR ?= formal/tla

.PHONY: verify verify-python verify-go verify-tofu verify-compose verify-influx verify-ingestion lint typecheck go-lint tla formal deadcode deps

verify: verify-python verify-go verify-tofu verify-compose lint formal

verify-python:
	$(UV) lock --check
	$(UV) sync --locked --extra dev
	$(UV) run --locked --no-sync python -m pytest -q

verify-go:
	go test -race ./...

verify-tofu:
	$(TOFU) -chdir=infra/opentofu init -backend=false -input=false
	$(TOFU) -chdir=infra/opentofu fmt -check -recursive
	$(TOFU) -chdir=infra/opentofu validate -no-color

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
	$(UV) run --locked --no-sync deptry packages/ingress/src --config packages/ingress/pyproject.toml
	$(UV) run --locked --no-sync deptry packages/workers/src --config packages/workers/pyproject.toml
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

# Needs ElasticMQ, DynamoDB Local and InfluxDB running first; locally, start them with
# scripts/dev/run_local_elasticmq.sh, scripts/dev/run_local_dynamodb.sh and
# scripts/dev/run_local_influxd.sh. Both flags are set so the Influx-backed tests never skip.
verify-ingestion:
	$(UV) sync --locked --extra dev
	RUN_INGESTION_INTEGRATION=1 RUN_INFLUX_INTEGRATION=1 $(UV) run --locked --no-sync python -m pytest -q tests/ingestion
