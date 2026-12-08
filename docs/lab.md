# Debian VPS lab

This product contract is consumed by the `debian-vps-lab` harness. It is a
single-guest, disposable validation path, not a deployment configuration for a
real environment.

Run the product hooks only from a guest carrying `/etc/vinisantana-lab`:

```bash
ops/lab/deploy
ops/lab/verify
ops/lab/smoke.py
ops/lab/reset
```

`deploy` reuses the local Compose dependencies, `init_dynamodb.py`,
`seed_local.py`, and the FastAPI application. `reset` removes only the
LimnoPulse Compose project, its volumes, and the lab API systemd unit.

The lab uses synthetic data only. DynamoDB Local, ElasticMQ, and the fake email
sender are local emulations. Cognito, SES and EventBridge are explicitly
omitted. Never use production credentials, real tenant data, or
production endpoints in this path.

The smoke test waits for the API health check. When
`LIMNOPULSE_LAB_INGEST_TOKEN_FILE` names an ingest token, it also posts one
synthetic batch to `POST /ingest/v2/observations` on the local ingress
(`http://127.0.0.1:8002`, started with `docker compose --profile ingestion up -d
ingress`; `LIMNOPULSE_LAB_INGEST_URL` overrides the URL) and requires a `202`
that accepts every observation. The evaluator remains a one-shot process; this lab
does not install a production scheduler.
