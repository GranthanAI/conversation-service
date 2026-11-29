# ops-1: CI and Sentry (conversation-service)

| Item | Status |
|---|---|
| CI (`.github/workflows/ci.yml`) | New. push + pull_request, concurrency cancel-in-progress per ref, setup-uv, Python 3.12, `uv sync`, lint, unit tests, docker build. |
| Lint | The repo has no ruff/mypy config or Makefile lint target, so lint is `python -m compileall -q app scripts tests` (green). |
| Tests in CI | `tests/unit` + `tests/test_production_config_guard.py`: 458 passed locally. `tests/api` is EXCLUDED: its conftest calls `cassandra_manager.initialize()` and `redis_manager.initialize()` against the dev stack, so it cannot run without services. `tests/postgres` (Testcontainers) is excluded and was never run. `tests/integration`/`load` also excluded. |
| Dockerfile | Existing; added `ARG GIT_SHA` -> `ENV SENTRY_RELEASE`. `docker build` succeeded locally. |
| Metrics | Unchanged (existing Prometheus). |
| Sentry | `app/telemetry/sentry.py`; initialised in `app/main.py` at import (API process, and the kafka consumer/outbox/cleanup/retry/summary/pending-timeout/purge/expiry/export/artifact workers all run in that process). A structlog processor captures every `logger.error/critical/exception` once; warnings (retries) are not captured. traces_sample_rate 0.05. No DSN = no-op. |

Env vars for the owner: `SENTRY_DSN` (required to enable), `SENTRY_ENVIRONMENT` (default `ENVIRONMENT`), `SENTRY_RELEASE` (default empty; pass `--build-arg GIT_SHA=$GITHUB_SHA` when building, or set at runtime).

Redaction (`sentry_before_send`): drops request data, headers, cookies, query string; blanks keys named like key/token/secret/password/credential/otp/code/razorpay, email, content, message(s), prompt, document(s), authorization, cookie; masks JWTs, bearer values, emails, Razorpay ids, API-key shapes and /share|invite/<token> URL segments inside strings. Tested with a fake event (`tests/unit/test_sentry_redaction.py`).

Still red / caveats: nothing red locally. `tests/api` is not covered by CI. Sentry is not verified against a real DSN (no network). Not pushed.
