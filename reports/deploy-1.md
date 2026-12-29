# Deploy-1 (conversation-service)

| Item | Change |
|---|---|
| F3 | Image now has `alembic.ini` and `scripts/apply_schema.py`. The script used `docker exec`, which cannot work inside the image, so `--driver` applies the same CQL over the Cassandra driver (`make schema` unchanged). README: "First-time setup in a container". |
| F4 | `CASSANDRA_ALLOW_SINGLE_NODE` (default false); keyspace.py is byte-identical with memory-service; docs updated. |
| F6 | `.dockerignore`; container runs as `app` (uid 10001). The app writes only under `/tmp`, which is writable. |
| CI | The built image is run: uvicorn launcher and `import app.main`. |

Image `conversation-service:deploy1`, 589 MB. Run locally with `--network none`: launcher OK, import OK (also with a
dummy SENTRY_DSN), `apply_schema --help`, `alembic upgrade head --sql`, a WeasyPrint PDF render as non-root, and the
production single-copy warning. The first image build failed during `pip install`; the unchanged retry succeeded.

Not verified: `apply_schema --driver` against a real Cassandra (unit-tested with a fake; in the image it connects and
retries), and `alembic upgrade head` against a real PostgreSQL.

Unit tests (`tests/unit` + `tests/test_production_config_guard.py`): 465 passed, 4 failed. The failures are drift with
other repos: three `test_event_block_matches_llm_service_grant_model` cases (`allowed_groups`) and
`test_bundled_free_limits_match_plans_yaml` (`connectors`, `connector_writes_per_day`).

Open: requirements.txt has no upper bounds, so the image gets newer packages than a local environment may have.
