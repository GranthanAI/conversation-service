# cleanup-1 (conversation-service)

1. `make schema`: scripts/apply_schema.py imports `app.*` and was run as a script, so the repo root was not on sys.path
   ("No module named 'app'"). Makefile target now sets `PYTHONPATH=.`. Ran it: it printed "Waiting for Cassandra CQL port 9042
   to accept connections..." and exited 0 (cqlsh is silent; schema is idempotent).
2. tests/api/conftest.py: autouse fixture monkeypatches settings.BILLING_ENFORCEMENT="off" so the developer's .env is not read.
3. "Event loop is closed" / "'NoneType' ... 'send'": the asyncpg engine (app.db.postgres._engine), the session factory
   (app.db.session._session_factory) and the artifact service cache (app.artifacts.runtime._service) are process singletons,
   but each anyio test runs in its own event loop, so a later test reused pooled connections bound to a closed loop.
   tests/api/conftest.py now has an autouse async fixture that resets/disposes them in the test's own loop before and after
   each test (plus an explicit anyio_backend="asyncio"). pagination, branching and auth_query_parameter_fallback each passed 5/5.
4. tests/integration/test_citation_migration.py: the test's "old" table lacked model, model_group, suggestions, think, which
   the current SELECTs need. Added them to the old schema so only `citations` is what the ALTER adds. (The test was wrong about
   the pre-citation product.)
Run: tests/unit tests/api tests/integration = 459 passed. (One earlier full run had a transient failure in
test_answering_model's throwaway-keyspace Cassandra test and the citation-migration keyspace setup, both passing in isolation
and in the next full run; likely Cassandra schema-creation contention on the shared dev stack.) tests/postgres not run.
