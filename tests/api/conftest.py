# --- Python 3.12 Compatibility Patch for Cassandra Driver ---
import sys
import types
asyncore_mock = types.ModuleType("asyncore")
class DummyDispatcher:
    pass
asyncore_mock.dispatcher = DummyDispatcher
sys.modules['asyncore'] = asyncore_mock
# -------------------------------------------------------------

import pytest
from app.db.cassandra import cassandra_manager
from app.db.redis import redis_manager

@pytest.fixture(autouse=True, scope="module")
def initialize_api_test_connections():
    """
    Ensures active connections are available during ASGI HTTP client processing.
    """
    cassandra_manager.initialize()
    redis_manager.initialize()
    yield


@pytest.fixture(autouse=True)
def billing_enforcement_off(monkeypatch):
    """Never read the developer's .env billing mode: dev billing would refuse the TestClient sends with 503."""
    from app.core.config import settings
    monkeypatch.setattr(settings, "BILLING_ENFORCEMENT", "off")


@pytest.fixture(autouse=True)
async def fresh_postgres_engine_per_test():
    """Each anyio test runs in its own event loop, but the asyncpg engine / session factory are process singletons.
    Reusing one created in an earlier (closed) loop gives 'Event loop is closed' / "'NoneType' ... 'send'".
    Drop the cached ones before the test and dispose them inside the test's own loop afterwards."""
    import app.db.session as session_mod
    import app.artifacts.runtime as runtime_mod
    from app.db.postgres import dispose_engine

    async def reset():
        await dispose_engine()
        session_mod._session_factory = None
        runtime_mod._service = None

    await reset()
    yield
    await reset()


@pytest.fixture
def anyio_backend():
    return "asyncio"
