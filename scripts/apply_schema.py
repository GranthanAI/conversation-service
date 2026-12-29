"""Wait for Cassandra, then apply the configured CREATE KEYSPACE followed by app/db/schema.cql.

Usage (from `make schema`, through `docker exec ... cqlsh`):  uv run python scripts/apply_schema.py [container-name]
Inside the service image (no docker there; connects with the CASSANDRA_* settings):
    python -m scripts.apply_schema --driver
"""
import re
import subprocess
import sys
import time
from pathlib import Path

from cassandra.auth import PlainTextAuthProvider
from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile
from cassandra.io.asyncioreactor import AsyncioConnection
from cassandra.policies import DCAwareRoundRobinPolicy

from app.db.keyspace import effective_replication_factor, keyspace_cql
from app.core.config import settings

DEFAULT_CONTAINER = "graphgpt-cassandra"
SCHEMA = Path(__file__).resolve().parent.parent / "app" / "db" / "schema.cql"


def split_statements(script: str) -> list[str]:
    """The statements of schema.cql for the driver: comments dropped, and `USE` too (the configured keyspace is used).
    Assumes no string literal in the file contains `--` or `;`."""
    code = re.sub(r"--[^\n]*", "", script)
    statements = (part.strip() for part in code.split(";"))
    return [s for s in statements if s and not s.upper().startswith("USE ")]


def apply_with_driver(keyspace_statement: str) -> int:
    auth = None
    if settings.CASSANDRA_USERNAME and settings.CASSANDRA_PASSWORD:
        auth = PlainTextAuthProvider(username=settings.CASSANDRA_USERNAME, password=settings.CASSANDRA_PASSWORD)
    hosts = [h.strip() for h in settings.CASSANDRA_CONTACT_POINTS.split(",")]
    print(f"Waiting for Cassandra at {hosts}:{settings.CASSANDRA_PORT}...")
    for _ in range(30):
        cluster = Cluster(
            contact_points=hosts,
            port=settings.CASSANDRA_PORT,
            auth_provider=auth,
            connection_class=AsyncioConnection,
            execution_profiles={EXEC_PROFILE_DEFAULT: ExecutionProfile(
                load_balancing_policy=DCAwareRoundRobinPolicy(local_dc=settings.CASSANDRA_LOCAL_DC),
                request_timeout=60,
            )},
        )
        try:
            session = cluster.connect()
        except Exception as exc:
            cluster.shutdown()
            print(f"  not ready ({type(exc).__name__})")
            time.sleep(2)
            continue
        try:
            session.execute(keyspace_statement)
            session.set_keyspace(settings.CASSANDRA_KEYSPACE)
            statements = split_statements(SCHEMA.read_text(encoding="utf-8"))
            for statement in statements:
                session.execute(statement)
        finally:
            cluster.shutdown()
        print(f"Schema applied to keyspace {settings.CASSANDRA_KEYSPACE} ({len(statements)} statements).")
        return 0
    print("Error: Cassandra could not be reached.")
    return 1


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if args and args[0] in ("-h", "--help"):
        print(__doc__)
        return 0
    ks = keyspace_cql(
        settings.CASSANDRA_KEYSPACE,
        settings.CASSANDRA_REPLICATION_STRATEGY,
        settings.CASSANDRA_LOCAL_DC,
        effective_replication_factor(settings.CASSANDRA_REPLICATION_FACTOR, settings.ENVIRONMENT),
    )
    if "--driver" in args:
        return apply_with_driver(ks)
    container = args[0] if args else DEFAULT_CONTAINER
    print("Waiting for Cassandra CQL port 9042 to accept connections...")
    for _ in range(30):
        probe = subprocess.run(["docker", "exec", "-i", container, "cqlsh", "-e", "DESCRIBE KEYSPACES"], capture_output=True)
        if probe.returncode == 0:
            cql = ks + "\n\n" + SCHEMA.read_text(encoding="utf-8")
            return subprocess.run(["docker", "exec", "-i", container, "cqlsh"], input=cql.encode("utf-8")).returncode
        time.sleep(2)
    print("Error: Cassandra timed out after 60s.")
    return 1


if __name__ == "__main__":
    sys.exit(main())
