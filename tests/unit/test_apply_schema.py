"""The schema script's in-container mode (--driver): no docker, no cqlsh. Cassandra is a fake."""
from unittest.mock import MagicMock, patch

from scripts import apply_schema


def test_schema_is_split_into_runnable_statements():
    text = apply_schema.SCHEMA.read_text(encoding="utf-8")
    statements = apply_schema.split_statements(text)
    code_lines = [line.lstrip().upper() for line in text.splitlines() if not line.lstrip().startswith("--")]
    assert len(statements) == sum(line.startswith(("CREATE ", "ALTER ")) for line in code_lines)
    assert all(s.upper().startswith(("CREATE TABLE IF NOT EXISTS", "ALTER TABLE")) for s in statements)


def test_driver_mode_creates_the_keyspace_then_the_tables_without_docker():
    with patch.object(apply_schema, "Cluster") as cluster, patch.object(apply_schema.subprocess, "run") as run:
        session = cluster.return_value.connect.return_value
        assert apply_schema.main(["--driver"]) == 0
    run.assert_not_called()
    executed = [c.args[0] for c in session.execute.call_args_list]
    assert executed[0].startswith("CREATE KEYSPACE IF NOT EXISTS")
    session.set_keyspace.assert_called_once_with(apply_schema.settings.CASSANDRA_KEYSPACE)
    assert len(executed) == 1 + len(apply_schema.split_statements(apply_schema.SCHEMA.read_text(encoding="utf-8")))


def test_without_the_flag_it_still_goes_through_docker_exec():
    ok = MagicMock(returncode=0)
    with patch.object(apply_schema.subprocess, "run", return_value=ok) as run:
        assert apply_schema.main([]) == 0
    assert run.call_args.args[0] == ["docker", "exec", "-i", "graphgpt-cassandra", "cqlsh"]
