"""`forge connect` against real databases: a SQLite file and, when available, a local PostgreSQL."""
from __future__ import annotations

import json
from pathlib import Path
import shutil
import socket
import sqlite3
import stat
import subprocess
import sys
import time
import uuid

import httpx
import pytest
from sqlalchemy import create_engine

from forge import cli
from forge.connect import ConnectError, connected_runtime, probe_readonly

ROOT = Path(__file__).resolve().parents[1]
HASHES = ("sql_hash", "assurance_report_hash", "enforcement_context_hash")


def _shop(path: Path) -> str:
    with sqlite3.connect(path) as conn:
        conn.executescript(
            "CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT, phone TEXT);"
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER REFERENCES customers(id),"
            " status TEXT, amount REAL);"
            "INSERT INTO customers VALUES (1, 'Ada', '555-0100'), (2, 'Lin', '555-0101');"
            "INSERT INTO orders VALUES (1, 1, 'paid', 10.5), (2, 2, 'refunded', 3), (3, 1, 'paid', 7);"
            "CREATE VIEW paid_orders AS SELECT id, amount FROM orders WHERE status = 'paid';")
    return f"sqlite:///{path}"


def _key(runtime: dict, role: str) -> dict[str, str]:
    return {"X-API-Key": Path(runtime[f"{role}_key_file"]).read_text(encoding="utf-8")}


def _prepare(runtime: dict, sql: str) -> dict:
    agent = _key(runtime, "agent")
    mandate = httpx.get(f"{runtime['base_url']}/api/v2/governance/mandates/{runtime['mandate_id']}",
                        headers=agent).json()["delegated_mandate"]
    return httpx.post(f"{runtime['base_url']}/api/v2/enforce/query-runs", json={
        "schema_version": 2, "mandate_id": runtime["mandate_id"], "task_run_id": mandate["task_run_id"],
        "purpose": mandate["purpose"], "question": "test", "dialect": "auto",
        "candidate": {"kind": "direct_sql", "sql": sql, "producer_revision": "test"},
    }, headers={**agent, "Idempotency-Key": uuid.uuid4().hex}, timeout=20).json()


def _execute(runtime: dict, run: dict) -> dict:
    agent = _key(runtime, "agent")
    url = f"{runtime['base_url']}/api/v2/enforce/query-runs/{run['query_run_id']}"
    httpx.post(f"{url}/execute", json={"schema_version": 2, **{k: run["review"][k] for k in HASHES}},
               headers={**agent, "Idempotency-Key": "execute-" + run["query_run_id"]}, timeout=20)
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        current = httpx.get(url, headers=agent, timeout=20).json()
        if current["status"] in {"completed", "failed", "denied"}:
            return current
        time.sleep(0.1)
    raise AssertionError("QueryRun did not finish")


def _quiet(_message: str) -> None:
    pass


def test_sqlite_runtime_reviews_by_default_and_keeps_its_audit_trail(tmp_path):
    database = tmp_path / "my shop.db"  # a space proves the read-only file URI is quoted
    workdir = tmp_path / "state"
    with connected_runtime(database_url=_shop(database), workdir=workdir,
                           autonomous=["orders", "paid_orders"], progress=_quiet) as runtime:
        assert runtime["readonly"]["status"] == "verified"
        assert runtime["tables"] == ["customers", "orders", "paid_orders"]  # the view is exposed too

        totals = _prepare(runtime, "SELECT status, SUM(amount) AS total FROM orders GROUP BY status ORDER BY status")
        assert totals["status"] == "ready"
        assert _execute(runtime, totals)["result"]["rows"] == [["paid", 17.5], ["refunded", 3.0]]
        assert _execute(runtime, _prepare(runtime, "SELECT id FROM paid_orders ORDER BY id"))["status"] == "completed"

        assert _prepare(runtime, "SELECT name, phone FROM customers")["status"] == "review_required"
        joined = _prepare(runtime, "SELECT o.id, c.name FROM orders o JOIN customers c ON c.id = o.customer_id")
        assert joined["status"] == "review_required"  # one non-autonomous table is enough
        assert _prepare(runtime, "DELETE FROM orders")["status"] == "denied"
        assert _prepare(runtime, "SELECT name FROM sqlite_master")["status"] == "denied"

        explained = httpx.get(f"{runtime['base_url']}/api/v2/explain/query-runs/{totals['query_run_id']}",
                              headers=_key(runtime, "admin"), timeout=20).json()
        assert explained["integrity"]["status"] == "verified"
        first_mandate, first_port = runtime["mandate_id"], runtime["port"]

    # Structure only: no value from the caller's rows reaches the Registry draft.
    draft = (workdir / "registry.json").read_text(encoding="utf-8")
    assert "Ada" not in draft and "555-0100" not in draft and '"enum"' not in draft
    for name in ("agent.key", "reviewer.key", "admin.key", "connect.json"):
        assert stat.S_IMODE((workdir / name).stat().st_mode) == 0o600
    assert stat.S_IMODE(workdir.stat().st_mode) == 0o700
    with sqlite3.connect(database) as conn:  # nothing was written to the caller's database
        assert conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0] == 3

    # A restart with the same scope keeps the Mandate and port, so MCP clients stay valid.
    with connected_runtime(database_url=f"sqlite:///{database}", workdir=workdir,
                           autonomous=["orders", "paid_orders"], progress=_quiet) as runtime:
        assert (runtime["mandate_id"], runtime["port"]) == (first_mandate, first_port)
        read = httpx.get(f"{runtime['base_url']}/api/v2/enforce/query-runs/{totals['query_run_id']}",
                         headers=_key(runtime, "admin"), timeout=20)
        assert read.json()["status"] == "completed"  # earlier runs are still on record

    # A narrower scope revokes the old Mandate; nothing is autonomous unless named.
    with connected_runtime(database_url=f"sqlite:///{database}", workdir=workdir,
                           tables=["orders"], progress=_quiet) as runtime:
        assert runtime["mandate_id"] != first_mandate
        old = httpx.get(f"{runtime['base_url']}/api/v2/governance/mandates/{first_mandate}",
                        headers=_key(runtime, "admin"), timeout=20).json()
        assert old["status"] == "revoked"
        assert _prepare(runtime, "SELECT id FROM orders")["status"] == "review_required"
        outside = _prepare(runtime, "SELECT name FROM customers")
        assert outside.get("status") in {"denied", "error"}


def test_refuses_before_touching_the_workdir(tmp_path):
    url = _shop(tmp_path / "shop.db")
    workdir = tmp_path / "state"

    def refused(match: str, **options) -> None:
        with pytest.raises(ConnectError, match=match):
            with connected_runtime(**{"database_url": url, "workdir": workdir, "progress": _quiet, **options}):
                pass

    refused("Not found in the default schema: missing", tables=["missing"])
    refused("outside the exposed set: customers", tables=["orders"], autonomous=["customers"])
    refused("at most 24", hours=25)
    refused("in-memory", database_url="sqlite://")
    refused("SQLite file not found", database_url=f"sqlite:///{tmp_path / 'absent.db'}")
    # Privileges of this dialect cannot be inspected: refuse rather than take read-only on trust.
    refused("cannot inspect mysql privileges", database_url="mysql+pymysql://reader:secret@127.0.0.1:1/shop")
    assert not workdir.exists()

    workdir.mkdir()
    (workdir / "notes.txt").write_text("keep", encoding="utf-8")
    refused("was not created by")
    assert sorted(path.name for path in workdir.iterdir()) == ["notes.txt"]


def test_workdir_is_bound_to_one_database(tmp_path):
    workdir = tmp_path / "state"
    with connected_runtime(database_url=_shop(tmp_path / "shop.db"), workdir=workdir, progress=_quiet):
        pass
    with pytest.raises(ConnectError, match="audit trail of another database"):
        with connected_runtime(database_url=_shop(tmp_path / "other.db"), workdir=workdir, progress=_quiet):
            pass


def test_review_cli_and_mcp_follow_the_running_runtime(tmp_path, monkeypatch, capfd):
    pytest.importorskip("mcp")
    import asyncio
    from mcp import Client, StdioServerParameters

    workdir = tmp_path / "state"
    with connected_runtime(database_url=_shop(tmp_path / "shop.db"), workdir=workdir,
                           autonomous=["orders"], progress=_quiet) as runtime:
        async def through_mcp() -> tuple[dict, dict, str]:
            params = StdioServerParameters(command=sys.executable, args=[
                "-m", "forge.cli", "mcp", "--connect", "--workdir", str(workdir)], cwd=str(ROOT))
            async with Client(params, read_timeout_seconds=60) as client:
                async def call(name: str, arguments: dict) -> dict:
                    return (await client.call_tool(name, arguments)).structured_content
                scope = await call("forge_scope", {})
                ready = await call("forge_prepare_query", {"sql": "SELECT COUNT(*) AS n FROM orders", "question": "n"})
                done = await call("forge_execute_query", {"query_run_id": ready["query_run_id"]})
                waiting = await call("forge_prepare_query", {"sql": "SELECT name FROM customers", "question": "names"})
                return scope, done, waiting["query_run_id"]

        scope, done, waiting_id = asyncio.run(through_mcp())
        assert scope["allowed_tables"] == runtime["tables"] and scope["autonomous_tables"] == ["orders"]
        assert done["status"] == "completed" and done["result"]["rows"] == [[3]]

        monkeypatch.setattr(sys, "argv", ["forge", "review", waiting_id, "--connect", "--workdir", str(workdir)])
        monkeypatch.setattr(sys.stdin, "isatty", lambda: True, raising=False)
        monkeypatch.setattr("builtins.input", lambda _prompt: "y")
        cli.main()
        out = capfd.readouterr().out
        assert "SELECT name FROM customers" in out and f"{waiting_id}: completed, 2 row(s)" in out


def test_audit_summary_counts_what_ran_who_approved_and_what_was_refused(tmp_path, monkeypatch, capsys):
    workdir = tmp_path / "state"
    with connected_runtime(database_url=_shop(tmp_path / "shop.db"), workdir=workdir,
                           autonomous=["orders"], progress=_quiet) as runtime:
        base = runtime["base_url"]
        _execute(runtime, _prepare(runtime, "SELECT id FROM orders ORDER BY id"))
        reviewed = _prepare(runtime, "SELECT o.id, c.name FROM orders o JOIN customers c ON c.id = o.customer_id")
        reviewer = _key(runtime, "reviewer")
        approved = httpx.post(f"{base}/api/v2/enforce/query-runs/{reviewed['query_run_id']}/approve",
                              json={"schema_version": 2, **{k: reviewed["review"][k] for k in HASHES}},
                              headers={**reviewer, "Idempotency-Key": "approve-" + reviewed["query_run_id"]}, timeout=20)
        assert approved.status_code in {200, 202}
        deadline = time.monotonic() + 15
        while httpx.get(f"{base}/api/v2/enforce/query-runs/{reviewed['query_run_id']}", headers=reviewer,
                        timeout=20).json()["status"] != "completed":
            assert time.monotonic() < deadline
            time.sleep(0.1)
        waiting = _prepare(runtime, "SELECT phone FROM customers")
        refused = _prepare(runtime, "DELETE FROM orders")
        _prepare(runtime, "SELECT name FROM sqlite_master")

        response = httpx.get(f"{base}/api/v2/audit/summary", headers=_key(runtime, "admin"), timeout=20)
        summary = response.json()
        assert response.status_code == 200 and summary["status"] == "ok"
        assert summary["totals"] == {
            "query_runs": 5, "executed_autonomous": 1, "executed_after_review": 1, "denied": 2, "awaiting": 1,
            "expired": 0, "cancelled": 0, "failed": 0, "rows_returned": 6, "truncated_results": 0}
        assert summary["requesters"] == [{"principal_id": "connect-agent", "query_runs": 5, "executed": 2, "denied": 2}]
        assert summary["approvers"] == [{"principal_id": "connect-reviewer", "approved": 1}]
        assert {item["reason"]: item["count"] for item in summary["denials"]} == {"sql_safety": 1, "registry_acl": 1}
        assert summary["tables"] == [
            {"table": "customers", "executed_autonomous": 0, "executed_after_review": 1},
            {"table": "orders", "executed_autonomous": 1, "executed_after_review": 1}]
        assert summary["mandates"] == {"issued": 1, "revoked": 0}
        assert [item["query_run_id"] for item in summary["attention"]][-1] == refused["query_run_id"]
        # The summary is a ledger of decisions, not of data: no SQL text, question or value.
        text = response.text
        assert "SELECT" not in text and "DELETE" not in text and "Ada" not in text
        assert waiting["query_run_id"] not in text

        # Only an admin may read it, and an empty or malformed period is refused.
        for role in ("agent", "reviewer"):
            assert httpx.get(f"{base}/api/v2/audit/summary", headers=_key(runtime, role), timeout=20).status_code == 403
        earlier = httpx.get(f"{base}/api/v2/audit/summary", headers=_key(runtime, "admin"), timeout=20,
                            params={"since": "2020-01-01T00:00:00+00:00", "until": "2020-01-02T00:00:00+00:00"})
        assert earlier.json()["totals"]["query_runs"] == 0 and earlier.json()["mandates"] == {"issued": 0, "revoked": 0}
        bad = httpx.get(f"{base}/api/v2/audit/summary", headers=_key(runtime, "admin"), timeout=20,
                        params={"since": "yesterday"})
        assert bad.status_code == 422 and bad.json()["failure"]["code"] == "audit_period_invalid"

        monkeypatch.setattr(sys, "argv", ["forge", "audit", "--connect", "--workdir", str(workdir)])
        cli.main()
        report = capsys.readouterr().out
        assert "Ran after a person approved: **1**" in report and "Refused by Forge: **2**" in report
        assert "| connect-reviewer | 1 |" in report and "not a single read-only query" in report
        assert "SELECT" not in report


def test_connect_command_requires_a_database_url(monkeypatch, capsys):
    monkeypatch.delenv("FORGE_DATABASE_URL", raising=False)
    monkeypatch.setattr(sys, "argv", ["forge", "connect"])
    with pytest.raises(SystemExit) as refused:
        cli.main()
    assert refused.value.code == 2 and "FORGE_DATABASE_URL" in capsys.readouterr().err


# ── PostgreSQL: the role's privileges are inspected, not taken on trust ──────────────────────────

@pytest.fixture(scope="module")
def postgres(tmp_path_factory):
    binaries = {name: shutil.which(name) for name in ("initdb", "pg_ctl", "psql")}
    if not all(binaries.values()):
        pytest.skip("PostgreSQL server binaries are not installed")
    data = tmp_path_factory.mktemp("pg") / "data"
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    subprocess.run([binaries["initdb"], "-D", str(data), "-U", "postgres", "--auth=trust", "-E", "UTF8"],
                   check=True, capture_output=True)
    options = f"-p {port} -c listen_addresses=127.0.0.1 -c unix_socket_directories=''"
    subprocess.run([binaries["pg_ctl"], "-D", str(data), "-o", options, "-w", "-l", str(data / "log"), "start"],
                   check=True, capture_output=True)
    try:
        def psql(database: str, sql: str) -> None:
            subprocess.run([binaries["psql"], "-h", "127.0.0.1", "-p", str(port), "-U", "postgres", "-d", database,
                            "-v", "ON_ERROR_STOP=1", "-c", sql], check=True, capture_output=True)
        psql("postgres", "CREATE DATABASE shop")
        psql("shop", "CREATE TABLE customers (id int PRIMARY KEY, name text, phone text)")
        psql("shop", "CREATE TABLE orders (id int PRIMARY KEY, customer_id int REFERENCES customers(id),"
                     " status text, amount numeric)")
        psql("shop", "INSERT INTO customers VALUES (1, 'Ada', '555-0100')")
        psql("shop", "INSERT INTO orders VALUES (1, 1, 'paid', 10.5), (2, 1, 'refunded', 3)")
        psql("shop", "CREATE VIEW paid_orders AS SELECT id, amount FROM orders WHERE status = 'paid'")
        psql("shop", "CREATE ROLE reader LOGIN PASSWORD 'reader-secret'")
        psql("shop", "GRANT SELECT ON orders, paid_orders TO reader")
        psql("shop", "CREATE ROLE writer LOGIN PASSWORD 'writer-secret'")
        psql("shop", "GRANT SELECT, UPDATE ON orders TO writer")
        psql("shop", "CREATE ROLE builder LOGIN PASSWORD 'builder-secret'")
        psql("shop", "GRANT SELECT ON orders TO builder")
        psql("shop", "GRANT CREATE ON SCHEMA public TO builder")
        yield lambda role, password: f"postgresql://{role}:{password}@127.0.0.1:{port}/shop"
    finally:
        subprocess.run([binaries["pg_ctl"], "-D", str(data), "-m", "immediate", "stop"],
                       check=False, capture_output=True)


def _probe(url: str) -> tuple[str, list[str]]:
    engine = create_engine(url)
    try:
        return probe_readonly(engine)
    finally:
        engine.dispose()


def test_postgres_probe_tells_a_reader_from_roles_that_can_change_data(postgres):
    assert _probe(postgres("reader", "reader-secret"))[0] == "verified"

    status, findings = _probe(postgres("writer", "writer-secret"))
    assert status == "writable" and any("public.orders" in item for item in findings)
    status, findings = _probe(postgres("builder", "builder-secret"))
    assert status == "writable" and any("schema public" in item for item in findings)
    status, findings = _probe(postgres("postgres", ""))
    assert status == "writable" and any("superuser" in item for item in findings)


def test_postgres_session_refuses_a_write_even_for_a_role_that_may_write(postgres, monkeypatch):
    import forge.executor as executor

    url = postgres("writer", "writer-secret")  # holds UPDATE on orders
    monkeypatch.setattr(executor.cfg, "DATABASE_URL", url)
    monkeypatch.setattr(executor.cfg, "SQL_DIALECT", "auto")
    monkeypatch.setattr(executor.cfg, "EXECUTION_ENABLED", True)
    monkeypatch.setattr(executor, "_engine", create_engine(url))
    # Simulate a hole in the text guard, so only the database session stands in the way.
    monkeypatch.setattr(executor, "validate_readonly_sql", lambda sql, dialect=None: None)
    try:
        refused = executor.execute("UPDATE orders SET amount = 0")
        assert not refused.success and refused.error_code == "execution_permission_denied"
        total = executor.execute("SELECT SUM(amount) AS total FROM orders")
        assert total.success and float(total.rows[0][0]) == 13.5
    finally:
        executor._engine.dispose()


def test_postgres_writable_role_is_refused_with_the_findings(postgres, tmp_path):
    with pytest.raises(ConnectError) as refused:
        with connected_runtime(database_url=postgres("writer", "writer-secret"),
                               workdir=tmp_path / "state", progress=_quiet):
            pass
    message = str(refused.value)
    assert "public.orders" in message and "CREATE ROLE forge_reader" in message
    assert "writer-secret" not in message and not (tmp_path / "state").exists()


def test_postgres_wrong_password_reports_the_driver_error_without_the_secret(postgres, tmp_path):
    # Trust auth accepts any password, so use a role that does not exist to force a driver error.
    with pytest.raises(ConnectError, match="Cannot connect to the database") as refused:
        with connected_runtime(database_url=postgres("nobody", "nobody-secret"),
                               workdir=tmp_path / "state", progress=_quiet):
            pass
    assert "nobody-secret" not in str(refused.value)


def test_postgres_reader_runs_governed_queries_and_the_url_stays_off_disk(postgres, tmp_path):
    workdir = tmp_path / "state"
    with connected_runtime(database_url=postgres("reader", "reader-secret"), workdir=workdir,
                           autonomous=["paid_orders"], progress=_quiet) as runtime:
        # Only what the role may read is exposed; customers was never granted.
        assert runtime["tables"] == ["orders", "paid_orders"] and runtime["datasource_id"] == "shop"
        assert runtime["readonly"]["status"] == "verified"
        paid = _prepare(runtime, "SELECT id, amount FROM paid_orders ORDER BY id")
        assert paid["status"] == "ready"
        assert _execute(runtime, paid)["result"]["row_count"] == 1
        assert _prepare(runtime, "SELECT status FROM orders")["status"] == "review_required"
        assert _prepare(runtime, "UPDATE orders SET amount = 0")["status"] == "denied"
        assert _prepare(runtime, "SELECT name FROM customers").get("status") in {"denied", "error"}
    with pytest.raises(ConnectError, match="no SELECT privilege on: customers"):
        with connected_runtime(database_url=postgres("reader", "reader-secret"), workdir=workdir,
                               tables=["customers"], progress=_quiet):
            pass
    for path in workdir.iterdir():
        if path.is_file():
            assert b"reader-secret" not in path.read_bytes(), path.name
