"""`forge connect`: put a local governed runtime in front of the caller's own database.

One command checks that the database role cannot write, drafts a structure-only Registry
from the live schema, registers admin/reviewer/agent principals, starts a loopback-only
Forge server and issues a bounded Mandate. Every table needs human review unless it is
named as autonomous. The database URL is passed to the server process and never written
to the working directory.

The database role stays the final boundary. On one machine the admin and reviewer key
files sit next to the agent's, so an agent that can read the operator's files could use
them; keep them under another OS user or host when that separation matters.
"""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
from typing import Any, Callable, Iterator
from urllib.parse import quote
import uuid

import httpx

from forge.quickstart import (
    QuickstartError, _exit_on_termination, _local_server, _response_json,
    _server_environment, bootstrap_local,
)

STATE_FILE = "connect.json"
_MARKER = ".forge-connect"
_MAX_MANDATE_TABLES = 127
_REUSE_MARGIN = timedelta(minutes=30)
DEFAULT_PURPOSE = "Ad-hoc read-only analysis by a local agent"

_PG_READONLY_ROLE = """\
  CREATE ROLE forge_reader LOGIN PASSWORD '...';
  GRANT CONNECT ON DATABASE <database> TO forge_reader;
  GRANT USAGE ON SCHEMA <schema> TO forge_reader;
  GRANT SELECT ON <tables or views> TO forge_reader;
  REVOKE CREATE ON SCHEMA public FROM PUBLIC;  -- PostgreSQL 14 and older grant this by default"""


class ConnectError(RuntimeError):
    """Bounded failure that is safe to print to a terminal."""


def default_connect_dir() -> Path:
    return Path.home() / ".forge" / "connect"


def connect_state(root: Path) -> dict[str, Any]:
    try:
        return json.loads((root / STATE_FILE).read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise RuntimeError(f"No `forge connect` runtime found in {root}; start one with `forge connect`") from exc


def _prepare_url(raw: str) -> tuple[str, str, str]:
    """Return (URL to connect with, non-secret identity of the database, datasource id)."""
    from sqlalchemy.engine import make_url
    from sqlalchemy.exc import ArgumentError

    try:
        url = make_url(raw)
    except ArgumentError as exc:
        raise ConnectError("The database URL is not a valid SQLAlchemy URL, "
                           "e.g. postgresql://user:password@host:5432/dbname") from exc
    backend = url.get_backend_name()
    if backend == "sqlite":
        database = (url.database or "").removeprefix("file:")
        if not database or database == ":memory:":
            raise ConnectError("forge connect needs a SQLite file, not an in-memory database")
        path = Path(database).expanduser().resolve()
        if not path.is_file():
            raise ConnectError(f"SQLite file not found: {path}")
        # mode=ro makes the connection itself read-only, whatever SQL reaches it.
        return f"sqlite:///file:{quote(str(path))}?mode=ro&uri=true", f"sqlite://{path}", path.stem
    identity = f"{backend}://{url.host or 'localhost'}:{url.port or ''}/{url.database or ''}"
    return raw, identity, url.database or "default"


def _driver_message(exc: Exception, database_url: str) -> str:
    """First line of a driver error, with the password removed if the driver echoed it."""
    from sqlalchemy.engine import make_url

    cause = getattr(exc, "orig", None) or exc
    lines = str(cause).strip().splitlines()
    password = make_url(database_url).password
    text = lines[0] if lines else ""
    if password:
        text = text.replace(str(password), "***")
    return f"{type(cause).__name__}: {text}" if text else type(cause).__name__


def probe_readonly(engine: Any) -> tuple[str, list[str]]:
    """Inspect what the connected role may change.

    Returns ``("verified" | "writable" | "unverified", findings)``. ``verified`` means no
    write, create or superuser privilege was found; it does not rule out a SECURITY DEFINER
    function that writes on the role's behalf.
    """
    name = engine.dialect.name
    if name == "sqlite":
        if engine.url.query.get("mode") == "ro":
            return "verified", ["SQLite file is opened with mode=ro"]
        return "unverified", ["SQLite connection is not opened read-only"]
    if name != "postgresql":
        return "unverified", [f"Forge cannot inspect {name} privileges yet"]

    def column(conn: Any, sql: str) -> list[Any]:
        return list(conn.exec_driver_sql(sql).scalars())

    relations = ("pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                 "WHERE c.relkind IN ('r','p','v','m','f') AND n.nspname !~ '^pg_' "
                 "AND n.nspname <> 'information_schema'")
    findings: list[str] = []
    with engine.connect() as conn:
        if column(conn, "SELECT rolsuper FROM pg_roles WHERE rolname = current_user") != [False]:
            findings.append("the role is a superuser (or its attributes cannot be read)")
        write_roles = column(conn, "SELECT rolname FROM pg_roles WHERE rolname IN ('pg_write_all_data',"
                                   "'pg_write_server_files','pg_execute_server_program') "
                                   "AND pg_has_role(current_user, oid, 'MEMBER') ORDER BY 1")
        if write_roles:
            findings.append("member of " + ", ".join(write_roles))
        if column(conn, "SELECT has_database_privilege(current_database(), 'CREATE')") != [False]:
            findings.append("may create schemas in this database")
        schemas = column(conn, "SELECT nspname FROM pg_namespace WHERE nspname !~ '^pg_' "
                               "AND nspname <> 'information_schema' "
                               "AND has_schema_privilege(oid, 'CREATE') ORDER BY 1 LIMIT 5")
        if schemas:
            findings.append("may create objects in schema " + ", ".join(schemas))
        writable = column(conn, "SELECT n.nspname || '.' || c.relname FROM " + relations +
                          " AND (has_table_privilege(c.oid, 'INSERT, UPDATE, DELETE, TRUNCATE') "
                          "OR has_any_column_privilege(c.oid, 'INSERT, UPDATE')) ORDER BY 1 LIMIT 5")
        if writable:
            findings.append("may modify " + ", ".join(writable) + (" (and possibly more)" if len(writable) == 5 else ""))
    if findings:
        return "writable", findings
    return "verified", ["no superuser, write-role, CREATE or table write privilege found for the role"]


def _check_readonly(url: str, raw_url: str, assume_readonly: bool) -> dict[str, Any]:
    from sqlalchemy import create_engine
    from sqlalchemy.exc import SQLAlchemyError

    try:
        engine = create_engine(url)
    except (SQLAlchemyError, ImportError) as exc:
        raise ConnectError(f"Cannot load a driver for this database: {type(exc).__name__}") from exc
    try:
        status, findings = probe_readonly(engine)
    except SQLAlchemyError as exc:
        raise ConnectError(f"Cannot connect to the database: {_driver_message(exc, raw_url)}") from exc
    finally:
        engine.dispose()
    if status == "writable":
        raise ConnectError(
            "This database role can change data, so Forge will not put an agent behind it:\n"
            + "\n".join(f"  - {item}" for item in findings)
            + "\nConnect with a role that can only read. For PostgreSQL, for example:\n" + _PG_READONLY_ROLE)
    if status == "unverified":
        if not assume_readonly:
            raise ConnectError(
                f"{findings[0]}. If you have checked yourself that this role can only read, "
                "pass --assume-readonly; the session then marks read-only as assumed, not verified.")
        return {"status": "assumed", "detail": findings[0] + "; read-only was asserted with --assume-readonly"}
    return {"status": "verified", "detail": findings[0]}


def _claim_workdir(root: Path, identity: str) -> None:
    if root.exists() and any(root.iterdir()):
        try:
            owner = (root / _MARKER).read_text(encoding="utf-8").strip()
        except OSError as exc:
            raise ConnectError(f"{root} is not empty and was not created by `forge connect`; "
                               "choose another --workdir") from exc
        if owner != identity:
            raise ConnectError(f"{root} already holds the audit trail of another database ({owner}); "
                               "use a different --workdir for this one")
        return
    root.mkdir(parents=True, exist_ok=True)
    root.chmod(0o700)
    (root / _MARKER).write_text(identity + "\n", encoding="utf-8")


def _unreadable(url: str, names: list[str]) -> set[str]:
    """Relations the catalog lists but the role may not SELECT from (PostgreSQL shows both)."""
    from sqlalchemy import create_engine

    engine = create_engine(url)
    try:
        if engine.dialect.name != "postgresql":
            return set()
        with engine.connect() as conn:
            readable = set(conn.exec_driver_sql(
                "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname = current_schema() AND (has_table_privilege(c.oid, 'SELECT') "
                "OR has_any_column_privilege(c.oid, 'SELECT'))").scalars())
        return set(names) - readable
    finally:
        engine.dispose()


def _select_tables(url: str, raw_url: str, tables: list[str] | None, autonomous: list[str]) -> list[str]:
    from sqlalchemy.exc import SQLAlchemyError
    from registry.sync import list_relations

    try:
        available = list_relations(url, include_views=True)
        unreadable = _unreadable(url, available)
    except SQLAlchemyError as exc:
        raise ConnectError(f"Cannot read the database schema: {_driver_message(exc, raw_url)}") from exc
    denied = sorted(set(tables or []) & unreadable)
    if denied:
        raise ConnectError(f"The role has no SELECT privilege on: {', '.join(denied)}")
    available = [name for name in available if name not in unreadable]
    if not available:
        raise ConnectError("The role sees no tables or views in its default schema. Grant SELECT on the "
                           "objects to expose, or set the role's search_path to their schema.")
    selected = list(dict.fromkeys(tables)) if tables else available
    unknown = sorted(set(selected) - set(available))
    if unknown:
        raise ConnectError(f"Not found in the default schema: {', '.join(unknown)}. "
                           f"Available: {', '.join(sorted(available))}")
    if len(selected) > _MAX_MANDATE_TABLES:
        raise ConnectError(f"{len(selected)} tables exceed the {_MAX_MANDATE_TABLES} a Mandate may cover; "
                           "name the ones the agent needs with --tables")
    outside = sorted(set(autonomous) - set(selected))
    if outside:
        raise ConnectError(f"--autonomous names tables outside the exposed set: {', '.join(outside)}")
    return selected


def _ensure_mandate(base_url: str, admin: dict[str, str], previous: dict[str, Any] | None, *,
                    datasource_id: str, tables: list[str], autonomous: list[str],
                    purpose: str, hours: float) -> dict[str, Any]:
    """Keep the still-valid Mandate when its scope is unchanged, so a restart does not strand MCP clients."""
    now = datetime.now(timezone.utc)
    with httpx.Client(base_url=base_url, headers=admin, timeout=10) as client:
        if previous and previous.get("mandate_id"):
            response = client.get(f"/api/v2/governance/mandates/{previous['mandate_id']}")
            current = response.json() if response.status_code == 200 else None
            if current and current.get("status") == "active":
                policy, delegated = current["policy"], current["delegated_mandate"]
                unchanged = (set(policy["allowed_tables"]) == set(tables)
                             and set(policy["autonomous_tables"]) == set(autonomous)
                             and delegated["purpose"] == purpose)
                expires = datetime.fromisoformat(delegated["expires_at"].replace("Z", "+00:00"))
                if unchanged and expires - now > _REUSE_MARGIN:
                    return current
                _response_json(client.post(
                    f"/api/v2/governance/mandates/{current['mandate_id']}/revoke",
                    json={"expected_state_revision": current["state_revision"],
                          "reason": "Replaced by a new forge connect session"}), "Revoke previous mandate")
        task_run_id = "tr_connect_" + uuid.uuid4().hex[:12]
        return _response_json(client.post("/api/v2/governance/mandates", json={
            "schema_version": 1, "task_run_id": task_run_id,
            "delegate_principal_id": "connect-agent",
            "accountable_principal_id": "connect-admin",
            "reviewer_principal_id": "connect-reviewer",
            "purpose": purpose, "datasource_id": datasource_id,
            "allowed_tables": tables, "autonomous_tables": autonomous,
            "expires_at": (now + timedelta(hours=hours)).isoformat(),
        }, headers={"Idempotency-Key": "connect-" + task_run_id}), "Issue mandate")


@contextmanager
def connected_runtime(
    *,
    database_url: str,
    workdir: Path,
    tables: list[str] | None = None,
    autonomous: list[str] | None = None,
    assume_readonly: bool = False,
    hours: float = 12,
    max_rows: int = 200,
    timeout_seconds: int = 30,
    purpose: str = DEFAULT_PURPOSE,
    progress: Callable[[str], None] = print,
) -> Iterator[dict[str, Any]]:
    """Run a governed local Forge server in front of ``database_url`` until the block exits."""
    from registry.sync import run_sync
    from sqlalchemy.exc import SQLAlchemyError

    if not 0 < hours <= 24:
        raise ConnectError("--hours must be greater than 0 and at most 24 (the longest a Mandate may live)")
    autonomous = list(dict.fromkeys(autonomous or []))
    url, identity, datasource_id = _prepare_url(database_url)
    root = workdir.expanduser().resolve()

    readonly = _check_readonly(url, database_url, assume_readonly)
    progress(f"Read-only check: {readonly['status']} ({readonly['detail']})")
    selected = _select_tables(url, database_url, tables, autonomous)
    _claim_workdir(root, identity)
    try:
        registry = run_sync(url, root / "registry.json", tables=selected, include_views=True,
                            sample_values=False)  # structure only: no row of the caller's data is read
    except SQLAlchemyError as exc:
        raise ConnectError(f"Cannot read the database schema: {_driver_message(exc, database_url)}") from exc
    column_count = sum(len(table["columns"]) for table in registry["tables"].values())
    progress(f"Registry draft: {len(selected)} table(s), {column_count} column(s) -> {root / 'registry.json'}")
    for name in ("metrics.yaml", "disambiguations.yaml", "conventions.yaml"):
        if not (root / name).exists():
            (root / name).write_text("{}\n", encoding="utf-8")

    try:
        previous: dict[str, Any] | None = connect_state(root)
    except RuntimeError:
        previous = None
    environment = _server_environment(root, {
        "AUTH_ADMIN_PRINCIPAL_ID": "connect-admin",
        "DATABASE_URL": url, "DATABASE_DIALECT": "", "SQL_DIALECT": "auto",
        "DATASOURCE_ID": datasource_id,
        "EXECUTION_MAX_ROWS": str(max_rows), "EXECUTION_TIMEOUT_SECONDS": str(timeout_seconds),
    })
    try:
        bootstrap_local(root, environment, prefix="connect", label="Forge connect", tables=selected)
        port = _free_port((previous or {}).get("port"))
        with _exit_on_termination(), _local_server(root, environment, port=port) as base_url:
            admin = {"X-API-Key": (root / "admin.key").read_text(encoding="utf-8")}
            mandate = _ensure_mandate(base_url, admin, previous, datasource_id=datasource_id,
                                      tables=selected, autonomous=autonomous, purpose=purpose, hours=hours)
            state = {
                "base_url": base_url, "port": int(base_url.rsplit(":", 1)[1]),
                "mandate_id": mandate["mandate_id"],
                "expires_at": mandate["delegated_mandate"]["expires_at"],
                "datasource": identity, "datasource_id": datasource_id,
                "tables": selected, "autonomous_tables": autonomous, "readonly": readonly,
                "agent_key_file": str(root / "agent.key"),
                "reviewer_key_file": str(root / "reviewer.key"),
                "admin_key_file": str(root / "admin.key"),
            }
            descriptor = os.open(root / STATE_FILE, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(descriptor, "w", encoding="utf-8") as file:
                file.write(json.dumps(state, indent=2) + "\n")
            yield {**state, "workdir": str(root)}
    except QuickstartError as exc:
        raise ConnectError(str(exc)) from exc


def _free_port(preferred: Any) -> int | None:
    """Reuse the previous port when it is free so MCP client configuration stays valid across restarts."""
    import socket

    if not isinstance(preferred, int):
        return None
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        try:
            probe.bind(("127.0.0.1", preferred))
        except OSError:
            return None
    return preferred
