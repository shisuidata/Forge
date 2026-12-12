"""Period summary of governed QueryRuns: what ran, what waited for a person, what was refused.

A read-only projection of the QueryRun and Mandate stores for one admin's workspace. It
returns no SQL text, question or result row and creates no state. Counts describe the
store as it reads now; Explain remains the place to verify one run's Evidence.
"""
from __future__ import annotations

import asyncio
from collections import Counter
from contextlib import closing
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
from typing import Any

from agent.contracts import validate_contract
from forge.governance import governance_db_path
from forge.query_runs import QueryRunError, _ensure_schema, _settle_time_decided_query_runs

_ATTENTION_LIMIT = 20
_LIMITATIONS = [
    "Counts are read from the QueryRun store as it is now; verify a single run with Explain.",
    "A passed run was authorized and read-only; that does not show its business meaning was right.",
    "Only requests that reached Forge are counted; access that bypassed Forge is not visible here.",
]


_REASONS = {
    "sql_safety": "not a single read-only query",
    "sql_parse": "SQL could not be parsed",
    "registry_acl": "table or column outside the authorized scope",
}


def _instant(value: datetime) -> str:
    if value.tzinfo is None:
        raise QueryRunError("Timezone required", status_code=422, code="audit_period_invalid")
    return value.astimezone(timezone.utc).isoformat()


def _requester(row: sqlite3.Row) -> str:
    try:
        return json.loads(row["principal_context"])["actor_principal"]["principal_id"]
    except (TypeError, ValueError, KeyError):
        return row["user_id"]


def _assurance(row: sqlite3.Row) -> dict[str, Any]:
    try:
        report = json.loads(row["assurance_report"])
    except (TypeError, ValueError):
        return {}
    return report if isinstance(report, dict) else {}


def _denial_reasons(row: sqlite3.Row) -> list[str]:
    failed = [gate.get("gate") for gate in _assurance(row).get("gates", [])
              if isinstance(gate, dict) and gate.get("status") == "failed" and gate.get("gate")]
    return failed or [row["error"] or "unspecified"]


def _read(actor, since: str, until: str) -> tuple[list[sqlite3.Row], sqlite3.Row]:
    scope = (actor.organization_id, actor.workspace_id)
    uri = Path(governance_db_path()).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as conn:
        conn.row_factory = sqlite3.Row
        runs = conn.execute(
            "SELECT query_run_id,status,execution_mode,principal_context,user_id,approver_user_id,row_count,"
            "truncated,error,assurance_report,created_at FROM query_runs "
            "WHERE enforce_schema_version=2 AND org_id=? AND workspace_id=? AND created_at>=? AND created_at<? "
            "ORDER BY created_at DESC, query_run_id DESC", (*scope, since, until)).fetchall()
        mandates = conn.execute(
            "SELECT COALESCE(SUM(issued_at>=? AND issued_at<?),0) issued,"
            "COALESCE(SUM(revoked_at IS NOT NULL AND revoked_at>=? AND revoked_at<?),0) revoked "
            "FROM issued_mandates WHERE org_id=? AND workspace_id=?", (since, until, since, until, *scope)).fetchone()
    return runs, mandates


async def governed_audit_summary(actor, *, since: datetime, until: datetime) -> dict[str, Any]:
    """Summarize the admin's workspace for ``since <= created_at < until``."""
    if actor.principal_type != "human" or actor.role != "admin":
        raise QueryRunError("Admin required", status_code=403, code="admin_principal_required")
    start, end = _instant(since), _instant(until)
    if start >= end:
        raise QueryRunError("Empty period", status_code=422, code="audit_period_invalid")
    await _ensure_schema()
    await _settle_time_decided_query_runs()  # a review that timed out must not count as still waiting
    runs, mandates = await asyncio.to_thread(_read, actor, start, end)

    totals = Counter()
    requesters: dict[str, Counter] = {}
    approvers, denials = Counter(), Counter()
    tables: dict[str, Counter] = {}
    attention: list[dict[str, Any]] = []
    for row in runs:
        status, requester = row["status"], _requester(row)
        person = requesters.setdefault(requester, Counter())
        person["query_runs"] += 1
        totals["query_runs"] += 1
        if status == "completed":
            mode = "executed_autonomous" if row["execution_mode"] == "autonomous" else "executed_after_review"
            totals[mode] += 1
            totals["rows_returned"] += row["row_count"] or 0
            totals["truncated_results"] += 1 if row["truncated"] else 0
            person["executed"] += 1
            for table in _assurance(row).get("referenced_tables", []):
                tables.setdefault(table, Counter())[mode] += 1
        elif status in {"ready", "review_required", "executing"}:
            totals["awaiting"] += 1
        elif status in {"denied", "failed", "expired", "cancelled"}:
            totals[status] += 1
        if status == "denied":
            person["denied"] += 1
            denials.update(_denial_reasons(row))
        if row["approver_user_id"]:
            approvers[row["approver_user_id"]] += 1
        if status in {"denied", "failed"} and len(attention) < _ATTENTION_LIMIT:
            reason = ", ".join(_denial_reasons(row)) if status == "denied" else (row["error"] or "unspecified")
            attention.append({"query_run_id": row["query_run_id"], "created_at": row["created_at"],
                              "status": status, "requester": requester, "reason": reason})

    summary = {
        "schema_version": 1, "status": "ok",
        "period": {"since": start, "until": end},
        "scope": {"organization_id": actor.organization_id, "workspace_id": actor.workspace_id},
        "totals": {key: totals[key] for key in (
            "query_runs", "executed_autonomous", "executed_after_review", "denied", "awaiting",
            "expired", "cancelled", "failed", "rows_returned", "truncated_results")},
        "requesters": [{"principal_id": name, "query_runs": c["query_runs"], "executed": c["executed"],
                        "denied": c["denied"]} for name, c in sorted(requesters.items())],
        "approvers": [{"principal_id": name, "approved": count} for name, count in sorted(approvers.items())],
        "denials": [{"reason": reason, "count": count} for reason, count in denials.most_common()],
        "tables": [{"table": name, "executed_autonomous": c["executed_autonomous"],
                    "executed_after_review": c["executed_after_review"]} for name, c in sorted(tables.items())],
        "mandates": {"issued": mandates["issued"], "revoked": mandates["revoked"]},
        "attention": attention,
        "limitations": _LIMITATIONS,
    }
    validate_contract("audit_summary_v1", summary)
    return summary


def render_markdown(summary: dict[str, Any]) -> str:
    """Render the summary for a person who was not in the agent session."""
    totals, period = summary["totals"], summary["period"]

    def table(headers: list[str], rows: list[list[Any]]) -> list[str]:
        if not rows:
            return ["(none)"]
        return ["| " + " | ".join(headers) + " |", "|" + "---|" * len(headers),
                *("| " + " | ".join(str(cell) for cell in row) + " |" for row in rows)]

    lines = [
        "# Forge audit summary", "",
        f"Workspace `{summary['scope']['workspace_id']}`, {period['since']} to {period['until']} (UTC).", "",
        f"- Queries requested: **{totals['query_runs']}**",
        f"- Ran without review (autonomous tables): **{totals['executed_autonomous']}**",
        f"- Ran after a person approved: **{totals['executed_after_review']}**",
        f"- Refused by Forge: **{totals['denied']}**",
        f"- Still waiting (ready, in review or executing): **{totals['awaiting']}**",
        f"- Review expired: {totals['expired']} · cancelled: {totals['cancelled']} · failed in the database: {totals['failed']}",
        f"- Rows returned to agents: {totals['rows_returned']} ({totals['truncated_results']} result(s) cut at the row cap)",
        f"- Mandates issued: {summary['mandates']['issued']} · revoked: {summary['mandates']['revoked']}",
        "", "## Why queries were refused", "",
        *table(["Reason", "Failed check", "Count"],
               [[_REASONS.get(item["reason"], "-"), f"`{item['reason']}`", item["count"]] for item in summary["denials"]]),
        "", "## Who asked", "",
        *table(["Requester", "Requested", "Ran", "Refused"],
               [[r["principal_id"], r["query_runs"], r["executed"], r["denied"]] for r in summary["requesters"]]),
        "", "## Who approved", "",
        *table(["Reviewer", "Approved"], [[a["principal_id"], a["approved"]] for a in summary["approvers"]]),
        "", "## Tables read", "",
        *table(["Table", "Without review", "After review"],
               [[t["table"], t["executed_autonomous"], t["executed_after_review"]] for t in summary["tables"]]),
        "", "## Refused or failed runs (most recent first)", "",
        *table(["QueryRun", "When", "Status", "Requester", "Reason"],
               [[f"`{a['query_run_id']}`", a["created_at"], a["status"], a["requester"], a["reason"]]
                for a in summary["attention"]]),
        "", "## What this does not show", "",
        *(f"- {item}" for item in summary["limitations"]), "",
    ]
    return "\n".join(lines)
