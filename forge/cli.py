"""
Forge 命令行入口。

子命令：
    forge evaluate <file.json>  通过公共 API 评测 Direct SQL 或 Forge JSON 候选
    forge enforce <file.json>   创建受 Policy/Approval 约束的公开 QueryRun
    forge explain <query_run_id> 读取受治理 QueryRun 的证据、血缘和限制
    forge compile <file.json>   将 Forge JSON 文件编译为 SQL 并打印到 stdout
    forge compile -             从 stdin 读取 Forge JSON 并编译
    forge sync                  连接数据库，将表结构同步到 schema.registry.json
    forge sync --db <url>       用指定的数据库 URL 覆盖 config 中的 DATABASE_URL
    forge sync --out <path>     将结构层写入指定 schema.registry.json 路径
    forge sync-staging          将 .forge/staging/ 中的歧义确认记录合并入 disambiguations.registry.yaml
    forge doctor                检查当前配置是否满足生产交付条件
    forge poc init <dir>        初始化客户 PoC 工作目录
    forge poc validate <dir>    检查客户 PoC 工作目录
    forge poc report <dir>      汇总客户 PoC 交付报告
    forge config                查看当前配置
    forge config <key> <value>  修改 forge.yaml 中的配置项

典型用法：
    # 编译 JSON 文件
    forge compile query.json

    # 管道调用（配合 LLM 生成的 JSON）
    echo '{"scan":"orders","select":["orders.id"]}' | forge compile -

    # 同步数据库 schema（使用 .env 中的 DATABASE_URL）
    forge sync

    # 指定数据库 URL
    forge sync --db postgresql://user:pass@localhost:5432/mydb

    # 指定输出路径（生产部署初始化 Registry 时常用）
    forge sync --db "$DATABASE_URL" --out registry/data/schema.registry.json

    # 将用户对话中积累的歧义确认记录合并入语义库
    forge sync-staging

    # 检查生产交付 readiness
    forge doctor

    # 查看当前配置
    forge config

    # 修改配置项
    forge config llm.model gpt-4o
    forge config database.url postgresql://user:pass@host/db
    forge config database.dialect postgresql
    forge config feedback.enabled false
"""

import argparse
import json
import os
import sqlite3
import secrets
import sys
import time
from pathlib import Path
from urllib.parse import quote

from .compiler import compile_query


def _api_headers(args: argparse.Namespace, *, json_content: bool = False) -> dict[str, str]:
    headers = {"Accept": "application/json"}
    if json_content:
        headers["Content-Type"] = "application/json"
    key = os.environ.get(args.api_key_env, "")
    if key:
        headers["X-API-Key"] = key
    elif args.api_key_env != "FORGE_API_KEY":
        print(f"API key environment variable is empty: {args.api_key_env}", file=sys.stderr)
        raise SystemExit(2)
    return headers

def _read_json_input(path: str) -> dict:
    try:
        if path == "-":
            payload = json.load(sys.stdin)
        else:
            with open(path, encoding="utf-8") as source:
                payload = json.load(source)
    except (OSError, json.JSONDecodeError) as exc:
        print(f"Unable to read evaluation request: {exc}", file=sys.stderr)
        raise SystemExit(2) from exc
    if not isinstance(payload, dict):
        print("Evaluation request must be a JSON object", file=sys.stderr)
        raise SystemExit(2)
    return payload


def _cmd_evaluate(args: argparse.Namespace) -> None:
    import httpx

    headers = {"Accept": "application/json", "Content-Type": "application/json"}
    if args.api_key:
        headers["X-API-Key"] = args.api_key
    base_url = args.url.rstrip("/")

    payload: dict | None = None
    if args.run_id:
        if (
            args.input
            or args.baseline_run
            or args.max_new_failures
            or args.max_pass_rate_drop
        ):
            print(
                "--run-id cannot be combined with input or regression options",
                file=sys.stderr,
            )
            raise SystemExit(2)
        endpoint = f"{base_url}/api/v1/evaluation-runs/{args.run_id}"
    elif args.suite or args.suite_revision:
        if args.suite and not args.input:
            print("--suite requires an evaluation suite JSON path", file=sys.stderr)
            raise SystemExit(2)
        if args.suite_revision and args.input:
            print("input path cannot be combined with --suite-revision", file=sys.stderr)
            raise SystemExit(2)
        payload = {
            "schema_version": 1,
            "suite": _read_json_input(args.input) if args.suite else None,
            "suite_revision": args.suite_revision,
            "baseline_run_id": args.baseline_run,
            "regression_gate": {
                "max_new_failures": args.max_new_failures,
                "max_pass_rate_drop": args.max_pass_rate_drop,
            },
        }
        endpoint = f"{base_url}/api/v1/evaluation-runs"
    else:
        if not args.input:
            print("evaluate requires an input path", file=sys.stderr)
            raise SystemExit(2)
        if args.baseline_run or args.max_new_failures or args.max_pass_rate_drop:
            print("regression options require --suite or --suite-revision", file=sys.stderr)
            raise SystemExit(2)
        payload = _read_json_input(args.input)
        endpoint = f"{base_url}/api/v1/evaluate"

    try:
        if payload is None:
            response = httpx.get(endpoint, headers=headers, timeout=args.timeout)
        else:
            response = httpx.post(
                endpoint, json=payload, headers=headers, timeout=args.timeout
            )
        body = response.json()
    except (httpx.HTTPError, ValueError) as exc:
        print(f"Evaluate request failed: {exc}", file=sys.stderr)
        raise SystemExit(2) from exc

    if not isinstance(body, dict):
        print("Evaluate response must be a JSON object", file=sys.stderr)
        raise SystemExit(2)

    output = json.dumps(body, ensure_ascii=False, indent=2)
    if response.is_error:
        print(output, file=sys.stderr)
        raise SystemExit(1)
    print(output)
    if body.get("status") == "completed":
        aggregate_failed = body.get("aggregate", {}).get("failed_cases", 0) > 0
        regression_failed = (
            body.get("regression", {}).get("release_gate") == "failed"
        )
        if aggregate_failed or regression_failed:
            raise SystemExit(1)
    elif body.get("status") != "passed":
        raise SystemExit(1)


def _cmd_enforce(args: argparse.Namespace) -> None:
    import httpx

    headers = _api_headers(args, json_content=True)
    base_url = args.url.rstrip("/")
    run_id = args.run_id or args.execute or args.approve
    run_url = f"{base_url}/api/v2/enforce/query-runs/{quote(run_id, safe='')}" if run_id else ""
    if args.input and args.input_path:
        print("specify input once, either positionally or with --input", file=sys.stderr)
        raise SystemExit(2)
    input_path = args.input_path or args.input
    if args.run_id:
        if input_path or args.idempotency_key:
            print("--run-id cannot be combined with input or --idempotency-key", file=sys.stderr)
            raise SystemExit(2)
        endpoint, payload = run_url, None
    else:
        if not input_path or not args.idempotency_key:
            print("enforce create/execute/approve requires input and --idempotency-key", file=sys.stderr)
            raise SystemExit(2)
        endpoint = (f"{run_url}/{'execute' if args.execute else 'approve'}"
                    if run_id else f"{base_url}/api/v2/enforce/query-runs")
        payload = _read_json_input(input_path)
        if run_id and (set(payload) != {"schema_version", "sql_hash", "assurance_report_hash", "enforcement_context_hash"}
                       or payload.get("schema_version") != 2):
            print("action input must contain schema_version=2 and exactly the three hashes", file=sys.stderr)
            raise SystemExit(2)
        headers["Idempotency-Key"] = args.idempotency_key

    deadline = time.monotonic() + args.timeout
    try:
        response = (httpx.get(endpoint, headers=headers, timeout=args.timeout) if payload is None
                    else httpx.post(endpoint, json=payload, headers=headers, timeout=args.timeout))
        body = response.json()
        if not isinstance(body, dict):
            raise ValueError("Enforce response must be a JSON object")
        if run_id and not args.run_id and response.status_code == 202 and not response.is_error:
            while body.get("status") not in {"completed", "failed", "cancelled", "expired", "denied"}:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    print(f"query_run_id={run_id}: result unknown; read this run to check status", file=sys.stderr)
                    raise SystemExit(2)
                time.sleep(min(0.5, remaining))
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    print(f"query_run_id={run_id}: result unknown; read this run to check status", file=sys.stderr)
                    raise SystemExit(2)
                response = httpx.get(run_url, headers=headers, timeout=remaining)
                body = response.json()
                if not isinstance(body, dict):
                    raise ValueError("Enforce response must be a JSON object")
                if response.is_error:
                    break
    except (httpx.HTTPError, ValueError) as exc:
        if run_id and not args.run_id:
            print(f"query_run_id={run_id}: result unknown; read this run to check status ({exc})", file=sys.stderr)
        else:
            print(f"Enforce request failed: {exc}", file=sys.stderr)
        raise SystemExit(2) from exc
    output = json.dumps(body, ensure_ascii=False, indent=2)
    if response.is_error or body.get("status") == "error":
        print(output, file=sys.stderr)
        raise SystemExit(1)
    print(output)
    if body.get("status") in {"denied", "failed", "cancelled", "expired"}:
        raise SystemExit(1)


def _cmd_explain(args: argparse.Namespace) -> None:
    import httpx

    headers = _api_headers(args)
    endpoint = f"{args.url.rstrip('/')}/api/v2/explain/query-runs/{quote(args.query_run_id, safe='')}"
    try:
        response = httpx.get(endpoint, headers=headers, timeout=args.timeout)
        body = response.json()
    except (httpx.HTTPError, ValueError) as exc:
        print(f"Explain request failed: {exc}", file=sys.stderr)
        raise SystemExit(2) from exc
    if not isinstance(body, dict):
        print("Explain response must be a JSON object", file=sys.stderr)
        raise SystemExit(2)
    output = json.dumps(body, ensure_ascii=False, indent=2)
    if response.is_error or body.get("status") == "error":
        print(output, file=sys.stderr)
        raise SystemExit(1)
    print(output)


def _cmd_review(args: argparse.Namespace) -> None:
    """Human approval in a terminal: show the exact SQL and scope, then approve it once."""
    import httpx

    if args.demo or args.connect:
        from .connect import connect_state, default_connect_dir
        from .mcp_server import default_demo_dir, demo_state

        read_state, default_dir = (demo_state, default_demo_dir) if args.demo else (connect_state, default_connect_dir)
        try:
            state = read_state(Path(args.workdir).expanduser() if args.workdir else default_dir())
            key = Path(state["reviewer_key_file"]).read_text(encoding="utf-8").strip()
        except (RuntimeError, OSError) as exc:
            print(exc, file=sys.stderr)
            raise SystemExit(2) from exc
        base_url = state["base_url"]
    else:
        base_url, key = args.url.rstrip("/"), os.environ.get(args.api_key_env, "")
        if not key:
            print(f"Set {args.api_key_env} to the reviewer's credential", file=sys.stderr)
            raise SystemExit(2)
    headers = {"X-API-Key": key, "Accept": "application/json"}
    run_url = f"{base_url}/api/v2/enforce/query-runs/{quote(args.query_run_id, safe='')}"

    def read(response: httpx.Response) -> dict:
        body = response.json()
        if response.is_error or not isinstance(body, dict) or body.get("status") == "error":
            print(json.dumps(body, ensure_ascii=False, indent=2), file=sys.stderr)
            raise SystemExit(1)
        return body

    try:
        run = read(httpx.get(run_url, headers=headers, timeout=args.timeout))
        if run["status"] != "review_required":
            print(f"{args.query_run_id} is {run['status']}; there is nothing to approve.", file=sys.stderr)
            raise SystemExit(1)
        context = run["context"]
        tables = [item["resource_id"] for item in context["resource_scope"] if item["resource_type"] == "table"]
        print(f"QueryRun:   {run['query_run_id']}  (task {run['task_run_id']})")
        print(f"Requested:  {context['principal_context']['actor_principal']['principal_id']}")
        print(f"Purpose:    {context['purpose']}")
        print(f"Scope:      {', '.join(tables)}")
        print(f"Expires:    {run['review']['expires_at']}")
        print(f"\n{run['review']['sql']}\n")
        if not sys.stdin.isatty():
            print("forge review needs an interactive terminal. For scripted approval submit the reviewed hashes "
                  "with `forge enforce --approve`.", file=sys.stderr)
            raise SystemExit(2)
        if input("Approve this SQL for one read-only execution? [y/N] ").strip().lower() not in {"y", "yes"}:
            print("Not approved; nothing was executed.")
            raise SystemExit(1)
        action = {"schema_version": 2, **{field: run["review"][field] for field in (
            "sql_hash", "assurance_report_hash", "enforcement_context_hash")}}
        run = read(httpx.post(f"{run_url}/approve", json=action, timeout=args.timeout,
                              headers={**headers, "Idempotency-Key": "review-" + args.query_run_id}))
        deadline = time.monotonic() + args.timeout
        while run["status"] not in {"completed", "failed", "cancelled", "expired", "denied"}:
            if time.monotonic() >= deadline:
                print(f"{args.query_run_id}: approved; result not known yet. Read it with "
                      f"`forge enforce --run-id {args.query_run_id}`.", file=sys.stderr)
                raise SystemExit(2)
            time.sleep(0.3)
            run = read(httpx.get(run_url, headers=headers, timeout=args.timeout))
    except (httpx.HTTPError, ValueError) as exc:
        print(f"Review request failed: {exc}", file=sys.stderr)
        raise SystemExit(2) from exc
    result = run.get("result") or {}
    print(f"{args.query_run_id}: {run['status']}" + (f", {result['row_count']} row(s)" if result else ""))
    if run["status"] != "completed":
        raise SystemExit(1)


def _cmd_audit(args: argparse.Namespace) -> None:
    """Print what agents asked for, what ran, who approved and what was refused over a period."""
    import httpx
    from datetime import datetime, timedelta, timezone

    from .audit_summary import render_markdown

    if args.connect:
        from .connect import connect_state, default_connect_dir

        try:
            state = connect_state(Path(args.workdir).expanduser() if args.workdir else default_connect_dir())
            key = Path(state["admin_key_file"]).read_text(encoding="utf-8").strip()
        except (RuntimeError, OSError) as exc:
            print(exc, file=sys.stderr)
            raise SystemExit(2) from exc
        base_url = state["base_url"]
    else:
        base_url, key = args.url.rstrip("/"), os.environ.get(args.api_key_env, "")
        if not key:
            print(f"Set {args.api_key_env} to an admin credential", file=sys.stderr)
            raise SystemExit(2)
    until = datetime.now(timezone.utc)
    since = until - timedelta(days=args.days)
    try:
        response = httpx.get(f"{base_url}/api/v2/audit/summary", timeout=args.timeout,
                             params={"since": since.isoformat(), "until": until.isoformat()},
                             headers={"X-API-Key": key, "Accept": "application/json"})
        body = response.json()
    except (httpx.HTTPError, ValueError) as exc:
        print(f"Audit request failed: {type(exc).__name__}. Is the Forge server running?", file=sys.stderr)
        raise SystemExit(2) from exc
    if response.is_error or not isinstance(body, dict) or body.get("status") != "ok":
        print(json.dumps(body, ensure_ascii=False, indent=2), file=sys.stderr)
        raise SystemExit(1)
    output = json.dumps(body, ensure_ascii=False, indent=2) if args.json_output else render_markdown(body)
    if args.out:
        Path(args.out).write_text(output + "\n", encoding="utf-8")
        print(f"Audit summary written to {args.out}")
    else:
        print(output)


def _cmd_connect(args: argparse.Namespace) -> None:
    """Serve the caller's own database through a local governed runtime until interrupted."""
    import threading

    from .connect import ConnectError, connected_runtime, default_connect_dir

    database_url = args.db or os.environ.get(args.db_env, "")
    if not database_url:
        print(f"Set {args.db_env} to the database URL of a read-only role, or pass --db.", file=sys.stderr)
        raise SystemExit(2)

    def names(value: str | None) -> list[str]:
        return [item.strip() for item in (value or "").split(",") if item.strip()]

    workdir = Path(args.workdir) if args.workdir else default_connect_dir()
    suffix = f" --workdir {workdir}" if args.workdir else ""
    try:
        with connected_runtime(
            database_url=database_url, workdir=workdir, tables=names(args.tables) or None,
            autonomous=names(args.autonomous), assume_readonly=args.assume_readonly,
            hours=args.hours, max_rows=args.max_rows, timeout_seconds=args.timeout,
        ) as runtime:
            review_only = [name for name in runtime["tables"] if name not in runtime["autonomous_tables"]]
            print(f"\nForge is governing {runtime['datasource_id']} at {runtime['base_url']}")
            print(f"  Runs without review: {', '.join(runtime['autonomous_tables']) or '(none)'}")
            print(f"  Needs your review:   {', '.join(review_only) or '(none)'}")
            print(f"  Mandate {runtime['mandate_id']} expires {runtime['expires_at']}; "
                  "run forge connect again to renew it.")
            print("\nConnect an MCP client (no credential goes into its configuration):")
            print(f"  claude mcp add forge -- forge mcp --connect{suffix}")
            print(f"Approve a waiting query:  forge review --connect{suffix} <query_run_id>")
            print(f"Summarize what happened:  forge audit --connect{suffix}")
            print(f"Audit trail:              {runtime['base_url']}/admin/dashboard "
                  f"(log in with the key in {runtime['admin_key_file']})")
            print("\nThe database role is the final boundary. The admin and reviewer keys are files on this "
                  "machine; keep them from the agent when approval must stay with a person.")
            print("Press Ctrl-C to stop.", flush=True)
            threading.Event().wait()
    except KeyboardInterrupt:
        print("\nForge connect stopped; the audit trail stays in " + str(workdir))
    except ConnectError as exc:
        print(f"forge connect: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc


def _cmd_governance_mandate(args: argparse.Namespace) -> None:
    import httpx

    base_url = args.url.rstrip("/") + "/api/v2/governance/mandates"
    headers = _api_headers(args, json_content=True)
    command = args.mandate_command
    if command == "issue":
        endpoint, payload = base_url, _read_json_input(args.input)
    else:
        endpoint = f"{base_url}/{quote(args.id, safe='')}"
        payload = None if command == "get" else {"expected_state_revision": args.revision, "reason": args.reason}
        if command == "revoke":
            endpoint += "/revoke"
    if command == "issue":
        if not args.idempotency_key:
            print("mandate issue requires --idempotency-key", file=sys.stderr)
            raise SystemExit(2)
        headers["Idempotency-Key"] = args.idempotency_key
    try:
        response = (httpx.get(endpoint, headers=headers, timeout=args.timeout) if payload is None
                    else httpx.post(endpoint, json=payload, headers=headers, timeout=args.timeout))
        body = response.json()
    except (httpx.HTTPError, ValueError) as exc:
        print(f"Mandate request failed: {exc}", file=sys.stderr)
        raise SystemExit(2) from exc
    if not isinstance(body, dict):
        print("Mandate response must be a JSON object", file=sys.stderr)
        raise SystemExit(2)
    print(json.dumps(body, ensure_ascii=False, indent=2), file=sys.stderr if response.is_error else sys.stdout)
    if response.is_error:
        raise SystemExit(1)



def _cmd_quickstart(args: argparse.Namespace) -> None:
    from .quickstart import QuickstartError, run_quickstart

    if args.serve and args.json_output:
        print("--serve cannot be combined with --json", file=sys.stderr)
        raise SystemExit(2)
    if args.json_output and not args.yes:
        print(
            json.dumps(
                {
                    "status": "failed",
                    "error": "--json requires --yes because approval is interactive",
                }
            )
        )
        raise SystemExit(2)

    def present(summary: dict) -> None:
        print("\nPublic Golden Path passed")
        print(f"QueryRun: {summary['query_run_id']}")
        print(f"Evidence integrity: {summary['explain']['integrity']}")
        failure = summary["fail_closed"]["failure"]
        print(f"Fail-closed proof: {failure['stage']}/{failure['code']}")
        print(f"Receipt checksum: {summary['run_receipt']['receipt_hash']}")
        print(
            "Report an independent run: "
            "https://github.com/shisuidata/Forge/issues/new?template=quickstart-adoption.yml"
        )
        if summary.get("workdir"):
            print(f"Artifacts: {summary['workdir']}")

    def hold_dashboard(summary: dict, base_url: str) -> None:
        present(summary)
        print(f"Dashboard: {base_url}/admin/dashboard")
        files = summary.get("credential_files") or {}
        for role in ("admin", "reviewer"):
            if files.get(role):
                print(f"{role} login API key file (0600): {files[role]}")
        print(f"Login: {base_url}/login — use the admin key in the local file; no key is printed.")
        try:
            input("Press Enter to stop the isolated demo server. ")
        except EOFError:
            return

    progress = (lambda _message: None) if args.json_output else print
    try:
        summary = run_quickstart(
            workdir=Path(args.workdir) if args.workdir else None,
            auto_approve=args.yes,
            progress=progress,
            agent_mode=args.agent,
            hold_open=hold_dashboard if args.serve else None,
        )
    except KeyboardInterrupt:
        print("\nQuickstart server stopped.")
        return
    except (QuickstartError, OSError) as exc:
        if args.json_output:
            print(json.dumps({"status": "failed", "error": str(exc)}, ensure_ascii=False))
        else:
            print(f"Quickstart failed: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc

    if args.json_output:
        print(json.dumps(summary, ensure_ascii=False, indent=2))
    elif not args.serve:
        present(summary)


def _cmd_config(args: argparse.Namespace) -> None:
    """查看或修改配置。"""
    from pathlib import Path
    yaml_path = Path(__file__).parent.parent / "forge.yaml"

    if not args.key:
        # 无参数：展示当前配置
        from config import cfg

        def _mask(s: str) -> str:
            if not s or len(s) < 8:
                return s or "(未设置)"
            return s[:4] + "****" + s[-4:]

        print("Forge 当前配置")
        print("=" * 50)
        print()
        print("大模型 (LLM)")
        print(f"  provider:     {cfg.LLM_PROVIDER}")
        print(f"  model:        {cfg.LLM_MODEL}")
        print(f"  base_url:     {cfg.LLM_BASE_URL or '(默认)'}")
        print(f"  api_key:      {_mask(cfg.LLM_API_KEY)}")
        print()
        print("向量模型 (Embedding)")
        print(f"  base_url:     {cfg.EMBED_BASE_URL}")
        print(f"  model:        {cfg.EMBED_MODEL}")
        print(f"  api_key:      {_mask(cfg.EMBED_API_KEY)}")
        print(f"  top_k:        {cfg.RETRIEVAL_TOP_K}")
        print()
        print("数据库")
        print(f"  url:          {cfg.DATABASE_URL or '(未设置)'}")
        print(f"  dialect:      {cfg.SQL_DIALECT}")
        print()
        print("Registry")
        print(f"  schema:       {cfg.REGISTRY_PATH}")
        print(f"  metrics:      {cfg.METRICS_PATH}")
        print(f"  disambig:     {cfg.DISAMBIGUATIONS_PATH}")
        print()
        print("反馈机制")
        print(f"  enabled:      {cfg.FEEDBACK_ENABLED}")
        print()
        print("飞书 Bot")
        print(f"  app_id:       {cfg.FEISHU_APP_ID or '(未设置)'}")
        print()
        print(f"配置文件: {yaml_path}")
        print(f"环境变量: .env（优先级高于 forge.yaml）")
        return

    # 有参数：修改配置
    key = args.key
    value = args.value
    if value is None:
        # 单参数：只查看某个 key
        try:
            import yaml
            cfg_data = yaml.safe_load(yaml_path.read_text()) if yaml_path.exists() else {}
            keys = key.split(".")
            node = cfg_data
            for k in keys:
                if isinstance(node, dict):
                    node = node.get(k, "(未设置)")
                else:
                    node = "(未设置)"
                    break
            print(f"{key} = {node}")
        except Exception as exc:
            print(f"读取失败: {exc}", file=sys.stderr)
        return

    # key + value：写入 forge.yaml
    try:
        import yaml
        cfg_data = yaml.safe_load(yaml_path.read_text()) if yaml_path.exists() else {}
        keys = key.split(".")
        node = cfg_data
        for k in keys[:-1]:
            node = node.setdefault(k, {})
        node[keys[-1]] = value
        yaml_path.write_text(
            yaml.dump(cfg_data, allow_unicode=True, sort_keys=False, default_flow_style=False)
        )
        print(f"✓ {key} = {value}")
        print(f"  已写入 {yaml_path}")

        # 特殊处理：修改数据库连接后提示同步
        if key == "database.url":
            print()
            print("  提示：运行 forge sync 将新数据库的表结构同步到 Registry")
    except Exception as exc:
        print(f"写入失败: {exc}", file=sys.stderr)
        sys.exit(1)


def _print_doctor(payload: dict) -> None:
    print(f"Forge readiness ({payload['profile']}): {payload['status']}")
    print("=" * 50)
    for check in payload["checks"]:
        mark = {"ok": "OK", "warn": "WARN", "fail": "FAIL"}.get(check["status"], check["status"])
        print(f"[{mark:<4}] {check['name']}: {check['message']}")


def _cmd_poc(args: argparse.Namespace) -> None:
    from . import poc

    target = Path(args.directory)
    if args.poc_command == "init":
        result = poc.init_workspace(target)
    elif args.poc_command == "validate":
        result = poc.validate_workspace(target)
    elif args.poc_command == "report":
        result = poc.write_report(target, Path(args.out) if args.out else None)
    else:
        raise ValueError(f"unknown poc command: {args.poc_command}")

    if args.json_output:
        print(json.dumps(result, ensure_ascii=False, indent=2))
    elif args.poc_command == "validate":
        print(f"PoC workspace: {result['status']} ({result['path']})")
        for issue in result["issues"]:
            print(f"[{issue['level']}] {issue['path']}: {issue['message']}")
    else:
        print(result.get("message") or f"PoC {args.poc_command}: {result['status']}")
        print(result["path"])

    if result.get("status") == "fail" or result.get("ok") is False:
        sys.exit(1)


def _cmd_benchmark(args: argparse.Namespace) -> None:
    from . import bird_benchmark as bird

    try:
        if args.benchmark_command == "quality":
            from .benchmark_quality import summarize_quality
            data = _read_json_input(args.input)
            result = summarize_quality(data["records"], label_basis=data["label_basis"])
        elif args.bird_command == "freeze":
            if args.history and not args.previous_run:
                raise ValueError("--history requires --previous-run")
            repeat = bird.repeat_history(_read_json_input(args.previous_run),
                                         [_read_json_input(path) for path in args.history or []],
                                         provider=args.provider, model=args.model) if args.previous_run else None
            result = bird.freeze(cohort=args.cohort, provider=args.provider, model=args.model,
                                 case_ids=args.case_ids, seed=args.seed, size=args.size, variable=args.variable,
                                 repeat=repeat, gold_policy=args.gold_policy,
                                 date_context=args.date_context, date_max_rows=args.date_max_rows,
                                 grain_context=args.grain_context, value_context=args.value_context,
                                 value_field=args.value_field, value_max_values=args.value_max_values,
                                 forge_prompt_revision=args.forge_prompt_revision, schema_descriptions=args.schema_descriptions)
            bird.persist(result["manifest"])
        elif args.bird_command == "preflight":
            protocol = _read_json_input(args.input)
            manifest = bird.unwrap(protocol)
            checked = bird.preflight(provider=manifest["model"]["provider"], model=manifest["model"]["model"],
                                     case_ids=manifest["case_ids"], confirm_model_calls=manifest["generation"]["max_model_calls"],
                                     protocol_manifest=manifest)
            result = {"ready": True, "protocol_revision": checked["protocol_revision"],
                      "case_ids": checked["case_ids"], "gold_readiness": checked["gold_readiness"],
                      "schema_descriptions": checked["schema_descriptions"],
                      "maximum_model_calls": checked["generation"]["max_model_calls"], "model_calls": 0}
        elif args.bird_command == "validate":
            frozen = bird.validate(_read_json_input(args.input))
            result = {"valid": True, "protocol_revision": frozen["protocol_revision"],
                      "schema_descriptions": frozen["schema_descriptions"],
                      "case_ids": frozen["case_ids"], "model_calls": 0}
        elif args.bird_command == "replay":
            protocol = _read_json_input(args.protocol) if args.protocol else None
            result = bird.replay(_read_json_input(args.input), protocol, diagnostic=args.diagnostic)
        elif args.bird_command == "compare":
            result = bird.compare(_read_json_input(args.left), _read_json_input(args.right))
        else:
            from .benchmark_metadata import audit_metadata
            result = audit_metadata(Path(args.dataset_root) if args.dataset_root else bird.hard._BIRD_RUNTIME,
                                    max_rows=args.max_rows)
        text = json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False)
        if getattr(args, "out", None):
            # Never silently replace a frozen input or historical replay artifact.
            with Path(args.out).open("x", encoding="utf-8") as stream:
                stream.write(text + "\n")
        else:
            print(text)
        if result.get("comparable") is False or result.get("complete") is False:
            raise SystemExit(1)
    except (ValueError, OSError, RuntimeError, KeyError, TypeError) as exc:
        print(json.dumps({"error": str(exc), "comparable": False}, ensure_ascii=False), file=sys.stderr)
        raise SystemExit(2) from exc


def main() -> None:
    """CLI 入口函数，由 pyproject.toml 的 [project.scripts] 注册为 forge 命令。"""
    parser = argparse.ArgumentParser(prog="forge", description="Forge DSL compiler & config")
    subparsers = parser.add_subparsers(dest="command", required=True)
    governance = subparsers.add_parser("governance", help="Explicit offline governance operations")
    governance_sub = governance.add_subparsers(dest="governance_command", required=True)
    migration = governance_sub.add_parser("migrate", help="Reconcile legacy memory SQLite into QueryRun governance")
    migration.add_argument("--source-memory-db", required=True)
    migration.add_argument("--identity-manifest", required=True)
    migration_mode = migration.add_mutually_exclusive_group(required=True)
    migration_mode.add_argument("--dry-run", action="store_true")
    migration_mode.add_argument("--apply", action="store_true")
    boot = governance_sub.add_parser("bootstrap", help="Initialize an empty governance store from an explicit manifest")
    boot.add_argument("--input", required=True)
    channel = governance_sub.add_parser("channel", help="Explicitly bind or revoke a verified channel identity")
    channel_sub = channel.add_subparsers(dest="channel_command", required=True)
    channel_bind = channel_sub.add_parser("bind")
    channel_bind.add_argument("--channel", choices=("feishu", "dingtalk"), required=True)
    channel_bind.add_argument("--external-user-id", required=True)
    channel_bind.add_argument("--principal", required=True)
    channel_revoke = channel_sub.add_parser("revoke")
    channel_revoke.add_argument("--channel", choices=("feishu", "dingtalk"), required=True)
    channel_revoke.add_argument("--external-user-id", required=True)
    credential = governance_sub.add_parser("credential", help="Manage database-backed principal credentials")
    credential_sub = credential.add_subparsers(dest="credential_command", required=True)
    credential_create = credential_sub.add_parser("create")
    credential_create.add_argument("--principal", required=True)
    credential_create.add_argument("--kind", choices=("api_key", "pi_service"), required=True)
    credential_create.add_argument("--out", required=True)
    credential_bind = credential_sub.add_parser("bind")
    credential_bind.add_argument("--principal", required=True)
    credential_bind.add_argument("--kind", choices=("api_key", "pi_service"), required=True)
    credential_bind.add_argument("--key-env", required=True)
    credential_revoke = credential_sub.add_parser("revoke")
    credential_revoke.add_argument("--id", required=True)
    mandate = governance_sub.add_parser("mandate", help="Issue, read, or revoke a governed mandate")
    mandate_sub = mandate.add_subparsers(dest="mandate_command", required=True)
    mandate_issue = mandate_sub.add_parser("issue", allow_abbrev=False)
    mandate_issue.add_argument("--input", required=True, help="Mandate issue JSON path or - for stdin")
    mandate_get = mandate_sub.add_parser("get", allow_abbrev=False)
    mandate_get.add_argument("--id", required=True)
    mandate_revoke = mandate_sub.add_parser("revoke", allow_abbrev=False)
    mandate_revoke.add_argument("--id", required=True)
    mandate_revoke.add_argument("--revision", type=int, required=True)
    mandate_revoke.add_argument("--reason", required=True)
    for command in (mandate_issue, mandate_get, mandate_revoke):
        command.add_argument("--url", default=os.environ.get("FORGE_BASE_URL", "http://127.0.0.1:8000"))
        command.add_argument("--api-key-env", default="FORGE_API_KEY", help="Environment variable containing the API key")
        command.add_argument("--timeout", type=float, default=30.0)
    mandate_issue.add_argument("--idempotency-key", required=True)

    # ── compile 子命令 ────────────────────────────────────────────────────────
    compile_parser = subparsers.add_parser("compile", help="Compile Forge JSON to SQL")
    compile_parser.add_argument(
        "input",
        help="Forge JSON 文件路径，或 - 表示从 stdin 读取",
    )

    # ── evaluate subcommand ───────────────────────────────────────────────────
    evaluate_parser = subparsers.add_parser(
        "evaluate",
        help="Evaluate an external Direct SQL or Forge JSON candidate",
    )
    evaluate_parser.add_argument(
        "input",
        nargs="?",
        help="Evaluate request JSON path, or - to read from stdin",
    )
    evaluate_mode = evaluate_parser.add_mutually_exclusive_group()
    evaluate_mode.add_argument(
        "--suite",
        action="store_true",
        help="Treat input as an evaluation-suite-v1 manifest and persist the run",
    )
    evaluate_mode.add_argument(
        "--suite-revision",
        help="Replay a previously persisted suite revision",
    )
    evaluate_mode.add_argument(
        "--run-id",
        help="Export a persisted evaluation run manifest",
    )
    evaluate_parser.add_argument(
        "--baseline-run",
        help="Compare a suite run against this persisted run",
    )
    evaluate_parser.add_argument(
        "--max-new-failures",
        type=int,
        default=0,
        help="Regression gate allowance (default: 0)",
    )
    evaluate_parser.add_argument(
        "--max-pass-rate-drop",
        type=float,
        default=0.0,
        help="Regression gate pass-rate drop allowance from 0 to 1 (default: 0)",
    )
    evaluate_parser.add_argument(
        "--url",
        default=os.environ.get("FORGE_BASE_URL", "http://127.0.0.1:8000"),
        help="Forge server base URL (default: FORGE_BASE_URL or http://127.0.0.1:8000)",
    )
    evaluate_parser.add_argument(
        "--api-key",
        default=os.environ.get("FORGE_API_KEY", ""),
        help="Forge API key (prefer FORGE_API_KEY to avoid shell history)",
    )
    evaluate_parser.add_argument(
        "--timeout",
        type=float,
        default=30.0,
        help="HTTP timeout in seconds (default: 30)",
    )
    # ── enforce subcommand ────────────────────────────────────────────────────
    enforce_parser = subparsers.add_parser("enforce", help="Prepare or execute a governed QueryRun", allow_abbrev=False)
    enforce_parser.add_argument("input", nargs="?", help="Request or action JSON path, or - for stdin")
    enforce_parser.add_argument("--input", dest="input_path", help="Request or action JSON path, or - for stdin")
    enforce_mode = enforce_parser.add_mutually_exclusive_group()
    enforce_mode.add_argument("--run-id", help="Read a governed QueryRun")
    enforce_mode.add_argument("--execute", metavar="QUERY_RUN_ID", help="Execute an autonomous QueryRun")
    enforce_mode.add_argument("--approve", metavar="QUERY_RUN_ID", help="Approve a reviewed QueryRun")
    enforce_parser.add_argument("--idempotency-key", default="", help="Required for create and actions")
    enforce_parser.add_argument("--url", default=os.environ.get("FORGE_BASE_URL", "http://127.0.0.1:8000"))
    enforce_parser.add_argument("--api-key-env", default="FORGE_API_KEY", help="Environment variable containing the API key")
    enforce_parser.add_argument("--timeout", type=float, default=30.0, help="HTTP and polling deadline in seconds")

    # ── explain subcommand ────────────────────────────────────────────────────
    explain_parser = subparsers.add_parser("explain", help="Read governed QueryRun Evidence", allow_abbrev=False)
    explain_parser.add_argument("query_run_id")
    explain_parser.add_argument("--url", default=os.environ.get("FORGE_BASE_URL", "http://127.0.0.1:8000"))
    explain_parser.add_argument("--api-key-env", default="FORGE_API_KEY", help="Environment variable containing the API key")
    explain_parser.add_argument("--timeout", type=float, default=30.0)

    # ── review subcommand ─────────────────────────────────────────────────────
    review_parser = subparsers.add_parser(
        "review", help="Approve a review-required QueryRun after reading its SQL (interactive)", allow_abbrev=False)
    review_parser.add_argument("query_run_id")
    review_source = review_parser.add_mutually_exclusive_group()
    review_source.add_argument("--demo", action="store_true", help="Use the running `forge mcp --demo` server")
    review_source.add_argument("--connect", action="store_true", help="Use the running `forge connect` runtime")
    review_parser.add_argument("--workdir", help="Demo or connect directory when it is not the default")
    review_parser.add_argument("--url", default=os.environ.get("FORGE_BASE_URL", "http://127.0.0.1:8000"))
    review_parser.add_argument("--api-key-env", default="FORGE_API_KEY", help="Environment variable containing the reviewer key")
    review_parser.add_argument("--timeout", type=float, default=30.0)

    # ── mcp subcommand ────────────────────────────────────────────────────────
    mcp_parser = subparsers.add_parser(
        "mcp", help="Serve the governed API to an MCP client over stdio as the agent principal", allow_abbrev=False)
    mcp_source = mcp_parser.add_mutually_exclusive_group()
    mcp_source.add_argument("--demo", action="store_true",
                            help="Start a fresh synthetic Forge server and Mandate instead of using FORGE_* settings")
    mcp_source.add_argument("--connect", action="store_true",
                            help="Use the running `forge connect` runtime instead of FORGE_* settings")
    mcp_parser.add_argument("--workdir", help="Demo directory (default ~/.forge/mcp-demo; recreated on each start) "
                                              "or connect directory (default ~/.forge/connect)")

    # ── connect subcommand ────────────────────────────────────────────────────
    connect_parser = subparsers.add_parser(
        "connect", allow_abbrev=False,
        help="Put a local governed runtime in front of your own read-only database",
        description=(
            "Check that the database role cannot write, draft a Registry from the live schema, start a "
            "loopback-only Forge server and issue a Mandate for a local agent. Every table needs human "
            "review unless named with --autonomous. Runs until interrupted; running it again keeps the "
            "audit trail in --workdir."
        ),
    )
    connect_parser.add_argument("--db", metavar="URL", help="Database URL (visible in shell history and process "
                                                            "listings; prefer --db-env)")
    connect_parser.add_argument("--db-env", metavar="NAME", default="FORGE_DATABASE_URL",
                                help="Environment variable holding the database URL (default FORGE_DATABASE_URL)")
    connect_parser.add_argument("--tables", metavar="A,B", help="Tables or views the agent may query "
                                                                "(default: all in the role's default schema)")
    connect_parser.add_argument("--autonomous", metavar="A,B", default="",
                                help="Tables the agent may query without human review (default: none)")
    connect_parser.add_argument("--assume-readonly", action="store_true",
                                help="Proceed when Forge cannot inspect this database's privileges; marked as assumed, not verified")
    connect_parser.add_argument("--workdir", help="State and audit directory (default ~/.forge/connect)")
    connect_parser.add_argument("--hours", type=float, default=12, help="Mandate lifetime, at most 24 (default 12)")
    connect_parser.add_argument("--max-rows", type=int, default=200, help="Rows returned per query (default 200)")
    connect_parser.add_argument("--timeout", type=int, default=30, help="Query timeout in seconds (default 30)")

    # ── audit subcommand ──────────────────────────────────────────────────────
    audit_parser = subparsers.add_parser(
        "audit", allow_abbrev=False,
        help="Summarize what agents asked for, what ran, who approved and what was refused",
        description="Read-only summary of governed QueryRuns for an admin's workspace. "
                    "It prints no SQL text or result rows.")
    audit_parser.add_argument("--days", type=float, default=7, help="Period ending now, in days (default 7)")
    audit_parser.add_argument("--connect", action="store_true", help="Use the running `forge connect` runtime")
    audit_parser.add_argument("--workdir", help="Connect directory when it is not the default")
    audit_parser.add_argument("--url", default=os.environ.get("FORGE_BASE_URL", "http://127.0.0.1:8000"))
    audit_parser.add_argument("--api-key-env", default="FORGE_API_KEY", help="Environment variable containing an admin key")
    audit_parser.add_argument("--json", dest="json_output", action="store_true", help="Emit the machine-readable summary")
    audit_parser.add_argument("--out", help="Write the summary to this file instead of printing it")
    audit_parser.add_argument("--timeout", type=float, default=30.0)

    # ── quickstart subcommand ─────────────────────────────────────────────────
    quickstart_parser = subparsers.add_parser(
        "quickstart",
        help="Run the self-contained Evaluate → Enforce → Explain Golden Path",
    )
    quickstart_parser.add_argument(
        "--yes",
        action="store_true",
        help="Approve synthetic local demo SQL without prompting",
    )
    quickstart_parser.add_argument(
        "--agent", action="store_true",
        help="Demonstrate bounded table autonomy, human review, and revocation on synthetic data",
    )
    quickstart_parser.add_argument(
        "--json",
        dest="json_output",
        action="store_true",
        help="Emit only the machine-readable proof summary",
    )
    quickstart_parser.add_argument(
        "--workdir",
        help="Preserve demo database, QueryRuns, logs, and summary in an empty directory",
    )
    quickstart_parser.add_argument(
        "--serve",
        action="store_true",
        help="Keep the isolated server available for Dashboard inspection until Enter",
    )
    # ── sync 子命令 ───────────────────────────────────────────────────────────
    sync_parser = subparsers.add_parser("sync", help="Sync schema from database")
    sync_parser.add_argument(
        "--db",
        metavar="URL",
        default=None,
        help="数据库 URL，优先级高于 config.DATABASE_URL",
    )
    sync_parser.add_argument(
        "--out",
        metavar="PATH",
        default=None,
        help="schema.registry.json 输出路径，默认使用配置中的 REGISTRY_PATH",
    )
    sync_parser.add_argument(
        "--apply",
        action="store_true",
        help="明确应用同步结果；默认只输出 drift proposal，不修改 Registry",
    )

    # ── sync-staging 子命令 ───────────────────────────────────────────────────
    subparsers.add_parser(
        "sync-staging",
        help="将 .forge/staging/ 中的歧义确认记录合并入 disambiguations.registry.yaml",
    )

    # ── doctor 子命令 ───────────────────────────────────────────────────────
    doctor_parser = subparsers.add_parser("doctor", help="检查当前配置是否满足生产交付条件")
    doctor_parser.add_argument(
        "--profile",
        choices=("dev", "poc", "prod"),
        default="prod",
        help="检查口径：dev=开发态，poc=客户 PoC，prod=生产交付",
    )
    doctor_parser.add_argument(
        "--json",
        action="store_true",
        dest="json_output",
        help="输出结构化 JSON，供 smoke/report 自动汇总",
    )

    # ── poc 子命令 ────────────────────────────────────────────────────────────
    poc_parser = subparsers.add_parser("poc", help="客户 PoC 工作目录工具")
    poc_subparsers = poc_parser.add_subparsers(dest="poc_command", required=True)
    for command, help_text in (
        ("init", "初始化客户 PoC 工作目录"),
        ("validate", "检查客户 PoC 工作目录"),
        ("report", "汇总客户 PoC 交付报告"),
    ):
        sub = poc_subparsers.add_parser(command, help=help_text)
        sub.add_argument("directory", help="客户 PoC 工作目录")
        sub.add_argument("--json", action="store_true", dest="json_output", help="输出结构化 JSON")
        if command == "report":
            sub.add_argument("--out", default=None, help="交付报告输出路径，默认写入 <dir>/delivery_report.md")

    # ── config 子命令 ─────────────────────────────────────────────────────────
    config_parser = subparsers.add_parser(
        "config",
        help="查看或修改配置",
        description=(
            "无参数时展示当前配置；\n"
            "一个参数时查看指定 key；\n"
            "两个参数时设置 key = value。\n\n"
            "可配置项：\n"
            "  llm.provider       anthropic | openai\n"
            "  llm.model          模型名称\n"
            "  llm.base_url       OpenAI 兼容接口地址\n"
            "  database.url       数据库连接字符串\n"
            "  database.dialect   auto | sqlite | mysql | postgresql | bigquery | snowflake\n"
            "  embedding.base_url 向量模型 API 地址\n"
            "  embedding.model    向量模型名称\n"
            "  embedding.top_k    每次检索召回的表数量\n"
            "  feedback.enabled   true | false（是否开启语义库自动维护）\n"
            "  feishu.app_id      飞书 App ID\n"
            "  feishu.app_secret  飞书 App Secret"
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    config_parser.add_argument("key", nargs="?", default=None, help="配置项（如 llm.model）")
    config_parser.add_argument("value", nargs="?", default=None, help="新值")

    benchmark = subparsers.add_parser("benchmark", help="Versioned offline benchmark engineering")
    benchmark_sub = benchmark.add_subparsers(dest="benchmark_command", required=True)
    quality = benchmark_sub.add_parser("quality", help="Summarize labeled business-quality records")
    quality.add_argument("input", help="JSON {label_basis, records}, or - for stdin")
    bird = benchmark_sub.add_parser("bird", help="BIRD D/R freeze, validate and saved-candidate replay (no model calls)")
    bird_sub = bird.add_subparsers(dest="bird_command", required=True)
    freeze = bird_sub.add_parser("freeze", help="Freeze gold-free inputs; R is all 500, exposed Mini-Dev is never H")
    from agent.prompts import STRUCTURED_BENCHMARK_PROMPT_REVISION, STRUCTURED_BENCHMARK_PROMPT_REVISIONS
    freeze.add_argument("--forge-prompt-revision", choices=STRUCTURED_BENCHMARK_PROMPT_REVISIONS,
                        default=STRUCTURED_BENCHMARK_PROMPT_REVISION,
                        help="Registered Forge prompt; nondefault revisions require --variable prompt")
    freeze.add_argument("--cohort", choices=("D", "R"), required=True)
    freeze.add_argument("--provider", required=True)
    freeze.add_argument("--model", required=True)
    freeze.add_argument("--case-ids", nargs="+")
    freeze.add_argument("--seed", type=int)
    freeze.add_argument("--size", type=int)
    freeze.add_argument("--variable", choices=("model", "prompt", "compiler", "schema", "date_context", "grain_context", "value_context", "schema_descriptions"),
                        help="The sole predeclared factor allowed to vary in compare")
    freeze.add_argument("--out", help="New immutable JSON output path; defaults to stdout")
    freeze.add_argument("--previous-run", help="Terminal Pi run: carry every failed or unscored case forward")
    freeze.add_argument("--history", nargs="+", help="All earlier same-model Pi runs/candidate ledgers; remaining slots sample 70%% unseen/30%% seen")
    freeze.add_argument("--gold-policy", choices=("require_all", "skip_unscorable"), default="require_all",
                        help="Explicit skip policy checks Gold during freeze, preserves blocked cases and reduces generation budget")
    freeze.add_argument("--date-context", choices=("off", "observed"), default="off",
                        help="Explicitly append bounded date-layout observations to both arms")
    freeze.add_argument("--date-max-rows", type=int, default=100,
                        help="Fixed non-NULL sample bound per date field (1..10000), not a whole-column guarantee")
    freeze.add_argument("--grain-context", choices=("off", "question_heuristic"), default="off",
                        help="Explicit grain_context ablation only: unconfirmed question heuristic versus no hint")
    freeze.add_argument("--schema-descriptions", choices=("off", "interfaces-v1"), default="off",
                        help="Explicit schema_descriptions ablation: strict output interface descriptions only")
    freeze.add_argument("--value-context", choices=("off", "observed"), default="off",
                        help="Explicit value_context ablation: identical qualified-column observations for both arms")
    freeze.add_argument("--value-field", nargs=3, metavar=("DB", "TABLE", "COLUMN"),
                        help="One exact qualified text column; required for observed mode and bound in off control")
    freeze.add_argument("--value-max-values", type=int, default=16,
                        help="Fixed distinct-value cap (1..100); no partial values on overflow")
    validate = bird_sub.add_parser("validate", help="Reject input, source, sample or budget drift")
    validate.add_argument("input")
    preflight = bird_sub.add_parser("preflight", help="Validate frozen protocol and execute every Gold read-only before any model call")
    preflight.add_argument("input")
    replay = bird_sub.add_parser("replay", help="Re-evaluate original candidates through compiler/assurance/EX/Contract",
        description="Ledger: {schema_version: bird-candidates-v1, protocol_revision: sha256:..., candidates: "
                    "[{case_id, arm: forge|direct, output}]}. Exactly one record per frozen case/arm; "
                    "output:null preserves failed generation unless scored:false explicitly records an unscored arm. "
                    "Pi cases[].{forge,direct} exports preserve these states as well.")
    replay.add_argument("input")
    replay.add_argument("--protocol", help="Frozen manifest/response file; otherwise use exported or local manifest")
    replay.add_argument("--diagnostic", action="store_true", help="Allow old unversioned candidates, never comparable")
    replay.add_argument("--out")
    compare = bird_sub.add_parser("compare", help="Compare two versioned replay results; incomparable exits nonzero")
    compare.add_argument("left")
    compare.add_argument("right")
    audit = bird_sub.add_parser("audit-context", help="Read-only metadata/sample consistency audit")
    audit.add_argument("--dataset-root")
    audit.add_argument("--max-rows", type=int, default=100)

    args = parser.parse_args()

    # ── compile 处理 ─────────────────────────────────────────────────────────
    if args.command == "compile":
        if args.input == "-":
            forge = json.load(sys.stdin)
        else:
            with open(args.input) as f:
                forge = json.load(f)
        print(compile_query(forge))

    elif args.command == "benchmark":
        _cmd_benchmark(args)

    # ── evaluate handling ─────────────────────────────────────────────────────
    elif args.command == "evaluate":
        _cmd_evaluate(args)
    elif args.command == "enforce":
        _cmd_enforce(args)
    elif args.command == "explain":
        _cmd_explain(args)
    elif args.command == "quickstart":
        _cmd_quickstart(args)
    elif args.command == "review":
        _cmd_review(args)
    elif args.command == "connect":
        _cmd_connect(args)
    elif args.command == "audit":
        _cmd_audit(args)
    elif args.command == "mcp":
        from .mcp_server import serve

        try:
            serve(demo=args.demo, connect=args.connect,
                  workdir=Path(args.workdir).expanduser().resolve() if args.workdir else None)
        except RuntimeError as exc:
            print(exc, file=sys.stderr)
            raise SystemExit(2) from exc
    elif args.command == "governance":
        if args.governance_command == "mandate":
            _cmd_governance_mandate(args)
            return
        from .governance import GovernanceError, bind_channel, bootstrap, revoke_channel
        from .governance_migrate import MigrationError, migrate
        try:
            if args.governance_command == "migrate":
                result = migrate(source_memory_db=args.source_memory_db,
                                 identity_manifest=args.identity_manifest, apply=args.apply)
            elif args.governance_command == "bootstrap":
                bootstrap(_read_json_input(args.input))
                result = {"status": "bootstrapped"}
            elif args.governance_command == "channel" and args.channel_command == "bind":
                bind_channel(args.channel, args.external_user_id, args.principal)
                result = {"status": "bound"}
            elif args.governance_command == "credential":
                from .governance_credentials import bind_credential, revoke_credential
                if args.credential_command == "create":
                    token = secrets.token_urlsafe(32)
                    descriptor = os.open(args.out, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                    try:
                        with os.fdopen(descriptor, "w", encoding="utf-8") as destination:
                            destination.write(token + "\n")
                        credential_id = bind_credential(args.principal, args.kind, token)
                    except BaseException:
                        os.unlink(args.out)
                        raise
                    print(credential_id)
                    return
                if args.credential_command == "bind":
                    token = os.environ.get(args.key_env)
                    if not token:
                        raise GovernanceError("credential_environment_missing", 422)
                    credential_id = bind_credential(args.principal, args.kind, token)
                else:
                    revoke_credential(args.id)
                    credential_id = args.id
                print(credential_id)
                return
            else:
                revoke_channel(args.channel, args.external_user_id)
                result = {"status": "revoked"}
        except (MigrationError, GovernanceError, OSError, ValueError, sqlite3.Error) as exc:
            print(json.dumps({"error": str(exc)}, ensure_ascii=False), file=sys.stderr)
            raise SystemExit(1) from exc
        print(json.dumps(result, ensure_ascii=False, indent=2))
    # ── sync 处理 ────────────────────────────────────────────────────────────
    elif args.command == "sync":
        from config import cfg
        from registry.sync import build_sync_proposal, run_sync

        database_url = args.db or cfg.DATABASE_URL
        if not database_url:
            print(
                "错误：未提供数据库 URL。请设置 DATABASE_URL 环境变量或使用 --db 参数。",
                file=sys.stderr,
            )
            sys.exit(1)

        registry_path = Path(args.out) if args.out else cfg.REGISTRY_PATH
        if args.apply:
            registry = run_sync(database_url, registry_path)
            table_count = len(registry.get("tables", {}))
            print(f"已同步 {table_count} 张表 → {registry_path}")
        else:
            proposal = build_sync_proposal(database_url, registry_path)
            print(json.dumps(proposal, ensure_ascii=False, indent=2))
            print("仅生成 drift proposal；Registry 未修改。使用 --apply 明确应用。", file=sys.stderr)

    # ── sync-staging 处理 ────────────────────────────────────────────────────
    elif args.command == "sync-staging":
        from config import cfg
        from registry.staging_sync import promote_staged

        staging_dir = cfg.STAGING_DIR
        if not staging_dir.exists():
            print(f"Staging 目录为空或不存在：{staging_dir}")
            sys.exit(0)

        pending = list(staging_dir.glob("*.json"))
        if not pending:
            print(f"没有待合并的记录（{staging_dir}）")
            sys.exit(0)

        stats = promote_staged(staging_dir, cfg.DISAMBIGUATIONS_PATH)
        print(
            f"合并完成 → {cfg.DISAMBIGUATIONS_PATH}\n"
            f"  新增: {stats['added']}  更新: {stats['updated']}  跳过: {stats['skipped']}"
        )

    # ── doctor 处理 ─────────────────────────────────────────────────────────
    elif args.command == "doctor":
        from .readiness import readiness_payload

        payload = readiness_payload(args.profile)
        if args.json_output:
            print(json.dumps(payload, ensure_ascii=False, indent=2))
        else:
            _print_doctor(payload)
        if payload["status"] == "fail":
            sys.exit(1)

    # ── config 处理 ──────────────────────────────────────────────────────────
    elif args.command == "config":
        _cmd_config(args)

    # ── poc 处理 ─────────────────────────────────────────────────────────────
    elif args.command == "poc":
        _cmd_poc(args)


if __name__ == "__main__":
    main()
