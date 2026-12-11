"""
Registry 结构层同步模块。

职责：
    连接目标数据库，内省所有表的字段信息，写入 schema.registry.json。
    只写结构层（表名 + 字段名），不涉及业务语义（指标定义在 metrics.registry.yaml）。

调用方式：
    CLI：  forge sync [--db <url>]
    Python：from registry.sync import run_sync
            run_sync(database_url, registry_path)

支持的数据库（通过 SQLAlchemy 方言）：
    SQLite     sqlite:///./path/to/file.db
    PostgreSQL postgresql://user:pass@host:5432/dbname
    MySQL      mysql+pymysql://user:pass@host:3306/dbname

输出文件格式（schema.registry.json）：
    {
      "tables": {
        "orders": {
          "columns": {
            "id":     {},
            "status": {"enum": ["completed", "pending", "cancelled"]},
            ...
          }
        }
      }
    }

合并策略（增量，不覆盖元数据）：
    - 新增表/列：插入空元数据 {}
    - 删除的表/列：从 registry 中移除
    - 已有列的 enum 等元数据：完整保留，sync 不覆盖
    metrics.registry.yaml 不受 sync 影响，两个文件独立维护。
"""
from __future__ import annotations

import json
import logging
from pathlib import Path

from sqlalchemy import MetaData, Table, create_engine, func, inspect, select

from registry.studio import deterministic_diff, migrate_legacy_registry

logger = logging.getLogger(__name__)


_ENUM_MAX_DISTINCT = 30   # 去重值 ≤ 此数的字符串列自动采样为枚举
_ENUM_SAMPLE_ROWS  = 5000  # 采样行数上限，避免在大表上全表扫描


def _sample_enum_values(conn, table: Table, col_name: str) -> list:
    """Return sorted low-cardinality values from a bounded row sample."""
    column = table.c[col_name]
    sample = (
        select(column.label("sample_value"))
        .where(column.is_not(None))
        .limit(_ENUM_SAMPLE_ROWS)
        .subquery()
    )
    sample_value = sample.c.sample_value
    distinct_count = conn.execute(
        select(func.count(func.distinct(sample_value)))
    ).scalar_one()
    if not 0 < distinct_count <= _ENUM_MAX_DISTINCT:
        return []
    return list(
        conn.execute(
            select(sample_value)
            .distinct()
            .order_by(sample_value)
            .limit(_ENUM_MAX_DISTINCT)
        ).scalars()
    )


def list_relations(database_url: str, *, include_views: bool = False) -> list[str]:
    """Names of the tables (and optionally views) in the connection's default schema."""
    engine = create_engine(database_url)
    try:
        inspector = inspect(engine)
        names = list(inspector.get_table_names())
        if include_views:
            names += [name for name in inspector.get_view_names() if name not in names]
        return names
    finally:
        engine.dispose()


def _introspect(
    database_url: str,
    *,
    tables: list[str] | None = None,
    include_views: bool = False,
    sample_values: bool = True,
) -> dict[str, dict[str, dict]]:
    """
    内省数据库，返回每个表的列结构及低基数列的枚举值。

    对字符串类型且 DISTINCT 数 ≤ _ENUM_MAX_DISTINCT 的列，
    自动采样所有合法值并写入 enum，无需用户手动维护。

    Args:
        database_url: SQLAlchemy 格式的数据库连接字符串。
        tables:       只内省这些表；None 表示默认 schema 的全部表。未列出的表不会被读取。
        include_views: 同时内省视图（视图是向 Agent 暴露脱敏数据的常用方式）。
        sample_values: False 时只读结构，不查询任何数据行，Registry 中不出现真实取值。

    Returns:
        {table_name: {col_name: {"enum": [...]} or {}}}
    """
    engine = create_engine(database_url)
    inspector = inspect(engine)
    result: dict[str, dict[str, dict]] = {}

    relation_names = list(inspector.get_table_names())
    if include_views:
        relation_names += [name for name in inspector.get_view_names() if name not in relation_names]
    if tables is not None:
        relation_names = [name for name in relation_names if name in set(tables)]

    with engine.connect() as conn:
        for table_name in relation_names:
            col_infos = inspector.get_columns(table_name)
            table = Table(table_name, MetaData(), autoload_with=conn)
            table_cols: dict[str, dict] = {}

            primary_keys = set((inspector.get_pk_constraint(table_name) or {}).get("constrained_columns") or [])
            for ordinal, col in enumerate(col_infos):
                col_name = col["name"]
                col_type = str(col["type"]).upper()
                base_meta = {
                    "ordinal": ordinal,
                    "raw_type": col_type,
                    "normalized_type": _normalize_type(col_type),
                    "nullable": bool(col.get("nullable", True)),
                    "default": col.get("default"),
                    "primary_key": col_name in primary_keys,
                    "unique": False,
                    "description": str(col.get("comment") or ""),
                }

                # 跳过时间戳、日期类列（类型检测 + 列名启发式，兼容 SQLite TEXT 存储）
                _ts_name = col_name.lower()
                is_ts_col = (
                    any(t in col_type for t in ("DATE", "TIME", "TIMESTAMP")) or
                    _ts_name.endswith("_at") or _ts_name.endswith("_date") or
                    _ts_name in ("created", "updated", "deleted", "timestamp")
                )
                if is_ts_col:
                    table_cols[col_name] = base_meta
                    continue

                # 对字符串和小整数列尝试自动采样枚举值（跳过 id 类主键/外键）
                is_id_col = col_name == "id" or col_name.endswith("_id")
                is_string_col = any(
                    t in col_type for t in ("CHAR", "TEXT", "VARCHAR", "ENUM", "STRING")
                )
                is_small_int_col = any(
                    t in col_type for t in ("BOOL", "TINYINT", "SMALLINT", "INTEGER", "INT")
                )
                if sample_values and not is_id_col and (is_string_col or is_small_int_col):
                    try:
                        vals = _sample_enum_values(conn, table, col_name)
                        if vals:
                            table_cols[col_name] = {**base_meta, "enum": vals}
                            continue
                    except Exception as exc:
                        logger.debug("Enum sampling failed for %s.%s: %s", table_name, col_name, exc)

                table_cols[col_name] = base_meta

            result[table_name] = table_cols

    engine.dispose()
    return result


def _introspect_declared_relationships(database_url: str) -> list[dict[str, str]]:
    """Read database-declared foreign keys as trusted Registry relationships."""
    engine = create_engine(database_url)
    inspector = inspect(engine)
    relationships: list[dict[str, str]] = []
    for table_name in inspector.get_table_names():
        for fk_index, foreign_key in enumerate(inspector.get_foreign_keys(table_name)):
            referred_table = foreign_key.get("referred_table")
            constrained = foreign_key.get("constrained_columns") or []
            referred = foreign_key.get("referred_columns") or []
            # Composite keys must be represented atomically in the future Canonical
            # Schema. Importing each component as an independent trusted edge would
            # incorrectly permit partial-key JOINs, so fail closed by omitting them.
            if not referred_table or len(constrained) != 1 or len(referred) != 1:
                continue
            name = foreign_key.get("name") or f"fk_{table_name}_{referred_table}_{fk_index}"
            relationships.append({
                "id": f"db:{name}",
                "from": f"{table_name}.{constrained[0]}",
                "to": f"{referred_table}.{referred[0]}",
                "cardinality": "many_to_one",
                "status": "declared",
                "source": "database",
            })
    engine.dispose()
    return relationships


def _merge(
    existing: dict,
    live_tables: dict[str, dict[str, dict]],
    live_relationships: list[dict[str, str]] | None = None,
) -> dict:
    """
    将数据库实时结构与现有 registry 增量合并，保留用户手动添加的列元数据。

    合并规则：
        - 新增表：使用 _introspect() 采样到的元数据（含 enum）
        - 删除的表：从 registry 移除
        - 新增列：使用 _introspect() 采样到的元数据
        - 删除的列：从该表 columns 中移除
        - 已有列：优先保留用户手动编辑的元数据；若用户未手动添加，则用 live 采样值覆盖

    Args:
        existing:    现有 registry dict（可能是旧数组格式或新 dict 格式）
        live_tables: _introspect() 返回的 {table: {col: {"enum": [...]} or {}}}

    Returns:
        合并后的 registry dict（新格式）
    """
    existing_tables = existing.get("tables", existing)
    merged: dict = {}

    for table_name, live_cols in live_tables.items():
        existing_table = existing_tables.get(table_name, {})

        # 读取现有列元数据（兼容旧数组格式）
        existing_cols_raw = (
            existing_table.get("columns", existing_table)
            if isinstance(existing_table, dict)
            else existing_table
        )
        if isinstance(existing_cols_raw, list):
            existing_col_meta: dict[str, dict] = {col: {} for col in existing_cols_raw}
        else:
            existing_col_meta = dict(existing_cols_raw) if existing_cols_raw else {}

        # 合并策略：用户手动写的 enum 优先；否则用 live 采样值
        merged_cols: dict[str, dict] = {}
        for col_name, live_meta in live_cols.items():
            existing_meta = existing_col_meta.get(col_name) or {}
            merged_meta = {**existing_meta, **live_meta}
            if existing_meta.get("enum"):
                merged_meta["enum"] = existing_meta["enum"]
            if existing_meta.get("description"):
                merged_meta["description"] = existing_meta["description"]
            merged_cols[col_name] = merged_meta

        table_metadata = dict(existing_table) if isinstance(existing_table, dict) else {}
        table_metadata.pop("columns", None)
        merged[table_name] = {**table_metadata, "columns": merged_cols}

    known_fields = {
        f"{table}.{column}"
        for table, info in merged.items()
        for column in info["columns"]
    }
    relationships: list[dict] = []
    edge_indexes: dict[tuple[str, str], int] = {}
    for relationship in existing.get("relationships", []):
        if not isinstance(relationship, dict):
            continue
        from_field, to_field = relationship.get("from"), relationship.get("to")
        if from_field not in known_fields or to_field not in known_fields:
            continue
        edge = tuple(sorted((from_field, to_field)))
        if edge not in edge_indexes:
            edge_indexes[edge] = len(relationships)
            relationships.append(relationship)
    for relationship in live_relationships or []:
        edge = tuple(sorted((relationship["from"], relationship["to"])))
        existing_index = edge_indexes.get(edge)
        if existing_index is None:
            edge_indexes[edge] = len(relationships)
            relationships.append(relationship)
        elif relationships[existing_index].get("status") not in {"confirmed", "declared"}:
            # A database declaration supersedes a naming-only draft, while an
            # administrator-confirmed definition retains its richer metadata.
            relationships[existing_index] = relationship
    return {"tables": merged, "relationships": relationships}


def build_sync_proposal(database_url: str, registry_path: Path) -> dict:
    """Introspect without writing and return a reviewable canonical drift proposal."""
    live_tables = _introspect(database_url)
    live_relationships = _introspect_declared_relationships(database_url)
    existing: dict = {}
    if registry_path.exists():
        existing = json.loads(registry_path.read_text(encoding="utf-8"))
    candidate_legacy = _merge(existing, live_tables, live_relationships)
    before = migrate_legacy_registry(existing or {"tables": {}, "relationships": []})
    candidate = migrate_legacy_registry(candidate_legacy)
    return {
        "base_revision_id": before["registry_revision"],
        "candidate": candidate,
        "diff": deterministic_diff(before, candidate),
        "applied": False,
    }


def _normalize_type(raw: str) -> str:
    value = raw.lower()
    if "int" in value: return "integer"
    if any(item in value for item in ("real", "float", "double", "decimal", "numeric")): return "number"
    if "bool" in value: return "boolean"
    if "datetime" in value or "timestamp" in value: return "datetime"
    if value == "date": return "date"
    if any(item in value for item in ("blob", "binary")): return "binary"
    if "json" in value: return "json"
    if any(item in value for item in ("char", "text", "string")): return "string"
    return "unknown"


def run_sync(
    database_url: str,
    registry_path: Path,
    *,
    tables: list[str] | None = None,
    include_views: bool = False,
    sample_values: bool = True,
) -> dict:
    """
    内省数据库并将结构层增量写入 registry_path。

    与旧版区别：不再完整覆盖，而是保留用户手动标注的列元数据（如 enum 值）。

    Args:
        database_url:   目标数据库连接字符串。
        registry_path:  schema.registry.json 的写入路径（Path 对象）。
        tables:         只同步这些表；其余表不读取，也不进入 Registry。
        include_views:  同时同步视图。
        sample_values:  False 时不采样枚举值，不读取任何数据行。

    Returns:
        写入磁盘的 registry 字典，与文件内容完全一致。
    """
    registry_path.parent.mkdir(parents=True, exist_ok=True)
    live_tables = _introspect(database_url, tables=tables, include_views=include_views,
                              sample_values=sample_values)
    live_relationships = [
        relationship
        for relationship in _introspect_declared_relationships(database_url)
        if relationship["from"].split(".", 1)[0] in live_tables
        and relationship["to"].split(".", 1)[0] in live_tables
    ]

    existing: dict = {}
    if registry_path.exists():
        try:
            existing = json.loads(registry_path.read_text())
        except (OSError, json.JSONDecodeError) as exc:
            logger.warning("Failed to read existing registry, starting fresh: %s", exc)

    registry = _merge(existing, live_tables, live_relationships)
    registry_path.write_text(json.dumps(registry, indent=2, ensure_ascii=False))
    return registry
