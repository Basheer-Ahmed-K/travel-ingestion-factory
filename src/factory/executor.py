"""SQL executors. The same generated SQL runs on a SQL warehouse (local CLI / app) or via spark.sql (job)."""
from __future__ import annotations

import time
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Protocol

from .errors import SqlExecutionError

_INT_TYPES = {"INT", "LONG", "SHORT", "BYTE", "BIGINT", "INTEGER", "SMALLINT", "TINYINT"}


class Executor(Protocol):
    catalog: str

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]: ...


def _convert(value: Any, type_name: str | None) -> Any:
    if value is None:
        return None
    t = (type_name or "").upper()
    if t in _INT_TYPES:
        return int(value)
    if t in ("DOUBLE", "FLOAT"):
        return float(value)
    if t == "DECIMAL":
        return float(Decimal(value))
    if t == "BOOLEAN":
        return str(value).lower() == "true"
    return value


def normalise(value: Any) -> Any:
    """Make Spark row values look like warehouse values (plain JSON-friendly types)."""
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, list):
        return [normalise(v) for v in value]
    if isinstance(value, dict):
        return {k: normalise(v) for k, v in value.items()}
    return value


class WarehouseExecutor:
    """Runs statements through the Databricks SQL Statement Execution API."""

    def __init__(self, warehouse_id: str, catalog: str, profile: str | None = None, client: Any = None):
        from databricks.sdk import WorkspaceClient

        self.w = client or (WorkspaceClient(profile=profile) if profile else WorkspaceClient())
        self.warehouse_id = warehouse_id
        self.catalog = catalog

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        from databricks.sdk.service.sql import (
            ExecuteStatementRequestOnWaitTimeout,
            StatementParameterListItem,
            StatementState,
        )

        parameters = [
            StatementParameterListItem(name=k, value=None if v is None else str(v)) for k, v in (params or {}).items()
        ]
        try:
            resp = self.w.statement_execution.execute_statement(
                statement=sql,
                warehouse_id=self.warehouse_id,
                catalog=self.catalog,
                wait_timeout="50s",
                on_wait_timeout=ExecuteStatementRequestOnWaitTimeout.CONTINUE,
                parameters=parameters or None,
            )
            while resp.status and resp.status.state in (StatementState.PENDING, StatementState.RUNNING):
                time.sleep(1.0)
                resp = self.w.statement_execution.get_statement(resp.statement_id)
        except SqlExecutionError:
            raise
        except Exception as exc:  # network / API errors surface as transient-classifiable messages
            raise SqlExecutionError(str(exc)[:2000], sql=sql) from exc
        if resp.status.state != StatementState.SUCCEEDED:
            err = resp.status.error
            code = str(err.error_code.value) if err and err.error_code else None
            raise SqlExecutionError((err.message if err else str(resp.status.state))[:4000], sql=sql, error_code=code)
        if not resp.manifest or not resp.manifest.schema or not resp.manifest.schema.columns:
            return []
        cols = [(c.name, c.type_name.value if c.type_name else None) for c in resp.manifest.schema.columns]
        rows = list(resp.result.data_array or []) if resp.result else []
        for idx in range(1, resp.manifest.total_chunk_count or 1):
            chunk = self.w.statement_execution.get_statement_result_chunk_n(resp.statement_id, idx)
            rows.extend(chunk.data_array or [])
        return [{name: _convert(v, t) for (name, t), v in zip(cols, row)} for row in rows]


class SparkExecutor:
    """Runs statements with spark.sql inside a Databricks job or notebook."""

    def __init__(self, spark: Any, catalog: str):
        self.spark = spark
        self.catalog = catalog

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        try:
            df = self.spark.sql(sql, args=params) if params else self.spark.sql(sql)
            rows = df.collect()
        except Exception as exc:
            code = None
            get_class = getattr(exc, "getErrorClass", None)
            if callable(get_class):
                try:
                    code = get_class()
                except Exception:  # noqa: BLE001
                    code = None
            raise SqlExecutionError(str(exc)[:4000], sql=sql, error_code=code) from exc
        return [{k: normalise(v) for k, v in r.asDict(recursive=True).items()} for r in rows]
