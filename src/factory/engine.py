"""Factory runner: metadata-driven Bronze -> Silver -> Gold with structured logs, retries and data checks."""
from __future__ import annotations

import json
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

from . import sqlgen
from .config import METADATA_COLUMNS, FactoryConfig, GoldModel, Source, load_config
from .errors import (
    NO_RETRY,
    FactoryError,
    RetryPolicy,
    SqlExecutionError,
    StepFailed,
    TransientError,
    classify_error,
    run_with_retry,
)
from .executor import Executor
from .sqlgen import lit, q


def utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def to_date(value: Any) -> date | None:
    if value is None:
        return None
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    return date.fromisoformat(str(value)[:10])


def table_columns(ex: Executor, table: str) -> list[str]:
    try:
        rows = ex.execute(f"DESCRIBE TABLE {table}")
    except SqlExecutionError as exc:
        if "TABLE_OR_VIEW_NOT_FOUND" in f"{exc} {exc.error_code}":
            return []
        raise
    cols: list[str] = []
    for r in rows:
        name = str(r.get("col_name") or "").strip()
        if not name or name.startswith("#"):
            break
        cols.append(name.lower())
    return cols


def effective_config(root: str | Path, ex: Executor) -> FactoryConfig:
    """YAML metadata plus contract changes approved through the ops app."""
    base = load_config(root)
    try:
        overrides = ex.execute(
            f"SELECT source_id, column_name, data_type FROM {base.t('ops', 'contract_overrides')} WHERE active")
    except SqlExecutionError:
        overrides = []
    return load_config(root, overrides=overrides) if overrides else base


class FactoryRunner:
    """One end-to-end factory run. Every step is logged, retried only for TRANSIENT errors, and idempotent."""

    def __init__(
        self,
        cfg: FactoryConfig,
        ex: Executor,
        *,
        run_mode: str = "daily",
        as_of: datetime | None = None,
        triggered_by: str = "cli",
        executor_name: str = "warehouse",
        inject_transient: dict[str, str] | None = None,
        enable_ai: bool = True,
        only_sources: list[str] | None = None,
        log_sink: Callable[[str], None] = print,
    ):
        self.cfg, self.ex = cfg, ex
        self.run_mode = run_mode
        self.as_of = as_of or utcnow()
        self.triggered_by = triggered_by
        self.executor_name = executor_name
        self.inject = inject_transient or {}
        self.enable_ai = enable_ai
        self.sources = [s for s in cfg.sources if not only_sources or s.id in only_sources]
        self.run_id = f"run-{utcnow():%Y%m%d-%H%M%S}-{uuid.uuid4().hex[:4]}"
        self.retry = RetryPolicy(
            max_attempts=int(cfg.retry.get("max_attempts", 3)),
            base_delay_s=float(cfg.retry.get("base_delay_s", 2)),
            backoff=float(cfg.retry.get("backoff", 2)),
        )
        self._logs: list[dict[str, Any]] = []
        self._steps: list[dict[str, Any]] = []
        self.step_history: list[dict[str, Any]] = []
        self.results: dict[str, Any] = {"run_id": self.run_id, "sources": {}, "gold": {}, "failed_steps": []}
        self._sink = log_sink

    # ------------------------------------------------------------------ structured logging
    def log(self, event: str, level: str = "INFO", step_id: str | None = None, source_id: str | None = None,
            **details: Any) -> None:
        rec = {"ts": utcnow().isoformat(timespec="milliseconds"), "level": level, "run_id": self.run_id,
               "step_id": step_id, "source_id": source_id, "event": event}
        if details:
            rec["details"] = details
        self._sink(json.dumps(rec, default=str))
        self._logs.append(rec)

    def flush(self) -> None:
        """Persist buffered log and step rows; never lets logging failures break the run."""
        try:
            if self._logs:
                rows = [{"ts": datetime.fromisoformat(r["ts"]), "run_id": self.run_id, "level": r["level"],
                         "step_id": r["step_id"], "source_id": r["source_id"], "event": r["event"],
                         "details": json.dumps(r.get("details", {}), default=str)} for r in self._logs]
                self.ex.execute(sqlgen.insert_values(self.cfg.t("ops", "run_log"),
                                                     ["ts", "run_id", "level", "step_id", "source_id", "event", "details"],
                                                     rows))
                self._logs = []
            if self._steps:
                cols = ["run_id", "step_id", "source_id", "layer", "attempt", "status", "error_class", "error_message",
                        "started_at", "ended_at", "duration_s", "rows_in", "rows_out", "metrics"]
                self.ex.execute(sqlgen.insert_values(self.cfg.t("ops", "step_runs"), cols, self._steps))
                self._steps = []
        except Exception as exc:  # noqa: BLE001
            self._sink(json.dumps({"level": "WARN", "event": "log_flush_failed", "error": str(exc)[:300]}))

    # ------------------------------------------------------------------ step wrapper
    def _step_row(self, step_id: str, source_id: str | None, layer: str, attempt: int, status: str,
                  error_class: str | None, message: str | None, started: datetime, metrics: dict[str, Any]) -> dict:
        ended = utcnow()
        row = {"run_id": self.run_id, "step_id": step_id, "source_id": source_id, "layer": layer, "attempt": attempt,
               "status": status, "error_class": error_class, "error_message": message, "started_at": started,
               "ended_at": ended, "duration_s": round((ended - started).total_seconds(), 2),
               "rows_in": metrics.get("rows_in"), "rows_out": metrics.get("rows_out"),
               "metrics": json.dumps(metrics, default=str)}
        self.step_history.append(row)
        return row

    def step(self, step_id: str, source_id: str | None, layer: str, fn: Callable[[int], Any], retry: bool = True) -> Any:
        started = utcnow()

        def attempt(n: int) -> Any:
            if n > 1:
                self.log("step_retry_started", "WARN", step_id, source_id, attempt=n)
            return fn(n)

        def on_failure(n: int, exc: BaseException, error_class: str, will_retry: bool) -> None:
            self.log("step_attempt_failed", "WARN" if will_retry else "ERROR", step_id, source_id, attempt=n,
                     error_class=error_class, error=str(exc)[:500], will_retry=will_retry)
            self._steps.append(self._step_row(step_id, source_id, layer, n, "RETRYING" if will_retry else "FAILED",
                                              error_class, str(exc)[:2000], started, {}))

        try:
            result, attempts = run_with_retry(attempt, self.retry if retry else NO_RETRY, on_failure)
        except Exception as exc:
            error_class = classify_error(exc)
            self.results["failed_steps"].append(
                {"step_id": step_id, "source_id": source_id, "error_class": error_class, "error": str(exc)[:500]})
            raise StepFailed(step_id, source_id, error_class, exc) from exc
        metrics = result if isinstance(result, dict) else {}
        status = "SUCCEEDED" if attempts == 1 else "SUCCEEDED_AFTER_RETRY"
        self._steps.append(self._step_row(step_id, source_id, layer, attempts, status, None, None, started, metrics))
        self.log("step_succeeded", "INFO", step_id, source_id, attempts=attempts,
                 **{k: v for k, v in metrics.items() if not isinstance(v, (dict, list))})
        return result

    # ------------------------------------------------------------------ run
    def run(self) -> dict[str, Any]:
        self.log("run_started", run_mode=self.run_mode, as_of=self.as_of.isoformat(), executor=self.executor_name,
                 config_hash=self.cfg.config_hash, sources=[s.id for s in self.sources], inject_transient=self.inject)
        self._acquire_lock()
        status = "FAILED"
        try:
            for stmt in sqlgen.sync_registry(self.cfg, utcnow()):
                self.ex.execute(stmt)
            for src in self.sources:
                self.process_source(src)
            self.publish_gold()
            self._intelligence()
            status = self._final_status()
        except Exception as exc:  # noqa: BLE001 - recorded, then re-raised after the run row is closed
            self.log("run_crashed", "ERROR", error_class=classify_error(exc), error=str(exc)[:800])
            self._finish("FAILED")
            raise
        self._finish(status)
        return self.results

    def _intelligence(self) -> None:
        from .anomaly import score_run
        from .incidents import explain_incidents, raise_incidents

        try:
            self.results["anomaly"] = self.step("anomaly_scoring", None, "intelligence",
                                                lambda n: score_run(self.cfg, self.ex, self.run_id), retry=False)
            if self.run_mode != "backfill":
                inc = self.step("raise_incidents", None, "intelligence", lambda n: raise_incidents(self), retry=False)
                self.results["incidents"] = inc
                if self.enable_ai and inc.get("created"):
                    self.results["ai"] = self.step(
                        "ai_explain", None, "intelligence",
                        lambda n: explain_incidents(self.cfg, self.ex, run_id=self.run_id), retry=False)
        except StepFailed as sf:
            self.log("intelligence_step_failed", "ERROR", sf.step_id, None, error_class=sf.error_class,
                     error=str(sf.cause)[:500])
        self.flush()

    def _acquire_lock(self) -> None:
        runs = self.cfg.t("ops", "pipeline_runs")
        active = self.ex.execute(f"SELECT run_id FROM {runs} WHERE status = 'RUNNING' "
                                 "AND started_at > current_timestamp() - INTERVAL 20 MINUTES")
        if active:
            raise FactoryError(f"run {active[0]['run_id']} is still RUNNING; concurrent runs are refused")
        params = {"inject_transient": self.inject, "sources": [s.id for s in self.sources], "ai": self.enable_ai}
        self.ex.execute(sqlgen.insert_values(runs, ["run_id", "run_mode", "as_of", "triggered_by", "executor",
                                                    "config_hash", "started_at", "status", "params"],
                                             [{"run_id": self.run_id, "run_mode": self.run_mode, "as_of": self.as_of,
                                               "triggered_by": self.triggered_by, "executor": self.executor_name,
                                               "config_hash": self.cfg.config_hash, "started_at": utcnow(),
                                               "status": "RUNNING", "params": json.dumps(params)}]))

    def _final_status(self) -> str:
        if any("failed" in r for r in self.results["sources"].values()):
            return "PARTIAL"
        if any("failed" in g for g in self.results["gold"].values()):
            return "PARTIAL"
        if (self.results.get("incidents") or {}).get("created"):
            return "SUCCEEDED_WITH_INCIDENTS"
        return "SUCCEEDED"

    def _finish(self, status: str) -> None:
        self.results["status"] = status
        summary = {
            "sources": {k: {"rows_in": (v.get("silver") or {}).get("rows_in"),
                            "conservation_ok": (v.get("silver") or {}).get("conservation_ok"),
                            "failed": v.get("failed")} for k, v in self.results["sources"].items()},
            "gold": {k: {"published": v.get("published_dates"), "blocked": v.get("blocked_dates")}
                     for k, v in self.results["gold"].items()},
            "incidents": (self.results.get("incidents") or {}).get("created", 0),
            "retried_steps": sorted({r["step_id"] + ":" + str(r["source_id"]) for r in self.step_history
                                     if r["status"] == "SUCCEEDED_AFTER_RETRY"}),
        }
        self.results["summary"] = summary
        self.log("run_finished", "INFO" if status.startswith("SUCCEEDED") else "ERROR", status=status, summary=summary)
        self.flush()
        try:
            self.ex.execute(f"UPDATE {self.cfg.t('ops', 'pipeline_runs')} SET status = {lit(status)}, "
                            f"ended_at = current_timestamp(), summary = {lit(json.dumps(summary, default=str))} "
                            f"WHERE run_id = {lit(self.run_id)}")
        except Exception as exc:  # noqa: BLE001
            self._sink(json.dumps({"level": "WARN", "event": "run_close_failed", "error": str(exc)[:300]}))

    # ------------------------------------------------------------------ per source
    def process_source(self, src: Source) -> None:
        res: dict[str, Any] = {}
        try:
            res["bronze"] = self.step("bronze_ingest", src.id, "bronze", lambda n: self.bronze_ingest(src, n))
            res["silver"] = self.step("silver_merge", src.id, "silver", lambda n: self.silver_merge(src))
        except StepFailed as sf:
            res["failed"] = {"step_id": sf.step_id, "error_class": sf.error_class, "error": str(sf.cause)[:500]}
        try:
            res["freshness"] = self.step("freshness_check", src.id, "quality", lambda n: self.freshness_check(src),
                                         retry=False)
        except StepFailed as sf:
            res.setdefault("failed", {"step_id": sf.step_id, "error_class": sf.error_class, "error": str(sf.cause)[:500]})
        self.results["sources"][src.id] = res
        self.flush()

    def bronze_ingest(self, src: Source, attempt: int) -> dict[str, Any]:
        bronze = self.cfg.t("bronze", src.id)
        self.ex.execute(sqlgen.bronze_ddl(self.cfg, src))
        point = self.inject.get(src.id)
        if point == "before_copy" and attempt == 1:
            raise TransientError("HTTP 503 Service Unavailable from partner gateway while listing files (simulated)")
        res = self.ex.execute(sqlgen.copy_into(self.cfg, src, self.run_id))
        copied = int(res[0].get("num_inserted_rows") or res[0].get("num_affected_rows") or 0) if res else 0
        self.log("copy_into_completed", "INFO", "bronze_ingest", src.id, attempt=attempt, rows_copied=copied)
        if point == "after_copy" and attempt == 1:
            raise TransientError("Connection reset by peer after COPY INTO committed; acknowledgement lost (simulated)")
        cols = table_columns(self.ex, bronze)
        files = self.ex.execute(
            f"SELECT _source_file AS source_file, max(_business_date) AS business_date, count(*) AS n FROM {bronze} "
            f"WHERE _batch_id = {lit(self.run_id)} GROUP BY 1 ORDER BY 1") if cols else []
        drift = sorted(c for c in cols if c not in src.contract and c not in METADATA_COLUMNS)
        missing = sorted(c for c in src.contract if c not in cols) if cols else []
        if drift:
            self.log("schema_drift_detected", "WARN", "bronze_ingest", src.id, new_columns=drift,
                     action="retained in Bronze; promotion to Silver requires APPROVE_SCHEMA_CHANGE")
        if missing and files:
            self.log("contract_columns_missing", "ERROR", "bronze_ingest", src.id, missing_columns=missing)
        rows = sum(int(f["n"]) for f in files)
        return {"rows_in": rows, "rows_out": rows, "rows_copied_this_attempt": copied, "files_loaded": len(files),
                "files": [str(f["source_file"]).rsplit("/", 1)[-1] for f in files], "drift_columns": drift,
                "missing_columns": missing}

    def _ensure_silver_columns(self, src: Source) -> None:
        silver = self.cfg.t("silver", src.id)
        existing = table_columns(self.ex, silver)
        missing = [(c, t) for c, t in src.contract.items() if c not in existing]
        if existing and missing:
            self.ex.execute(f"ALTER TABLE {silver} ADD COLUMNS ({', '.join(f'{q(c)} {t.upper()}' for c, t in missing)})")
            self.log("silver_contract_extended", "INFO", "silver_merge", src.id, columns=[c for c, _ in missing])

    def silver_merge(self, src: Source) -> dict[str, Any]:
        cfg, ex = self.cfg, self.ex
        cols = table_columns(ex, cfg.t("bronze", src.id))
        if not cols:
            return {"rows_in": 0, "rows_out": 0, "pending_batches": 0, "note": "no bronze data yet"}
        self._ensure_silver_columns(src)
        pending = sorted(str(r["_batch_id"]) for r in ex.execute(sqlgen.pending_batches(cfg, src)))
        if not pending:
            return {"rows_in": 0, "rows_out": 0, "pending_batches": 0}
        drift = sorted(c for c in cols if c not in src.contract and c not in METADATA_COLUMNS)
        ex.execute(sqlgen.stage_sql(cfg, src, pending, cols))
        merged = ex.execute(sqlgen.merge_silver(cfg, src))
        ex.execute(sqlgen.merge_quarantine(cfg, src))
        ex.execute(sqlgen.merge_ledger(cfg, src, self.run_id))
        ex.execute(sqlgen.merge_batch_metrics(cfg, src, self.run_id, pending, drift))
        metrics = ex.execute(f"SELECT * FROM {cfg.t('ops', 'batch_metrics')} WHERE run_id = {lit(self.run_id)} "
                             f"AND source_id = {lit(src.id)}")
        self._write_dq_results(src, metrics, drift, [c for c in src.contract if c not in cols])
        ex.execute(sqlgen.commit_batches(cfg, src, pending, self.run_id, utcnow()))
        disp = {d.lower(): sum(int(m.get(d.lower()) or 0) for m in metrics) for d in sqlgen.DISPOSITIONS}
        total = sum(int(m.get("rows_total") or 0) for m in metrics)
        conserved = all(bool(m.get("conservation_ok")) for m in metrics)
        if not conserved:
            self.log("row_conservation_failed", "ERROR", "silver_merge", src.id, dispositions=disp)
        m0 = merged[0] if merged else {}
        return {"rows_in": total, "rows_out": disp["inserted"] + disp["updated"], "pending_batches": len(pending),
                "files": len(metrics), "conservation_ok": conserved, "dispositions": disp,
                "merge_inserted": m0.get("num_inserted_rows"), "merge_updated": m0.get("num_updated_rows")}

    def _dq_row(self, src_id: str, source_file: str | None, business_date: Any, rule_id: str, dimension: str,
                on_fail: str, failed: int, total: int, tolerance: float, status: str, details: Any = None) -> dict:
        return {"run_id": self.run_id, "source_id": src_id, "source_file": source_file,
                "business_date": to_date(business_date), "rule_id": rule_id, "dimension": dimension, "on_fail": on_fail,
                "failed_count": int(failed), "total_count": int(total),
                "fail_rate": round(failed / total, 6) if total else 0.0, "tolerance": float(tolerance), "status": status,
                "details": json.dumps(details, default=str) if details is not None else None, "checked_at": utcnow()}

    def _insert_dq(self, rows: list[dict]) -> None:
        cols = ["run_id", "source_id", "source_file", "business_date", "rule_id", "dimension", "on_fail",
                "failed_count", "total_count", "fail_rate", "tolerance", "status", "details", "checked_at"]
        for i in range(0, len(rows), 400):
            self.ex.execute(sqlgen.insert_values(self.cfg.t("ops", "dq_results"), cols, rows[i:i + 400]))

    def _write_dq_results(self, src: Source, metrics: list[dict], drift: list[str], missing: list[str]) -> None:
        fails = {(r["source_file"], r["rule_id"]): int(r["failed"])
                 for r in self.ex.execute(sqlgen.dq_failures(self.cfg, src))}
        p = src.id.upper()
        rows: list[dict] = []
        for m in metrics:
            f, bd = m["source_file"], m["business_date"]
            total = int(m["rows_total"] or 0)
            dup_in, dup_rep = int(m["duplicate_in_batch"] or 0), int(m["duplicate_replay"] or 0)
            evaluated = total - dup_in - dup_rep
            for rule in src.all_rules():
                failed = fails.get((f, rule.id), 0)
                rate = failed / evaluated if evaluated else 0.0
                status = ("PASS" if failed == 0 else "WITHIN_TOLERANCE" if rate <= rule.tolerance
                          else "FAIL" if rule.on_fail == "quarantine" else "WARN")
                rows.append(self._dq_row(src.id, f, bd, rule.id, rule.dimension, rule.on_fail, failed, evaluated,
                                         rule.tolerance, status))
            rows.append(self._dq_row(src.id, f, bd, f"{p}_UNIQUENESS_IN_FILE", "uniqueness", "warn", dup_in, total, 0.0,
                                     "PASS" if dup_in == 0 else "WARN"))
            replay_status = "PASS" if dup_rep == 0 else ("FAIL" if total and dup_rep / total >= 0.5 else "WARN")
            rows.append(self._dq_row(src.id, f, bd, f"{p}_UNIQUENESS_REPLAY", "uniqueness", "warn", dup_rep, total, 0.0,
                                     replay_status))
            bronze_rows = int(m.get("bronze_rows") or 0)
            ok = bool(m.get("conservation_ok"))
            rows.append(self._dq_row(src.id, f, bd, f"{p}_RECON_ROW_CONSERVATION", "reconciliation", "quarantine",
                                     0 if ok else max(1, abs(bronze_rows - total)), bronze_rows, 0.0,
                                     "PASS" if ok else "FAIL",
                                     {"bronze_rows": bronze_rows, "classified_rows": total,
                                      "dispositions": {d.lower(): m.get(d.lower()) for d in sqlgen.DISPOSITIONS}}))
            drift_values = int(m.get("drift_values") or 0)
            rows.append(self._dq_row(src.id, f, bd, f"{p}_SCHEMA_CONTRACT_DRIFT", "schema", "warn", drift_values, total,
                                     0.0, "PASS" if drift_values == 0 else "WARN", {"new_columns": drift}))
            if missing:
                rows.append(self._dq_row(src.id, f, bd, f"{p}_SCHEMA_CONTRACT_MISSING", "schema", "quarantine", total,
                                         total, 0.0, "FAIL", {"missing_columns": missing}))
        self._insert_dq(rows)

    def freshness_check(self, src: Source) -> dict[str, Any]:
        bronze = self.cfg.t("bronze", src.id)
        latest = None
        if table_columns(self.ex, bronze):
            r = self.ex.execute(f"SELECT max(_business_date) AS latest FROM {bronze}")
            latest = to_date(r[0]["latest"]) if r else None
        lag = ((self.as_of - datetime.combine(latest + timedelta(days=1), datetime.min.time())).total_seconds() / 3600
               if latest else None)
        status = "PASS" if lag is not None and lag <= src.freshness_sla_hours else "FAIL"
        expected = (self.as_of - timedelta(days=1)).date()
        details = {"latest_business_date": latest, "expected_business_date": expected,
                   "lag_hours": round(lag, 1) if lag is not None else None, "sla_hours": src.freshness_sla_hours,
                   "as_of": self.as_of}
        self._insert_dq([self._dq_row(src.id, None, latest, f"{src.id.upper()}_FRESHNESS_SLA", "freshness", "warn",
                                      0 if status == "PASS" else 1, 1, 0.0, status, details)])
        if status == "FAIL":
            self.log("freshness_breach", "WARN", "freshness_check", src.id, **details)
        return {"status": status, **{k: (str(v) if isinstance(v, (date, datetime)) else v) for k, v in details.items()}}

    # ------------------------------------------------------------------ gold
    def publish_gold(self) -> None:
        for model in self.cfg.gold_models:
            try:
                self.results["gold"][model.id] = self.step(f"gold_{model.id}", None, "gold",
                                                           lambda n, m=model: self._publish_model(m))
            except StepFailed as sf:
                self.results["gold"][model.id] = {"failed": {"error_class": sf.error_class, "error": str(sf.cause)[:500]}}
        self.flush()

    def _publish_model(self, model: GoldModel) -> dict[str, Any]:
        cfg, ex = self.cfg, self.ex
        if model.mode == "full":
            ex.execute(sqlgen.gold_sql(cfg, model, self.run_id))
            n = ex.execute(f"SELECT count(*) AS n FROM {cfg.catalog}.{model.table}")[0]["n"]
            return {"rows_in": int(n), "rows_out": int(n), "mode": "full"}
        state = cfg.t("ops", "gold_publish_state")
        touched = ([to_date(r["d"]) for r in ex.execute(sqlgen.render(cfg, model.affected_dates_sql, self.run_id))]
                   if model.affected_dates_sql else [])
        held = [to_date(r["business_date"]) for r in ex.execute(
            f"SELECT business_date FROM {state} WHERE model_id = {lit(model.id)} AND status = 'BLOCKED'")]
        affected = sorted({d for d in touched + held if d})
        if not affected:
            return {"rows_in": 0, "rows_out": 0, "published_dates": [], "blocked_dates": []}
        blocked: dict[date, str] = {}
        for req in model.requires:
            if req.get("check") == "reference_extract_for_date":
                rows = ex.execute(f"SELECT DISTINCT business_date FROM {cfg.t('ops', 'record_ledger')} "
                                  f"WHERE source_id = {lit(req['source'])} "
                                  f"AND business_date IN ({sqlgen.date_list(affected)})")
                available = {to_date(r["business_date"]) for r in rows}
                for d in affected:
                    if d not in available:
                        blocked[d] = f"reference extract '{req['source']}' for {d} has not landed"
        publish = [d for d in affected if d not in blocked]
        if publish:
            ex.execute(sqlgen.gold_sql(cfg, model, self.run_id, [str(d) for d in publish]))
        now = utcnow()
        state_rows = ([(d, "PUBLISHED", None) for d in publish] + [(d, "BLOCKED", r) for d, r in blocked.items()])
        values = ", ".join(f"({lit(model.id)}, {lit(d)}, {lit(s)}, {lit(r)}, {lit(self.run_id)}, {lit(now)})"
                           for d, s, r in state_rows)
        ex.execute(f"""MERGE INTO {state} t
USING (SELECT * FROM VALUES {values} AS v(model_id, business_date, status, reason, run_id, updated_at)) s
ON t.model_id = s.model_id AND t.business_date = s.business_date
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *""")
        recon: dict[str, Any] = {}
        if publish:
            dl = sqlgen.date_list([str(d) for d in publish])
            r = ex.execute(f"""SELECT
  (SELECT coalesce(sum(bookings), 0) FROM {cfg.catalog}.{model.table} WHERE booking_date IN ({dl})) AS gold_bookings,
  (SELECT count(*) FROM {cfg.t('silver', 'bookings')} WHERE to_date(created_at) IN ({dl})) AS silver_bookings,
  (SELECT coalesce(sum(gross_booking_value), 0) FROM {cfg.catalog}.{model.table} WHERE booking_date IN ({dl})) AS gold_value,
  (SELECT coalesce(CAST(sum(total_amount) AS DECIMAL(18,2)), 0) FROM {cfg.t('silver', 'bookings')}
     WHERE to_date(created_at) IN ({dl})) AS silver_value""")[0]
            recon = {k: float(v) for k, v in r.items()}
            count_ok = int(recon["gold_bookings"]) == int(recon["silver_bookings"])
            value_ok = abs(recon["gold_value"] - recon["silver_value"]) < 0.01
            self._insert_dq([
                self._dq_row(f"gold.{model.id}", None, max(publish), "GOLD_RECON_BOOKING_COUNT", "reconciliation",
                             "quarantine", 0 if count_ok else 1, int(recon["silver_bookings"]), 0.0,
                             "PASS" if count_ok else "FAIL", {**recon, "dates": publish}),
                self._dq_row(f"gold.{model.id}", None, max(publish), "GOLD_RECON_BOOKING_VALUE", "reconciliation",
                             "quarantine", 0 if value_ok else 1, 1, 0.0, "PASS" if value_ok else "FAIL",
                             {**recon, "dates": publish}),
            ])
        if blocked:
            self.log("gold_dates_blocked", "WARN", f"gold_{model.id}", None,
                     blocked={str(d): r for d, r in blocked.items()})
        return {"rows_in": len(affected), "rows_out": len(publish), "published_dates": [str(d) for d in publish],
                "blocked_dates": [str(d) for d in blocked], "blocked_reasons": {str(d): r for d, r in blocked.items()},
                "recon": recon}
