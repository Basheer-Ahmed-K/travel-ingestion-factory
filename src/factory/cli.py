"""Command line for the Travel Ingestion Factory. Run via ``python tif.py <command>`` from the repo root.

  setup                       create schemas, landing volume, ops tables and sync the metadata registry
  deliver --stage STAGE       upload generated feed files (history | day1 | day2 | day2_late) to the landing volume
  run [--mode backfill|daily] [--as-of ISO] [--inject-transient SOURCE[:before_copy|after_copy]] [--no-ai]
  evaluate                    evaluate anomaly scoring against the planted, labelled history anomalies
  explain [--run-id R] [--incident ID] [--force]
  trace --booking-id ID       follow one booking from landing file to Gold
  status                      latest runs and open incidents
  reset --yes                 DEV ONLY: drop factory schemas and landing files
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

from . import sqlgen
from .config import load_config
from .engine import FactoryRunner, effective_config, utcnow

ROOT = Path(__file__).resolve().parents[2]


def make_executor(args: argparse.Namespace, cfg):
    if args.executor == "spark":
        from pyspark.sql import SparkSession

        from .executor import SparkExecutor

        return SparkExecutor(SparkSession.builder.getOrCreate(), cfg.catalog)
    from .executor import WarehouseExecutor

    return WarehouseExecutor(args.warehouse_id or cfg.warehouse_id, cfg.catalog, profile=args.profile)


def _landing_dirs(cfg, ex, args) -> None:
    for s in cfg.sources:
        path = f"{cfg.landing_root}/{s.path}".rstrip("/")
        if args.executor == "spark":
            os.makedirs(path, exist_ok=True)
        else:
            ex.w.files.create_directory(path)


def cmd_setup(cfg, ex, args) -> int:
    for stmt in sqlgen.setup_ddl(cfg):
        ex.execute(stmt)
    for stmt in sqlgen.sync_registry(cfg, utcnow()):
        ex.execute(stmt)
    _landing_dirs(cfg, ex, args)
    print(f"setup complete: catalog={cfg.catalog} sources={[s.id for s in cfg.sources]} config_hash={cfg.config_hash}")
    return 0


def cmd_deliver(cfg, ex, args) -> int:
    stage_dir = ROOT / "data" / "generated" / args.stage
    files = sorted(p for p in stage_dir.rglob("*") if p.is_file())
    if not files:
        print(f"no files for stage {args.stage}; run data_gen/generate_feeds.py first")
        return 1
    for p in files:
        target = f"{cfg.landing_root}/{p.parent.name}/{p.name}"
        if args.executor == "spark":
            Path(target).parent.mkdir(parents=True, exist_ok=True)
            Path(target).write_bytes(p.read_bytes())
        else:
            with open(p, "rb") as fh:
                ex.w.files.upload(target, fh, overwrite=True)
    print(f"delivered {len(files)} files from stage '{args.stage}' to {cfg.landing_root}")
    return 0


def _inject(values: list[str] | None) -> dict[str, str]:
    out = {}
    for v in values or []:
        if not v:
            continue
        src, _, point = v.partition(":")
        out[src] = point or "after_copy"
    return out


def cmd_run(cfg, ex, args) -> int:
    cfg = effective_config(ROOT, ex)
    runner = FactoryRunner(
        cfg, ex, run_mode=args.mode, as_of=datetime.fromisoformat(args.as_of) if args.as_of else None,
        triggered_by=args.triggered_by, executor_name=args.executor, inject_transient=_inject(args.inject_transient),
        enable_ai=not args.no_ai, only_sources=args.sources)
    res = runner.run()
    print("\n=== RUN SUMMARY ===")
    print(json.dumps({"run_id": res["run_id"], "status": res["status"], **res.get("summary", {})}, indent=2, default=str))
    return 0 if res["status"] in ("SUCCEEDED", "SUCCEEDED_WITH_INCIDENTS") else 1


def cmd_evaluate(cfg, ex, args) -> int:
    from .anomaly import build_features, evaluate, load_metrics, write_evaluation

    labels = json.loads((ROOT / "data" / "generated" / "labels.json").read_text(encoding="utf-8"))
    planted = {(a["source_id"], a["file"]) for a in labels["planted_history_anomalies"]}
    metrics = load_metrics(cfg, ex)
    metrics = metrics[metrics["business_date"].astype(str) <= args.until]
    ev = evaluate(build_features(metrics), planted, cfg.anomaly)
    write_evaluation(cfg, ex, ev)
    lines = [f"# Anomaly model evaluation ({utcnow():%Y-%m-%d %H:%M} UTC)", "",
             f"History batches: {ev['n_batches']} (files up to {args.until}); planted anomalies: {ev['n_positive']}", "",
             "| Method | TP | FP | FN | TN | Precision | Recall | F1 |", "|---|---|---|---|---|---|---|---|"]
    for m, v in ev["methods"].items():
        lines.append(f"| {m} | {v['tp']} | {v['fp']} | {v['fn']} | {v['tn']} | {v['precision']} | {v['recall']} | {v['f1']} |")
    lines += ["", "## Flagged or labelled batches", "",
              "| Source | File | Planted? | max robust z | score | robust flag | IForest flag | Top feature |",
              "|---|---|---|---|---|---|---|---|"]
    for d in ev["detail"]:
        top = (json.loads(d["top_features"]) or [{}])[0]
        lines.append(f"| {d['source_id']} | {d['file']} | {'yes' if d['label'] else 'no'} | {d['max_abs_z']} | "
                     f"{d['anomaly_score']} | {d['is_anomaly']} | {d['iforest_flag']} | "
                     f"{top.get('feature')} = {top.get('value')} (median {top.get('median')}) |")
    out = ROOT / "docs" / "evidence" / "model_evaluation.md"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines[:8 + len(ev["methods"])]))
    print(f"\nwritten: {out}")
    return 0


def cmd_explain(cfg, ex, args) -> int:
    from .incidents import explain_incidents

    print(json.dumps(explain_incidents(cfg, ex, run_id=args.run_id, incident_ids=args.incident, force=args.force),
                     indent=2))
    return 0


def cmd_trace(cfg, ex, args) -> int:
    from .trace import trace_booking

    print(json.dumps(trace_booking(cfg, ex, args.booking_id), indent=2, default=str))
    return 0


def cmd_status(cfg, ex, args) -> int:
    runs = ex.execute(f"SELECT run_id, run_mode, as_of, status, started_at, ended_at FROM {cfg.t('ops', 'pipeline_runs')} "
                      "ORDER BY started_at DESC LIMIT 6")
    for r in runs:
        print(f"{r['started_at']}  {r['run_id']:32s} {r['run_mode']:8s} as_of={r['as_of']}  {r['status']}")
    inc = ex.execute(f"SELECT priority, category, status, count(*) AS n FROM {cfg.t('ops', 'incidents')} "
                     "GROUP BY ALL ORDER BY priority, category")
    for r in inc:
        print(f"  {r['priority']} {r['category']:16s} {r['status']:10s} {r['n']}")
    return 0


def cmd_evidence(cfg, ex, args) -> int:
    """Write docs/evidence/run_evidence.md from the ops tables (reproducible test evidence)."""
    t = cfg.t

    def table(rows: list[dict], cols: list[str]) -> list[str]:
        if not rows:
            return ["_none_", ""]
        out = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
        for r in rows:
            out.append("| " + " | ".join(str(r.get(c, "")).replace("|", "/").replace("\n", " ")[:220] for c in cols) + " |")
        return out + [""]

    lines = [f"# Run evidence ({utcnow():%Y-%m-%d %H:%M} UTC)", "", "Generated by `python tif.py evidence` from the ops tables.",
             "", "## Runs", ""]
    runs = ex.execute(f"SELECT run_id, run_mode, as_of, triggered_by, executor, status, started_at, ended_at "
                      f"FROM {t('ops', 'pipeline_runs')} ORDER BY started_at")
    lines += table(runs, ["run_id", "run_mode", "as_of", "executor", "triggered_by", "status", "started_at"])
    for run in runs:
        rid = run["run_id"]
        lines += [f"## {rid} ({run['run_mode']}, as of {run['as_of']}) - {run['status']}", "",
                  "### Record accounting per file (rows_total = sum of dispositions = bronze_rows)", ""]
        lines += table(ex.execute(
            f"SELECT source_id, regexp_extract(source_file, '[^/]+$', 0) AS file, rows_total, bronze_rows, inserted, "
            f"updated, unchanged, superseded, duplicate_in_batch, duplicate_replay, quarantined, late_rows, drift_columns, "
            f"conservation_ok FROM {t('ops', 'batch_metrics')} WHERE run_id = '{rid}' ORDER BY source_id, file LIMIT 12"),
            ["source_id", "file", "rows_total", "bronze_rows", "inserted", "updated", "unchanged", "superseded",
             "duplicate_in_batch", "duplicate_replay", "quarantined", "late_rows", "drift_columns", "conservation_ok"])
        lines += ["### Steps that retried or failed", ""]
        lines += table(ex.execute(
            f"SELECT step_id, source_id, attempt, status, error_class, left(error_message, 160) AS error FROM "
            f"{t('ops', 'step_runs')} WHERE run_id = '{rid}' AND status <> 'SUCCEEDED' ORDER BY started_at"),
            ["step_id", "source_id", "attempt", "status", "error_class", "error"])
        lines += ["### Failed / warning checks", ""]
        lines += table(ex.execute(
            f"SELECT source_id, regexp_extract(coalesce(source_file, ''), '[^/]+$', 0) AS file, rule_id, dimension, "
            f"status, failed_count, total_count FROM {t('ops', 'dq_results')} WHERE run_id = '{rid}' "
            "AND status IN ('FAIL', 'WARN') ORDER BY source_id, rule_id LIMIT 25"),
            ["source_id", "file", "rule_id", "dimension", "status", "failed_count", "total_count"])
        lines += ["### Incidents (deterministic detection) and AI explanations", ""]
        lines += table(ex.execute(
            f"SELECT incident_id, priority, risk_score, category, error_class, title, recommended_action, ai_next_action, "
            f"ai_confidence, ai_grounded_ratio, ai_summary FROM {t('ops', 'incidents')} WHERE run_id = '{rid}' "
            "ORDER BY risk_score DESC"),
            ["incident_id", "priority", "risk_score", "category", "error_class", "title", "recommended_action",
             "ai_next_action", "ai_confidence", "ai_grounded_ratio", "ai_summary"])
    lines += ["## Gold publish state (held dates)", ""]
    lines += table(ex.execute(f"SELECT model_id, business_date, status, reason, run_id FROM "
                              f"{t('ops', 'gold_publish_state')} WHERE status = 'BLOCKED' OR business_date >= '2026-12-14' "
                              "ORDER BY business_date"), ["model_id", "business_date", "status", "reason", "run_id"])
    lines += ["## Approval audit trail", ""]
    lines += table(ex.execute(f"SELECT event_ts, request_id, incident_id, action, event_type, actor FROM "
                              f"{t('ops', 'action_audit')} ORDER BY event_ts"),
                   ["event_ts", "request_id", "incident_id", "action", "event_type", "actor"])
    lines += ["## AI usage", ""]
    lines += table(ex.execute(f"SELECT model, count(*) AS calls, sum(CASE WHEN ok THEN 1 ELSE 0 END) AS ok_calls, "
                              f"sum(prompt_chars) AS prompt_chars, sum(response_chars) AS response_chars, "
                              f"round(avg(latency_ms)) AS avg_latency_ms FROM {t('ops', 'ai_calls')} GROUP BY model"),
                   ["model", "calls", "ok_calls", "prompt_chars", "response_chars", "avg_latency_ms"])
    out = ROOT / "docs" / "evidence" / "run_evidence.md"
    out.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"written: {out}")
    return 0


def cmd_genie_sync(cfg, ex, args) -> int:
    """Create or update the 'Ask the factory' Genie space from config/assistant.yml."""
    import re

    from .assistant import build_serialized_space, load_assistant

    acfg = load_assistant(ROOT)
    payload = build_serialized_space(acfg, cfg.catalog)
    if acfg.space_id:
        space = ex.w.genie.update_space(acfg.space_id, serialized_space=payload, title=acfg.title,
                                        description=acfg.description, warehouse_id=cfg.warehouse_id)
        action = "updated"
    else:
        me = ex.w.current_user.me().user_name
        space = ex.w.genie.create_space(warehouse_id=cfg.warehouse_id, serialized_space=payload, title=acfg.title,
                                        description=acfg.description, parent_path=f"/Workspace/Users/{me}")
        path = ROOT / "config" / "assistant.yml"
        text = path.read_text(encoding="utf-8")
        path.write_text(re.sub(r'(space_id:\s*)"[^"]*"', rf'\g<1>"{space.space_id}"', text, count=1), encoding="utf-8")
        action = "created"
    print(f"Genie space {action}: {space.space_id} ({len(acfg.tables)} tables, {len(acfg.certified)} trusted questions)")
    print(f"open: {ex.w.config.host}/genie/rooms/{space.space_id}")
    return 0


def cmd_assistant_eval(cfg, ex, args) -> int:
    """Ask Genie paraphrased questions and check each answer against the certified SQL result."""
    import time

    from .assistant import ask_genie, check_answer, load_assistant

    acfg = load_assistant(ROOT)
    if not acfg.space_id:
        print("no Genie space configured; run: python tif.py genie-sync")
        return 1
    results = []
    for cq in acfg.certified:
        question = cq.paraphrase or cq.question
        expected = ex.execute(cq.render(cfg.catalog))
        ans: dict[str, Any] = {"sql": None, "text": "", "latency_s": None}
        ok, why = False, ""
        for attempt in range(3):
            try:
                ans = ask_genie(ex.w, acfg.space_id, question)
                ok, why = check_answer(cq, expected, ans["columns"], ans["rows"])
                break
            except Exception as exc:  # noqa: BLE001 - throttling (429) is retried, anything else is reported
                why = f"Genie error: {str(exc)[:200]}"
                if "429" not in str(exc) and "RESOURCE_EXHAUSTED" not in str(exc):
                    break
                time.sleep(20 * (attempt + 1))
        results.append({"cq": cq, "question": question, "ok": ok, "why": why, "ans": ans, "expected": expected})
        print(f"{'PASS' if ok else 'MISS'}  {cq.id:24s} {why} ({ans.get('latency_s')}s)")
    passed = sum(r["ok"] for r in results)
    now = utcnow()
    history_path = ROOT / "docs" / "evidence" / "assistant_evaluation_runs.jsonl"
    run = {"run_at": f"{now:%Y-%m-%d %H:%M} UTC", "space_id": acfg.space_id, "passed": passed, "total": len(results),
           "results": [{"id": r["cq"].id, "question": r["question"], "ok": r["ok"], "check": r["why"],
                        "latency_s": r["ans"].get("latency_s"), "genie_sql": r["ans"].get("sql"),
                        "genie_columns": r["ans"].get("columns"), "genie_rows": (r["ans"].get("rows") or [])[:25],
                        "certified_rows": [{k: (None if v is None else str(v)) for k, v in row.items()}
                                           for row in r["expected"][:25]]} for r in results]}
    with history_path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(run) + "\n")
    history = [json.loads(x) for x in history_path.read_text(encoding="utf-8").splitlines() if x.strip()]
    lines = [f"# Ask the factory: Genie answer accuracy ({now:%Y-%m-%d %H:%M} UTC)", "",
             f"Genie space `{acfg.space_id}`. Each question below is a **paraphrase** of a certified question (the "
             "exact wording is not used), asked in a fresh conversation. Genie's result table is checked against the "
             "result of the certified SQL in `config/assistant.yml`: PASS means every certified value in the checked "
             "columns appears in Genie's result.", "",
             f"**Result: {passed} of {len(results)} answers match the certified result.**", "",
             "| # | Question asked | Certified question | Result | Check | Latency (s) |",
             "|---|---|---|---|---|---|"]
    for i, r in enumerate(results, start=1):
        lines.append(f"| {i} | {r['question']} | {r['cq'].question} | {'PASS' if r['ok'] else 'MISS'} | "
                     f"{r['why']} | {r['ans'].get('latency_s')} |")
    lines += ["", "## How the check works", "",
              "- Values are compared after normalisation: numbers rounded to 2 decimals, text lower-cased.",
              "- Only the `check_columns` of the first `check_rows` certified rows are required; null certified values "
              "carry no information and are not required.",
              "- When the certified result is empty, Genie passes with no rows, or with an aggregate whose numeric "
              "cells are all zero (for example `count = 0`).",
              "- Genie is non-deterministic, so every run is kept in `assistant_evaluation_runs.jsonl` with the raw "
              "Genie and certified rows; the table below lists all runs, including those scored by an earlier, "
              "stricter checker.", "",
              "## Run history", "", "| Run (UTC) | Passed | Not passed (reason) |", "|---|---|---|"]
    for h in history:
        misses = "; ".join(f"{x['id']} ({x['check']})" for x in h["results"] if not x["ok"]) or "-"
        lines.append(f"| {h['run_at']} | {h['passed']} of {h['total']} | {misses} |")
    lines += ["", "## Genie answers and generated SQL", ""]
    for i, r in enumerate(results, start=1):
        text = (r["ans"].get("text") or "").replace("\n", " ").strip()
        lines += [f"### {i}. {r['question']}", "", f"- Result: **{'PASS' if r['ok'] else 'MISS'}** ({r['why']})",
                  f"- Genie answer: {text[:600] or '(no text)'}", "", "```sql",
                  (r["ans"].get("sql") or "-- no SQL returned").strip(), "```", ""]
    out = ROOT / "docs" / "evidence" / "assistant_evaluation.md"
    out.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"\n{passed}/{len(results)} PASS - written: {out}")
    return 0


def cmd_reset(cfg, ex, args) -> int:
    if not args.yes:
        print("refusing to reset without --yes")
        return 1
    for schema in ("bronze", "silver", "gold", "ops"):
        ex.execute(f"DROP SCHEMA IF EXISTS {cfg.catalog}.{schema} CASCADE")
    if args.executor != "spark":
        for s in cfg.sources:
            path = f"{cfg.landing_root}/{s.path}".rstrip("/")
            try:
                for f in ex.w.files.list_directory_contents(path):
                    if not f.is_directory:
                        ex.w.files.delete(f.path)
            except Exception as exc:  # noqa: BLE001
                print(f"skip {path}: {exc}")
    print("reset complete")
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="tif", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--profile", default=os.environ.get("DATABRICKS_CONFIG_PROFILE"))
    ap.add_argument("--warehouse-id", default=os.environ.get("TIF_WAREHOUSE_ID"))
    ap.add_argument("--executor", choices=["warehouse", "spark"], default="warehouse")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("setup")
    p = sub.add_parser("deliver")
    p.add_argument("--stage", required=True, choices=["history", "day1", "day2", "day2_late"])
    p = sub.add_parser("run")
    p.add_argument("--mode", default="daily", choices=["daily", "backfill"])
    p.add_argument("--as-of", default=None, help="logical run time, e.g. 2026-12-18T06:00:00")
    p.add_argument("--inject-transient", action="append", help="SOURCE[:before_copy|after_copy]")
    p.add_argument("--no-ai", action="store_true")
    p.add_argument("--sources", nargs="*")
    p.add_argument("--triggered-by", default=os.environ.get("USERNAME") or os.environ.get("USER") or "cli")
    p = sub.add_parser("evaluate")
    p.add_argument("--until", default="2026-12-16")
    p = sub.add_parser("explain")
    p.add_argument("--run-id")
    p.add_argument("--incident", action="append")
    p.add_argument("--force", action="store_true")
    p = sub.add_parser("trace")
    p.add_argument("--booking-id", required=True)
    sub.add_parser("status")
    sub.add_parser("evidence")
    sub.add_parser("genie-sync")
    sub.add_parser("assistant-eval")
    p = sub.add_parser("reset")
    p.add_argument("--yes", action="store_true")
    args = ap.parse_args(argv)
    cfg = load_config(ROOT)
    ex = make_executor(args, cfg)
    handlers: dict[str, Any] = {"setup": cmd_setup, "deliver": cmd_deliver, "run": cmd_run, "evaluate": cmd_evaluate,
                                "explain": cmd_explain, "trace": cmd_trace, "status": cmd_status, "reset": cmd_reset,
                                "evidence": cmd_evidence, "genie-sync": cmd_genie_sync,
                                "assistant-eval": cmd_assistant_eval}
    return handlers[args.cmd](cfg, ex, args)


if __name__ == "__main__":
    sys.exit(main())
