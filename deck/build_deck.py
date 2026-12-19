"""Build the hackathon deck (PPTX, editable / importable into Canva) from live numbers in the ops tables.

Usage: python deck/build_deck.py --profile hackathon   ->  deck/Travel_Ingestion_Factory_DE-017.pptx
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_CONNECTOR, MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
from pptx.util import Emu, Inches, Pt

ROOT = Path(__file__).resolve().parents[1]
CACHE = ROOT / "deck" / "numbers.json"
sys.path.insert(0, str(ROOT / "src"))

NAVY, ORANGE, TEAL = RGBColor(0x0B, 0x1F, 0x33), RGBColor(0x0F, 0x76, 0x6E), RGBColor(0x2B, 0x6C, 0xB0)
GREY, LIGHT, WHITE, DARK = RGBColor(0x4A, 0x5B, 0x6C), RGBColor(0xF5, 0xF7, 0xFA), RGBColor(0xFF, 0xFF, 0xFF), RGBColor(0x0B, 0x1F, 0x33)
P_COLOR = {"P1": RGBColor(0xD6, 0x45, 0x45), "P2": RGBColor(0xE0, 0x8E, 0x2B), "P3": RGBColor(0xC9, 0x9A, 0x22)}


# ----------------------------------------------------------------------------------------- numbers
def load_numbers(profile: str | None) -> dict:
    n = {"history_records": 36773, "history_files": 132, "eval": {}, "incidents": [], "day2_files": [],
         "recon": {"gold_bookings": 11273, "gold_value": 6204277.49}, "ai_calls": 0}
    try:
        from factory.config import load_config
        from factory.executor import WarehouseExecutor

        cfg = load_config(ROOT)
        ex = WarehouseExecutor(cfg.warehouse_id, cfg.catalog, profile=profile)
        t = cfg.t
        runs = ex.execute(f"SELECT run_id, run_mode, as_of FROM {t('ops', 'pipeline_runs')} ORDER BY started_at")
        backfill = next((r["run_id"] for r in runs if r["run_mode"] == "backfill"), None)
        day2 = next((r["run_id"] for r in runs if str(r["as_of"]).startswith("2026-12-19T06")), None)
        if backfill:
            r = ex.execute(f"SELECT sum(rows_total) AS rows, count(*) AS files FROM {t('ops', 'batch_metrics')} "
                           f"WHERE run_id = '{backfill}'")[0]
            n["history_records"], n["history_files"] = int(r["rows"]), int(r["files"])
        for r in ex.execute(f"SELECT method, precision, recall, f1, tp, fp, fn FROM {t('ops', 'model_evaluation')} "
                            "ORDER BY evaluated_at DESC LIMIT 2"):
            n["eval"][r["method"]] = r
        if day2:
            n["incidents"] = ex.execute(
                f"SELECT priority, risk_score, category, title, ai_next_action, ai_grounded_ratio FROM "
                f"{t('ops', 'incidents')} WHERE run_id = '{day2}' ORDER BY risk_score DESC")
            n["day2_files"] = ex.execute(
                f"SELECT source_id, regexp_extract(source_file, '[^/]+$', 0) AS file, rows_total, inserted, updated, "
                f"superseded, duplicate_replay, quarantined, late_rows, conservation_ok FROM {t('ops', 'batch_metrics')} "
                f"WHERE run_id = '{day2}' ORDER BY source_id, file")
        rec = ex.execute(f"SELECT details FROM {t('ops', 'dq_results')} WHERE rule_id = 'GOLD_RECON_BOOKING_VALUE' "
                         "ORDER BY checked_at DESC LIMIT 1")
        if rec:
            n["recon"] = json.loads(rec[0]["details"])
        n["ai_calls"] = int(ex.execute(f"SELECT count(*) AS n FROM {t('ops', 'ai_calls')}")[0]["n"])
        CACHE.write_text(json.dumps(n, indent=2, default=str) + "\n", encoding="utf-8")
    except Exception as exc:  # noqa: BLE001 - the deck still builds with the last known figures
        if CACHE.exists():
            n = json.loads(CACHE.read_text(encoding="utf-8"))
            print(f"warning: workspace not reachable, using {CACHE.name} ({str(exc)[:120]})")
        else:
            print(f"warning: using fallback numbers ({str(exc)[:120]})")
    return n


def load_assistant_benchmark() -> dict:
    """Latest Genie benchmark run plus the run history (docs/evidence/assistant_evaluation_runs.jsonl)."""
    path = ROOT / "docs" / "evidence" / "assistant_evaluation_runs.jsonl"
    runs = [json.loads(x) for x in path.read_text(encoding="utf-8").splitlines() if x.strip()] if path.exists() else []
    if not runs:
        return {}
    last = runs[-1]
    lat = sorted(r["latency_s"] for r in last["results"] if r.get("latency_s"))
    return {"passed": last["passed"], "total": last["total"], "runs": runs,
            "median_latency": lat[len(lat) // 2] if lat else None}


# ------------------------------------------------------------------------------------------ helpers
def text(slide, x, y, w, h, value, size=16, bold=False, color=DARK, align=PP_ALIGN.LEFT, font="Segoe UI"):
    box = slide.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h))
    tf = box.text_frame
    tf.word_wrap = True
    lines = value if isinstance(value, list) else [value]
    for i, line in enumerate(lines):
        p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        p.alignment = align
        r = p.add_run()
        r.text = line
        r.font.size, r.font.bold, r.font.color.rgb, r.font.name = Pt(size), bold, color, font
        p.space_after = Pt(6)
    return box


def bullets(slide, x, y, w, h, items, size=15, color=DARK):
    box = slide.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h))
    tf = box.text_frame
    tf.word_wrap = True
    for i, item in enumerate(items):
        p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        bold, body = (item.split("|", 1) + [""])[:2] if "|" in item else ("", item)
        if bold:
            r = p.add_run()
            r.text = "▪ " + bold
            r.font.bold, r.font.size, r.font.color.rgb, r.font.name = True, Pt(size), NAVY, "Segoe UI"
        r = p.add_run()
        r.text = (" " + body) if bold else "▪ " + body
        r.font.size, r.font.color.rgb, r.font.name = Pt(size), color, "Segoe UI"
        p.space_after = Pt(8)
    return box


def card(slide, x, y, w, h, title, body, fill=LIGHT, accent=ORANGE, title_size=15, body_size=12):
    s = slide.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(x), Inches(y), Inches(w), Inches(h))
    s.adjustments[0] = 0.08
    s.fill.solid()
    s.fill.fore_color.rgb = fill
    s.line.color.rgb = accent
    s.line.width = Pt(1.5)
    tf = s.text_frame
    tf.word_wrap = True
    tf.vertical_anchor = MSO_ANCHOR.TOP
    tf.margin_left = tf.margin_right = Inches(0.12)
    tf.margin_top = Inches(0.1)
    p = tf.paragraphs[0]
    r = p.add_run()
    r.text = title
    r.font.bold, r.font.size, r.font.color.rgb, r.font.name = True, Pt(title_size), NAVY, "Segoe UI"
    if body:
        p2 = tf.add_paragraph()
        r2 = p2.add_run()
        r2.text = body
        r2.font.size, r2.font.color.rgb, r2.font.name = Pt(body_size), DARK, "Segoe UI"
    return s


def arrow(slide, x1, y1, x2, y2, color=GREY):
    c = slide.shapes.add_connector(MSO_CONNECTOR.STRAIGHT, Inches(x1), Inches(y1), Inches(x2), Inches(y2))
    c.line.color.rgb = color
    c.line.width = Pt(2)
    line = c.line._get_or_add_ln()
    tail = line.makeelement("{http://schemas.openxmlformats.org/drawingml/2006/main}tailEnd", {"type": "triangle"})
    line.append(tail)
    return c


def table(slide, x, y, w, rows, col_widths, size=11, header_fill=NAVY):
    shape = slide.shapes.add_table(len(rows), len(rows[0]), Inches(x), Inches(y), Inches(w), Inches(0.3 * len(rows)))
    tbl = shape.table
    for j, cw in enumerate(col_widths):
        tbl.columns[j].width = Inches(cw)
    for i, row in enumerate(rows):
        for j, val in enumerate(row):
            cell = tbl.cell(i, j)
            cell.text = str(val)
            para = cell.text_frame.paragraphs[0]
            para.runs[0].font.size = Pt(size)
            para.runs[0].font.name = "Segoe UI"
            if i == 0:
                cell.fill.solid()
                cell.fill.fore_color.rgb = header_fill
                para.runs[0].font.color.rgb = WHITE
                para.runs[0].font.bold = True
    return tbl


def new_slide(prs, title, kicker=None, notes=""):
    slide = prs.slides.add_slide(prs.slide_layouts[6])
    band = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, 0, 0, prs.slide_width, Inches(0.95))
    band.fill.solid()
    band.fill.fore_color.rgb = NAVY
    band.line.fill.background()
    bar = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, 0, Inches(0.95), prs.slide_width, Inches(0.06))
    bar.fill.solid()
    bar.fill.fore_color.rgb = ORANGE
    bar.line.fill.background()
    text(slide, 0.45, 0.14, 11.5, 0.7, title, size=26, bold=True, color=WHITE)
    if kicker:
        text(slide, 0.45, 1.1, 12.4, 0.5, kicker, size=14, color=GREY)
    text(slide, 10.6, 7.05, 2.6, 0.35, "DE-017 · Travel Ingestion Factory", size=9, color=GREY, align=PP_ALIGN.RIGHT)
    if notes:
        slide.notes_slide.notes_text_frame.text = notes
    return slide


# -------------------------------------------------------------------------------------------- deck
def build(n: dict, out: Path) -> None:
    prs = Presentation()
    prs.slide_width, prs.slide_height = Inches(13.333), Inches(7.5)

    # 1 title
    s = prs.slides.add_slide(prs.slide_layouts[6])
    bg = s.shapes.add_shape(MSO_SHAPE.RECTANGLE, 0, 0, prs.slide_width, prs.slide_height)
    bg.fill.solid()
    bg.fill.fore_color.rgb = NAVY
    bg.line.fill.background()
    stripe = s.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(0.6), Inches(3.55), Inches(1.6), Inches(0.08))
    stripe.fill.solid()
    stripe.fill.fore_color.rgb = ORANGE
    stripe.line.fill.background()
    text(s, 0.6, 1.6, 12, 1.0, "Travel Ingestion Factory", size=46, bold=True, color=WHITE)
    text(s, 0.6, 2.55, 12, 0.9, "One metadata-driven engine · every record explained · human-approved recovery",
         size=22, color=RGBColor(0xDD, 0xE3, 0xE6))
    text(s, 0.6, 3.9, 12, 1.2, ["DE-017 · Metadata-Driven Ingestion Factory – Travel",
                                "Diggibyte AI Day · 19 December 2026 · Basheer Ahmed K"], size=16,
         color=RGBColor(0xB8, 0xC4, 0xCA))
    text(s, 0.6, 6.4, 12, 0.6, "Built on Databricks: Unity Catalog · serverless SQL & Jobs · Databricks Apps · AI/BI · "
                               "ai_query (Claude Sonnet 5.5)", size=12, color=RGBColor(0x9F, 0xAE, 0xB5))
    s.notes_slide.notes_text_frame.text = ("We did not build four pipelines; we built one reusable factory that explains "
                                           "every record, detects abnormal batches and recovers through approved actions.")

    # 2 problem
    s = new_slide(prs, "The problem", "A travel enterprise runs on four feeds - and on manual checks to trust them",
                  "Set the scene: data arrives from CRM/ERP, partner channels, the payment gateway and MDM.")
    bullets(s, 0.5, 1.7, 6.2, 4.8, [
        "Four feeds, three formats|CRM/ERP bookings (CSV), partner status events (JSON), gateway settlements "
        "(Parquet), MDM property reference (CSV)",
        "One-off pipelines|every new feed means new code and new failure modes",
        "Fragmented alerts|spreadsheets and manual checks; problems found by consumers",
        "No triage|a 503, a bad file and a missing dependency all look like 'the job failed'",
        "Low trust|nobody can prove the revenue report counts every booking exactly once"])
    card(s, 7.2, 1.8, 5.6, 4.4, "What good looks like",
         "• Onboard a feed with configuration, not code\n• Retain raw evidence; never lose a record silently\n"
         "• Classify every failure: transient / source data / dependency\n• Score risk with explainable statistics\n"
         "• AI explains the evidence; people approve fixes\n• Engineers and business see the same truth",
         accent=TEAL, body_size=14)

    # 3 principles
    s = new_slide(prs, "Our approach - four principles", None,
                  "Explain the design choices; they map directly to the evaluation criteria.")
    for i, (t1, t2) in enumerate([
        ("1 · Metadata, not code", "Each feed is a YAML block: format, path, contract, keys, sequence, rules with "
                                   "tolerances, SLA, criticality, owner. The engine generates the SQL."),
        ("2 · Every record accounted for", "Each Bronze row ends in exactly one disposition, and per-file row "
                                           "conservation proves nothing was silently lost."),
        ("3 · Detect deterministically, explain with AI", "Rules and robust statistics detect and prioritise; "
                                                         "Claude only explains the evidence and suggests an "
                                                         "allow-listed action."),
        ("4 · Humans approve changes", "Dry run (safe test mode) → named approval → deterministic execution → "
                                       "append-only audit with rollback versions.")]):
        card(s, 0.5 + i * 3.15, 1.6, 2.95, 4.6, t1, t2, accent=[ORANGE, TEAL, NAVY, ORANGE][i], body_size=14)

    # 4 architecture
    s = new_slide(prs, "Architecture", "Generic engine on Databricks - metadata → SQL → Bronze / Silver / Gold + ops",
                  "Walk left to right: landing volume, Bronze evidence, Silver with quarantine and ledger, Gold with "
                  "the dependency gate, then the intelligence layer and the two front ends.")
    for i, (a, b) in enumerate([("bookings.csv", "CRM / ERP"), ("booking_updates.json", "partner events"),
                                ("payments.parquet", "payment gateway"), ("property_ref.csv", "MDM reference")]):
        card(s, 0.3, 1.65 + i * 1.05, 2.1, 0.9, a, b, accent=TEAL, title_size=11, body_size=10)
    card(s, 2.75, 2.55, 1.6, 1.4, "Landing", "UC Volume\none folder / source", accent=GREY, title_size=13, body_size=10)
    card(s, 2.75, 5.0, 1.6, 1.35, "Metadata", "sources.yml\nactions.yml", accent=ORANGE, title_size=13, body_size=10)
    card(s, 4.7, 2.3, 1.9, 1.9, "Bronze", "COPY INTO, once per file\nraw strings + lineage\ndrift retained",
         accent=NAVY, title_size=13, body_size=10)
    card(s, 6.95, 1.6, 2.1, 1.55, "Silver", "typed · rules · dedupe\nMERGE by key + sequence", accent=NAVY,
         title_size=13, body_size=10)
    card(s, 6.95, 3.3, 2.1, 1.1, "Quarantine + Ledger", "reasons, raw payload,\none disposition per row",
         accent=ORANGE, title_size=12, body_size=10)
    card(s, 9.4, 1.6, 1.9, 1.55, "Gold", "REPLACE WHERE dates\ndependency gate\nrevenue · reconciliation",
         accent=NAVY, title_size=13, body_size=10)
    card(s, 4.7, 4.75, 4.35, 1.0, "Ops tables", "runs · steps · JSON log · batch metrics · DQ results · incidents · audit",
         accent=GREY, title_size=12, body_size=10)
    card(s, 9.4, 3.35, 3.6, 1.05, "Anomaly + risk", "robust z (median/MAD) + IsolationForest\nrisk → P1 / P2 / P3",
         accent=TEAL, title_size=12, body_size=10)
    card(s, 9.4, 4.55, 3.6, 1.0, "AI explanation", "ai_query · Claude Sonnet 5.5 · validated + grounded",
         accent=ORANGE, title_size=12, body_size=10)
    card(s, 9.4, 5.7, 1.75, 1.15, "Ops App", "evidence · dry run · approve · audit", accent=NAVY, title_size=12,
         body_size=10)
    card(s, 11.25, 5.7, 1.75, 1.15, "AI/BI", "health · quality · impact", accent=NAVY, title_size=12, body_size=10)
    for y in (2.1, 3.15, 4.2, 5.25):
        arrow(s, 2.4, y, 2.75, 3.25)
    arrow(s, 4.35, 3.25, 4.7, 3.25)
    arrow(s, 3.55, 5.0, 3.55, 3.95)
    arrow(s, 6.6, 2.9, 6.95, 2.4)
    arrow(s, 6.6, 3.6, 6.95, 3.85)
    arrow(s, 9.05, 2.4, 9.4, 2.4)
    arrow(s, 9.05, 5.25, 9.4, 3.9)
    arrow(s, 11.2, 4.4, 11.2, 4.55)
    arrow(s, 10.3, 5.55, 10.3, 5.7)

    # 5 engine
    s = new_slide(prs, "Engine: one disposition per record", "Idempotent by construction - safe to retry, safe to re-run",
                  "The equation is our 'no silent data loss' proof; it is checked for every file, every run.")
    eq = card(s, 0.5, 1.6, 12.3, 0.95, "Bronze rows  =  Inserted + Updated + Unchanged + Superseded (late) + "
                                       "Duplicate-in-file + Duplicate-replay + Quarantined", "", accent=ORANGE,
              title_size=17)
    eq.text_frame.paragraphs[0].alignment = PP_ALIGN.CENTER
    rows = [["File (Day 2)", "Rows", "Insert", "Update", "Supers.", "Replay", "Quar.", "Late", "OK"]]
    for f in n["day2_files"]:
        rows.append([f["file"], f["rows_total"], f["inserted"], f["updated"], f["superseded"], f["duplicate_replay"],
                     f["quarantined"], f["late_rows"], "✅" if str(f["conservation_ok"]).lower() == "true" else "❌"])
    if len(rows) > 1:
        table(s, 0.5, 2.8, 8.3, rows, [2.75, 0.6, 0.75, 0.75, 0.85, 0.75, 0.8, 0.55, 0.5], size=11)
    bullets(s, 9.1, 2.75, 4.0, 4.2, [
        "COPY INTO|loads each file exactly once (retry = no-op)",
        "Sequence-guarded MERGE|late or out-of-order events never overwrite newer state",
        "Replay detection|record fingerprints in the ledger catch re-sent files",
        "REPLACE WHERE|Gold restates only the dates touched",
        "One writer|run lock + max_concurrent_runs = 1"], size=13)

    # 6 checks + taxonomy
    s = new_slide(prs, "Quality gates and error taxonomy", "Every failure gets a class - and the class decides the response",
                  "Contract-derived checks come for free for every feed; tolerances live next to each rule in YAML.")
    bullets(s, 0.5, 1.6, 5.6, 5.2, [
        "Schema|contract drift, missing columns, type conformance (auto from contract)",
        "Completeness|keys / sequence not null, required attributes",
        "Validity|domains, ranges, sign rules (e.g. refunds negative)",
        "Uniqueness|duplicates in file and file replays",
        "Freshness|per-source SLA against the scheduler clock",
        "Reconciliation|row conservation per file; Gold vs Silver count and value",
        "Tolerance per rule|quarantine rules 0%, warnings 5% - set in metadata"], size=14)
    table(s, 6.4, 1.7, 6.5, [["Class", "Example", "Automatic response"],
                             ["TRANSIENT", "503 / reset after commit", "retry with backoff (idempotent)"],
                             ["SOURCE_DATA", "bad values, resend, late file", "quarantine / suppress / alert"],
                             ["SCHEMA_DRIFT", "feed v2 adds columns", "keep in Bronze, await approval"],
                             ["DEPENDENCY", "reference extract missing", "hold Gold dates, auto-release"],
                             ["UNKNOWN", "unexpected error", "fail fast, escalate"]], [1.6, 2.3, 2.6], size=12)

    # 7 intelligence
    ev = n["eval"]
    rz, iff = ev.get("robust_z", {}), ev.get("isolation_forest", {})
    s = new_slide(prs, "Intelligence layer: explainable scoring, grounded AI",
                  "Statistics detect and prioritise; AI explains - never the other way round",
                  "Stress that the simple robust z-score beat the black-box model on our labelled history.")
    bullets(s, 0.5, 1.6, 6.0, 2.6, [
        "Features per delivered file|volume, quarantine / duplicate / late / drift rates, average amount",
        "Robust z|(x − median) / (1.4826 · MAD), flag at |z| ≥ 3.5 - each flag names its feature",
        "Risk|100 × (0.45·anomaly + 0.35·impact ÷ usual daily value + 0.20·criticality) → P1 ≥ 70, P2 ≥ 40"], size=13)
    table(s, 0.5, 4.35, 6.0, [["Method (132 batches, 5 planted)", "Precision", "Recall", "F1"],
                              ["Robust z-score (primary)", rz.get("precision", 1.0), rz.get("recall", 1.0), rz.get("f1", 1.0)],
                              ["IsolationForest (cross-check)", iff.get("precision", 0.625), iff.get("recall", 1.0),
                               iff.get("f1", 0.769)]], [3.0, 1.1, 0.95, 0.95], size=12)
    card(s, 6.9, 1.6, 6.0, 4.9, "AI incident explanation (ai_query → Claude Sonnet 5.5)",
         "• Input: bounded evidence JSON (metrics, failed rules, examples, anomaly drivers, step history)\n"
         "• Output: summary, hypothesis, error class, next action, evidence refs, confidence\n"
         "• Guardrails: action must be allow-listed; error class enum; every cited number must exist in the "
         "evidence (grounding ratio stored)\n• Never executes anything - approval and audit are separate\n"
         f"• Cost: one call per incident ({n['ai_calls']} calls so far), logged in ops.ai_calls", accent=ORANGE,
         body_size=14)

    # 8 day 2
    s = new_slide(prs, "Day 2: seven injected faults → detected, prioritised, explained",
                  "Invalid values · duplicate resend · schema drift · late & out-of-order events · missing reference · "
                  "late payments file · transient 503", "Read the table top-down: P1s first, each with Claude's grounded "
                                                         "recommendation.")
    rows = [["Priority", "Risk", "Category", "What happened", "AI next action", "Grounded"]]
    for inc in n["incidents"][:6]:
        title = str(inc["title"])
        rows.append([inc["priority"], inc["risk_score"], inc["category"], title if len(title) <= 68 else title[:66] + "…",
                     inc["ai_next_action"] or "-", f"{float(inc['ai_grounded_ratio'] or 0):.0%}"])
    if len(rows) > 1:
        tbl = table(s, 0.4, 1.75, 12.5, rows, [0.9, 0.7, 1.85, 5.6, 2.45, 1.0], size=11)
        for i, inc in enumerate(n["incidents"][:6], start=1):
            tbl.cell(i, 0).text_frame.paragraphs[0].runs[0].font.color.rgb = P_COLOR.get(inc["priority"], DARK)
            tbl.cell(i, 0).text_frame.paragraphs[0].runs[0].font.bold = True
    card(s, 0.4, 5.6, 12.5, 1.15, "Transient 503 injected after COPY INTO committed → classified TRANSIENT, retried, "
                                  "zero duplicates (COPY INTO skipped the already-loaded file)",
         "No incident needed - the run log and step history show the automatic recovery.", accent=TEAL, title_size=14,
         body_size=12)

    # 9 recovery
    s = new_slide(prs, "Human-in-the-loop recovery", "AI suggests → dry run → named approval → deterministic action → audit",
                  "Demo: approve the schema change and the CONFIRMD replay in the app, then run the recovery stage.")
    steps = [("AI suggestion", "allow-listed action\n+ rationale"), ("Dry run", "exact preview:\nDDL, rows, samples"),
             ("Approval", "named approver,\nreject with reason"), ("Execute", "parameterised code,\nversions for rollback"),
             ("Audit", "append-only\nops.action_audit")]
    for i, (a, b) in enumerate(steps):
        card(s, 0.5 + i * 2.55, 1.7, 2.2, 1.35, a, b, accent=[ORANGE, TEAL, NAVY, TEAL, ORANGE][i], body_size=12)
        if i < 4:
            arrow(s, 2.7 + i * 2.55, 2.38, 3.05 + i * 2.55, 2.38)
    rec = n["recon"]
    bullets(s, 0.5, 3.4, 12.3, 3.4, [
        "Schema change approved|channel + cancellation_reason promoted to Silver (Bronze had kept every value)",
        "Allow-listed correction|4 'CONFIRMD' bookings re-delivered as a replay batch and re-validated; 20 remain "
        "quarantined with reasons",
        "Dependency released|late reference extract lands → held Gold date published automatically",
        f"Reconciled|Gold = Silver: {int(float(rec.get('gold_bookings', 0))):,} bookings · "
        f"${float(rec.get('gold_value', 0)):,.2f} booking value"], size=15)

    # 10 front ends (real screenshots, falls back to text cards when the assets are missing)
    s = new_slide(prs, "Ops console and AI/BI dashboard", "Same truth for engineers and business consumers",
                  "Left: the Databricks App incident view with the advisory AI explanation. Right: the AI/BI dashboard.")
    assets = ROOT / "deck" / "assets"
    app_img, dash_img = assets / "app_incident.png", assets / "dashboard_overview.png"
    if app_img.exists() and dash_img.exists():
        for x, img, label in ((0.5, app_img, "Ops console · Databricks App · incident, evidence, AI explanation, approval"),
                              (6.85, dash_img, "AI/BI dashboard · pipeline health, quality, incidents, business impact")):
            frame = s.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(x), Inches(1.6), Inches(5.95), Inches(4.75))
            frame.adjustments[0] = 0.03
            frame.fill.solid()
            frame.fill.fore_color.rgb = LIGHT
            frame.line.color.rgb = RGBColor(0xE3, 0xE8, 0xEE)
            pic = s.shapes.add_picture(str(img), Inches(x + 0.12), Inches(1.72), width=Inches(5.71))
            if pic.height > Inches(4.5):
                ratio = Inches(4.5) / pic.height
                pic.height, pic.width = Inches(4.5), int(pic.width * ratio)
            text(s, x, 6.45, 5.95, 0.4, label, size=12, color=GREY)
    else:
        card(s, 0.5, 1.6, 6.0, 4.9, "Streamlit Databricks App (user authorization)",
             "• Pipeline health: record accounting per file, steps & retries, JSON run log\n"
             "• Incident queue by risk → evidence, risk breakdown, Claude's explanation with confidence & grounding\n"
             "• Dry run (safe test mode) → approve / reject → audit trail\n"
             "• Record tracer: landing file → Bronze → ledger → Silver / quarantine → Gold", accent=NAVY, body_size=14)
        card(s, 6.9, 1.6, 6.0, 4.9, "AI/BI dashboard (4 pages)",
             "• Pipeline health · Data quality · Anomalies & incidents · Business impact", accent=TEAL, body_size=14)

    # 11 iteration 2: ask the factory (Genie)
    bench = load_assistant_benchmark()
    s = new_slide(prs, "Iteration 2: Ask the factory", "Business users ask in plain English - Genie answers from governed tables",
                  "A Genie space over the factory's own tables, embedded in the ops console and linked to the dashboard. "
                  "Show the question, the answer, and the SQL behind it; then the accuracy benchmark.")
    ask_img = assets / "app_ask.png"
    if ask_img.exists():
        frame = s.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(0.5), Inches(1.6), Inches(7.4), Inches(4.75))
        frame.adjustments[0] = 0.03
        frame.fill.solid()
        frame.fill.fore_color.rgb = LIGHT
        frame.line.color.rgb = RGBColor(0xE3, 0xE8, 0xEE)
        pic = s.shapes.add_picture(str(ask_img), Inches(0.62), Inches(1.72), width=Inches(7.16))
        if pic.height > Inches(4.5):
            ratio = Inches(4.5) / pic.height
            pic.height, pic.width = Inches(4.5), int(pic.width * ratio)
        frame.height = pic.height + Inches(0.24)
        text(s, 0.5, (frame.top + frame.height) / 914400 + 0.1, 7.4, 0.4,
             "Ops console · Ask the factory · certified questions, the answer and the SQL Genie ran",
             size=12, color=GREY)
    score = (f"{bench['passed']} of {bench['total']} paraphrased questions matched the certified SQL result "
             f"(median {bench['median_latency']} s)" if bench else "benchmark: python tif.py assistant-eval")
    history = " · ".join(f"{r['passed']}/{r['total']}" for r in bench.get("runs", [])) if bench else ""
    card_h = frame.height / 914400 if ask_img.exists() else 4.9
    card(s, 8.15, 1.6, 4.75, card_h, "Governed, measurable, safe",
         "• Genie space over 10 factory tables; metadata in config/assistant.yml\n"
         "• 8 certified questions with trusted SQL; answers show their SQL\n"
         "• Runs as the signed-in user (on-behalf-of), read-only\n"
         "• Certified answers still work when Genie is unavailable\n"
         "• Same space behind the dashboard's Ask Genie button\n"
         f"• Benchmark: {score}; all runs kept: {history}", accent=TEAL, body_size=13)

    # 12 value + responsible AI
    big = [i for i in n["incidents"] if i["category"] in ("DUPLICATE_BATCH", "DEPENDENCY", "DATA_QUALITY")]
    s = new_slide(prs, "Business value and responsible AI", None,
                  "Tie each capability to money protected and hours saved; then the guardrails.")
    vals = []
    for inc in big:
        vals.append(f"{inc['category'].replace('_', ' ').title()}|{str(inc['title'])[:95]}")
    bullets(s, 0.5, 1.4, 6.4, 5.4, [
        "Revenue reports count every booking once|duplicate resend suppressed before it reached Silver/Gold",
        "Wrong numbers never published|dates without reference data held, then released automatically",
        "Bad records visible, not lost|quarantine with rule ids, raw payload and owner",
        "Minutes, not hours, to triage|classified error + grounded explanation + recommended action",
        "Onboard a feed in a YAML block|same engine, same checks, same evidence"] + vals[:0], size=14)
    card(s, 7.2, 1.5, 5.7, 5.2, "Responsible AI",
         "• AI explains; deterministic rules and statistics detect\n• Bounded evidence; inputs treated as data\n"
         "• Grounding check on every cited number\n• Allow-listed actions only; model output never executed\n"
         "• Dry run + named approval + append-only audit\n• Synthetic data only (Wanderbricks-derived); "
         "no PII\n• Every call logged with model, latency and size", accent=ORANGE, body_size=15)

    # 13 close
    s = new_slide(prs, "Limitations, next steps - and the one-liner", None,
                  "Close with the one-liner and invite questions.")
    bullets(s, 0.5, 1.4, 6.2, 4.4, [
        "Approved columns apply to new batches|backfill action is the next step",
        "Single writer|Jobs for_each per source for parallelism",
        "Alerting in app/dashboard|add SQL alerts / Slack on P1",
        "COPY INTO for bounded batches|Auto Loader / Lakeflow pipelines for high volumes - same metadata"], size=14)
    card(s, 6.9, 1.6, 6.0, 4.2, "We haven't built four ingestion pipelines.",
         "We've built one reusable, metadata-driven travel ingestion factory that can explain every record, "
         "detect abnormal batches, and recover through human-approved actions - without losing data.",
         accent=ORANGE, title_size=20, body_size=18)
    prs.save(out)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--profile", default="hackathon")
    ap.add_argument("--out", default=str(ROOT / "deck" / "Travel_Ingestion_Factory_DE-017.pptx"))
    args = ap.parse_args()
    n = load_numbers(args.profile)
    build(n, Path(args.out))
    print(f"deck written: {args.out} (incidents on slide: {len(n['incidents'])}, eval: {list(n['eval'])})")


if __name__ == "__main__":
    main()
