"""Travel Ingestion Factory - operations console (Streamlit; runs as a Databricks App or locally).

Pipeline health and record accounting, incident review with evidence and an advisory AI explanation, dry-run and
named approval of allow-listed actions (append-only audit), a record tracer and the metadata registry.
Local: ``cd app`` then ``DATABRICKS_CONFIG_PROFILE=<profile> streamlit run app.py``
"""
from __future__ import annotations

import html
import json
import os
import sys
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

HERE = Path(__file__).resolve().parent
ROOT = HERE if (HERE / "config").exists() else HERE.parent  # the deployed app vendors config/, sql/ and factory/
for p in (HERE, ROOT / "src"):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

from factory import actions as act  # noqa: E402
from factory.assistant import ask_genie, load_assistant  # noqa: E402
from factory.config import load_config  # noqa: E402
from factory.executor import WarehouseExecutor  # noqa: E402
from factory.incidents import explain_incidents  # noqa: E402
from factory.trace import trace_booking  # noqa: E402

st.set_page_config(page_title="Travel Ingestion Factory · Operations console", page_icon=":material/flight_takeoff:",
                   layout="wide", initial_sidebar_state="collapsed")

INK, MUTED, LINE = "#0B1F33", "#4A5B6C", "#E3E8EE"
TEAL, BLUE, VIOLET, AMBER, CORAL, SLATE, YELLOW = "#0F766E", "#2B6CB0", "#6B5CA5", "#E08E2B", "#D64545", "#8795A1", "#E3B341"
OUTCOMES = {"inserted": TEAL, "updated": BLUE, "unchanged": SLATE, "superseded": VIOLET,
            "duplicate_in_batch": YELLOW, "duplicate_replay": AMBER, "quarantined": CORAL}
PRIORITY = {"P1": CORAL, "P2": AMBER, "P3": YELLOW}
TONES = {"good": (TEAL, "#E3F2F0"), "warn": (AMBER, "#FCF1E3"), "bad": (CORAL, "#FBE7E7"), "info": (BLUE, "#E6EFF8"),
         "neutral": (SLATE, "#EEF1F4")}
RUN_STATUS = {"SUCCEEDED": ("Succeeded", "good"), "SUCCEEDED_WITH_INCIDENTS": ("Succeeded, incidents raised", "warn"),
              "PARTIAL": ("Partial", "bad"), "FAILED": ("Failed", "bad"), "RUNNING": ("Running", "info")}

st.markdown("""
<style>
@import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&display=swap');
html, body, .stApp, .stMarkdown, button, input, textarea, [data-baseweb] {
  font-family: 'Inter', 'Segoe UI', system-ui, -apple-system, sans-serif !important; }
.stApp { background: #F5F7FA; }
[data-testid="stHeader"] { background: transparent; }
[data-testid="stToolbar"], #MainMenu, footer { display: none !important; }
[data-testid="stMainBlockContainer"], .block-container { padding-top: 1.2rem !important; max-width: 1480px; }
.tif-header { display: flex; flex-wrap: wrap; justify-content: space-between; align-items: flex-end; gap: 18px 24px;
  padding: 22px 28px; background: #0B1F33; border-radius: 12px; color: #FFFFFF; margin-bottom: 10px; }
.tif-header > div:first-child { flex: 1 1 420px; }
.tif-eyebrow { font-size: 11px; letter-spacing: .09em; text-transform: uppercase; color: #8CC2F0; font-weight: 600; }
.tif-title { font-size: 27px; font-weight: 700; margin-top: 4px; letter-spacing: -0.01em; }
.tif-sub { font-size: 14px; color: #C8D3DE; margin-top: 4px; }
.tif-meta { display: flex; flex-wrap: wrap; gap: 12px 28px; }
.tif-meta div { font-size: 13px; color: #FFFFFF; }
.tif-meta span { display: block; font-size: 10.5px; text-transform: uppercase; letter-spacing: .07em; color: #8FA3B5;
  margin-bottom: 3px; }
.kpi-row { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 12px; margin: 4px 0 8px; }
.kpi { background: #FFFFFF; border: 1px solid #E3E8EE; border-left: 4px solid var(--tone); border-radius: 10px;
  padding: 13px 16px; }
.kpi .label { font-size: 12px; color: #4A5B6C; font-weight: 500; }
.kpi .value { font-size: 23px; font-weight: 700; color: #0B1F33; margin-top: 3px; line-height: 1.2; }
.kpi .note { font-size: 11.5px; color: #6B7C8D; margin-top: 3px; }
.pill { display: inline-block; padding: 2px 10px; border-radius: 999px; font-size: 12px; font-weight: 600;
  color: var(--fg); background: var(--bg); margin-right: 6px; }
.section { font-size: 16px; font-weight: 700; color: #0B1F33; margin: 16px 0 0; }
.section-note { font-size: 13px; color: #4A5B6C; margin: 2px 0 8px; }
.card { background: #FFFFFF; border: 1px solid #E3E8EE; border-radius: 12px; padding: 16px 20px; margin-bottom: 12px; }
.card .title { font-size: 18px; font-weight: 700; color: #0B1F33; margin: 6px 0 6px; line-height: 1.35; }
.card .meta { font-size: 12.5px; color: #4A5B6C; }
.ai-card { border-left: 4px solid #2B6CB0; }
.tag { font-size: 10.5px; font-weight: 700; letter-spacing: .08em; text-transform: uppercase; color: #2B6CB0; }
.ai-text { font-size: 14px; line-height: 1.6; color: #0B1F33; margin: 8px 0 10px; }
.kv { font-size: 13px; color: #4A5B6C; margin: 6px 0; line-height: 1.5; }
.kv b { color: #0B1F33; }
.meter { display: flex; gap: 22px; margin-top: 10px; padding-top: 10px; border-top: 1px solid #E3E8EE; }
.meter div { font-size: 11.5px; color: #4A5B6C; }
.meter b { display: block; font-size: 17px; color: #0B1F33; }
.foot { font-size: 11.5px; color: #6B7C8D; margin-top: 8px; }
.step { display: inline-flex; align-items: center; justify-content: center; width: 20px; height: 20px;
  border-radius: 50%; background: #0F766E; color: #FFFFFF; font-size: 11px; font-weight: 700; margin-right: 8px; }
.stTabs [data-baseweb="tab-list"] { gap: 6px; border-bottom: 1px solid #E3E8EE; }
.stTabs [data-baseweb="tab"] { font-weight: 600; padding: 10px 6px; }
[data-testid="stDataFrame"] { border: 1px solid #E3E8EE; border-radius: 8px; }
</style>
""", unsafe_allow_html=True)


@st.cache_resource
def get_config():
    return load_config(ROOT)


def connect():
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.core import Config

    headers = {k.lower(): v for k, v in dict(st.context.headers).items()}
    token, host = headers.get("x-forwarded-access-token"), os.environ.get("DATABRICKS_HOST")
    if token and host:
        host = host if host.startswith("http") else f"https://{host}"
        w = WorkspaceClient(config=Config(host=host, token=token, auth_type="pat"))
        user = headers.get("x-forwarded-email") or headers.get("x-forwarded-preferred-username") or "app-user"
        return w, user, "Signed-in user"
    profile = os.environ.get("DATABRICKS_CONFIG_PROFILE")
    w = WorkspaceClient(profile=profile) if profile else WorkspaceClient()
    try:
        user = w.current_user.me().user_name
    except Exception:  # noqa: BLE001
        user = "unknown"
    return w, user, f"CLI profile {profile}" if profile else "App service principal"


cfg = get_config()
if "ex" not in st.session_state:
    w_, user_, mode_ = connect()
    wh = os.environ.get("DATABRICKS_WAREHOUSE_ID") or cfg.warehouse_id
    st.session_state.update(w=w_, user=user_, mode=mode_, ex=WarehouseExecutor(wh, cfg.catalog, client=w_))
ex, user, w = st.session_state.ex, st.session_state.user, st.session_state.w
T = cfg.t


@st.cache_data(ttl=20, show_spinner=False)
def query(sql: str, who: str, _ex=None) -> pd.DataFrame:
    return pd.DataFrame(_ex.execute(sql))


def df(sql: str) -> pd.DataFrame:
    try:
        return query(sql, user, _ex=ex)
    except Exception as exc:  # noqa: BLE001
        st.error(f"Query failed: {str(exc)[:400]}")
        return pd.DataFrame()


def esc(value) -> str:
    return html.escape(str(value if value is not None else ""))


def short(path) -> str:
    return str(path or "").rsplit("/", 1)[-1]


def pill(text: str, tone: str = "neutral", color: str | None = None) -> str:
    if color:
        return f'<span class="pill" style="--fg:#FFFFFF;--bg:{color}">{esc(text)}</span>'
    fg, bg = TONES.get(tone, TONES["neutral"])
    return f'<span class="pill" style="--fg:{fg};--bg:{bg}">{esc(text)}</span>'


def kpis(items: list[tuple]) -> None:
    cells = []
    for item in items:
        label, value, note, tone = (list(item) + [None, "neutral"])[:4]
        color = TONES.get(tone or "neutral", TONES["neutral"])[0]
        cells.append(f'<div class="kpi" style="--tone:{color}"><div class="label">{esc(label)}</div>'
                     f'<div class="value">{esc(value)}</div>'
                     + (f'<div class="note">{esc(note)}</div>' if note else "") + "</div>")
    st.markdown(f'<div class="kpi-row" style="--n:{len(cells)}">{"".join(cells)}</div>', unsafe_allow_html=True)


def section(title: str, note: str | None = None) -> None:
    st.markdown(f'<div class="section">{esc(title)}</div>'
                + (f'<div class="section-note">{esc(note)}</div>' if note else ""), unsafe_allow_html=True)


def table(frame: pd.DataFrame, **kwargs) -> None:
    st.dataframe(frame, hide_index=True, width="stretch", **kwargs)


def is_true(value) -> bool:
    return str(value).lower() == "true"


def money(value) -> str:
    return f"${float(value or 0):,.0f}"


st.markdown(f"""
<div class="tif-header">
  <div>
    <div class="tif-eyebrow">DE-017 &middot; Diggibyte AI Day</div>
    <div class="tif-title">Travel Ingestion Factory</div>
    <div class="tif-sub">Operations console &mdash; one metadata-driven engine, four feeds, every record accounted for.</div>
  </div>
  <div class="tif-meta">
    <div><span>Signed in</span>{esc(user)}</div>
    <div><span>Data access</span>{esc(st.session_state.mode)}</div>
    <div><span>Catalog</span>{esc(cfg.catalog)}</div>
    <div><span>Metadata version</span>{esc(cfg.config_hash)}</div>
  </div>
</div>""", unsafe_allow_html=True)

tab_health, tab_ask, tab_inc, tab_trace, tab_meta = st.tabs(["Pipeline health", "Ask the factory",
                                                             "Incidents and approvals", "Record tracer",
                                                             "Metadata registry"])

# ------------------------------------------------------------------------------------------ health
with tab_health:
    runs = df(f"SELECT run_id, run_mode, as_of, status, triggered_by, executor, started_at, ended_at, "
              f"timestampdiff(SECOND, started_at, ended_at) AS duration_s FROM {T('ops', 'pipeline_runs')} "
              "ORDER BY started_at DESC LIMIT 15")
    if runs.empty:
        st.info("No factory runs yet. Run `python tif.py run` or the tif-factory-run job.")
    else:
        idx = runs.set_index("run_id")

        def run_label(r: str) -> str:
            row = idx.loc[r]
            status = RUN_STATUS.get(row["status"], (row["status"], "neutral"))[0]
            return f"{str(row['as_of'])[:16].replace('T', ' ')} as-of  ·  {row['run_mode']}  ·  {status}  ·  {r}"

        c1, c2 = st.columns([6, 1], vertical_alignment="bottom")
        run_id = c1.selectbox("Run", runs["run_id"].tolist(), format_func=run_label)
        if c2.button("Refresh data", width="stretch"):
            st.cache_data.clear()
            st.rerun()
        run = idx.loc[run_id]
        bm = df(f"SELECT source_id, source_file, business_date, rows_total, inserted, updated, unchanged, superseded, "
                f"duplicate_in_batch, duplicate_replay, quarantined, late_rows, bronze_rows, drift_columns, "
                f"conservation_ok FROM {T('ops', 'batch_metrics')} WHERE run_id = '{run_id}' "
                "ORDER BY source_id, business_date")
        steps = df(f"SELECT step_id, source_id, attempt, status, error_class, duration_s, rows_in, rows_out, "
                   f"error_message FROM {T('ops', 'step_runs')} WHERE run_id = '{run_id}' ORDER BY started_at")
        incs = df(f"SELECT priority, count(*) AS n FROM {T('ops', 'incidents')} WHERE run_id = '{run_id}' GROUP BY 1")
        status_text, status_tone = RUN_STATUS.get(run["status"], (run["status"], "neutral"))
        status_text = status_text.split(",")[0]
        retried = int((steps["status"] == "SUCCEEDED_AFTER_RETRY").sum()) if not steps.empty else 0
        conserved = bool(bm["conservation_ok"].map(is_true).all()) if not bm.empty else True
        n_inc = int(incs["n"].sum()) if not incs.empty else 0
        by_p = ", ".join(f"{r['priority']} {int(r['n'])}" for _, r in incs.sort_values("priority").iterrows()) if n_inc else "none"
        kpis([("Run status", status_text,
               ("incidents raised · " if n_inc else "") + f"{run['run_mode']} run, as of {str(run['as_of'])[:16].replace('T', ' ')}",
               status_tone),
              ("Files processed", f"{len(bm):,}", "delivered files in this run", "info"),
              ("Records accounted for", f"{int(bm['rows_total'].sum()) if not bm.empty else 0:,}", "every row has one outcome", "info"),
              ("Retries that recovered", retried, "transient errors, retried safely", "good" if retried else "neutral"),
              ("Incidents raised", n_inc, by_p, "warn" if n_inc else "good"),
              ("Row conservation", "Balanced" if conserved else "Mismatch", "Bronze rows = sum of outcomes",
               "good" if conserved else "bad")])

        section("Record outcomes",
                "Every row delivered to Bronze ends in exactly one outcome; per file, rows in = sum of outcomes = "
                "Bronze rows. That is the proof of no silent data loss.")
        if not bm.empty:
            long = bm.copy()
            long["file"] = long["source_file"].map(short)
            group = "file" if len(long) <= 14 else "source_id"
            melted = long.melt(id_vars=[group], value_vars=list(OUTCOMES), var_name="outcome", value_name="rows")
            melted["rows"] = pd.to_numeric(melted["rows"], errors="coerce").fillna(0)
            melted = melted.groupby([group, "outcome"], as_index=False)["rows"].sum()
            melted = melted[melted["rows"] > 0]
            chart = (alt.Chart(melted).mark_bar(cornerRadius=2)
                     .encode(y=alt.Y(f"{group}:N", title=None, sort="-x", axis=alt.Axis(labelLimit=320),
                                     scale=alt.Scale(paddingInner=0.3)),
                             x=alt.X("sum(rows):Q", title="Rows"),
                             color=alt.Color("outcome:N", title="Outcome",
                                             scale=alt.Scale(domain=list(OUTCOMES), range=list(OUTCOMES.values())),
                                             legend=alt.Legend(orient="bottom", columns=7)),
                             order=alt.Order("outcome:N"),
                             tooltip=[group, "outcome", "rows"])
                     .properties(height=alt.Step(38))
                     .configure_axis(labelFont="Inter", titleFont="Inter", labelColor=MUTED, titleColor=MUTED,
                                     gridColor=LINE, domainColor=LINE)
                     .configure_legend(labelFont="Inter", titleFont="Inter", labelColor=MUTED, titleColor=MUTED)
                     .configure_view(strokeWidth=0))
            st.altair_chart(chart, width="stretch")
            view = long.drop(columns=["source_file"]).rename(columns={"conservation_ok": "balanced"})
            view["balanced"] = view["balanced"].map(lambda v: "Yes" if is_true(v) else "No")
            cols = ["source_id", "file", "business_date", "rows_total", "bronze_rows"] + list(OUTCOMES) + \
                   ["late_rows", "drift_columns", "balanced"]
            table(view[cols])

        section("Steps, retries and error classes",
                "Each step is retried only for TRANSIENT errors; every attempt is recorded.")
        if not steps.empty:
            table(steps, column_config={"duration_s": st.column_config.NumberColumn("seconds", format="%.1f"),
                                        "error_message": st.column_config.TextColumn("error", width="large")})
        left, right = st.columns(2)
        with left:
            section("Checks that failed or warned")
            table(df(f"SELECT source_id, regexp_extract(coalesce(source_file, ''), '[^/]+$', 0) AS file, rule_id, "
                     f"dimension, status, failed_count, total_count, fail_rate FROM {T('ops', 'dq_results')} "
                     f"WHERE run_id = '{run_id}' AND status NOT IN ('PASS') ORDER BY status, failed_count DESC"),
                  column_config={"fail_rate": st.column_config.NumberColumn("fail rate", format="percent")})
        with right:
            section("Gold publish state", "Dates held by the dependency gate keep their last good version.")
            table(df(f"SELECT model_id, business_date, status, reason, run_id FROM {T('ops', 'gold_publish_state')} "
                     f"WHERE status = 'BLOCKED' OR run_id = '{run_id}' ORDER BY business_date DESC LIMIT 40"))
        with st.expander("Structured run log (JSON events)"):
            table(df(f"SELECT ts, level, step_id, source_id, event, details FROM {T('ops', 'run_log')} "
                     f"WHERE run_id = '{run_id}' ORDER BY ts"))

# --------------------------------------------------------------------------------------------- ask
@st.cache_resource
def get_assistant():
    return load_assistant(ROOT)


def numeric(frame: pd.DataFrame) -> pd.DataFrame:
    for c in frame.columns:
        converted = pd.to_numeric(frame[c], errors="coerce")
        if converted.notna().sum() == frame[c].notna().sum():
            frame[c] = converted
    return frame


def answer(question: str) -> dict:
    """Genie first (governed text-to-SQL, user's permissions); certified predefined SQL when Genie is unavailable."""
    acfg = get_assistant()
    space_id = os.environ.get("GENIE_SPACE_ID") or acfg.space_id
    note = None
    if space_id:
        try:
            res = ask_genie(w, space_id, question, st.session_state.get("genie_conversation"))
            st.session_state["genie_conversation"] = res["conversation_id"]
            return {"q": question, **res}
        except Exception as exc:  # noqa: BLE001 - fall back to certified answers
            note = f"Genie was not available ({str(exc)[:160]}), so a certified answer was used."
    cq = acfg.match(question)
    if cq:
        rows = ex.execute(cq.render(cfg.catalog))
        return {"q": question, "mode": "certified", "note": note, "sql": cq.render(cfg.catalog),
                "text": f"Certified answer to: *{cq.question}*", "columns": list(rows[0].keys()) if rows else [],
                "rows": [list(r.values()) for r in rows]}
    return {"q": question, "mode": "none", "note": note,
            "text": "This question needs Genie, which is not available right now. The suggested questions above "
                    "have certified answers that work without AI."}


def render_turn(turn: dict) -> None:
    with st.chat_message("user", avatar=":material/person:"):
        st.markdown(esc(turn["q"]))
    with st.chat_message("assistant", avatar=":material/query_stats:"):
        badge = {"genie": pill("Databricks Genie", "info") + pill("your permissions, read-only", "neutral"),
                 "certified": pill("Certified answer", "good") + pill("predefined SQL, no AI", "neutral"),
                 "none": pill("No answer", "warn")}[turn["mode"]]
        st.markdown(f"<div>{badge}</div>", unsafe_allow_html=True)
        if turn.get("text"):
            st.markdown(turn["text"])
        if turn.get("rows"):
            frame = numeric(pd.DataFrame(turn["rows"], columns=turn["columns"]))
            table(frame)
            nums = [c for c in frame.columns if pd.api.types.is_numeric_dtype(frame[c])]
            if nums and 1 < len(frame) <= 12 and frame.columns[0] not in nums:
                st.bar_chart(frame.set_index(frame.columns[0])[[nums[0]]], color=TEAL, height=220)
        elif turn["mode"] != "none":
            st.markdown('<div class="kv">No rows matched.</div>', unsafe_allow_html=True)
        if turn.get("sql"):
            with st.expander("How this was answered"):
                if turn.get("description"):
                    st.markdown(turn["description"])
                st.code(turn["sql"], language="sql")
        if turn.get("suggested"):
            st.markdown('<div class="kv"><b>Follow-up ideas</b> &middot; ' +
                        " &middot; ".join(esc(s) for s in turn["suggested"]) + "</div>", unsafe_allow_html=True)
        foot = [turn.get("note")] + ([f"answered in {turn['latency_s']} s"] if turn.get("latency_s") else [])
        if any(foot):
            st.caption(" · ".join(f for f in foot if f))


with tab_ask:
    acfg_ = get_assistant()
    space_ = os.environ.get("GENIE_SPACE_ID") or acfg_.space_id
    section("Ask the factory",
            "Ask in plain English about runs, failures, retries, incidents, data quality and business impact. "
            "Answers come from Databricks Genie over the factory's governed tables, with your own permissions and "
            "read-only. The suggested questions also have certified answers that work without AI.")
    st.markdown("<div>" + (pill("Genie connected", "good") if space_ else pill("Genie not configured", "warn")) +
                pill(f"{len(acfg_.certified)} certified questions", "info") + "</div>", unsafe_allow_html=True)
    chips = st.columns(4)
    for i, cq_ in enumerate(acfg_.certified):
        if chips[i % 4].button(cq_.question, key=f"cq_{cq_.id}", width="stretch"):
            st.session_state["ask_pending"] = cq_.question
    history = st.session_state.setdefault("ask_history", [])
    for turn_ in history:
        render_turn(turn_)
    typed = st.chat_input("Ask a question, for example: how many pipeline runs failed?", key="ask_input")
    question_ = typed or st.session_state.pop("ask_pending", None)
    if question_:
        with st.spinner("Working out the answer from the factory's tables..."):
            history.append(answer(question_))
        st.rerun()
    if history and st.button("Start a new conversation", key="ask_reset"):
        st.session_state["ask_history"] = []
        st.session_state.pop("genie_conversation", None)
        st.rerun()

# --------------------------------------------------------------------------------------- incidents
with tab_inc:
    only_open = st.toggle("Show only incidents that still need a decision", value=True)
    where = "WHERE status NOT IN ('RESOLVED', 'ACKNOWLEDGED', 'CLOSED')" if only_open else ""
    inc = df(f"SELECT incident_id, priority, risk_score, category, error_class, source_id, title, affected_records, "
             f"impact_amount, status, ai_next_action, created_at, run_id FROM {T('ops', 'incidents')} {where} "
             "ORDER BY created_at DESC, risk_score DESC LIMIT 60")
    if inc.empty:
        st.success("No incidents waiting for a decision.")
    else:
        section("Incident queue", "Detected by deterministic rules and statistics; ranked by a transparent risk score.")
        table(inc[["priority", "risk_score", "category", "title", "affected_records", "impact_amount", "status",
                   "ai_next_action", "incident_id"]],
              column_config={
                  "priority": st.column_config.TextColumn("priority", width="small"),
                  "risk_score": st.column_config.ProgressColumn("risk", min_value=0, max_value=100, format="%.0f"),
                  "title": st.column_config.TextColumn("incident", width="large"),
                  "affected_records": st.column_config.NumberColumn("records", format="localized"),
                  "impact_amount": st.column_config.NumberColumn("impact", format="dollar"),
                  "ai_next_action": "suggested action"})
        sel = st.selectbox("Open an incident", inc["incident_id"].tolist(),
                           format_func=lambda i: (lambda r: f"{r['priority']}  ·  risk {r['risk_score']:.0f}  ·  "
                                                            f"{r['title'][:120]}")(inc.set_index("incident_id").loc[i]))
        d = act.get_incident(cfg, ex, sel)
        ev = json.loads(d.get("evidence") or "{}")
        left, right = st.columns([1.3, 1], gap="large")
        with left:
            st.markdown(
                f'<div class="card"><div>{pill(d["priority"], color=PRIORITY.get(d["priority"], SLATE))}'
                f'{pill(d["category"].replace("_", " ").title(), "info")}{pill(d["error_class"], "neutral")}'
                f'{pill(d["status"].replace("_", " ").title(), "warn" if d["status"] == "OPEN" else "good")}</div>'
                f'<div class="title">{esc(d["title"])}</div>'
                f'<div class="meta">{esc(d["incident_id"])} &middot; source {esc(d["source_id"])} &middot; file '
                f'{esc(short(d["source_file"]) or "n/a")} &middot; business date {esc(d["business_date"])}</div></div>',
                unsafe_allow_html=True)
            rb = json.loads(d.get("risk_breakdown") or "{}")
            kpis([("Risk score", f"{float(d['risk_score'] or 0):.0f} / 100", d["priority"],
                   {"P1": "bad", "P2": "warn"}.get(d["priority"], "neutral")),
                  ("Affected records", f"{int(d['affected_records'] or 0):,}", None, "info"),
                  ("Business impact", money(d["impact_amount"]), f"usual day {money(rb.get('baseline_daily_value'))}",
                   "info"),
                  ("Anomaly score", "n/a" if d["anomaly_score"] is None else f"{float(d['anomaly_score']):.0f} / 100",
                   "deterministic failure" if rb.get("deterministic_failure") else "robust z vs history", "neutral")])
            weights = rb.get("weights") or {}
            st.markdown(
                f'<div class="kv">Risk = 100 &times; ({weights.get("w_anomaly")} &times; anomaly {rb.get("A_anomaly")} + '
                f'{weights.get("w_impact")} &times; impact {rb.get("I_impact")} + {weights.get("w_criticality")} &times; '
                f'criticality {rb.get("C_criticality")})</div>', unsafe_allow_html=True)
            section("Evidence", "Produced by the run's deterministic checks; this is exactly what the AI was given.")
            if ev.get("batch_metrics"):
                table(pd.DataFrame([ev["batch_metrics"]]))
            for key, label in (("dq_failures", "Failed checks"), ("quarantine_examples", "Quarantined examples"),
                               ("available_corrections", "Allow-listed corrections"),
                               ("originally_delivered_in", "Records were first delivered in"),
                               ("step_history", "Step history and retries")):
                if ev.get(key):
                    st.markdown(f'<div class="kv"><b>{label}</b></div>', unsafe_allow_html=True)
                    table(pd.DataFrame(ev[key]))
            if (ev.get("anomaly") or {}).get("top_features"):
                st.markdown(f'<div class="kv"><b>Anomaly drivers</b> &middot; robust z against '
                            f'{ev["anomaly"].get("history_batches")} earlier batches, flagged at |z| &ge; 3.5</div>',
                            unsafe_allow_html=True)
                table(pd.DataFrame(ev["anomaly"]["top_features"]))
            for key in ("dependency", "freshness", "failure"):
                if ev.get(key):
                    st.markdown(f'<div class="kv"><b>{key.title()}</b></div>', unsafe_allow_html=True)
                    st.json(ev[key])
            with st.expander("Full evidence JSON sent to the model"):
                st.json(ev)
        with right:
            if d.get("ai_summary"):
                valid = is_true(d["ai_action_valid"])
                st.markdown(
                    f'<div class="card ai-card"><div class="tag">AI explanation &middot; advisory</div>'
                    f'<div class="ai-text">{esc(d["ai_summary"])}</div>'
                    f'<div class="kv"><b>Probable cause (hypothesis).</b> {esc(d["ai_probable_cause"])}</div>'
                    f'<div class="kv"><b>Suggested next action.</b> {esc(d["ai_next_action"])} &mdash; '
                    f'{esc(d["ai_rationale"])}</div>'
                    f'<div class="meter"><div><b>{float(d["ai_confidence"] or 0):.0%}</b>model confidence</div>'
                    f'<div><b>{float(d["ai_grounded_ratio"] or 0):.0%}</b>figures found in evidence</div>'
                    f'<div><b>{"Yes" if valid else "Replaced"}</b>action allow-listed</div></div>'
                    f'<div class="foot">{esc(d["ai_model"])} via ai_query &middot; {esc(str(d["ai_generated_at"])[:19])}'
                    f' &middot; nothing the model returns is executed</div></div>', unsafe_allow_html=True)
            else:
                st.markdown('<div class="card ai-card"><div class="tag">AI explanation</div>'
                            '<div class="ai-text">No explanation generated yet.</div></div>', unsafe_allow_html=True)
                if st.button("Generate explanation"):
                    with st.spinner("Asking the model to explain the evidence..."):
                        st.json(explain_incidents(cfg, ex, incident_ids=[sel], force=True))
                    st.cache_data.clear()
                    st.rerun()
            st.markdown('<div class="section">Decide and act</div><div class="section-note">Only allow-listed, '
                        'parameterised actions. Data-changing actions need a dry run and a named approver.</div>',
                        unsafe_allow_html=True)
            allowed = json.loads(d.get("allowed_actions") or "[]")
            default = d.get("ai_next_action") if d.get("ai_next_action") in allowed else d.get("recommended_action")
            action = st.selectbox("Action", allowed, index=allowed.index(default) if default in allowed else 0)
            meta = cfg.actions.get(action, {})
            st.markdown(f'<div class="kv">{esc(meta.get("description", ""))}</div>'
                        f'<div class="kv">Rule-based recommendation <b>{esc(d["recommended_action"])}</b> &middot; '
                        f'AI suggestion <b>{esc(d.get("ai_next_action") or "none")}</b> &middot; changes data '
                        f'<b>{"yes" if meta.get("changes_data") else "no"}</b></div>', unsafe_allow_html=True)
            params = act.default_params(cfg, d, action)
            if params:
                st.code(json.dumps(params, indent=2), language="json")
            key = f"dry::{sel}::{action}"
            st.markdown('<div class="kv"><span class="step">1</span><b>Dry run</b> &mdash; safe test mode, changes '
                        'nothing</div>', unsafe_allow_html=True)
            if st.button("Run dry run", key=f"dr::{key}"):
                try:
                    st.session_state[key] = act.dry_run(cfg, ex, d, action, params, user)
                except Exception as exc:  # noqa: BLE001
                    st.error(str(exc))
            dry = st.session_state.get(key)
            if dry:
                lines = []
                if "records_to_replay" in dry:
                    lines.append(f"<b>{dry['records_to_replay']}</b> of {dry['open_quarantined_for_source']} open "
                                 f"quarantined records are fixable by this correction; "
                                 f"<b>{dry['records_left_in_quarantine']}</b> stay quarantined with their reasons.")
                if dry.get("ddl"):
                    lines.append(f"Will run <code>{esc(dry['ddl'])}</code>")
                if dry.get("held_gold_dates") is not None:
                    lines.append(f"Held Gold dates to release: <b>{len(dry['held_gold_dates'])}</b>")
                if dry.get("recipient"):
                    lines.append(f"Notification to <b>{esc(dry['recipient'])}</b>")
                if dry.get("effect"):
                    lines.append(esc(dry["effect"]))
                if dry.get("rollback"):
                    lines.append(f"Rollback: {esc(dry['rollback'])}")
                st.markdown('<div class="card">' + "".join(f'<div class="kv">{ln}</div>' for ln in lines) + "</div>",
                            unsafe_allow_html=True)
                if dry.get("sample"):
                    table(pd.DataFrame(dry["sample"]))
                for col, rows in (dry.get("sample_values_in_bronze") or {}).items():
                    st.markdown(f'<div class="kv"><b>{esc(col)}</b> values already retained in Bronze</div>',
                                unsafe_allow_html=True)
                    table(pd.DataFrame(rows))
                with st.expander("Dry-run result (JSON)"):
                    st.json({k: v for k, v in dry.items() if k != "request_id"})
                st.markdown(f'<div class="kv">Request <b>{esc(dry["request_id"])}</b> &middot; changes data '
                            f'<b>{dry["changes_data"]}</b> &middot; approval required <b>{dry["requires_approval"]}</b>'
                            '</div><div class="kv"><span class="step">2</span><b>Approve</b> &mdash; recorded with your '
                            'name in the append-only audit</div>', unsafe_allow_html=True)
                confirm = st.checkbox(f"I, {user}, reviewed the evidence and the dry-run result and approve this "
                                      "action.", key=f"ok::{key}")
                b1, b2 = st.columns(2)
                if b1.button("Approve and execute", type="primary", disabled=not confirm, key=f"go::{key}"):
                    try:
                        res = act.execute(cfg, ex, d, action, params, dry["request_id"], user, workspace_client=w)
                        st.success("Executed and recorded in the audit trail.")
                        st.json(res)
                        st.session_state.pop(key, None)
                        st.cache_data.clear()
                    except Exception as exc:  # noqa: BLE001
                        st.error(f"Action failed (recorded in the audit trail): {exc}")
                reason = b2.text_input("Reason to reject", key=f"why::{key}")
                if b2.button("Reject", disabled=not reason, key=f"no::{key}"):
                    act.reject(cfg, ex, d, action, dry["request_id"], user, reason)
                    st.warning("Rejected and recorded in the audit trail.")
                    st.session_state.pop(key, None)
            section("Audit trail", "Append-only: requested, dry run, approved, executed or rejected.")
            table(df(f"SELECT event_ts, request_id, action, event_type, actor FROM {T('ops', 'action_audit')} "
                     f"WHERE incident_id = '{sel}' ORDER BY event_ts"))

# ------------------------------------------------------------------------------------------- trace
with tab_trace:
    section("Trace a booking end to end",
            "Landing file, Bronze raw record, the outcome ledger, Silver or quarantine, payments and the Gold rows it "
            "feeds.")
    hints = df(f"""SELECT * FROM (
  SELECT 'quarantined' AS example, record_key, regexp_extract(source_file, '[^/]+$', 0) AS file
  FROM {T('ops', 'record_ledger')} WHERE source_id = 'bookings' AND disposition = 'QUARANTINED' AND record_key <> '<null>' LIMIT 2)
UNION ALL SELECT * FROM (
  SELECT 'replayed after approval', record_key, regexp_extract(source_file, '[^/]+$', 0)
  FROM {T('ops', 'record_ledger')} WHERE source_id = 'bookings' AND batch_id LIKE 'replay-%' LIMIT 2)
UNION ALL SELECT * FROM (
  SELECT 'duplicate resend', record_key, regexp_extract(source_file, '[^/]+$', 0)
  FROM {T('ops', 'record_ledger')} WHERE source_id = 'bookings' AND disposition = 'DUPLICATE_REPLAY' LIMIT 2)
UNION ALL SELECT * FROM (
  SELECT 'late update applied', record_key, regexp_extract(source_file, '[^/]+$', 0)
  FROM {T('ops', 'record_ledger')} WHERE source_id = 'booking_updates' AND is_late AND disposition = 'UPDATED' LIMIT 2)
UNION ALL SELECT * FROM (
  SELECT 'out-of-order, superseded', record_key, regexp_extract(source_file, '[^/]+$', 0)
  FROM {T('ops', 'record_ledger')} WHERE source_id = 'booking_updates' AND is_late AND disposition = 'SUPERSEDED' LIMIT 2)""")
    if not hints.empty:
        st.markdown('<div class="kv"><b>Bookings worth tracing</b></div>', unsafe_allow_html=True)
        table(hints)
    bid = st.text_input("Booking id", value=str(hints.iloc[0]["record_key"]) if not hints.empty else "")
    if bid:
        try:
            tr = trace_booking(cfg, ex, bid.strip())
            for section_key, rows in tr.items():
                n, label = section_key.split("_", 1)
                st.markdown(f'<div class="kv"><span class="step">{esc(n)}</span><b>{esc(label.replace("_", " ").capitalize())}'
                            f'</b> &middot; {len(rows)} row(s)</div>', unsafe_allow_html=True)
                if rows:
                    table(pd.DataFrame(rows))
        except Exception as exc:  # noqa: BLE001
            st.error(str(exc)[:500])

# ---------------------------------------------------------------------------------------- metadata
with tab_meta:
    section("Sources", "One generic engine; each feed is described by metadata. Contract-derived checks are added "
                       "automatically: key and sequence not null, type conformance.")
    table(df(f"SELECT source_id, role, format, load_type, criticality, keys, sequence_by, freshness_sla_hours, "
             f"owner, contract FROM {T('ops', 'source_registry')} ORDER BY source_id"))
    section("Data-quality rules", "From metadata and from the data contract, each with its tolerance.")
    table(df(f"SELECT source_id, rule_id, dimension, on_fail, tolerance, origin, expr, description FROM "
             f"{T('ops', 'dq_rule_registry')} ORDER BY source_id, origin, rule_id"))
    section("Approved contract changes")
    table(df(f"SELECT * FROM {T('ops', 'contract_overrides')}"))
    with st.expander("config/sources.yml"):
        st.code((ROOT / "config" / "sources.yml").read_text(encoding="utf-8"), language="yaml")
