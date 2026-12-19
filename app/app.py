"""Travel Ingestion Factory - Ops Console (Streamlit; runs as a Databricks App or locally).

Inspect pipeline health, open an incident, review the evidence and the AI explanation, dry-run an allow-listed action,
approve it (named approver, append-only audit) and trace any booking from its landing file to Gold.
Local: ``DATABRICKS_CONFIG_PROFILE=hackathon streamlit run app/app.py``
"""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import pandas as pd
import streamlit as st

HERE = Path(__file__).resolve().parent
ROOT = HERE if (HERE / "config").exists() else HERE.parent  # the deployed app vendors config/, sql/ and factory/
for p in (HERE, ROOT / "src"):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

from factory import actions as act  # noqa: E402
from factory.config import load_config  # noqa: E402
from factory.executor import WarehouseExecutor  # noqa: E402
from factory.incidents import explain_incidents  # noqa: E402
from factory.trace import trace_booking  # noqa: E402

st.set_page_config(page_title="Travel Ingestion Factory - Ops Console", page_icon="🧭", layout="wide")
ICON = {"P1": "🔴", "P2": "🟠", "P3": "🟡"}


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
        return w, user, "on behalf of the signed-in user"
    profile = os.environ.get("DATABRICKS_CONFIG_PROFILE")
    w = WorkspaceClient(profile=profile) if profile else WorkspaceClient()
    try:
        user = w.current_user.me().user_name
    except Exception:  # noqa: BLE001
        user = "unknown"
    return w, user, f"CLI profile '{profile}'" if profile else "app service principal"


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


def short(path) -> str:
    return str(path or "").rsplit("/", 1)[-1]


with st.sidebar:
    st.markdown("## 🧭 Travel Ingestion Factory")
    st.caption("DE-017 · one metadata-driven engine · four feeds · Bronze → Silver → Gold")
    st.markdown(f"**Signed in:** `{user}`")
    st.caption(f"Data access: {mode}" if (mode := st.session_state.mode) else "")
    st.caption(f"Catalog `{cfg.catalog}` · config hash `{cfg.config_hash}`")
    if st.button("🔄 Refresh data", use_container_width=True):
        st.cache_data.clear()
        st.rerun()
    st.divider()
    st.caption("AI explains and recommends; people approve. Only allow-listed, parameterised actions can run.")

tab_health, tab_inc, tab_trace, tab_meta = st.tabs(
    ["📊 Pipeline health", "🚨 Incidents & approvals", "🔎 Record tracer", "🧩 Metadata registry"])

# ------------------------------------------------------------------------------------------ health
with tab_health:
    runs = df(f"SELECT run_id, run_mode, as_of, status, triggered_by, executor, started_at, ended_at, "
              f"timestampdiff(SECOND, started_at, ended_at) AS duration_s FROM {T('ops', 'pipeline_runs')} "
              "ORDER BY started_at DESC LIMIT 15")
    if runs.empty:
        st.info("No factory runs yet. Run `python tif.py run` or the tif-factory-run job.")
    else:
        run_id = st.selectbox("Run", runs["run_id"].tolist(),
                              format_func=lambda r: f"{r} · {runs.set_index('run_id').loc[r, 'status']} · as of "
                                                    f"{runs.set_index('run_id').loc[r, 'as_of']}")
        run = runs.set_index("run_id").loc[run_id]
        bm = df(f"SELECT source_id, source_file, business_date, rows_total, inserted, updated, unchanged, superseded, "
                f"duplicate_in_batch, duplicate_replay, quarantined, late_rows, bronze_rows, drift_columns, "
                f"conservation_ok FROM {T('ops', 'batch_metrics')} WHERE run_id = '{run_id}' "
                "ORDER BY source_id, business_date")
        steps = df(f"SELECT step_id, source_id, attempt, status, error_class, duration_s, rows_in, rows_out, "
                   f"error_message FROM {T('ops', 'step_runs')} WHERE run_id = '{run_id}' ORDER BY started_at")
        incs = df(f"SELECT priority, count(*) AS n FROM {T('ops', 'incidents')} WHERE run_id = '{run_id}' GROUP BY 1")
        c = st.columns(6)
        c[0].metric("Run status", str(run["status"]))
        c[1].metric("Files processed", len(bm))
        c[2].metric("Records accounted", int(bm["rows_total"].sum()) if not bm.empty else 0)
        retried = steps[steps["status"] == "SUCCEEDED_AFTER_RETRY"] if not steps.empty else steps
        c[3].metric("Auto-recovered retries", len(retried))
        c[4].metric("Incidents raised", int(incs["n"].sum()) if not incs.empty else 0)
        ok = bool(bm["conservation_ok"].astype(str).str.lower().eq("true").all()) if not bm.empty else True
        c[5].metric("Row conservation", "✅ all files" if ok else "❌ check")

        st.markdown("#### Record accounting: every Bronze row ends in exactly one outcome")
        st.caption("rows_total = inserted + updated + unchanged + superseded + duplicate_in_batch + duplicate_replay "
                   "+ quarantined, and equals bronze_rows - proof of no silent data loss.")
        if not bm.empty:
            view = bm.copy()
            view["source_file"] = view["source_file"].map(short)
            st.dataframe(view, use_container_width=True, hide_index=True)
        st.markdown("#### Steps, retries and error classes")
        st.dataframe(steps, use_container_width=True, hide_index=True)
        col1, col2 = st.columns(2)
        with col1:
            st.markdown("#### Failed / warning checks")
            st.dataframe(df(f"SELECT source_id, regexp_extract(coalesce(source_file, ''), '[^/]+$', 0) AS file, rule_id, "
                            f"dimension, status, failed_count, total_count, round(fail_rate * 100, 2) AS fail_pct "
                            f"FROM {T('ops', 'dq_results')} WHERE run_id = '{run_id}' AND status NOT IN ('PASS') "
                            "ORDER BY status, failed_count DESC"), use_container_width=True, hide_index=True)
        with col2:
            st.markdown("#### Gold publish state (dependency gate)")
            st.dataframe(df(f"SELECT model_id, business_date, status, reason, run_id FROM "
                            f"{T('ops', 'gold_publish_state')} WHERE status = 'BLOCKED' OR run_id = '{run_id}' "
                            "ORDER BY business_date DESC LIMIT 40"), use_container_width=True, hide_index=True)
        with st.expander("Structured run log (JSON events)"):
            st.dataframe(df(f"SELECT ts, level, step_id, source_id, event, details FROM {T('ops', 'run_log')} "
                            f"WHERE run_id = '{run_id}' ORDER BY ts"), use_container_width=True, hide_index=True)

# --------------------------------------------------------------------------------------- incidents
with tab_inc:
    only_open = st.toggle("Only open / in-progress incidents", value=True)
    where = "WHERE status NOT IN ('RESOLVED', 'ACKNOWLEDGED', 'CLOSED')" if only_open else ""
    inc = df(f"SELECT incident_id, priority, risk_score, category, error_class, source_id, title, affected_records, "
             f"impact_amount, status, ai_next_action, created_at, run_id FROM {T('ops', 'incidents')} {where} "
             "ORDER BY created_at DESC, risk_score DESC LIMIT 60")
    if inc.empty:
        st.success("No incidents to review.")
    else:
        st.dataframe(inc, use_container_width=True, hide_index=True)
        sel = st.selectbox("Open an incident", inc["incident_id"].tolist(),
                           format_func=lambda i: (lambda r: f"{ICON.get(r['priority'], '')} {r['priority']} · "
                                                            f"{r['risk_score']} · {r['title'][:110]}")(
                               inc.set_index("incident_id").loc[i]))
        d = act.get_incident(cfg, ex, sel)
        ev = json.loads(d.get("evidence") or "{}")
        left, right = st.columns([1.25, 1])
        with left:
            st.markdown(f"### {ICON.get(d['priority'], '')} {d['priority']} · {d['title']}")
            st.caption(f"{d['incident_id']} · {d['category']} · error class **{d['error_class']}** · source "
                       f"`{d['source_id']}` · file `{short(d['source_file'])}` · business date {d['business_date']} · "
                       f"status **{d['status']}**")
            m = st.columns(4)
            m[0].metric("Risk score", d["risk_score"])
            m[1].metric("Affected records", d["affected_records"])
            m[2].metric("Impact (USD)", f"{float(d['impact_amount'] or 0):,.0f}")
            m[3].metric("Anomaly score", d["anomaly_score"] if d["anomaly_score"] is not None else "n/a")
            rb = json.loads(d.get("risk_breakdown") or "{}")
            st.caption(f"{rb.get('formula', '')} · A={rb.get('A_anomaly')} · I={rb.get('I_impact')} "
                       f"(impact {rb.get('impact_amount')} / usual daily {rb.get('baseline_daily_value')}) · "
                       f"C={rb.get('C_criticality')} · weights {rb.get('weights')}")
            st.markdown("#### Evidence (deterministic, from the run)")
            if ev.get("batch_metrics"):
                st.dataframe(pd.DataFrame([ev["batch_metrics"]]), use_container_width=True, hide_index=True)
            for key, label in (("dq_failures", "Failed checks"), ("quarantine_examples", "Quarantined examples"),
                               ("available_corrections", "Allow-listed corrections"),
                               ("originally_delivered_in", "Records originally delivered in"),
                               ("step_history", "Step history (retries)")):
                if ev.get(key):
                    st.markdown(f"**{label}**")
                    st.dataframe(pd.DataFrame(ev[key]), use_container_width=True, hide_index=True)
            if (ev.get("anomaly") or {}).get("top_features"):
                st.markdown(f"**Anomaly drivers** (robust z vs {ev['anomaly'].get('history_batches')} past batches; "
                            "flag at |z| ≥ 3.5)")
                st.dataframe(pd.DataFrame(ev["anomaly"]["top_features"]), use_container_width=True, hide_index=True)
            for key in ("dependency", "freshness", "failure"):
                if ev.get(key):
                    st.markdown(f"**{key.title()}**")
                    st.json(ev[key])
            with st.expander("Full evidence JSON sent to the AI"):
                st.json(ev)
        with right:
            st.markdown("#### 🤖 AI incident explanation")
            if d.get("ai_summary"):
                st.info(d["ai_summary"])
                st.markdown(f"**Probable cause (hypothesis):** {d['ai_probable_cause']}")
                st.markdown(f"**Suggested next action:** `{d['ai_next_action']}` - {d['ai_rationale']}")
                g = st.columns(3)
                g[0].metric("Confidence", f"{float(d['ai_confidence'] or 0):.0%}")
                g[1].metric("Grounded figures", f"{float(d['ai_grounded_ratio'] or 0):.0%}")
                g[2].metric("Action allow-listed", "yes" if str(d["ai_action_valid"]).lower() == "true" else "replaced")
                st.caption(f"{d['ai_model']} via ai_query · {d['ai_generated_at']} · advisory only")
            else:
                st.caption("No AI explanation yet.")
                if st.button("Generate AI explanation"):
                    with st.spinner("Asking the model to explain the evidence..."):
                        st.json(explain_incidents(cfg, ex, incident_ids=[sel], force=True))
                    st.cache_data.clear()
                    st.rerun()
            st.markdown("#### ✅ Action - dry run, then human approval")
            allowed = json.loads(d.get("allowed_actions") or "[]")
            default = d.get("ai_next_action") if d.get("ai_next_action") in allowed else d.get("recommended_action")
            action = st.selectbox("Action", allowed, index=allowed.index(default) if default in allowed else 0)
            st.caption(f"Deterministic recommendation: `{d['recommended_action']}` · AI suggestion: "
                       f"`{d.get('ai_next_action') or '-'}` · {cfg.actions.get(action, {}).get('description', '')}")
            params = act.default_params(cfg, d, action)
            if params:
                st.code(json.dumps(params, indent=2), language="json")
            key = f"dry::{sel}::{action}"
            if st.button("1️⃣ Dry run (safe test mode - changes nothing)"):
                try:
                    st.session_state[key] = act.dry_run(cfg, ex, d, action, params, user)
                except Exception as exc:  # noqa: BLE001
                    st.error(str(exc))
            dry = st.session_state.get(key)
            if dry:
                st.json(dry, expanded=False)
                st.write(f"Request `{dry['request_id']}` · changes data: **{dry['changes_data']}** · "
                         f"needs approval: **{dry['requires_approval']}**")
                confirm = st.checkbox(f"I, {user}, reviewed the evidence and the dry-run result and approve this action.",
                                      key=f"ok::{key}")
                b1, b2 = st.columns(2)
                if b1.button("2️⃣ Approve & execute", type="primary", disabled=not confirm, key=f"go::{key}"):
                    try:
                        res = act.execute(cfg, ex, d, action, params, dry["request_id"], user, workspace_client=w)
                        st.success("Executed and audited.")
                        st.json(res)
                        st.session_state.pop(key, None)
                        st.cache_data.clear()
                    except Exception as exc:  # noqa: BLE001
                        st.error(f"Action failed (audited): {exc}")
                reason = b2.text_input("Reason to reject", key=f"why::{key}")
                if b2.button("Reject", disabled=not reason, key=f"no::{key}"):
                    act.reject(cfg, ex, d, action, dry["request_id"], user, reason)
                    st.warning("Rejected and audited.")
                    st.session_state.pop(key, None)
            st.markdown("#### Audit trail (append-only)")
            st.dataframe(df(f"SELECT event_ts, request_id, action, event_type, actor, details FROM "
                            f"{T('ops', 'action_audit')} WHERE incident_id = '{sel}' ORDER BY event_ts"),
                         use_container_width=True, hide_index=True)

# ------------------------------------------------------------------------------------------- trace
with tab_trace:
    st.markdown("Follow one booking from its landing file through Bronze, the ledger, Silver/quarantine and into Gold.")
    hints = df(f"""SELECT * FROM (
  SELECT 'quarantined' AS example, record_key, regexp_extract(source_file, '[^/]+$', 0) AS file
  FROM {T('ops', 'record_ledger')} WHERE source_id = 'bookings' AND disposition = 'QUARANTINED' AND record_key <> '<null>' LIMIT 2)
UNION ALL SELECT * FROM (
  SELECT 'duplicate replay', record_key, regexp_extract(source_file, '[^/]+$', 0)
  FROM {T('ops', 'record_ledger')} WHERE source_id = 'bookings' AND disposition = 'DUPLICATE_REPLAY' LIMIT 2)
UNION ALL SELECT * FROM (
  SELECT 'late update applied', record_key, regexp_extract(source_file, '[^/]+$', 0)
  FROM {T('ops', 'record_ledger')} WHERE source_id = 'booking_updates' AND is_late AND disposition = 'UPDATED' LIMIT 2)
UNION ALL SELECT * FROM (
  SELECT 'out-of-order (superseded)', record_key, regexp_extract(source_file, '[^/]+$', 0)
  FROM {T('ops', 'record_ledger')} WHERE source_id = 'booking_updates' AND is_late AND disposition = 'SUPERSEDED' LIMIT 2)""")
    if not hints.empty:
        st.caption("Interesting bookings to trace:")
        st.dataframe(hints, use_container_width=True, hide_index=True)
    bid = st.text_input("Booking id", value=str(hints.iloc[0]["record_key"]) if not hints.empty else "")
    if bid:
        try:
            tr = trace_booking(cfg, ex, bid.strip())
            for section, rows in tr.items():
                n, label = section.split("_", 1)
                st.markdown(f"**{n} · {label.replace('_', ' ')}** ({len(rows)})")
                if rows:
                    st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)
        except Exception as exc:  # noqa: BLE001
            st.error(str(exc)[:500])

# ---------------------------------------------------------------------------------------- metadata
with tab_meta:
    st.markdown("One generic engine; each feed is described by metadata. Contract-derived checks are added "
                "automatically (key/sequence not null, type conformance).")
    st.dataframe(df(f"SELECT source_id, role, format, load_type, criticality, keys, sequence_by, freshness_sla_hours, "
                    f"owner, contract FROM {T('ops', 'source_registry')} ORDER BY source_id"),
                 use_container_width=True, hide_index=True)
    st.markdown("#### Data-quality rules (metadata + contract-derived)")
    st.dataframe(df(f"SELECT source_id, rule_id, dimension, on_fail, tolerance, origin, expr, description FROM "
                    f"{T('ops', 'dq_rule_registry')} ORDER BY source_id, origin, rule_id"),
                 use_container_width=True, hide_index=True)
    st.markdown("#### Approved contract changes")
    st.dataframe(df(f"SELECT * FROM {T('ops', 'contract_overrides')}"), use_container_width=True, hide_index=True)
    with st.expander("config/sources.yml"):
        st.code((ROOT / "config" / "sources.yml").read_text(encoding="utf-8"), language="yaml")
