# Demo script (≈ 7 minutes) – Travel Ingestion Factory

Before recording: workspace state = history backfill + Day 1 + Day 2 already run (see README §5).
Open tabs: deck, VS Code (`config/sources.yml`), Databricks Jobs (tif-factory-run runs), the ops console
(`https://tif-ops-console-7474644116043573.aws.databricksapps.com` or `streamlit run app/app.py`), the AI/BI dashboard.
Recording: Windows `Win + Alt + R` (Game Bar), Clipchamp, OBS or a Teams meeting recording.

| Time | Show | Say |
|---|---|---|
| 0:00 | Deck slides 1–2 | "Four travel feeds, four ways to fail, and nobody can prove the revenue report is right. We built one factory instead of four pipelines." |
| 0:30 | `config/sources.yml`, app → Metadata registry | "Each feed is a YAML block: format, contract, keys, sequence, rules with tolerances, SLA, criticality, owner. The engine generates all SQL; contract-derived checks come for free." |
| 1:00 | Deck slide 4 (architecture) | "COPY INTO lands each file once in Bronze with lineage; Silver types, validates and MERGEs by key and sequence; every row gets exactly one disposition; Gold is rebuilt only for touched dates behind a dependency gate." |
| 1:20 | Jobs UI → Day 1 run; app → Pipeline health (Day 1) | "Day 1 on serverless: every file's record accounting balances – bronze rows equal the sum of outcomes. One P3 incident: 3 negative partner amounts, correctly low priority." |
| 2:00 | Jobs UI → Day 2 run; app → Pipeline health (Day 2) | "Day 2 is the bad day: seven injected faults. Note the step that says SUCCEEDED_AFTER_RETRY: we injected a connection reset *after* COPY INTO committed – the retry loaded zero duplicates." |
| 2:30 | App → Incidents (P1 duplicate batch) | "A resend of yesterday's extract: 382 of 382 records already loaded – suppressed before Silver; $205k of double-counted bookings avoided. Claude's explanation cites only numbers from the evidence – grounding 100%." |
| 3:00 | Incident: DATA_QUALITY | "24 bookings quarantined with rule ids; the robust z-score shows quarantine rate 6% vs a usual 0% – z 4.1. Detection is statistics; the AI only explains." |
| 3:20 | Choose REPLAY_QUARANTINE_WITH_FIX → Dry run → tick approval → Approve & execute | "The steward picks the allow-listed correction for the known CONFIRMD typo. Dry run: exactly 4 of 24 are fixable, 20 stay quarantined. Approve – audited with my name and table versions for rollback." |
| 3:50 | Incident: SCHEMA_DRIFT → APPROVE_SCHEMA_CHANGE → Dry run → Approve | "Partner feed v2 added channel and cancellation_reason. Bronze kept every value; Silver waits for approval. Dry run shows the DDL and sample values; approve." |
| 4:10 | Incident: DEPENDENCY; dashboard → held dates | "Gold for 18 Dec is held because the reference extract hasn't landed – last good version stays published." |
| 4:25 | Terminal: `python tif.py deliver --stage day2_late` then `python tif.py run --as-of 2026-12-19T09:00:00` (or a pre-recorded cut / job run) | "The late files arrive. The same idempotent run releases the held date, re-validates the 4 corrected bookings and promotes the approved columns." |
| 5:00 | App → Pipeline health (recovery run) + Record tracer (a replayed booking) | "Trace one booking: quarantined from bookings_2026-12-18.csv, replayed by request REQ-…, inserted in Silver, counted in Gold. Gold equals Silver to the cent." |
| 5:30 | Dashboard → Business impact; deck slide 7 (evaluation) | "On 33 days with 5 planted anomalies the explainable robust z-score scored precision and recall 1.0; IsolationForest is our cross-check." |
| 5:45 | App → Ask the factory: click "How many pipeline runs failed?", open "How this was answered", then type "How much money is at risk per source?" | "Iteration two: the business asks in plain English. Genie answers from the factory's governed tables with my permissions, read-only, and shows the SQL it ran. Certified questions still answer if Genie is down." |
| 6:15 | Genie space (or dashboard → Ask Genie); deck slide 11 | "Same space behind the dashboard. We benchmark it: paraphrased questions against certified SQL – latest run 8 of 8, every run kept." |
| 6:35 | Deck closing slide | "We haven't built four ingestion pipelines. We've built one reusable factory that explains every record, detects abnormal batches and recovers through human-approved actions – without losing data. And now the business can simply ask it." |
