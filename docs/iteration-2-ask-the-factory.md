# Iteration 2 – "Ask the factory": business questions answered from governed tables

Status: **built, deployed and measured** (Databricks Genie space, ops console tab, dashboard link, benchmark).
Iteration 1 (the ingestion factory itself) is described in [architecture.md](architecture.md).

## 1. Why

After iteration 1 the factory can explain every record, but only engineers can query it. Business owners (revenue,
finance, partner managers) still ask the data team questions like *"did last night's pipelines fail?"*, *"which feed
caused the quarantine?"* or *"how much booking value is at risk?"*. Each one costs an engineer a SQL query and the
business a wait. Iteration 2 lets them ask in plain English and get a **governed, verifiable** answer straight away.

## 2. Requirements

| Id | Requirement | How it is met |
|---|---|---|
| F1 | Ask in plain English from the ops console and from the BI view | "Ask the factory" tab in the Databricks App; "Ask Genie" on the published AI/BI dashboard |
| F2 | Answers come from the factory's own Delta tables, never from model memory | Databricks Genie generates SQL over 10 Unity Catalog tables (`ops.*`, `silver.quarantine`, `gold.*`) |
| F3 | Every answer is verifiable | The result table plus "How this was answered" (Genie's interpretation and the exact SQL) |
| F4 | Follow-up questions keep context | One Genie conversation per chat; "Start a new conversation" resets it |
| F5 | Common questions are one click away and still work without AI | 8 certified questions with trusted SQL; used as a deterministic fallback when Genie is unavailable |
| N1 | Governance: users see only what they are allowed to see | Genie runs **on behalf of the signed-in user** (app scopes `sql` + `dashboards.genie`), so Unity Catalog permissions apply; read-only |
| N2 | Metadata-driven, like the factory | Space definition (tables, business definitions, trusted SQL, sample questions) is generated from [`config/assistant.yml`](../config/assistant.yml) by `python tif.py genie-sync` |
| N3 | Measurable accuracy | `python tif.py assistant-eval`: paraphrased questions vs the certified SQL result; every run kept |
| N4 | Graceful degradation | Genie error → certified answer when the question matches one; otherwise a clear "needs Genie" message |
| N5 | Cost control | Genie is called only when a user asks; the benchmark is 8 questions per run; no extra model endpoint to run |

## 3. Design

```mermaid
flowchart LR
  U["Business user"] --> APP["Ops console<br/>Ask the factory tab"]
  U --> DASH["AI/BI dashboard<br/>Ask Genie"]
  CFG[("config/assistant.yml<br/>10 tables · business definitions<br/>8 certified questions + trusted SQL")] -->|python tif.py genie-sync| GS
  APP -->|on-behalf-of user token<br/>scopes: sql, dashboards.genie| GS["Genie space<br/>Travel Ingestion Factory - Ask the factory"]
  DASH --> GS
  GS -->|generated SQL · read-only<br/>user's Unity Catalog permissions| WH["Serverless SQL warehouse"]
  WH --> T[("ops.pipeline_runs · step_runs · incidents · batch_metrics · dq_results<br/>gold_publish_state · action_audit · silver.quarantine · gold.*")]
  APP -.->|Genie unavailable| CERT["Certified SQL<br/>keyword router, read-only"] -.-> WH
  EVAL["python tif.py assistant-eval"] -->|paraphrased questions| GS
  EVAL -->|certified SQL| WH
  EVAL --> EV["docs/evidence/assistant_evaluation.md<br/>assistant_evaluation_runs.jsonl"]
```

| Component | Where | Responsibility |
|---|---|---|
| Metadata | [`config/assistant.yml`](../config/assistant.yml) | Space title and description, the 10 tables, one block of business definitions (what "failed", "open", "value at risk" mean), 8 certified questions (question, keywords, paraphrase, checked columns, trusted SQL with a `{catalog}` placeholder) |
| Loader and validation | [`src/factory/assistant.py`](../src/factory/assistant.py) `load_assistant` | Rejects certified SQL that is not a single read-only `SELECT`/`WITH` statement |
| Space builder | `build_serialized_space` | Genie `serialized_space` v2: tables sorted, unique 32-hex ids, one text instruction, sample questions, trusted SQL as example question SQL |
| Sync | `python tif.py genie-sync` ([`cli.py`](../src/factory/cli.py)) | Creates the space or updates it in place (idempotent) and writes `space_id` back into the YAML |
| Ask | `ask_genie` | Starts or continues a conversation, waits for completion, returns the text, SQL, description, result table, follow-up suggestions and latency |
| Fallback router | `AssistantConfig.match` | Exact certified question first; otherwise keyword overlap ≥ 2 **and** a unique best match, so an ambiguous question never gets the wrong certified answer |
| UI | [`app/app.py`](../app/app.py) tab "Ask the factory" | Question chips, chat history, chat input, result table, bar chart for small category results, SQL expander, a badge that says where the answer came from ("Databricks Genie" or "Certified answer") |
| Dashboard | [`dashboards/tif_ops.lvdash.json`](../dashboards/tif_ops.lvdash.json) `uiSettings.genieSpace` | The same space behind the published dashboard's Ask Genie entry points |
| Benchmark | `python tif.py assistant-eval`, `check_answer` | See §5 |

## 4. Guardrails (responsible AI)

* **Read-only by construction.** Genie only generates `SELECT` statements; the app shows Genie's own statement result
  and never executes model-generated SQL itself. Certified SQL is validated as read-only when the YAML is loaded.
* **The user's permissions, not the app's.** The app forwards the signed-in user's token (on-behalf-of), so a user
  who cannot read `gold.payment_reconciliation` cannot get it through the chatbot either.
* **Answers are verifiable.** Every answer shows the result table and the SQL; the badge distinguishes Genie answers
  from certified (no-AI) answers.
* **The chatbot cannot change data.** Corrective actions stay in the incident workflow (dry run → named approval →
  audit). Asking "replay the quarantine" in chat only reads.
* **Grounded definitions.** Business terms are defined once in the space instructions (for example "failed = status
  FAILED or PARTIAL", "value at risk = quarantined + duplicate amount, excluding approved replays"), so Genie does not
  guess what the business means.
* **Data**: synthetic (derived from Databricks' Wanderbricks sample); no PII.

## 5. Evaluation

**Method** ([`docs/evidence/assistant_evaluation.md`](evidence/assistant_evaluation.md)): each of the 8 certified
questions is **paraphrased** (the exact wording is in the trusted SQL, so asking it verbatim would be too easy) and
asked in a fresh Genie conversation. Genie's result table is compared with the result of the certified SQL: every
certified value in the checked columns (numbers rounded to 2 decimals, text lower-cased) must appear in Genie's
result. Null certified values are not required; when the certified result is empty, Genie passes with no rows or with
an aggregate whose numeric cells are all zero.

**Results** (all runs are kept in
[`assistant_evaluation_runs.jsonl`](evidence/assistant_evaluation_runs.jsonl)):

| Run (UTC) | Checker | Result | Notes |
|---|---|---|---|
| 2026-12-19 08:56 | v1 | 7 of 8 | `held_dates`: Genie answered "0 dates blocked" as an aggregate row (`count = 0`), v1 only accepted zero rows |
| 2026-12-19 09:04 | v1 | 6 of 8 | same `held_dates` case; `retries`: v1 required a null `error_class` value to appear in Genie's result |
| 2026-12-19 09:12 | v2 | **8 of 8** | median latency 15.6 s, slowest 64.5 s |

Both v1 misses were **checker false negatives**: the answers were reviewed by hand (Genie's SQL and text are in the
report) and were correct. The checker was refined for exactly those two cases, and unit tests cover both directions
(a zero-count aggregate passes, a listed blocked date fails; a missing null passes, a wrong error class fails).

**Limitations of the evaluation**: 8 questions is a small benchmark, the paraphrases are ours, and Genie is
non-deterministic (SQL text and latency vary between runs), so the run history matters more than a single score.

## 6. Run it

```powershell
python tif.py genie-sync          # create / update the Genie space from config/assistant.yml
python tif.py assistant-eval      # paraphrase benchmark -> docs/evidence/assistant_evaluation.md
# App: user authorization scopes "sql" and "dashboards.genie" (each user consents once on first open)
.\scripts\deploy_app.ps1 -Profile hackathon
```

## 7. On the radar (next iterations)

* **Slack / Teams**: the same space through the Genie Conversation API, so "did last night's load fail?" works where
  the business already talks.
* **Proactive**: SQL alerts on new P1 incidents that link straight to a pre-filled question.
* **Continuous evaluation**: run `assistant-eval` in CI whenever `config/assistant.yml` or the table schemas change,
  and mirror the certified questions into Genie's built-in benchmarks.
* **Feedback loop**: thumbs up / down in the app; frequent questions with negative feedback become certified questions.
* **"What should I do?"**: an Agent Bricks supervisor that combines this Genie space (numbers) with a knowledge
  assistant over runbooks and the action allow-list (procedures) – still read-only, with actions left to the approval
  workflow.
