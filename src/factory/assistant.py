"""Ask the factory (iteration 2): governed natural-language Q&A for business and operations users.

``config/assistant.yml`` is the single definition behind three things:

* the Databricks Genie space - tables, business definitions and trusted SQL (``build_serialized_space``);
* certified answers - predefined, reviewed SQL run without any AI, used when Genie is unavailable (``match``);
* the accuracy benchmark - Genie's answer is checked against the certified SQL result (``check_answer``).

Genie generates and runs SQL inside Databricks under the asking user's own permissions; this module only reads the
returned result. Nothing the model produces is executed by the factory itself.
"""
from __future__ import annotations

import json
import re
import time
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path
from typing import Any

import yaml

_READ_ONLY = re.compile(r"^\s*(select|with)\b", re.I)
_FORBIDDEN = re.compile(r";|\b(drop|delete|insert|update|merge|grant|revoke|alter|create|truncate|copy|optimize)\b", re.I)
_TOKEN = re.compile(r"[a-z0-9_]+")


class AssistantConfigError(ValueError):
    pass


@dataclass(frozen=True)
class CertifiedQuestion:
    id: str
    question: str
    sql: str
    keywords: tuple[str, ...] = ()
    check_columns: tuple[str, ...] = ()
    check_rows: int | None = None
    paraphrase: str = ""

    def render(self, catalog: str) -> str:
        return self.sql.replace("{catalog}", catalog).strip()


@dataclass
class AssistantConfig:
    title: str
    description: str
    space_id: str
    tables: list[str]
    instructions: str
    certified: list[CertifiedQuestion] = field(default_factory=list)

    def match(self, question: str, min_score: int = 2) -> CertifiedQuestion | None:
        """Route a free-text question to a certified question: exact text first, then keyword overlap."""
        q = question.strip().lower().rstrip("?")
        for cq in self.certified:
            if cq.question.lower().rstrip("?") == q:
                return cq
        tokens = set(_TOKEN.findall(q))
        scored = sorted(((len(tokens & set(cq.keywords)), i) for i, cq in enumerate(self.certified)), reverse=True)
        if scored and scored[0][0] >= min_score and (len(scored) == 1 or scored[0][0] > scored[1][0]):
            return self.certified[scored[0][1]]
        return None


def load_assistant(root: str | Path = ".", path: str = "config/assistant.yml") -> AssistantConfig:
    raw = yaml.safe_load((Path(root) / path).read_text(encoding="utf-8")) or {}
    problems: list[str] = []
    certified: list[CertifiedQuestion] = []
    seen: set[str] = set()
    for item in raw.get("certified_questions") or []:
        cid, sql = str(item.get("id", "")), str(item.get("sql", ""))
        if not cid or cid in seen:
            problems.append(f"certified question id '{cid}' missing or duplicated")
        seen.add(cid)
        if not _READ_ONLY.match(sql) or _FORBIDDEN.search(sql):
            problems.append(f"certified question '{cid}': SQL must be a single read-only SELECT/WITH query")
        certified.append(CertifiedQuestion(
            id=cid, question=str(item.get("question", "")).strip(), sql=sql,
            keywords=tuple(str(k).lower() for k in item.get("keywords") or []),
            check_columns=tuple(item.get("check_columns") or []),
            check_rows=int(item["check_rows"]) if item.get("check_rows") else None,
            paraphrase=str(item.get("paraphrase", "")).strip()))
    if problems:
        raise AssistantConfigError("Invalid assistant metadata:\n - " + "\n - ".join(problems))
    genie = raw.get("genie") or {}
    return AssistantConfig(title=str(genie.get("title", "Ask the factory")),
                           description=str(genie.get("description", "")).strip(),
                           space_id=str(genie.get("space_id") or ""), tables=list(raw.get("tables") or []),
                           instructions=str(raw.get("instructions", "")).strip(), certified=certified)


def build_serialized_space(acfg: AssistantConfig, catalog: str) -> str:
    """Genie space definition (version 2): IDs are 32 hex chars, unique, and every list is sorted as required."""
    def lines(text: str) -> list[str]:
        parts = text.strip().splitlines()
        return [p + "\n" for p in parts[:-1]] + parts[-1:]

    space = {
        "version": 2,
        "config": {"sample_questions": [{"id": f"1{i:031x}", "question": [cq.question]}
                                        for i, cq in enumerate(acfg.certified, start=1)]},
        "data_sources": {"tables": [{"identifier": f"{catalog}.{t}"} for t in sorted(acfg.tables)]},
        "instructions": {
            "example_question_sqls": [{"id": f"2{i:031x}", "question": [cq.question], "sql": lines(cq.render(catalog))}
                                      for i, cq in enumerate(acfg.certified, start=1)],
            "text_instructions": [{"id": f"3{1:031x}", "content": lines(acfg.instructions)}],
        },
    }
    return json.dumps(space)


# ------------------------------------------------------------------------------------------- Genie
def ask_genie(w: Any, space_id: str, question: str, conversation_id: str | None = None,
              timeout_s: int = 150, max_rows: int = 200) -> dict[str, Any]:
    """Ask Genie and return text, generated SQL and the result table (columns + rows)."""
    t0 = time.time()
    timeout = timedelta(seconds=timeout_s)
    if conversation_id:
        msg = w.genie.create_message_and_wait(space_id, conversation_id, question, timeout=timeout)
    else:
        msg = w.genie.start_conversation_and_wait(space_id, question, timeout=timeout)
    status = str(getattr(msg.status, "value", msg.status))
    if status != "COMPLETED":
        raise RuntimeError(f"Genie returned {status}: {getattr(msg.error, 'error', None) or msg.error}")
    message_id = msg.message_id or msg.id
    out: dict[str, Any] = {"mode": "genie", "conversation_id": msg.conversation_id, "message_id": message_id,
                           "text": "", "sql": None, "description": None, "columns": [], "rows": [],
                           "suggested": [], "latency_s": None}
    texts: list[str] = []
    for att in msg.attachments or []:
        if att.text and att.text.content:
            texts.append(att.text.content)
        if att.suggested_questions and getattr(att.suggested_questions, "questions", None):
            out["suggested"] = list(att.suggested_questions.questions)[:3]
        if att.query and att.query.query and out["sql"] is None:
            out["sql"], out["description"] = att.query.query, att.query.description
            res = w.genie.get_message_attachment_query_result(space_id, msg.conversation_id, message_id,
                                                              att.attachment_id)
            sr = res.statement_response
            if sr and sr.manifest and sr.manifest.schema and sr.manifest.schema.columns:
                out["columns"] = [c.name for c in sr.manifest.schema.columns]
                out["rows"] = [list(r) for r in ((sr.result.data_array if sr.result else None) or [])][:max_rows]
    out["text"] = "\n\n".join(texts) or out["description"] or ""
    out["latency_s"] = round(time.time() - t0, 1)
    return out


# ------------------------------------------------------------------------------------- benchmark
def _norm(value: Any) -> str:
    if value is None:
        return "<null>"
    try:
        return f"{round(float(value), 2):.2f}"
    except (TypeError, ValueError):
        return str(value).strip().lower()


def check_answer(cq: CertifiedQuestion, expected: list[dict[str, Any]], got_columns: list[str],
                 got_rows: list[list[Any]]) -> tuple[bool, str]:
    """True when every certified value in ``check_columns`` (first ``check_rows`` rows) appears in Genie's result.

    Null certified values carry no information and are not required. When the certified result is empty, Genie
    passes with no rows, or with an aggregate whose numeric cells are all zero (for example ``count = 0``).
    """
    if not expected:
        numbers = [_norm(v) for r in got_rows for v in r if _is_number(v)]
        empty = not got_rows or (bool(numbers) and all(n == "0.00" for n in numbers))
        return empty, "certified result is empty; " + ("Genie also found nothing" if empty else "Genie returned rows")
    if not got_rows:
        return False, "Genie returned no result table"
    rows = expected[: cq.check_rows] if cq.check_rows else expected
    wanted = {_norm(r.get(c)) for r in rows for c in cq.check_columns if r.get(c) is not None}
    found = {_norm(v) for r in got_rows for v in r}
    missing = sorted(wanted - found)
    return (not missing), ("all checked values present" if not missing else f"missing {missing[:5]}")


def _is_number(value: Any) -> bool:
    if value is None or isinstance(value, bool):
        return False
    try:
        float(value)
        return True
    except (TypeError, ValueError):
        return False
