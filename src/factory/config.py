"""Metadata model: load, validate and expose source / gold / action configuration.

The YAML files in ``config/`` are the single source of truth. Approved contract changes
(``ops.contract_overrides``) are layered on top at run time.
"""
from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

FORMATS = {"csv", "json", "parquet"}
ON_FAIL = {"quarantine", "warn"}
DIMENSIONS = {"schema", "completeness", "validity", "uniqueness", "freshness", "reconciliation", "referential"}
LOAD_TYPES = {"incremental", "snapshot"}
ROLES = {"fact", "reference"}
CRITICALITY = {"high": 1.0, "medium": 0.6, "low": 0.3}
GOLD_MODES = {"replace_where", "full"}
METADATA_COLUMNS = ("_source_file", "_file_modified_at", "_business_date", "_batch_id", "_ingest_ts", "_rescued_data")

_IDENT = re.compile(r"^[a-z][a-z0-9_]{0,62}$")
_TYPE = re.compile(r"^(string|bigint|int|double|boolean|date|timestamp|decimal\(\d{1,2},\d{1,2}\))$")
_FORBIDDEN_SQL = re.compile(r";|--|/\*|\b(drop|delete|insert|update|merge|grant|revoke|alter|create)\b", re.I)


class ConfigError(ValueError):
    """Raised when metadata is invalid. The message lists every problem found."""


@dataclass(frozen=True)
class Rule:
    id: str
    dimension: str
    expr: str
    on_fail: str = "quarantine"
    description: str = ""
    origin: str = "metadata"
    tolerance: float = 0.0  # max share of failing rows before the dataset-level gate trips


@dataclass
class Source:
    id: str
    description: str
    owner: str
    role: str
    order: int
    format: str
    path: str
    load_type: str
    criticality: str
    freshness_sla_hours: int
    late_after_hours: int
    contract: dict[str, str]
    keys: list[str]
    sequence_by: str
    event_time: str | None
    amount_column: str | None
    format_options: dict[str, str]
    rules: list[Rule]

    @property
    def criticality_weight(self) -> float:
        return CRITICALITY[self.criticality]

    @property
    def replay_detection(self) -> bool:
        """Incremental feeds must never deliver the same record twice; snapshots legitimately repeat rows."""
        return self.load_type == "incremental"

    def derived_rules(self) -> list[Rule]:
        """Checks generated from the data contract, so every source gets them without extra config."""
        prefix = self.id.upper()
        rules = [
            Rule(f"{prefix}_KEY_{k.upper()}_NOT_NULL", "completeness", f"{k} IS NOT NULL", "quarantine",
                 f"Business key '{k}' must be present", "contract")
            for k in self.keys
        ]
        if self.sequence_by in self.contract and self.sequence_by not in self.keys:
            rules.append(Rule(f"{prefix}_SEQ_{self.sequence_by.upper()}_NOT_NULL", "completeness",
                              f"{self.sequence_by} IS NOT NULL", "quarantine",
                              f"Sequence column '{self.sequence_by}' must be present to order changes", "contract"))
        for col, typ in self.contract.items():
            if typ != "string":
                rules.append(Rule(f"{prefix}_TYPE_{col.upper()}", "schema", f"(__raw_{col} IS NULL OR {col} IS NOT NULL)",
                                  "quarantine", f"'{col}' must conform to contract type {typ}", "contract"))
        return rules

    def all_rules(self) -> list[Rule]:
        return self.derived_rules() + list(self.rules)


@dataclass
class GoldModel:
    id: str
    table: str
    sql_file: str
    mode: str
    description: str = ""
    partition_column: str | None = None
    affected_dates_sql: str | None = None
    requires: list[dict[str, str]] = field(default_factory=list)


@dataclass
class FactoryConfig:
    name: str
    catalog: str
    warehouse_id: str | None
    landing_root: str
    sources: list[Source]
    gold_models: list[GoldModel]
    retry: dict[str, Any]
    anomaly: dict[str, Any]
    risk: dict[str, Any]
    ai: dict[str, Any]
    actions: dict[str, dict[str, Any]]
    category_actions: dict[str, list[str]]
    default_action: dict[str, str]
    corrections: dict[str, list[dict[str, Any]]]
    config_hash: str
    root: Path = Path(".")

    def source(self, source_id: str) -> Source:
        for s in self.sources:
            if s.id == source_id:
                return s
        raise KeyError(source_id)

    def t(self, schema: str, name: str) -> str:
        return f"{self.catalog}.{schema}.{name}"

    def allowed_actions(self, category: str) -> list[str]:
        return list(self.category_actions.get(category, ["ACKNOWLEDGE", "ESCALATE_TO_OWNER"]))


def _req(d: dict[str, Any], key: str, where: str, problems: list[str]) -> Any:
    if key not in d or d[key] in (None, ""):
        problems.append(f"{where}: missing required key '{key}'")
        return None
    return d[key]


def _parse_source(raw: dict[str, Any], problems: list[str]) -> Source | None:
    sid = raw.get("id", "?")
    where = f"source '{sid}'"
    for key in ("id", "format", "path", "contract", "keys", "sequence_by", "owner"):
        _req(raw, key, where, problems)
    if not isinstance(sid, str) or not _IDENT.match(sid):
        problems.append(f"{where}: id must be a lower-case identifier")
    fmt = raw.get("format")
    if fmt not in FORMATS:
        problems.append(f"{where}: format '{fmt}' not in {sorted(FORMATS)}")
    load_type = raw.get("load_type", "incremental")
    if load_type not in LOAD_TYPES:
        problems.append(f"{where}: load_type '{load_type}' not in {sorted(LOAD_TYPES)}")
    role = raw.get("role", "fact")
    if role not in ROLES:
        problems.append(f"{where}: role '{role}' not in {sorted(ROLES)}")
    criticality = raw.get("criticality", "medium")
    if criticality not in CRITICALITY:
        problems.append(f"{where}: criticality '{criticality}' not in {sorted(CRITICALITY)}")
    contract = {str(k).lower(): str(v).lower().replace(" ", "") for k, v in (raw.get("contract") or {}).items()}
    for col, typ in contract.items():
        if not _IDENT.match(col):
            problems.append(f"{where}: contract column '{col}' is not a valid identifier")
        if not _TYPE.match(typ):
            problems.append(f"{where}: contract column '{col}' has unsupported type '{typ}'")
    keys = [str(k).lower() for k in (raw.get("keys") or [])]
    for k in keys:
        if k not in contract:
            problems.append(f"{where}: key '{k}' is not in the contract")
    seq = str(raw.get("sequence_by", "")).lower()
    if seq and seq != "_business_date" and seq not in contract:
        problems.append(f"{where}: sequence_by '{seq}' must be a contract column or _business_date")
    for opt in ("event_time", "amount_column"):
        val = raw.get(opt)
        if val and str(val).lower() not in contract:
            problems.append(f"{where}: {opt} '{val}' is not in the contract")
    rules: list[Rule] = []
    seen: set[str] = set()
    for r in raw.get("rules") or []:
        rid = str(r.get("id", ""))
        if not rid or rid in seen:
            problems.append(f"{where}: rule id '{rid}' missing or duplicated")
        seen.add(rid)
        dim = r.get("dimension")
        if dim not in DIMENSIONS:
            problems.append(f"{where}: rule '{rid}' dimension '{dim}' not in {sorted(DIMENSIONS)}")
        on_fail = r.get("on_fail", "quarantine")
        if on_fail not in ON_FAIL:
            problems.append(f"{where}: rule '{rid}' on_fail '{on_fail}' not in {sorted(ON_FAIL)}")
        expr = str(r.get("expr", "")).strip()
        if not expr:
            problems.append(f"{where}: rule '{rid}' has an empty expression")
        elif _FORBIDDEN_SQL.search(expr):
            problems.append(f"{where}: rule '{rid}' expression must be a boolean predicate, not a statement")
        tolerance = float(r.get("tolerance", 0.0 if on_fail == "quarantine" else 0.05))
        if not 0.0 <= tolerance <= 1.0:
            problems.append(f"{where}: rule '{rid}' tolerance must be between 0 and 1")
        rules.append(Rule(rid, str(dim), expr, str(on_fail), str(r.get("description", "")), "metadata", tolerance))
    if problems:
        return None
    return Source(
        id=sid,
        description=str(raw.get("description", "")),
        owner=str(raw["owner"]),
        role=role,
        order=int(raw.get("order", 100)),
        format=fmt,
        path=str(raw["path"]).strip("/") + "/",
        load_type=load_type,
        criticality=criticality,
        freshness_sla_hours=int(raw.get("freshness_sla_hours", 26)),
        late_after_hours=int(raw.get("late_after_hours", 48)),
        contract=contract,
        keys=keys,
        sequence_by=seq,
        event_time=(str(raw["event_time"]).lower() if raw.get("event_time") else None),
        amount_column=(str(raw["amount_column"]).lower() if raw.get("amount_column") else None),
        format_options={str(k): str(v) for k, v in (raw.get("format_options") or {}).items()},
        rules=rules,
    )


def load_config(
    root: str | Path = ".",
    sources_file: str = "config/sources.yml",
    actions_file: str = "config/actions.yml",
    overrides: list[dict[str, Any]] | None = None,
) -> FactoryConfig:
    """Load and validate metadata. ``overrides`` are approved contract additions from ops.contract_overrides."""
    root = Path(root)
    src_text = (root / sources_file).read_text(encoding="utf-8")
    act_text = (root / actions_file).read_text(encoding="utf-8")
    raw = yaml.safe_load(src_text) or {}
    act = yaml.safe_load(act_text) or {}
    problems: list[str] = []

    fac = raw.get("factory") or {}
    catalog = _req(fac, "catalog", "factory", problems)
    if catalog and not _IDENT.match(str(catalog)):
        problems.append("factory: catalog must be a lower-case identifier")

    sources: list[Source] = []
    ids: set[str] = set()
    for s in raw.get("sources") or []:
        local: list[str] = []
        parsed = _parse_source(s, local)
        problems.extend(local)
        if parsed:
            if parsed.id in ids:
                problems.append(f"source '{parsed.id}': duplicated id")
            ids.add(parsed.id)
            sources.append(parsed)
    if not raw.get("sources"):
        problems.append("no sources configured")

    for ov in overrides or []:
        sid, col, typ = ov.get("source_id"), str(ov.get("column_name", "")).lower(), str(ov.get("data_type", "")).lower()
        target = next((s for s in sources if s.id == sid), None)
        if target is None or not _IDENT.match(col) or not _TYPE.match(typ):
            problems.append(f"contract override {ov} is invalid")
        elif col not in target.contract:
            target.contract[col] = typ

    gold: list[GoldModel] = []
    for g in raw.get("gold_models") or []:
        where = f"gold model '{g.get('id', '?')}'"
        for key in ("id", "table", "sql_file", "mode"):
            _req(g, key, where, problems)
        if g.get("mode") not in GOLD_MODES:
            problems.append(f"{where}: mode must be one of {sorted(GOLD_MODES)}")
        if g.get("sql_file") and not (root / g["sql_file"]).exists():
            problems.append(f"{where}: sql_file {g['sql_file']} not found")
        for req in g.get("requires") or []:
            if req.get("source") not in ids:
                problems.append(f"{where}: requires unknown source '{req.get('source')}'")
        gold.append(GoldModel(id=g.get("id", ""), table=g.get("table", ""), sql_file=g.get("sql_file", ""),
                              mode=g.get("mode", "full"), description=g.get("description", ""),
                              partition_column=g.get("partition_column"), affected_dates_sql=g.get("affected_dates_sql"),
                              requires=list(g.get("requires") or [])))

    actions = act.get("actions") or {}
    category_actions = act.get("category_actions") or {}
    for cat, acts in category_actions.items():
        for a in acts:
            if a not in actions:
                problems.append(f"category '{cat}' references unknown action '{a}'")
    default_action = act.get("default_action") or {}
    for cat, a in default_action.items():
        if a not in category_actions.get(cat, []):
            problems.append(f"default action '{a}' for '{cat}' is not in its allowed list")
    corrections = act.get("corrections") or {}
    for sid, fixes in corrections.items():
        target = next((s for s in sources if s.id == sid), None)
        for fx in fixes:
            if target is None or str(fx.get("column", "")).lower() not in target.contract:
                problems.append(f"correction '{fx.get('id')}' references unknown source/column")

    if problems:
        raise ConfigError("Invalid factory metadata:\n - " + "\n - ".join(problems))

    digest = hashlib.sha256((src_text + act_text + json.dumps(overrides or [], sort_keys=True, default=str))
                            .encode("utf-8")).hexdigest()[:16]
    return FactoryConfig(
        name=str(fac.get("name", "factory")),
        catalog=str(catalog),
        warehouse_id=(str(fac["warehouse_id"]) if fac.get("warehouse_id") else None),
        landing_root=str(fac.get("landing_root", f"/Volumes/{catalog}/landing/inbox")).rstrip("/"),
        sources=sorted(sources, key=lambda s: s.order),
        gold_models=gold,
        retry=dict(fac.get("retry") or {}),
        anomaly=dict(fac.get("anomaly") or {}),
        risk=dict(fac.get("risk") or {}),
        ai=dict(fac.get("ai") or {}),
        actions=actions,
        category_actions=category_actions,
        default_action=default_action,
        corrections=corrections,
        config_hash=digest,
        root=root,
    )
