"""AI-assisted Gold-layer design for the Fabric Data Modeling cart.

Given one or more Silver tables, the designer:

1. **Profiles** each table from a data sample - types, NULLs, distinct
   counts, uniqueness, text lengths.
2. **Detects keys** - the primary key of every table (unique, non-NULL,
   key-like name) and foreign keys between tables (name evidence plus value
   containment: what share of the child values exist in the parent key).
3. **Classifies tables** - fact (measures + outgoing keys, not referenced),
   header (an "orders" table that only a line-level fact references; merged
   into the fact), dimension, and sub-dimension (a lookup referenced only by
   another dimension, e.g. products -> categories).
4. **Recommends star or snowflake** and explains why, then builds the Gold
   models: dimensions with surrogate keys, a fact with foreign keys, a date
   dimension, derived measures (quantity x price, net of discount) and a
   monthly aggregate.

Every decision is recorded as a human-readable reason with a confidence, so
the user can review and edit the proposal before anything is created.

Like the rest of the app (see ``chatbot_service``), this runs without an
external LLM: no extra secrets or tenant consent, and the same input always
gives the same design.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, Optional

MEASURE_HINTS = ("amount", "amt", "qty", "quantity", "price", "cost", "total", "revenue", "sales",
                 "discount", "tax", "fee", "value", "units", "weight", "score", "balance", "margin",
                 "profit", "spend", "hours", "duration")
KEY_SUFFIXES = ("_id", "_key", "_code", "_no", "_num", "_number", "_sk")
QTY_HINTS = ("quantity", "qty", "units")
PRICE_HINTS = ("unit_price", "price", "rate")
DISCOUNT_HINTS = ("discount_pct", "discount_percent", "discount_rate", "discount")
EVENT_DATE_HINTS = ("order", "transaction", "sale", "invoice", "event", "booking", "posting", "txn")
_VARCHAR_STEPS = (10, 20, 50, 100, 256, 1000, 4000, 8000)
# Prefixes Silver tables often carry; stripped before naming Gold tables (FACT_SALES_ORDER -> SALES_ORDER).
_TABLE_PREFIXES = ("fact_", "fct_", "dim_", "stg_", "silver_", "slv_", "tbl_", "src_", "raw_", "bronze_", "brz_")
# Words ending in "id"/"key" that are not keys (AMOUNT_PAID, IS_VALID, ...).
_NOT_KEY_WORDS = ("paid", "valid", "void", "grid", "hybrid", "fluid", "rapid", "solid", "liquid", "humid",
                  "android", "squid", "avoid", "acid", "covid", "turkey", "hockey", "jockey", "monkey",
                  "whiskey", "donkey")
# Text columns that look numeric but must stay text (leading zeros, formatting).
_KEEP_TEXT_HINTS = ("zip", "postal", "postcode", "phone", "mobile", "fax", "ssn", "pin", "iban", "swift",
                    "account_no", "acct_no", "barcode", "ean", "upc", "isbn")
_INT_RE = re.compile(r"^-?\d{1,18}$")
_NUM_RE = re.compile(r"^-?\d{1,20}(\.\d{1,10})?$")
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}(:\d{2}(\.\d{1,7})?)?$")


def _compact(s: str) -> str:
    return re.sub(r"[^0-9a-z]", "", (s or "").lower())


def key_stem(name: str) -> Optional[str]:
    """The entity a key column points at, or None if it is not key-like.

    customer_id / CUSTOMER_KEY / CustomerID / ORDERID -> "customer" / "order";
    a bare "id" gives "" (the table's own key)."""
    n = (name or "").strip().lower()
    if n in ("id", "key", "sk"):
        return ""
    if any(n.endswith(w) for w in _NOT_KEY_WORDS):
        return None
    for suf in KEY_SUFFIXES:
        if n.endswith(suf) and len(n) > len(suf):
            return n[: -len(suf)]
    m = re.match(r"^(.{2,}?)(id|key)$", n)   # no separator: ORDERID, CustomerId, productkey
    if m:
        return m.group(1).rstrip("_ ")
    return None


# ── Profiling ─────────────────────────────────────────────────────

@dataclass
class ColumnProfile:
    name: str
    raw_type: str
    kind: str            # int | bigint | decimal | float | text | date | timestamp | bool
    data_type: str       # cart type: INTEGER, BIGINT, DECIMAL, FLOAT, VARCHAR, DATE, TIMESTAMP, BOOLEAN
    precision: Optional[int]
    scale: Optional[int]
    sampled: int = 0
    nulls: int = 0
    distinct: int = 0
    max_len: int = 0
    samples: list = field(default_factory=list)
    values: set = field(default_factory=set)
    inferred: bool = False   # stored as text, but every sampled value is a number / date

    @property
    def is_unique(self) -> bool:
        return self.sampled > 0 and self.nulls == 0 and self.distinct == self.sampled

    @property
    def numeric(self) -> bool:
        return self.kind in ("int", "bigint", "decimal", "float")

    @property
    def key_like(self) -> bool:
        return key_stem(self.name) is not None

    def to_dict(self) -> dict:
        return {"name": self.name, "raw_type": self.raw_type, "kind": self.kind, "inferred": self.inferred,
                "type": gold_type_label(self.data_type, self.precision, self.scale),
                "nulls": self.nulls, "distinct": self.distinct, "sampled": self.sampled,
                "unique": self.is_unique, "samples": [str(s) for s in self.samples]}


@dataclass
class TableProfile:
    ref: str           # SCHEMA.table used in generated SQL
    schema: str
    name: str
    total_rows: int
    columns: list[ColumnProfile]
    pk: Optional[str] = None
    pk_reason: str = ""
    role: str = ""     # fact | header | dimension | subdimension
    role_reason: str = ""

    def col(self, name: str) -> Optional[ColumnProfile]:
        return next((c for c in self.columns if c.name.lower() == name.lower()), None)

    @property
    def sampled(self) -> int:
        return self.columns[0].sampled if self.columns else 0

    def to_dict(self) -> dict:
        return {"table": self.ref, "rows": self.total_rows, "sampled": self.sampled, "pk": self.pk,
                "pk_reason": self.pk_reason, "role": self.role, "role_reason": self.role_reason,
                "columns": [c.to_dict() for c in self.columns]}


def gold_type_label(dt: str, p: Optional[int], s: Optional[int]) -> str:
    if dt == "DECIMAL":
        return f"DECIMAL({p or 18},{s if s is not None else 2})"
    if dt == "VARCHAR":
        return f"VARCHAR({p or 256})"
    return dt


def normalize_type(raw: str) -> tuple[str, str, Optional[int], Optional[int]]:
    """Map a Silver type (SQL style or Arrow/Delta style) to (kind, cart type, precision, scale)."""
    t = (raw or "string").strip().lower()
    m = re.match(r"(?:decimal128|decimal|numeric|number)\s*\(\s*(\d+)\s*,\s*(\d+)\s*\)", t)
    if m:
        p, s = int(m.group(1)), int(m.group(2))
        if s == 0 and p <= 9:
            return "int", "INTEGER", None, None
        return "decimal", "DECIMAL", p, s
    m = re.match(r"(?:n?varchar|n?char|string|text)\s*\(\s*(\d+)\s*\)", t)
    if m:
        return "text", "VARCHAR", int(m.group(1)), None
    if t in ("bigint", "int64", "uint64", "long") or t.startswith("int64"):
        return "bigint", "BIGINT", None, None
    if t in ("int", "integer", "int32", "int16", "int8", "uint32", "uint16", "uint8", "smallint", "tinyint", "short", "byte"):
        return "int", "INTEGER", None, None
    if t in ("bit", "bool", "boolean"):
        return "bool", "BOOLEAN", None, None
    if t in ("float", "double", "real", "float64", "float32", "halffloat", "float16"):
        return "float", "FLOAT", None, None
    if t in ("decimal", "numeric", "number", "money"):
        return "decimal", "DECIMAL", 18, 2
    if t.startswith("date"):
        return ("timestamp", "TIMESTAMP", None, None) if "time" in t else ("date", "DATE", None, None)
    if t.startswith("timestamp") or t in ("datetime", "datetime2", "smalldatetime"):
        return "timestamp", "TIMESTAMP", None, None
    return "text", "VARCHAR", None, None


def _norm(v: Any) -> Optional[str]:
    """Comparable string form of a value (1, 1.0 and Decimal('1.00') all become '1')."""
    if v is None:
        return None
    if isinstance(v, bool):
        return str(int(v))
    if isinstance(v, int):
        return str(v)
    if isinstance(v, (float, Decimal)):
        f = float(v)
        return str(int(f)) if f.is_integer() else repr(round(f, 6))
    s = str(v).strip()
    return s or None


def _infer_text_type(cp: ColumnProfile) -> None:
    """Silver tables loaded as text (everything VARCHAR) still hold numbers and dates.
    When every sampled value parses, model the Gold column with the real type
    (the load casts it with TRY_CAST)."""
    n = cp.name.lower()
    if any(h in n for h in _KEEP_TEXT_HINTS):
        return
    vals = cp.values
    if all(_INT_RE.match(v) for v in vals):
        if any(len(v.lstrip("-")) > 1 and v.lstrip("-").startswith("0") for v in vals):
            return  # leading zeros: a code, keep text
        big = any(abs(int(v)) > 2_147_483_647 for v in vals)
        cp.kind, cp.data_type, cp.precision, cp.scale = ("bigint", "BIGINT", None, None) if big else ("int", "INTEGER", None, None)
    elif all(_NUM_RE.match(v) for v in vals):
        frac = max((len(v.split(".", 1)[1]) for v in vals if "." in v), default=2)
        whole = max(len(v.lstrip("-").split(".", 1)[0]) for v in vals)
        scale = min(6, max(2, frac))
        cp.kind, cp.data_type = "decimal", "DECIMAL"
        cp.precision, cp.scale = (38 if whole + scale > 18 else 18), scale
    elif all(_DATE_RE.match(v) for v in vals):
        cp.kind, cp.data_type, cp.precision, cp.scale = "date", "DATE", None, None
    elif all(_TS_RE.match(v) or _DATE_RE.match(v) for v in vals):
        cp.kind, cp.data_type, cp.precision, cp.scale = "timestamp", "TIMESTAMP", None, None
    else:
        return
    cp.inferred = True


def _cast_type(c: ColumnProfile) -> str:
    return {"INTEGER": "INT", "BIGINT": "BIGINT", "DATE": "DATE", "TIMESTAMP": "DATETIME2(6)"}.get(
        c.data_type, f"DECIMAL({c.precision or 18},{c.scale if c.scale is not None else 2})")


def profile_table(ref: str, columns: list[tuple[str, str]], rows: list[dict], total_rows: Optional[int] = None) -> TableProfile:
    schema, _, name = ref.rpartition(".")
    profs = []
    for cname, ctype in columns:
        kind, dt, p, s = normalize_type(ctype)
        cp = ColumnProfile(name=cname, raw_type=ctype, kind=kind, data_type=dt, precision=p, scale=s)
        all_str = True
        for r in rows:
            v = r.get(cname)
            cp.sampled += 1
            nv = _norm(v)
            if nv is None:
                cp.nulls += 1
                continue
            all_str = all_str and isinstance(v, str)
            cp.values.add(nv)
            cp.max_len = max(cp.max_len, len(nv))
            if len(cp.samples) < 3 and v not in cp.samples:
                cp.samples.append(v)
        cp.distinct = len(cp.values)
        if cp.kind == "text" and all_str and cp.values:
            _infer_text_type(cp)
        if cp.kind == "text" and not cp.precision:
            need = max(1, int(cp.max_len * 1.5))
            cp.precision = next((x for x in _VARCHAR_STEPS if x >= need), 8000)
        profs.append(cp)
    return TableProfile(ref=ref, schema=schema or "SILVER", name=name or ref,
                        total_rows=total_rows if total_rows is not None else len(rows), columns=profs)


# ── Naming helpers ────────────────────────────────────────────────

def singular(name: str) -> str:
    n = name.lower()
    for suf, rep in (("ies", "y"), ("sses", "ss"), ("xes", "x"), ("ches", "ch"), ("shes", "sh")):
        if n.endswith(suf):
            return n[: -len(suf)] + rep
    if n.endswith("s") and not n.endswith(("ss", "us", "is")):
        return n[:-1]
    return n


def gold_ident(name: str) -> str:
    s = re.sub(r"[^0-9A-Za-z_]+", "_", name).strip("_").upper()
    if not s or s[0].isdigit():
        s = "C_" + s
    return s[:128]


def plain_name(table: TableProfile) -> str:
    """Table name without a layer / role prefix: FACT_SALES_ORDER -> sales_order."""
    n = table.name.lower()
    for p in _TABLE_PREFIXES:
        if n.startswith(p) and len(n) > len(p):
            return n[len(p):]
    for sfx in ("_fact", "_dim"):
        if n.endswith(sfx) and len(n) > len(sfx):
            return n[: -len(sfx)]
    return n


def table_base(table: TableProfile) -> str:
    return singular(plain_name(table))


def role_hint(table: TableProfile) -> str:
    n = table.name.lower()
    if n.startswith(("fact_", "fct_")) or n.endswith("_fact"):
        return "fact"
    if n.startswith("dim_") or n.endswith("_dim"):
        return "dimension"
    return ""


def _entity_names(table: TableProfile) -> set[str]:
    """Compact names a key column may use for this table: salesorder, order, fact_sales_order."""
    base = table_base(table)
    out = {_compact(base), _compact(table.name), _compact(singular(table.name))}
    last = base.split("_")[-1]
    if len(last) >= 3:
        out.add(_compact(last))
    return {x for x in out if x}


def _short(table: TableProfile) -> str:
    return gold_ident(table_base(table))


def _has_hint(name: str, hints) -> bool:
    n = name.lower()
    return any(h in n for h in hints)


# ── Key detection ─────────────────────────────────────────────────

def detect_primary_key(t: TableProfile) -> None:
    entity = _entity_names(t)
    best, best_score = None, -99
    for i, c in enumerate(t.columns):
        if c.kind not in ("int", "bigint", "text"):
            continue
        n = c.name.lower()
        stem = key_stem(c.name)
        score = 0.0
        if stem and _compact(stem) in entity:
            score += 6
        elif n == "id":
            score += 5
        elif c.key_like:
            score += 2
        if i == 0:
            score += 1
        if c.kind == "text":
            score -= 1
        if not c.is_unique:
            continue
        if score > best_score:
            best, best_score = c, score
    if best and (best_score >= 1 or t.sampled <= 1):
        t.pk = best.name
        t.pk_reason = (f"{best.name} is unique and never NULL in {best.sampled} sampled rows"
                       + (" and its name matches the table" if best_score >= 5 else ""))
        return
    # No unique column: fall back to the name only, flagged as low confidence.
    named = next((c for c in t.columns if c.name.lower() == "id"
                  or (key_stem(c.name) and _compact(key_stem(c.name)) in entity)), None)
    if named:
        t.pk = named.name
        t.pk_reason = f"{named.name} looks like the key by name, but it is NOT unique in the sample - check the data"


def detect_foreign_keys(tables: list[TableProfile]) -> list[dict]:
    rels = []
    for a in tables:
        for c in a.columns:
            if c.name == a.pk or not c.values:
                continue
            best = None
            for b in tables:
                if b is a or not b.pk:
                    continue
                pk = b.col(b.pk)
                if not pk:
                    continue
                if (c.kind in ("int", "bigint")) != (pk.kind in ("int", "bigint")):
                    continue  # type mismatch (number vs text)
                cn, pn = c.name.lower(), pk.name.lower()
                cstem, pstem = key_stem(c.name), key_stem(pk.name)
                entity = _entity_names(b)
                name_score = 0.0
                if _compact(cn) == _compact(pn) and pn not in ("id", "key"):
                    name_score = 0.5
                elif cstem and _compact(cstem) in entity:
                    name_score = 0.5
                elif cstem and pstem and _compact(cstem) == _compact(pstem):
                    name_score = 0.5
                elif c.key_like and any(len(e) >= 4 and e in _compact(cn) for e in entity):
                    name_score = 0.3
                if name_score == 0 and not c.key_like:
                    continue  # value overlap alone is not evidence (e.g. quantity 1..4 vs ids 1..8)
                inter = len(c.values & pk.values)
                frac = inter / len(c.values)
                truncated = b.sampled < b.total_rows
                value_score = 0.5 if frac >= 0.95 else 0.35 if frac >= 0.8 else 0.1 if frac >= 0.5 else -0.3
                if truncated and value_score < 0.35:
                    value_score = max(value_score, 0.1)  # parent only partly sampled: weaker evidence
                conf = round(min(1.0, name_score + value_score), 2)
                if conf < 0.6:
                    continue
                orphans = sorted(c.values - pk.values)[:3]
                evidence = [f"name {c.name} -> {b.name}.{pk.name}" if name_score else "key-like name",
                            f"{round(frac * 100)}% of {c.distinct} distinct values found in {b.name}"]
                if orphans and not truncated:
                    evidence.append(f"{len(c.values - pk.values)} orphan value(s), e.g. {', '.join(orphans)}")
                cand = {"from_table": a.ref, "from_column": c.name, "to_table": b.ref, "to_column": pk.name,
                        "confidence": conf, "evidence": evidence, "match_pct": round(frac * 100),
                        "orphans": len(c.values - pk.values),
                        "cardinality": "one-to-one" if c.is_unique else "many-to-one"}
                if not best or cand["confidence"] > best["confidence"]:
                    best = cand
            if best:
                rels.append(best)
    return rels


# ── Classification ────────────────────────────────────────────────

def _measures(t: TableProfile, fk_cols: set[str]) -> list[ColumnProfile]:
    out = []
    for c in t.columns:
        if c.name == t.pk or c.name in fk_cols or c.key_like or not c.numeric:
            continue
        if _has_hint(c.name, MEASURE_HINTS) or c.kind in ("decimal", "float"):
            out.append(c)
    return out


def _dates(t: TableProfile) -> list[ColumnProfile]:
    ds = [c for c in t.columns if c.kind in ("date", "timestamp")]
    return sorted(ds, key=lambda c: (not _has_hint(c.name, EVENT_DATE_HINTS), t.columns.index(c)))


def classify(tables: list[TableProfile], rels: list[dict]) -> dict:
    by_ref = {t.ref: t for t in tables}
    out_edges = {t.ref: [r for r in rels if r["from_table"] == t.ref] for t in tables}
    in_edges = {t.ref: [r for r in rels if r["to_table"] == t.ref] for t in tables}
    max_rows = max((t.total_rows for t in tables), default=0)

    def fact_score(t):
        fk = {r["from_column"] for r in out_edges[t.ref]}
        return (2 * len(out_edges[t.ref]) + 2 * len(_measures(t, fk)) + (1 if _dates(t) else 0)
                - 3 * len(in_edges[t.ref]) + (1 if t.total_rows == max_rows and len(tables) > 1 else 0))

    hints = {t.ref: role_hint(t) for t in tables}
    # A table named as a fact (FACT_x / x_FACT) is one; otherwise use the structure.
    facts = [t for t in tables if hints[t.ref] == "fact"]
    facts += [t for t in tables if t not in facts and hints[t.ref] != "dimension"
              and not in_edges[t.ref] and out_edges[t.ref] and fact_score(t) >= 3]
    if not facts and len(tables) > 1:
        cands = sorted((t for t in tables if out_edges[t.ref] and hints[t.ref] != "dimension"),
                       key=fact_score, reverse=True)
        if cands:
            facts = [cands[0]]
    if not facts and len(tables) > 1:
        # No links found: transaction-like tables (several measures and a date) are facts on their own.
        facts = [t for t in tables if hints[t.ref] != "dimension" and len(_measures(t, set())) >= 2 and _dates(t)]
    for t in facts:
        t.role = "fact"
        fk = {r["from_column"] for r in out_edges[t.ref]}
        why = [f"{len(out_edges[t.ref])} foreign key(s)", f"{len(_measures(t, fk))} measure(s)"]
        if _dates(t):
            why.append("a date column")
        if hints[t.ref] == "fact":
            why.insert(0, "named as a fact table")
        elif not in_edges[t.ref]:
            why.append("no table references it")
        t.role_reason = ", ".join(why)

    # Header: the transaction table a line-level fact belongs to (orders -> order_items).
    # It is referenced only by that fact and carries the event date; a matching name
    # (order / order_items) is strong extra evidence. Lookups like products are not headers.
    headers: dict[str, str] = {}
    for f in facts:
        best, best_score = None, 0
        for t in tables:
            if t.role or {r["from_table"] for r in in_edges[t.ref]} != {f.ref}:
                continue
            name_match = f.name.lower().startswith(singular(t.name)) and f.name.lower() != t.name.lower()
            score = (3 if name_match else 0) + (2 if _dates(t) else 0) + (1 if out_edges[t.ref] else 0)
            if (name_match or _dates(t)) and score > best_score:
                best, best_score = t, score
        if best:
            best.role = "header"
            headers[best.ref] = f.ref
            parts = [p for p in ("its name matches" if f.name.lower().startswith(singular(best.name)) else "",
                                 "it carries the transaction date" if _dates(best) else "",
                                 "it links to other tables" if out_edges[best.ref] else "") if p]
            best.role_reason = (f"only {f.name} references it and {', '.join(parts)} - it is the transaction "
                                "header, merged into the fact")

    # Dimensions vs sub-dimensions (lookups referenced only by other dimensions).
    for t in tables:
        if t.role:
            continue
        refs = [by_ref[r["from_table"]] for r in in_edges[t.ref]]
        direct = [x for x in refs if x.role in ("fact", "header")]
        if refs and not direct:
            t.role = "subdimension"
            t.role_reason = f"a lookup referenced only by {', '.join(sorted({x.name for x in refs}))}"
        else:
            t.role = "dimension"
            t.role_reason = (f"referenced by {', '.join(sorted({x.name for x in refs}))}" if refs
                             else "descriptive table with no measures")
    # A "sub-dimension" whose parent is itself a sub-dimension is still a sub-dimension;
    # one whose parents are not dimensions at all becomes a regular dimension.
    for t in tables:
        if t.role == "subdimension":
            parents = {by_ref[r["from_table"]].role for r in in_edges[t.ref]}
            if not parents & {"dimension", "subdimension"}:
                t.role = "dimension"
    return {"headers": headers, "out": out_edges, "in": in_edges}


def recommend_style(tables: list[TableProfile], rels: list[dict]) -> tuple[str, list[str]]:
    subs = [t for t in tables if t.role == "subdimension"]
    if not subs:
        return "star", ["No dimension hierarchies were found, so a star schema is the natural fit."]
    by_ref = {t.ref: t for t in tables}
    shared = [s for s in subs if len({r["from_table"] for r in rels if r["to_table"] == s.ref}) >= 2]
    wide = [s for s in subs if len(s.columns) >= 8]
    deep = [s for s in subs if any(by_ref[r["to_table"]].role == "subdimension" for r in rels if r["from_table"] == s.ref)]
    names = ", ".join(s.name for s in subs)
    if shared or wide or deep:
        why = []
        if shared:
            why.append(f"{', '.join(s.name for s in shared)} is shared by several dimensions")
        if wide:
            why.append(f"{', '.join(s.name for s in wide)} has many attributes")
        if deep:
            why.append("the hierarchy is more than one level deep")
        return "snowflake", [f"Lookup tables found ({names}); {'; '.join(why)}, so keeping them normalized "
                             "(snowflake) avoids repeating those attributes on every dimension row."]
    return "star", [f"Lookup tables found ({names}), but each is small and used by one dimension. "
                    "A star schema flattens them into their dimension: fewer joins, faster reports, "
                    "and the layout Power BI and Fabric semantic models work best with. "
                    "Switch to snowflake to keep them as separate tables."]


# ── Model generation ──────────────────────────────────────────────

def _col(name, dt, *, p=None, s=None, pk=False, nullable=True, expr=None, agg=None, fk=None, desc="",
         unique=False, check=None, default=None, card=None) -> dict:
    return {"name": name, "data_type": dt, "precision": p, "scale": s, "nullable": nullable and not pk,
            "is_primary_key": pk, "is_foreign_key": bool(fk), "fk_references": fk, "source_expression": expr,
            "aggregation": agg, "description": desc, "is_unique": unique, "check_constraint": check,
            "default_value": default, "fk_cardinality": (card or "many-to-one") if fk else None}


def _from_profile(c: ColumnProfile, gold_name: str, expr: str, **kw) -> dict:
    return _col(gold_name, c.data_type, p=c.precision, s=c.scale, expr=expr, **kw)


def _expr(t: TableProfile, c: str) -> str:
    e = f"{t.ref}.[{c}]"
    cp = t.col(c)
    return f"TRY_CAST({e} AS {_cast_type(cp)})" if cp is not None and cp.inferred else e


def _title(name: str) -> str:
    return " ".join(w.capitalize() for w in re.split(r"[_\s]+", name) if w)


def _date_key_expr(t: TableProfile, c: str) -> str:
    e = _expr(t, c)
    return f"YEAR({e}) * 10000 + MONTH({e}) * 100 + DAY({e})"


class _Names:
    def __init__(self):
        self.used: set[str] = set()

    def take(self, name: str, prefix: str = "") -> str:
        n = gold_ident(name)
        if n in self.used and prefix:
            n = gold_ident(f"{prefix}_{name}")
        base, i = n, 2
        while n in self.used:
            n, i = f"{base}_{i}", i + 1
        self.used.add(n)
        return n


def design(tables: list[TableProfile], style: str = "auto", schema: str = "GOLD",
           include_date_dim: bool = True, include_aggregate: bool = True) -> dict:
    if not tables:
        raise ValueError("Select at least one Silver table.")
    for t in tables:
        detect_primary_key(t)
    rels = detect_foreign_keys(tables)
    info = classify(tables, rels)
    by_ref = {t.ref: t for t in tables}
    reasons: list[str] = []
    warnings: list[str] = []

    recommended, why = recommend_style(tables, rels)
    chosen = recommended if style == "auto" else style
    reasons += why
    if style != "auto" and style != recommended:
        reasons.append(f"You chose {style}; the recommendation was {recommended}.")

    # Single transactional table: split into a fact plus attribute dimensions.
    single = len(tables) == 1
    if single:
        t = tables[0]
        meas = _measures(t, set())
        if meas and (_dates(t) or len(meas) >= 2 or any(c.kind == "text" for c in t.columns)):
            t.role, t.role_reason = "fact", f"{len(meas)} measure column(s) - a transaction table"
            reasons.append(f"{t.name} holds measures, so it becomes the fact; repeating text attributes "
                           "and its date are split out into dimensions (a star schema built from one table).")
        else:
            t.role, t.role_reason = "dimension", "descriptive table without measures"
            reasons.append(f"{t.name} has no measures, so it becomes a single dimension. "
                           "Add a transaction table to get a fact.")
    for t in tables:
        if not t.pk:
            warnings.append(f"{t.name}: no primary key found (no unique, non-NULL column in the sample).")
        elif "NOT unique" in t.pk_reason:
            warnings.append(f"{t.name}: {t.pk_reason}.")
    for r in rels:
        if r["orphans"]:
            warnings.append(f"{r['from_table']}.{r['from_column']} has {r['orphans']} value(s) missing from "
                            f"{r['to_table']} - referential-integrity tests will flag them.")

    dim_models: dict[str, dict] = {}   # table ref -> model
    models: list[dict] = []

    def key_name(t: TableProfile) -> str:
        return f"{_short(t)}_KEY"

    def dim_ref(t: TableProfile) -> str:
        return f"{schema}.DIM_{_short(t)}"

    def flatten_into(model: dict, names: _Names, parent: TableProfile, visited: set, chain: list):
        """Star: add the attributes of parent's lookup tables to the dimension via LEFT joins."""
        for r in info["out"][parent.ref]:
            sub = by_ref[r["to_table"]]
            if sub.ref in visited or sub.role != "subdimension":
                continue
            visited.add(sub.ref)
            model["relationships"].append({
                "name": f"{parent.name} to {sub.name}", "from_table": parent.ref, "from_column": r["from_column"],
                "to_table": sub.ref, "to_column": r["to_column"], "join_type": "LEFT", "cardinality": "many-to-one"})
            for c in sub.columns:
                if c.name == sub.pk:
                    continue
                if c.name in {x["from_column"] for x in info["out"][sub.ref]} and chosen == "star":
                    continue
                model["columns"].append(_from_profile(c, names.take(c.name, _short(sub)), _expr(sub, c.name),
                                                      desc=f"From {sub.name} (flattened)"))
            model["source_tables"].append(sub.ref)
            chain.append(sub.name)
            flatten_into(model, names, sub, visited, chain)

    # Dimensions (and, in a snowflake, sub-dimensions).
    dim_tables = [t for t in tables if t.role == "dimension" or (t.role == "subdimension" and chosen == "snowflake")]
    for t in dim_tables:
        names = _Names()
        kname = names.take(key_name(t))
        cols = []
        if t.pk:
            pkc = t.col(t.pk)
            cols.append(_from_profile(pkc, kname, _expr(t, t.pk), pk=True, desc=f"Key from {t.name}.{t.pk}"))
        m = {"name": f"DIM_{_short(t)}", "schema_name": schema, "model_type": "dimension",
             "description": f"Dimension built from {t.name} ({t.role_reason}).",
             "source_tables": [t.ref], "columns": cols, "relationships": [], "filter_conditions": [],
             "group_by_columns": [], "_role": "dimension", "_source": t.ref}
        sub_fk = {r["from_column"]: by_ref[r["to_table"]] for r in info["out"][t.ref]
                  if by_ref[r["to_table"]].role == "subdimension"}
        for c in t.columns:
            if c.name == t.pk:
                continue
            if c.name in sub_fk:
                sub = sub_fk[c.name]
                if chosen == "snowflake":
                    cols.append(_from_profile(c, names.take(key_name(sub)), _expr(t, c.name),
                                              fk=f"{dim_ref(sub)}.{key_name(sub)}", desc=f"Snowflake link to {sub.name}",
                                              card="many-to-one"))
                continue
            cols.append(_from_profile(c, names.take(c.name), _expr(t, c.name)))
        if chosen == "star":
            chain: list[str] = []
            flatten_into(m, names, t, {t.ref}, chain)
            if chain:
                m["description"] += f" Flattened lookups: {', '.join(chain)}."
        dim_models[t.ref] = m
        models.append(m)

    # Facts.
    fact_tables = [t for t in tables if t.role == "fact"]
    fact_model_name = {f.ref: f"FACT_{gold_ident(plain_name(f))}" for f in fact_tables}
    fact_key_name = {f.ref: f"{_short(f)}_KEY" for f in fact_tables if f.pk}
    suggestions: list[dict] = []

    # Join keys with no table behind them. A key on two or more facts (CUSTOMERID on
    # orders and invoices) links them many-to-many; a conformed dimension is added so
    # both facts join it one-to-many. A key on one fact only stays a degenerate key.
    linked = {(r["from_table"], r["from_column"]) for r in rels}
    open_keys: dict[str, list[tuple[TableProfile, ColumnProfile]]] = {}
    for f in fact_tables:
        for c in f.columns:
            stem = key_stem(c.name)
            if c.name == f.pk or (f.ref, c.name) in linked or not stem:
                continue
            open_keys.setdefault(_compact(stem), []).append((f, c))
    stub_map: dict[tuple[str, str], tuple[str, str]] = {}
    taken_names = {m["name"] for m in models}
    for items in open_keys.values():
        stem = key_stem(items[0][1].name)
        facts_with = sorted({f.name for f, _ in items})
        dname, kname = f"DIM_{gold_ident(stem)}", f"{gold_ident(stem)}_KEY"
        if len(facts_with) >= 2 and dname not in taken_names:
            src_f, src_c = max(items, key=lambda x: (x[1].distinct, x[0].total_rows))
            taken_names.add(dname)
            models.append({"name": dname, "schema_name": schema, "model_type": "dimension",
                           "description": f"Conformed {_title(stem)} dimension: the {src_c.name} values shared by "
                                          f"{' and '.join(facts_with)}. Add the {_title(stem)} Silver table to give it attributes.",
                           "source_tables": [src_f.ref], "relationships": [],
                           "filter_conditions": [f"{_expr(src_f, src_c.name)} IS NOT NULL"],
                           "columns": [_from_profile(src_c, kname, _expr(src_f, src_c.name), pk=True,
                                                     desc="Natural key (added to join the facts)")],
                           "group_by_columns": [kname], "_role": "dimension", "_source": src_f.ref, "_added_key": True})
            for f, c in items:
                stub_map[(f.ref, c.name)] = (dname, kname)
            reasons.append(f"{items[0][1].name} appears on {' and '.join(facts_with)} but no {_title(stem)} table was "
                           f"selected, so the facts relate many-to-many. Added {dname} as a conformed dimension "
                           f"(key {kname}) so each fact joins it one-to-many.")
            suggestions.append({"kind": "added_key", "column": items[0][1].name, "model": dname,
                                "message": f"Added {dname}.{kname} to join {' and '.join(facts_with)}. "
                                           f"Select the {_title(stem)} Silver table to fill in its attributes."})
            if src_f.sampled < src_f.total_rows or len(items) > 1:
                warnings.append(f"{dname} is built from {src_f.name}.{src_c.name}; values that only appear on the other "
                                "fact(s) will be flagged by the referential-integrity tests.")
        else:
            for f, c in items:
                suggestions.append({"kind": "add_table", "column": f"{f.name}.{c.name}", "model": dname,
                                    "message": f"{c.name} on {f.name} points at {_a(_title(stem))} table that is not selected. "
                                               f"Add it to build {dname}; until then it stays on the fact as a degenerate key."})

    for f in fact_tables:
        names = _Names()
        header = next((by_ref[h] for h, fact in info["headers"].items() if fact == f.ref), None)
        m = {"name": fact_model_name[f.ref], "schema_name": schema, "model_type": "fact",
             "description": f"Fact at the grain of one {singular(f.name).replace('_', ' ')} row"
                            + (f", with header attributes from {header.name}" if header else "") + ".",
             "source_tables": [f.ref], "columns": [], "relationships": [], "filter_conditions": [],
             "group_by_columns": [], "_role": "fact", "_source": f.ref}
        cols = m["columns"]
        if header:
            hr = next(r for r in info["out"][f.ref] if r["to_table"] == header.ref)
            m["relationships"].append({"name": f"{f.name} to {header.name}", "from_table": f.ref,
                                       "from_column": hr["from_column"], "to_table": header.ref,
                                       "to_column": hr["to_column"], "join_type": "INNER", "cardinality": "many-to-one"})
        if f.pk:
            cols.append(_from_profile(f.col(f.pk), names.take(f"{_short(f)}_KEY"), _expr(f, f.pk), pk=True,
                                      desc=f"Line key from {f.name}.{f.pk}"))
        if header and header.pk:
            cols.append(_from_profile(header.col(header.pk), names.take(header.pk), _expr(header, header.pk),
                                      nullable=False, desc=f"Degenerate dimension from {header.name}"))
        # Foreign keys to dimensions, from the fact table and its header.
        for src in [f] + ([header] if header else []):
            for r in info["out"][src.ref]:
                if header and r["to_table"] == header.ref:
                    continue
                target = by_ref[r["to_table"]]
                c = src.col(r["from_column"])
                if target.role == "fact" and target.ref != f.ref and target.ref in fact_key_name:
                    tname, tkey = fact_model_name[target.ref], fact_key_name[target.ref]
                    cols.append(_from_profile(c, names.take(tkey), _expr(src, c.name), fk=f"{schema}.{tname}.{tkey}",
                                              desc=f"Links to {tname} (fact-to-fact; {round(r['confidence'] * 100)}% confidence)",
                                              card=r.get("cardinality")))
                    continue
                if target.ref not in dim_models:
                    continue
                cols.append(_from_profile(c, names.take(key_name(target)), _expr(src, c.name),
                                          fk=f"{dim_ref(target)}.{key_name(target)}",
                                          desc=f"Foreign key to DIM_{_short(target)} ({round(r['confidence'] * 100)}% confidence)",
                                          card=r.get("cardinality")))
        # Date key.
        date_src, date_col = None, None
        for src in [f] + ([header] if header else []):
            ds = _dates(src)
            if ds:
                date_src, date_col = src, ds[0]
                break
        if date_col is not None and include_date_dim:
            cols.append(_col(names.take("DATE_KEY"), "INTEGER", expr=_date_key_expr(date_src, date_col.name),
                             fk=f"{schema}.DIM_DATE.DATE_KEY", desc=f"yyyymmdd of {date_src.name}.{date_col.name}"))
        # Single-table star: attribute dimensions for repeating text values.
        if single:
            attr_cols = [c for c in f.columns if c.kind == "text" and c.name != f.pk
                         and 2 <= c.distinct <= max(2, min(50, f.sampled // 2)) and not c.key_like][:3]
            for c in attr_cols:
                dname, kname = f"DIM_{gold_ident(c.name)}", f"{gold_ident(c.name)}_KEY"
                models.append({"name": dname, "schema_name": schema, "model_type": "dimension",
                               "description": f"Distinct {c.name} values from {f.name} ({c.distinct} in the sample).",
                               "source_tables": [f.ref], "relationships": [], "filter_conditions": [f"{_expr(f, c.name)} IS NOT NULL"],
                               "columns": [_from_profile(c, kname, _expr(f, c.name), pk=True, desc="Natural key")],
                               "group_by_columns": [kname], "_role": "dimension", "_source": f.ref})
                cols.append(_from_profile(c, names.take(kname), _expr(f, c.name), fk=f"{schema}.{dname}.{kname}"))
                reasons.append(f"{c.name} repeats only {c.distinct} distinct values, so it became DIM_{gold_ident(c.name)}.")
        fk_cols = {r["from_column"] for r in info["out"][f.ref]}
        used_src = {(f.ref, f.pk)} | ({(header.ref, header.pk)} if header else set())
        used_src |= {(s.ref, r["from_column"]) for s in [f] + ([header] if header else []) for r in info["out"][s.ref]}
        # Low-cardinality text attributes stay on the fact as degenerate attributes.
        for src in [f] + ([header] if header else []):
            for c in src.columns:
                if (src.ref, c.name) in used_src:
                    continue
                if (src.ref, c.name) in stub_map:
                    dname, kname = stub_map[(src.ref, c.name)]
                    cols.append(_from_profile(c, names.take(kname), _expr(src, c.name), fk=f"{schema}.{dname}.{kname}",
                                              desc=f"Foreign key to {dname} (conformed key added by the designer)"))
                    continue
                if c.key_like and src is f:
                    # A key with no matching dimension in the selection: keep it as a degenerate key.
                    cols.append(_from_profile(c, names.take(c.name), _expr(src, c.name),
                                              desc=f"Degenerate key from {src.name} (no matching dimension selected)"))
                    continue
                if c.kind != "text" or c.key_like:
                    continue
                if single and any(x["source_expression"] == _expr(src, c.name) for x in cols):
                    continue
                if c.distinct <= max(5, src.sampled // 2):
                    cols.append(_from_profile(c, names.take(c.name), _expr(src, c.name), desc=f"Attribute from {src.name}"))
        # Measures.
        meas = _measures(f, fk_cols) + (_measures(header, {r["from_column"] for r in info["out"][header.ref]}) if header else [])
        for c in meas:
            src = f if any(c is x for x in f.columns) else header
            check = f"[{gold_ident(c.name)}] >= 0" if _has_hint(c.name, QTY_HINTS + ("price", "cost", "amount")) else None
            cols.append(_from_profile(c, names.take(c.name), _expr(src, c.name), check=check, desc="Measure"))
        qty = next((c for c in f.columns if _has_hint(c.name, QTY_HINTS) and c.numeric), None)
        price = next((c for c in f.columns if c.numeric and any(c.name.lower() == h or c.name.lower().endswith(h) for h in PRICE_HINTS)), None)
        if qty and price:
            gross = f"{_expr(f, qty.name)} * {_expr(f, price.name)}"
            cols.append(_col(names.take("GROSS_AMOUNT"), "DECIMAL", p=18, s=2, expr=gross,
                             desc=f"Derived: {qty.name} x {price.name}", check="[GROSS_AMOUNT] >= 0"))
            disc = next((c for c in f.columns if c.numeric and _has_hint(c.name, DISCOUNT_HINTS)), None)
            if disc:
                cols.append(_col(names.take("NET_AMOUNT"), "DECIMAL", p=18, s=2,
                                 expr=f"ROUND({gross} * (1 - {_expr(f, disc.name)} / 100.0), 2)",
                                 desc=f"Derived: gross less {disc.name} %"))
            reasons.append(f"Derived GROSS_AMOUNT from {qty.name} x {price.name}"
                           + (f" and NET_AMOUNT after {disc.name}." if disc else "."))
        models.append(m)

        if date_col is not None and include_date_dim and not any(x["name"] == "DIM_DATE" for x in models):
            e = _expr(date_src, date_col.name)
            full = e if date_col.kind == "date" else f"CAST({e} AS DATE)"
            models.insert(0, {
                "name": "DIM_DATE", "schema_name": schema, "model_type": "dimension",
                "description": f"Calendar of the distinct {date_src.name}.{date_col.name} values.",
                "source_tables": [date_src.ref], "relationships": [],
                "filter_conditions": [f"{e} IS NOT NULL"], "_role": "dimension", "_source": date_src.ref,
                "columns": [_col("DATE_KEY", "INTEGER", pk=True, expr=_date_key_expr(date_src, date_col.name), desc="yyyymmdd"),
                            _col("FULL_DATE", "DATE", expr=full),
                            _col("YEAR", "INTEGER", expr=f"YEAR({e})"),
                            _col("QUARTER", "INTEGER", expr=f"(MONTH({e}) + 2) / 3", check="[QUARTER] BETWEEN 1 AND 4"),
                            _col("MONTH", "INTEGER", expr=f"MONTH({e})", check="[MONTH] BETWEEN 1 AND 12"),
                            _col("DAY_OF_MONTH", "INTEGER", expr=f"DAY({e})")],
                "group_by_columns": ["DATE_KEY", "FULL_DATE", "YEAR", "QUARTER", "MONTH", "DAY_OF_MONTH"]})
            reasons.append(f"Built DIM_DATE from {date_src.name}.{date_col.name} with a yyyymmdd DATE_KEY.")
        elif date_col is not None and include_date_dim:
            dd = next(x for x in models if x["name"] == "DIM_DATE")
            if dd.get("_source") != date_src.ref:
                warnings.append(f"DIM_DATE holds the dates of {dd['_source'].split('.')[-1]}; {date_src.name}.{date_col.name} "
                                "dates outside them will fail the DATE_KEY test - widen DIM_DATE to a full calendar if needed.")

        # Additive measures only: summing prices, rates or percentages is meaningless.
        sums = [c for c in cols if c.get("description", "").startswith(("Measure", "Derived"))
                and c["data_type"] in ("DECIMAL", "FLOAT", "INTEGER", "BIGINT")
                and not _has_hint(c["name"], ("price", "rate", "pct", "percent", "ratio"))]
        if include_aggregate and date_col is not None and include_date_dim and sums:
            fact_ref = f"{schema}.{m['name']}"
            pk_col = next((c["name"] for c in cols if c["is_primary_key"]), None)
            acols = [_col("YEAR_MONTH", "INTEGER", expr=f"{fact_ref}.[DATE_KEY] / 100", desc="yyyymm")]
            if pk_col:
                acols.append(_col("LINE_COUNT", "INTEGER", expr=f"{fact_ref}.[{pk_col}]", agg="COUNT"))
            for c in sums[:6]:
                acols.append(_col(f"TOTAL_{c['name']}"[:128], "DECIMAL" if c["data_type"] in ("DECIMAL", "FLOAT") else "BIGINT",
                                  p=18 if c["data_type"] in ("DECIMAL", "FLOAT") else None,
                                  s=2 if c["data_type"] in ("DECIMAL", "FLOAT") else None,
                                  expr=f"{fact_ref}.[{c['name']}]", agg="SUM"))
            models.append({"name": f"AGG_{gold_ident(plain_name(f))}_MONTHLY"[:128], "schema_name": schema,
                           "model_type": "aggregate", "description": f"Monthly totals of {m['name']}.",
                           "source_tables": [fact_ref], "relationships": [], "filter_conditions": [],
                           "columns": acols, "group_by_columns": ["YEAR_MONTH"], "_role": "aggregate",
                           "_source": fact_ref})

    for m in models:
        m.setdefault("tags", {})

    # Tables that ended up joined to nothing.
    joined = {r["from_table"] for r in rels} | {r["to_table"] for r in rels} | {f for f, _ in stub_map}
    for t in tables:
        if len(tables) > 1 and t.ref not in joined:
            suggestions.append({"kind": "isolated", "column": t.name, "model": "",
                                "message": f"{t.name} shares no key with the other selected tables. Add the table that links "
                                           "them, or add a key column in the editor."})
    inferred = [f"{t.name}.{c.name}" for t in tables for c in t.columns if c.inferred]
    if inferred:
        reasons.append(f"{len(inferred)} text column(s) hold only numbers or dates (e.g. {', '.join(inferred[:3])}); "
                       "they get real Gold types and are converted with TRY_CAST in the load.")
    pattern, pattern_why = model_pattern(tables, models, chosen)
    if pattern == "galaxy" and reasons and reasons[0].startswith("No dimension hierarchies"):
        reasons[0] = "No dimension hierarchies were found, so every fact uses flat (star-style) dimensions."
    return {
        "style": chosen, "recommended_style": recommended, "schema": schema,
        "pattern": pattern, "pattern_reasons": pattern_why, "model_name": suggest_model_name(tables, pattern),
        "reasons": reasons, "warnings": warnings, "suggestions": suggestions,
        "profiles": [t.to_dict() for t in tables],
        "relationships": rels,
        "models": models,
    }


PATTERNS = {
    "star": "Star schema",
    "snowflake": "Snowflake schema",
    "galaxy": "Galaxy schema (fact constellation)",
    "dimension": "Conformed dimension",
}


def model_pattern(tables: list[TableProfile], models: list[dict], style: str) -> tuple[str, list[str]]:
    """Which modelling pattern the design follows, and why - from the tables chosen."""
    facts = [m for m in models if m.get("model_type") == "fact"]
    dims = [m for m in models if m.get("model_type") == "dimension"]
    if not facts:
        return "dimension", [f"No table holds measures, so the design is {len(dims)} dimension(s) to share across "
                             "future facts. Add a transaction table (orders, invoices, events) to get a fact."]
    if len(facts) >= 2:
        shared = sorted({c["fk_references"].split(".")[-2] for f in facts for c in f["columns"] if c.get("fk_references")}
                        & {d["name"] for d in dims})
        return "galaxy", [f"{len(facts)} fact tables ({', '.join(f['name'] for f in facts)}) at different grains"
                          + (f" share {', '.join(shared)}" if shared else "")
                          + ": a galaxy (fact constellation). Each fact keeps its own grain and you compare them "
                            "through the shared (conformed) dimensions."]
    if style == "snowflake":
        return "snowflake", ["One fact with normalized dimension hierarchies: a snowflake schema."]
    return "star", [f"One fact ({facts[0]['name']}) surrounded by {len(dims)} dimension(s): a star schema - "
                    "the layout Power BI and Fabric semantic models work best with."]


def suggest_model_name(tables: list[TableProfile], pattern: str) -> str:
    facts = [t for t in tables if t.role == "fact"]
    pick = facts or [t for t in tables if t.role == "dimension"] or tables
    subject = " & ".join(_title(plain_name(t)) for t in pick[:3]) + (" +" if len(pick) > 3 else "")
    return f"{subject} Analytics ({PATTERNS.get(pattern, pattern).split(' (')[0]})"


# ── Constraint-driven tests ──────────────────────────────────────

def constraint_tests(model: dict) -> list[dict]:
    """Data-quality tests that verify a model's declared constraints after a load.
    Fabric Warehouse does not enforce PRIMARY KEY / UNIQUE / FOREIGN KEY or support CHECK,
    so these tests are how the constraints are actually checked."""
    tests = []
    if model.get("model_type") == "view":
        return tests
    tests.append({"name": f"{model['name']} has rows", "rule_type": "row_count", "expected_value": "1"})
    pks = [c for c in model["columns"] if c.get("is_primary_key")]
    if len(pks) == 1:
        tests.append({"name": f"{pks[0]['name']} is unique", "rule_type": "unique", "column_name": pks[0]["name"]})
        tests.append({"name": f"{pks[0]['name']} is never NULL", "rule_type": "not_null", "column_name": pks[0]["name"]})
    elif len(pks) > 1:
        cols = ", ".join(f"[{c['name']}]" for c in pks)
        tests.append({"name": f"Composite key ({', '.join(c['name'] for c in pks)}) is unique", "rule_type": "custom_sql",
                      "sql_expression": f"SELECT COUNT(*) FROM (SELECT {cols} FROM [{model['schema_name']}].[{model['name']}] "
                                        f"GROUP BY {cols} HAVING COUNT(*) > 1) d"})
    for c in model["columns"]:
        if c.get("is_unique") and not c.get("is_primary_key"):
            tests.append({"name": f"{c['name']} is unique", "rule_type": "unique", "column_name": c["name"]})
        if c.get("is_foreign_key") and c.get("fk_references"):
            parts = c["fk_references"].split(".")
            if len(parts) >= 3:
                tests.append({"name": f"Every {c['name']} exists in {parts[-2]}", "rule_type": "referential_integrity",
                              "column_name": c["name"], "ref_table": ".".join(parts[:-1]), "ref_column": parts[-1]})
        if c.get("check_constraint"):
            tests.append({"name": f"CHECK {c['check_constraint']}", "rule_type": "custom_sql",
                          "sql_expression": f"SELECT COUNT(*) FROM [{model['schema_name']}].[{model['name']}] "
                                            f"WHERE NOT ({c['check_constraint']})"})
    return tests


def _a(word: str) -> str:
    return ("an " if word[:1].lower() in "aeiou" else "a ") + word
