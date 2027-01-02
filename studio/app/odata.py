"""OData v4 feeds (read only, JSON) of lakehouse tables and semantic models: Excel's and Power BI Desktop's
Get Data › From OData Feed (docs/excel.md).

    /odata/lakehouses/<lakehouse>/<schema>/                         the tables and views of a schema
    /odata/models/<workspace id>/<model>/                           a semantic model's own views
    /odata/models/<workspace id>/<model>/measures/<m,…>[/by/<f,…>]/  any question of a model: one entity set, "result"

each with $metadata, <set>, <set>/$count. /odata-workbook/<the same path>?sets=a,b gives an .xlsx with those entity
sets as Power Query queries, loaded to sheets when it opens (workbook.py; signed in to Studio, or with a token). Everything runs as the person: a personal access token as the password of
Excel's Basic credential (any user name), or Authorization: Bearer. What reaches Excel leaves the platform, so it's a
download: the downloads switch, the private data policy (dlp.py) and the audit log apply as to a Studio download.

$select, $filter, $orderby, $top, $skip, $count become Trino SQL (never ignored: what isn't understood is refused with
501). Pages of PAGE rows with @odata.nextLink; more than one page is read in a fixed order (the asked order, then every
column that can be ordered); a feed stops at MAX_ROWS. Every entity set has a key, _row: the row's place in the result.
"""
import asyncio
import base64
import datetime as dt
import decimal
import json
import math
import re
import time
import urllib.parse
import uuid
from dataclasses import dataclass, field
from xml.sax.saxutils import quoteattr

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, Response

from . import config
from . import services as svc
from .services import ApiError

router = APIRouter()
PAGE = 50_000
MAX_ROWS = 1_000_000
KEY = "_row"
NS = "Poldrix"
CACHE_SECS = 60
VERSION = {"OData-Version": "4.0"}
JSON_TYPE = "application/json;odata.metadata=minimal;odata.streaming=true;IEEE754Compatible=false;charset=utf-8"
SYSTEM_OPTIONS = {"$select", "$filter", "$orderby", "$top", "$skip", "$count", "$format", "$skiptoken"}


class Problem(Exception):
    """An OData error: (status, message)."""

    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status, self.message = status, message


# ── names and types ─────────────────────────────────────────────────────
_NOT_ID = re.compile(r"[^\w]", re.UNICODE)


def ident(name: str, taken: set[str]) -> str:
    """An OData SimpleIdentifier for a name (letters, digits, _; not starting with a digit), unique among taken."""
    s = _NOT_ID.sub("_", name or "")[:120] or "_"
    if s[0].isdigit():
        s = "_" + s
    out, k = s, 2
    while out.lower() in taken:
        out, k = f"{s}_{k}", k + 1
    taken.add(out.lower())
    return out


@dataclass
class Prop:
    name: str            # in OData
    column: str          # in Trino
    type: str            # Trino's type
    edm: str = ""
    facets: dict = field(default_factory=dict)
    fmt: str = ""        # a semantic model's format for it ("$,.0f", ".1%"): annotated in $metadata (annotations())
    label: str = ""      # its display name (a table column's, datagov.column_labels): Common.Label in $metadata

    def __post_init__(self):
        self.edm, self.facets = edm(self.type)


def edm(trino_type: str) -> tuple[str, dict]:
    t = (trino_type or "").strip().lower()
    if m := re.fullmatch(r"decimal\((\d+),\s*(\d+)\)", t):
        return "Edm.Decimal", {"Precision": m[1], "Scale": m[2]}
    if m := re.fullmatch(r"timestamp(?:\((\d+)\))?( with time zone)?", t):
        return "Edm.DateTimeOffset", {"Precision": str(min(int(m[1] or 3), 12))}
    if m := re.fullmatch(r"time(?:\((\d+)\))?", t):
        return "Edm.TimeOfDay", {"Precision": str(min(int(m[1] or 3), 12))}
    base = re.sub(r"\(.*", "", t)
    return {"boolean": "Edm.Boolean", "tinyint": "Edm.SByte", "smallint": "Edm.Int16", "integer": "Edm.Int32", "int": "Edm.Int32",
            "bigint": "Edm.Int64", "real": "Edm.Single", "double": "Edm.Double", "date": "Edm.Date", "uuid": "Edm.Guid",
            "varbinary": "Edm.Binary"}.get(base, "Edm.String"), {}


def kind(p: Prop) -> str:
    """What a property is, for typing a filter: string, number, bool, date, timestamp (no time zone), timestamptz, time, guid, other."""
    t = p.type.lower()
    if p.edm == "Edm.String":
        return "string" if re.match(r"(varchar|char)", t) else "other"
    if p.edm == "Edm.DateTimeOffset":
        return "timestamptz" if "with time zone" in t else "timestamp"
    return {"Edm.Boolean": "bool", "Edm.Date": "date", "Edm.TimeOfDay": "time", "Edm.Guid": "guid", "Edm.Binary": "other"}.get(p.edm, "number")


def orderable(p: Prop) -> bool:
    return not re.match(r"(map|json|row|array|hyperloglog|qdigest|tdigest|setdigest|p4hyperloglog)", p.type.lower())


def props_of(columns: list[tuple[str, str]]) -> list[Prop]:
    taken = {KEY}
    return [Prop(ident(c, taken), c, t) for c, t in columns]


def q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


# ── $filter ─────────────────────────────────────────────────────────────
_TOKEN = re.compile(r"""
    (?P<ws>\s+)
  | (?P<str>'(?:[^']|'')*')
  | (?P<guid>[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}(?![\w-]))
  | (?P<dto>\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(?::\d{2}(?:\.\d{1,12})?)?(?:Z|[+-]\d{2}:\d{2}))
  | (?P<date>\d{4}-\d{2}-\d{2}(?![\dT:]))
  | (?P<time>\d{2}:\d{2}:\d{2}(?:\.\d{1,12})?(?![\d:]))
  | (?P<num>-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?(?:[mMdDfFlL])?(?![\w.]))
  | (?P<punct>[(),/])
  | (?P<word>[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*)
""", re.X | re.UNICODE)
COMPARE = {"eq": "=", "ne": "<>", "gt": ">", "ge": ">=", "lt": "<", "le": "<="}
ARITH = {"add": "+", "sub": "-", "mul": "*", "div": "/", "mod": "%"}
TEMPORAL = {"date", "timestamp", "timestamptz"}


def tokens_of(text: str) -> list[tuple[str, str]]:
    out, i = [], 0
    while i < len(text):
        m = _TOKEN.match(text, i)
        if not m:
            if re.search(r"/(any|all)\(", text):
                raise Problem(501, "$filter: any and all aren't supported")
            raise Problem(400, f"$filter: can't read it from {text[i:i + 20]!r}")
        if m.lastgroup != "ws":
            out.append((m.lastgroup, m.group()))
        i = m.end()
    return out


@dataclass
class Expr:
    sql: str
    kind: str            # string number bool date timestamp timestamptz time guid null other list
    literal: bool = False
    value: object = None


class Filter:
    """$filter → a Trino condition. Names go through the entity set's properties, literals are rewritten, functions are
    a fixed list: nothing of the text reaches the SQL as it is."""

    def __init__(self, text: str, props: dict[str, Prop]):
        self.toks, self.i, self.props = tokens_of(text), 0, props

    def parse(self) -> str:
        if not self.toks:
            raise Problem(400, "$filter is empty")
        e = self.or_()
        if self.i != len(self.toks):
            raise Problem(400, f"$filter: didn't expect {self.toks[self.i][1]!r}")
        if e.kind not in ("bool", "null"):
            raise Problem(400, "$filter is a condition (true or false)")
        return e.sql

    def peek(self, word=None):
        if self.i >= len(self.toks):
            return None
        k, v = self.toks[self.i]
        if word is None:
            return (k, v)
        return (k, v) if (k == "word" and v == word) or (k == "punct" and v == word) else None

    def take(self, word=None):
        t = self.peek(word)
        if t is None:
            raise Problem(400, f"$filter: expected {word!r}" if word else "$filter ends too early")
        self.i += 1
        return t

    def or_(self) -> Expr:
        e = self.and_()
        while self.peek("or"):
            self.i += 1
            r = self.and_()
            e = Expr(f"({self.cond(e)} OR {self.cond(r)})", "bool")
        return e

    def and_(self) -> Expr:
        e = self.equality()
        while self.peek("and"):
            self.i += 1
            r = self.equality()
            e = Expr(f"({self.cond(e)} AND {self.cond(r)})", "bool")
        return e

    def cond(self, e: Expr) -> str:
        if e.kind not in ("bool", "null"):
            raise Problem(400, "$filter: and, or and not join conditions")
        return e.sql

    def equality(self) -> Expr:
        e = self.relational()
        while (t := self.peek()) and t[0] == "word" and t[1] in ("eq", "ne", "in", "has"):
            self.i += 1
            if t[1] == "has":
                raise Problem(501, "$filter: has isn't supported")
            if t[1] == "in":
                e = self.in_(e)
                continue
            e = self.compare(t[1], e, self.relational())
        return e

    def relational(self) -> Expr:
        e = self.additive()
        while (t := self.peek()) and t[0] == "word" and t[1] in ("gt", "ge", "lt", "le", "isof"):
            self.i += 1
            if t[1] == "isof":
                raise Problem(501, "$filter: isof isn't supported")
            e = self.compare(t[1], e, self.additive())
        return e

    def additive(self) -> Expr:
        e = self.multiplicative()
        while (t := self.peek()) and t[0] == "word" and t[1] in ("add", "sub"):
            self.i += 1
            e = self.arith(t[1], e, self.multiplicative())
        return e

    def multiplicative(self) -> Expr:
        e = self.unary()
        while (t := self.peek()) and t[0] == "word" and t[1] in ("mul", "div", "divby", "mod"):
            self.i += 1
            r = self.unary()
            if t[1] == "divby":
                e = Expr(f"(CAST({self.num(e)} AS double) / {self.num(r)})", "number")
            else:
                e = self.arith(t[1], e, r)
        return e

    def unary(self) -> Expr:
        if self.peek("not"):
            self.i += 1
            e = self.unary()
            return Expr(f"(NOT {self.cond(e)})", "bool")
        if self.peek("-"):
            raise Problem(400, "$filter: write a negative number as -1 (no space)")
        return self.primary()

    def num(self, e: Expr) -> str:
        if e.kind not in ("number", "null"):
            raise Problem(400, "$filter: arithmetic is on numbers")
        return e.sql

    def arith(self, op: str, a: Expr, b: Expr) -> Expr:
        if op in ("add", "sub") and a.kind in TEMPORAL | {"time"}:
            raise Problem(501, "$filter: date arithmetic isn't supported")
        return Expr(f"({self.num(a)} {ARITH[op]} {self.num(b)})", "number")

    def compare(self, op: str, a: Expr, b: Expr) -> Expr:
        if op in ("eq", "ne") and (a.kind == "null" or b.kind == "null"):
            other = b if a.kind == "null" else a
            if other.kind == "null":
                return Expr("TRUE" if op == "eq" else "FALSE", "bool")
            return Expr(f"({other.sql} IS {'' if op == 'eq' else 'NOT '}NULL)", "bool")
        if a.kind == "null" or b.kind == "null":
            return Expr("FALSE", "bool")
        a, b = self.align(a, b), self.align(b, a)
        if not self.comparable(a.kind, b.kind):
            raise Problem(400, f"$filter: can't compare {a.kind} with {b.kind}")
        if op == "ne":                                     # (OData: null ne 'x' is true; SQL's <> would leave nulls out)
            return Expr(f"({a.sql} IS DISTINCT FROM {b.sql})", "bool")
        if op == "eq" and not (a.literal or b.literal):
            return Expr(f"({a.sql} IS NOT DISTINCT FROM {b.sql})", "bool")
        return Expr(f"({a.sql} {COMPARE[op]} {b.sql})", "bool")

    @staticmethod
    def comparable(a: str, b: str) -> bool:
        if a == b:
            return True
        return {a, b} <= TEMPORAL

    def align(self, e: Expr, other: Expr) -> Expr:
        """A literal as the type of what it's compared with: an instant in UTC for a timestamp without a time zone, a
        date's midnight, a uuid."""
        if not e.literal:
            return e
        if e.kind == "timestamptz" and other.kind == "timestamp":
            v = e.value.astimezone(dt.timezone.utc).replace(tzinfo=None)
            return Expr(f"TIMESTAMP '{v.isoformat(sep=' ', timespec='microseconds')}'", "timestamp", True, v)
        if e.kind == "string" and other.kind == "guid":
            try:
                return Expr(f"UUID '{uuid.UUID(e.value)}'", "guid", True)
            except ValueError:
                raise Problem(400, f"$filter: {e.value!r} isn't a GUID") from None
        return e

    def in_(self, a: Expr) -> Expr:
        self.take("(")
        items = [self.or_()]
        while self.peek(","):
            self.i += 1
            items.append(self.or_())
        self.take(")")
        if not all(x.literal for x in items):
            raise Problem(501, "$filter: in takes a list of values")
        items = [self.align(x, a) for x in items if x.kind != "null"]
        if not items:
            return Expr("FALSE", "bool")
        for x in items:
            if not self.comparable(a.kind, x.kind):
                raise Problem(400, f"$filter: can't compare {a.kind} with {x.kind}")
        if len(items) > 1000:
            raise Problem(400, "$filter: in takes at most 1,000 values")
        return Expr(f"({a.sql} IN ({', '.join(x.sql for x in items)}))", "bool")

    def primary(self) -> Expr:
        k, v = self.take()
        if k == "punct" and v == "(":
            e = self.or_()
            self.take(")")
            return e
        if k == "str":
            s = v[1:-1].replace("''", "'")
            return Expr("'" + s.replace("'", "''") + "'", "string", True, s)
        if k == "num":
            n = v.rstrip("mMdDfFlL")
            return Expr(n if re.fullmatch(r"-?\d+", n) else (f"DOUBLE '{n}'" if re.search(r"[eE]", n) or v[-1:] in "dDfF" else f"DECIMAL '{n}'"),
                        "number", True, n)
        if k == "date":
            try:
                d = dt.date.fromisoformat(v)
            except ValueError:
                raise Problem(400, f"$filter: {v} isn't a date") from None
            return Expr(f"DATE '{d.isoformat()}'", "date", True, d)
        if k == "dto":
            try:
                d = dt.datetime.fromisoformat(v.replace("Z", "+00:00"))
            except ValueError:
                raise Problem(400, f"$filter: {v} isn't a date and time") from None
            return Expr(f"from_iso8601_timestamp('{d.isoformat()}')", "timestamptz", True, d)
        if k == "time":
            try:
                t = dt.time.fromisoformat(v)
            except ValueError:
                raise Problem(400, f"$filter: {v} isn't a time") from None
            return Expr(f"TIME '{t.isoformat()}'", "time", True, t)
        if k == "guid":
            return Expr(f"UUID '{uuid.UUID(v)}'", "guid", True)
        if k == "word":
            if v in ("true", "false"):
                return Expr(v.upper(), "bool", True, v == "true")
            if v == "null":
                return Expr("NULL", "null", True)
            if v in ("INF", "NaN"):
                return Expr(f"{'infinity' if v == 'INF' else 'nan'}()", "number", True)
            if self.peek("("):
                return self.function(v)
            if self.peek("/"):
                raise Problem(501, "$filter: paths (a/b) aren't supported")
            p = self.props.get(v)
            if not p:
                raise Problem(400, f"$filter: there's no property {v}")
            return Expr(q(p.column), kind(p))
        raise Problem(400, f"$filter: didn't expect {v!r}")

    def args(self) -> list[Expr]:
        self.take("(")
        out = []
        if not self.peek(")"):
            out.append(self.or_())
            while self.peek(","):
                self.i += 1
                out.append(self.or_())
        self.take(")")
        return out

    FUNCTIONS = {"contains", "startswith", "endswith", "tolower", "toupper", "trim", "length", "indexof", "substring", "concat", "year", "month",
                 "day", "hour", "minute", "second", "date", "round", "floor", "ceiling", "now"}

    def function(self, name: str) -> Expr:
        if name not in self.FUNCTIONS:
            raise Problem(501, f"$filter: the function {name} isn't supported")
        a = self.args()

        def want(n: int, *kinds):
            if len(a) != n:
                raise Problem(400, f"$filter: {name} takes {n} argument{'s' if n > 1 else ''}")
            for x, k in zip(a, kinds):
                if k and x.kind not in (k if isinstance(k, tuple) else (k,)) and x.kind != "null":
                    raise Problem(400, f"$filter: {name} is for {k if isinstance(k, str) else ' or '.join(k)} values")
        s = "string"
        if name == "contains":
            want(2, s, s)
            return Expr(f"(strpos({a[0].sql}, {a[1].sql}) > 0)", "bool")
        if name == "startswith":
            want(2, s, s)
            return Expr(f"starts_with({a[0].sql}, {a[1].sql})", "bool")
        if name == "endswith":
            want(2, s, s)
            x, y = a[0].sql, a[1].sql
            return Expr(f"(length({x}) >= length({y}) AND substr({x}, length({x}) - length({y}) + 1) = {y})", "bool")
        if name in ("tolower", "toupper", "trim"):
            want(1, s)
            return Expr(f"{ {'tolower': 'lower', 'toupper': 'upper', 'trim': 'trim'}[name]}({a[0].sql})", "string")
        if name == "length":
            want(1, s)
            return Expr(f"length({a[0].sql})", "number")
        if name == "indexof":
            want(2, s, s)
            return Expr(f"(strpos({a[0].sql}, {a[1].sql}) - 1)", "number")
        if name == "substring":
            if len(a) not in (2, 3):
                raise Problem(400, "$filter: substring takes 2 or 3 arguments")
            want(len(a), s, "number", "number")
            return Expr(f"substr({a[0].sql}, ({a[1].sql}) + 1{', ' + a[2].sql if len(a) == 3 else ''})", "string")
        if name == "concat":
            want(2, s, s)
            return Expr(f"concat({a[0].sql}, {a[1].sql})", "string")
        if name in ("year", "month", "day"):
            want(1, tuple(TEMPORAL))
            return Expr(f"{name}({a[0].sql})", "number")
        if name in ("hour", "minute", "second"):
            want(1, ("timestamp", "timestamptz", "time"))
            return Expr(f"{name}({a[0].sql})", "number")
        if name == "date":
            want(1, tuple(TEMPORAL))
            return Expr(f"CAST({a[0].sql} AS date)", "date")
        if name in ("round", "floor", "ceiling"):
            want(1, "number")
            return Expr(f"{ {'round': 'round', 'floor': 'floor', 'ceiling': 'ceiling'}[name]}({a[0].sql})", "number")
        if name == "now":
            want(0)
            return Expr("current_timestamp", "timestamptz")
        raise Problem(501, f"$filter: the function {name} isn't supported")


# ── the other options ───────────────────────────────────────────────────
@dataclass
class Options:
    select: list[Prop]
    where: str
    order: list[tuple[Prop, bool]]          # (property, descending)
    top: int | None
    skip: int
    count: bool
    token: int


def options(params: dict[str, str], props: list[Prop]) -> Options:
    by = {p.name: p for p in props}
    for k in params:
        if k.startswith("$") and k not in SYSTEM_OPTIONS:
            raise Problem(501, f"{k} isn't supported (the feed takes {', '.join(sorted(SYSTEM_OPTIONS - {'$skiptoken'}))})")
    fmt = params.get("$format", "json").lower()
    if fmt not in ("json", "application/json") and not fmt.startswith("application/json;"):
        raise Problem(406, "the feed is JSON only")
    sel = params.get("$select", "").strip()
    if not sel or sel == "*":
        select = list(props)
    else:
        select = []
        for n in [s.strip() for s in sel.split(",") if s.strip()]:
            if n == KEY or n == "*":
                continue
            if n not in by:
                raise Problem(400, f"$select: there's no property {n}")
            if by[n] not in select:
                select.append(by[n])
        if not select:
            select = list(props)
    where = Filter(params["$filter"], by).parse() if params.get("$filter", "").strip() else ""
    order = []
    for part in [s.strip() for s in params.get("$orderby", "").split(",") if s.strip()]:
        m = re.fullmatch(r"(\w+)(?:\s+(asc|desc))?", part, re.UNICODE)
        if not m:
            raise Problem(501, f"$orderby: only properties, asc or desc ({part!r})")
        if m[1] not in by:
            raise Problem(400, f"$orderby: there's no property {m[1]}")
        if not orderable(by[m[1]]):
            raise Problem(400, f"$orderby: {m[1]} can't be ordered")
        order.append((by[m[1]], m[2] == "desc"))

    def whole(name: str) -> int | None:
        v = params.get(name)
        if v is None or v == "":
            return None
        if not re.fullmatch(r"\d{1,9}", v.strip()):
            raise Problem(400, f"{name} is a whole number")
        return int(v)
    count = params.get("$count", "false").strip().lower()
    if count not in ("true", "false"):
        raise Problem(400, "$count is true or false")
    return Options(select, where, order, whole("$top"), whole("$skip") or 0, count == "true", whole("$skiptoken") or 0)


def select_sql(source: str, o: Options, props: list[Prop], ordered: bool, offset: int, limit: int) -> str:
    cols = ", ".join(q(p.column) for p in o.select)
    sql = f"SELECT {cols} FROM {source}"
    if o.where:
        sql += f" WHERE {o.where}"
    if ordered:
        keys = [f"{q(p.column)} {'DESC' if d else 'ASC'}" for p, d in o.order]
        seen = {p.column for p, _ in o.order}
        keys += [q(p.column) for p in props if p.column not in seen and orderable(p)]
        if keys:
            sql += " ORDER BY " + ", ".join(keys)
    if offset:
        sql += f" OFFSET {offset}"
    return sql + f" LIMIT {limit}"


def sort_page(rows: list, o: Options, props: list[Prop]) -> None:
    """The whole answer in one page, read without ORDER BY: put in the order ORDER BY gives (its orderable columns in turn,
    nulls last), here rather than in Trino, as it's small. Then a table's months come in order, and the same each refresh."""
    pos = {p.column: i for i, p in enumerate(o.select)}
    keys = [pos[p.column] for p in props if p.column in pos and orderable(p)]
    try:
        for i in reversed(keys):                            # (stable sorts, last key first)
            rows[:] = sorted((r for r in rows if r[i] is not None), key=lambda r: r[i]) + [r for r in rows if r[i] is None]
    except TypeError:                                       # (values that don't compare: left as Trino gave them)
        pass


def count_sql(source: str, o: Options) -> str:
    return f"SELECT count(*) FROM {source}" + (f" WHERE {o.where}" if o.where else "")


# ── documents ───────────────────────────────────────────────────────────
_D3 = re.compile(r"^[-+( ]?(?P<cur>\$)?0?\d*(?P<group>,)?(?:\.(?P<scale>\d+))?~?(?P<type>[dfe%])?$")


def annotations(fmt: str) -> str:
    """A model's number format as the OData Measures vocabulary says it, for any client to show it so (Excel's add-in
    does): ISOCurrency for an amount ("$": USD), Unit "%" for a share (the value is 0.123 for 12.3%), Scale for the
    decimals shown. "" for formats it can't say (".3s", report-only formats)."""
    m = _D3.match((fmt or "").strip())
    if not m or not (m["cur"] or m["type"] or m["scale"]):
        return ""
    out = []
    if m["cur"]:
        out.append('<Annotation Term="Measures.ISOCurrency" String="USD"/>')
    if m["type"] == "%":
        out.append('<Annotation Term="Measures.Unit" String="%"/>')
    scale = 0 if m["type"] == "d" else int(m["scale"]) if m["scale"] else None
    if scale is not None and m["type"] != "e":
        out.append(f'<Annotation Term="Measures.Scale" Int="{scale}"/>')
    return "".join(out)


def csdl(sets: dict[str, list[Prop]], descriptions: dict[str, str] | None = None) -> str:
    out = ['<?xml version="1.0" encoding="utf-8"?>',
           '<edmx:Edmx Version="4.0" xmlns:edmx="http://docs.oasis-open.org/odata/ns/edmx">',
           '<edmx:Reference Uri="https://oasis-tcs.github.io/odata-vocabularies/vocabularies/Org.OData.Core.V1.xml">'
           '<edmx:Include Namespace="Org.OData.Core.V1" Alias="Core"/></edmx:Reference>',
           '<edmx:Reference Uri="https://oasis-tcs.github.io/odata-vocabularies/vocabularies/Org.OData.Measures.V1.xml">'
           '<edmx:Include Namespace="Org.OData.Measures.V1" Alias="Measures"/></edmx:Reference>',
           *(['<edmx:Reference Uri="https://sap.github.io/odata-vocabularies/vocabularies/Common.xml">'
              '<edmx:Include Namespace="com.sap.vocabularies.Common.v1" Alias="Common"/></edmx:Reference>']
             if any(p.label for ps in sets.values() for p in ps) else []),
           '<edmx:DataServices>', f'<Schema Namespace="{NS}" xmlns="http://docs.oasis-open.org/odata/ns/edm">']
    for name, props in sets.items():
        out.append(f'<EntityType Name="{name}_type"><Key><PropertyRef Name="{KEY}"/></Key>'
                   f'<Property Name="{KEY}" Type="Edm.Int64" Nullable="false"/>')
        for p in props:
            facets = "".join(f' {k}="{v}"' for k, v in p.facets.items())
            a = (annotations(p.fmt) if kind(p) == "number" else "") + (f'<Annotation Term="Common.Label" String={quoteattr(p.label)}/>' if p.label else "")
            out.append(f'<Property Name="{p.name}" Type="{p.edm}"{facets}' + (f">{a}</Property>" if a else "/>"))
        out.append("</EntityType>")
    out.append('<EntityContainer Name="Container">')
    for name in sets:
        d = (descriptions or {}).get(name)
        out.append(f'<EntitySet Name="{name}" EntityType="{NS}.{name}_type">'
                   + (f'<Annotation Term="Core.Description" String={quoteattr(d[:500])}/>' if d else "") + "</EntitySet>")
    out += ["</EntityContainer>", "</Schema>", "</edmx:DataServices>", "</edmx:Edmx>"]
    return "\n".join(out)


def value_json(v) -> str:
    if v is None:
        return "null"
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, int):
        return str(v)
    if isinstance(v, float):
        if math.isnan(v):
            return '"NaN"'
        if math.isinf(v):
            return '"INF"' if v > 0 else '"-INF"'
        return repr(v)
    if isinstance(v, decimal.Decimal):
        return format(v, "f") if v.is_finite() else json.dumps(str(v))
    if isinstance(v, str):
        return json.dumps(v, ensure_ascii=False)
    if isinstance(v, dt.datetime):
        s = v.isoformat()
        return json.dumps(s + ("Z" if v.tzinfo is None else ""))
    if isinstance(v, (dt.date, dt.time)):
        return json.dumps(v.isoformat())
    if isinstance(v, uuid.UUID):
        return json.dumps(str(v))
    if isinstance(v, (bytes, bytearray)):
        return json.dumps(base64.b64encode(bytes(v)).decode())          # (ODataLib, under Power Query, reads standard base64, not base64url)
    if isinstance(v, (list, tuple, dict)):
        return json.dumps(json.dumps(v, default=str, ensure_ascii=False), ensure_ascii=False)
    return json.dumps(str(v), ensure_ascii=False)


def rows_json(names: list[str], rows, first: int) -> str:
    keys = [json.dumps(n) for n in names]
    out = []
    for i, r in enumerate(rows):
        out.append("{" + f'"{KEY}":{first + i}' + "".join("," + k + ":" + value_json(v) for k, v in zip(keys, r)) + "}")
    return ",".join(out)


# ── feeds ───────────────────────────────────────────────────────────────
@dataclass
class EntitySet:
    props: list[Prop]
    source: str                  # FROM … : a table, or (a model's question) AS q
    target: str                  # what the audit log names
    dlp_sql: str = ""            # what the private data policy checks; "" = the query itself
    description: str = ""
    ordered: bool = False        # always read in its columns' order: a model's answer (small; its "by" fields come first,
                                 # so months and regions arrive in order for a chart, and the same each refresh)


@dataclass
class Feed:
    root: str                    # its address, ending in /
    pid: str
    catalog: str
    sets: dict[str, EntitySet]
    schema: str = "dbo"


_cache: dict[tuple[str, str], tuple[float, Feed]] = {}


async def table_feed(user, lakehouse: str, schema: str) -> Feed:
    from . import datagov, lakefiles, nbstore
    pid = lakefiles.project_of(lakehouse)
    if not pid or not (await nbstore.access(user, pid))[0]:
        raise Problem(404, f"no lakehouse {lakehouse!r} that you can see")
    if not re.fullmatch(r"[a-z_][a-z0-9_]{0,62}", schema):
        raise Problem(404, f"no schema {schema!r}")
    try:
        _, rows = await svc.run_sql(user, "SELECT table_name, column_name, data_type FROM information_schema.columns WHERE table_schema = "
                                    f"'{schema}' ORDER BY table_name, ordinal_position", catalog=lakehouse, limit=0)
    except ApiError as e:
        raise Problem(403, str(e)) from None
    tables: dict[str, list[tuple[str, str]]] = {}
    for t, c, typ in rows:
        if not t.startswith("_upsert_"):
            tables.setdefault(t, []).append((c, typ))
    if not tables:
        raise Problem(404, f"{lakehouse} has no schema {schema!r} with tables you can read")
    taken: set[str] = set()
    sets = {}
    docs = datagov.all_info(pid)
    for t, cols in tables.items():
        d = docs.get(datagov.table_ref(lakehouse, schema, t)) or {}
        desc = " ".join(x for x in (d.get("description") or "", f"Owner: {d['owner_name']}." if d.get("owner_name") else "") if x)
        props, fmts = props_of(cols), datagov.column_formats(lakehouse, schema, t)      # (a column's format: Measures annotations)
        heads = datagov.column_labels(lakehouse, schema, t, [c for c, _ in cols])       # (its display name: Common.Label)
        for p, h in zip(props, heads):
            p.fmt = fmts.get(p.column, "") if kind(p) == "number" else ""
            p.label = h if h != p.column else ""
        sets[ident(t, taken)] = EntitySet(props, svc._q(lakehouse, schema, t), f"{lakehouse}.{schema}.{t}", description=desc)
    return Feed(f"{config.PUBLIC_URL}/odata/lakehouses/{lakehouse}/{schema}/", pid, lakehouse, sets, schema)


def _model_of(pid: str, name: str) -> dict:
    from . import semantic
    hits = [x for x in semantic.list_for(pid, shared=True) if str(x["id"]) == name or x["name"] == name.strip().lower()]
    if len(hits) > 1:
        hits = [x for x in hits if not x.get("shared_from")] or hits
    if len(hits) != 1:
        raise Problem(404, f"no semantic model {name!r} in this workspace")
    return hits[0]


async def _question(user, x: dict, measures: list[str], by: list[str]) -> tuple[str, list[tuple[str, str]], str]:
    from . import semantic
    try:
        sql = re.sub(r" LIMIT \d+$", "", await semantic.compile(user, x, measures, by, [], "", True, 10_000))
        cat = x["definition"]["tables"][0]["table"].split(".")[0]
        cols = await svc.query_columns(user, sql, cat)
    except ApiError as e:
        raise Problem(400, str(e)) from None
    return sql, cols, cat


def _formatted(props: list[Prop], x: dict) -> list[Prop]:
    """The answer's columns with their measures' formats (semantic.formats)."""
    from . import semantic
    f = semantic.formats(x)
    for p in props:
        p.fmt = f.get(p.column, "")
    return props


async def model_feed(user, pid: str, model: str, measures: list[str] | None = None, by: list[str] | None = None) -> Feed:
    from . import nbstore
    if not re.fullmatch(r"[0-9a-f-]{36}", pid) or not (await nbstore.access(user, pid))[0]:
        raise Problem(404, "no workspace with that id that you can see (the feed's address has the workspace's id)")
    x = _model_of(pid, model)
    base = f"{config.PUBLIC_URL}/odata/models/{pid}/{urllib.parse.quote(x['name'])}/"
    sets, cat = {}, ""
    if measures is not None:
        sql, cols, cat = await _question(user, x, measures, by or [])
        what = ", ".join(measures) + (f" by {', '.join(by)}" if by else "")
        sets["result"] = EntitySet(_formatted(props_of(cols), x), f"({sql}) AS q", f"model {x['name']}: {what}", dlp_sql=sql,
                                   description=f"{x['name']}: {what}", ordered=True)
        root = base + "measures/" + ",".join(urllib.parse.quote(m, safe="@") for m in measures) + "/" + (
            "by/" + ",".join(urllib.parse.quote(b, safe=".") for b in by) + "/" if by else "")
    else:
        taken: set[str] = set()
        for v in x["definition"].get("views") or []:
            sql, cols, cat = await _question(user, x, v["measures"], v["by"])
            sets[ident(v["name"], taken)] = EntitySet(_formatted(props_of(cols), x), f"({sql}) AS q", f"model {x['name']}: view {v['name']}", dlp_sql=sql,
                                                      description=f"{', '.join(v['measures'])} by {', '.join(v['by']) or 'nothing'}",
                                                      ordered=True)
        root = base
        cat = cat or x["definition"]["tables"][0]["table"].split(".")[0]
    return Feed(root, pid, cat, sets)


async def feed_for(user, segs: list[str]) -> tuple[Feed, list[str]]:
    """The feed a path names, and what's left of the path after its root."""
    key_parts: list[str]
    if len(segs) >= 3 and segs[0] == "lakehouses":
        key_parts, rest = segs[:3], segs[3:]
        make = lambda: table_feed(user, segs[1], segs[2])               # noqa: E731
    elif len(segs) >= 3 and segs[0] == "models":
        rest = segs[3:]
        if len(rest) >= 2 and rest[0] == "measures" and rest[1] != "$count":
            ms = [m.strip().lower() for m in rest[1].split(",") if m.strip()]
            by: list[str] = []
            if len(rest) >= 4 and rest[2] == "by":
                by = [b.strip().lower() for b in rest[3].split(",") if b.strip()]
                key_parts, rest = segs[:3] + rest[:4], rest[4:]
            else:
                key_parts, rest = segs[:3] + rest[:2], rest[2:]
            if not ms:
                raise Problem(400, "name the measures: …/measures/revenue,orders/")
            make = lambda: model_feed(user, segs[1], segs[2], ms, by)    # noqa: E731
        else:
            key_parts = segs[:3]
            make = lambda: model_feed(user, segs[1], segs[2])           # noqa: E731
    else:
        raise Problem(404, "a feed is /odata/lakehouses/<lakehouse>/<schema>/ or /odata/models/<workspace id>/<model>/ (docs/excel.md)")
    key = (user.sub, "/".join(key_parts))
    hit = _cache.get(key)
    if hit and hit[0] > time.time() - CACHE_SECS:
        return hit[1], rest
    f = await make()
    _cache[key] = (time.time(), f)
    if len(_cache) > 2000:
        for k in sorted(_cache, key=lambda k: _cache[k][0])[:500]:
            _cache.pop(k, None)
    return f, rest


# ── who's asking ────────────────────────────────────────────────────────
CHALLENGE = {"WWW-Authenticate": 'Basic realm="Poldrix: any user name, and a personal access token (Studio > Access tokens) as the password"'}


async def person(request: Request):
    from . import tokens
    auth = request.headers.get("authorization", "")
    try:
        if auth.lower().startswith("basic "):
            try:
                _, _, secret = base64.b64decode(auth[6:].strip()).decode("utf-8").partition(":")
            except (ValueError, UnicodeDecodeError):
                raise tokens.Invalid("unreadable credentials") from None
            if not secret.startswith(tokens.PREFIX):
                raise tokens.Invalid("the password is a personal access token (Studio > Access tokens), poldrix_pat_…")
            user = await tokens.user_for(secret.strip())
        elif auth.lower().startswith("bearer "):
            from . import mcp_server
            user = await mcp_server._authenticate({b"authorization": auth.encode()})
        else:
            raise tokens.Invalid("sign in: any user name, and a personal access token (Studio > Access tokens) as the password")
    except tokens.Invalid as e:
        raise Problem(401, str(e)) from None
    from . import audit, platformalerts
    audit.seen(user)
    platformalerts.seen(user)
    return user


# ── answering ───────────────────────────────────────────────────────────
_busy: dict[str, asyncio.Semaphore] = {}


def error(status: int, message: str) -> JSONResponse:
    code = {400: "BadRequest", 401: "Unauthorized", 403: "Forbidden", 404: "NotFound", 406: "NotAcceptable", 501: "NotImplemented"}.get(status, "Error")
    return JSONResponse({"error": {"code": code, "message": message}}, status_code=status,
                        headers={**VERSION, **(CHALLENGE if status == 401 else {})})


def service_document(f: Feed) -> dict:
    return {"@odata.context": f.root + "$metadata", "value": [{"name": n, "kind": "EntitySet", "url": n} for n in f.sets]}


def next_link(f: Feed, name: str, params: dict[str, str], token: int) -> str:
    p = {k: v for k, v in params.items() if k != "$skiptoken"}
    p["$skiptoken"] = str(token)
    return f.root + urllib.parse.quote(name) + "?" + urllib.parse.urlencode(p, quote_via=urllib.parse.quote, safe="$,()'")


async def run(user, f: Feed, sql: str, n: int) -> tuple[list[str], list]:
    try:
        return await svc.run_sql(user, sql, catalog=f.catalog, schema=f.schema, limit=n)
    except ApiError as e:
        raise Problem(400, str(e)) from None


async def entity_set(user, f: Feed, name: str, params: dict[str, str], count_only: bool = False):
    from . import audit, dlp, tenant
    es = f.sets.get(name)
    if es is None:
        if re.fullmatch(r"\w+\(.*\)", name, re.UNICODE):
            raise Problem(501, "one entity by its key isn't supported: read the entity set")
        raise Problem(404, f"no entity set {name!r} here (the service document lists them: {f.root})")
    o = options(params, es.props)
    if count_only:                         # (a number, not rows: allowed with downloads off; but a filter on a column tells about it,
                                           #  so the private data policy and the audit log as for rows)
        csql = count_sql(es.source, o)
        try:
            await dlp.check_download_now(f.pid, csql, f.catalog, f.schema, sub=user.sub)
        except ApiError as e:
            audit.record(user.username, user.sub, "odata", "Read through the OData feed", f.pid, es.target, ok=False, detail={"error": str(e)[:300]})
            raise Problem(403, str(e)) from None
        _, r = await run(user, f, csql, 1)
        audit.record(user.username, user.sub, "odata", "Counted through the OData feed", f.pid, es.target,
                     detail={"count": int(r[0][0]), **({"filter": params["$filter"][:200]} if params.get("$filter") else {})})
        return Response(str(r[0][0]), media_type="text/plain", headers=VERSION)
    try:
        tenant.require("downloads")
    except ApiError as e:
        raise Problem(403, f"{e} The OData feed is a download: what Excel gets leaves the platform.") from None
    skip = o.skip + o.token
    want = None if o.top is None else max(0, o.top - o.token)
    if skip >= MAX_ROWS:
        raise Problem(400, f"The feed stops at {MAX_ROWS:,} rows: filter it ($filter, or a smaller question), or write what you need to a table.")
    n = min(PAGE, MAX_ROWS - skip, PAGE if want is None else want)
    ordered = bool(o.order) or skip > 0 or es.ordered
    sql = select_sql(es.source, o, es.props, ordered, skip, n + 1) if n else ""
    try:
        warned = await dlp.check_download_now(f.pid, es.dlp_sql or sql or select_sql(es.source, o, es.props, False, 0, 1), f.catalog, f.schema,
                                    sub=user.sub)
    except ApiError as e:
        audit.record(user.username, user.sub, "odata", "Read through the OData feed", f.pid, es.target, ok=False, detail={"error": str(e)[:300]})
        raise Problem(403, str(e)) from None
    sem = _busy.setdefault(user.sub, asyncio.Semaphore(4))
    async with sem:
        cols, rows = (await run(user, f, sql, n + 1)) if n else ([], [])
        more = len(rows) > n
        if more and not ordered and (want is None or want > n):        # more than one page: read in a fixed order
            sql = select_sql(es.source, o, es.props, True, skip, n + 1)
            cols, rows = await run(user, f, sql, n + 1)
            more = len(rows) > n
        rows = rows[:n]
        if not ordered and not more and not skip:
            sort_page(rows, o, es.props)
        total = None
        if o.count:
            _, r = await run(user, f, count_sql(es.source, o), 1)
            total = r[0][0]
    names = [p.name for p in o.select]
    head = f'"@odata.context":{json.dumps(f.root + "$metadata#" + name)}'
    if total is not None:
        head += f',"@odata.count":{int(total)}'
    if warned:
        head += f',"@Poldrix.warning":{json.dumps(warned)}'
    try:
        from . import qualityscores
        conf = qualityscores.confidence_summary(f.pid, [es.target]) if f.pid and es.target else None
        if conf and conf.get("status") != "unmonitored":
            head += f',"@Poldrix.confidence":{json.dumps({k: conf[k] for k in ("status", "label", "score", "freshness_ok", "reconciliation_ok", "open_incidents")})}'
    except Exception:                                     # noqa: BLE001 — never fail OData reads on optional quality metadata
        pass
    tail = ""
    if more and (want is None or want > n):
        tail = f',"@odata.nextLink":{json.dumps(next_link(f, name, params, o.token + n))}'
    body = "{" + head + ',"value":[' + await asyncio.to_thread(rows_json, names, rows, skip + 1) + "]" + tail + "}"
    audit.record(user.username, user.sub, "odata", "Downloaded unmasked private data" if warned else "Read through the OData feed", f.pid, es.target,
                 detail={"rows": len(rows), "from row": skip + 1, **({"filter": params["$filter"][:200]} if params.get("$filter") else {}),
                         **({"why": warned[:300]} if warned else {})})
    return Response(body.encode("utf-8"), media_type=JSON_TYPE, headers=VERSION)


@router.get("/odata")
@router.get("/odata/")
async def help_():
    return JSONResponse({"feeds": {
        "a lakehouse schema's tables and views": f"{config.PUBLIC_URL}/odata/lakehouses/<lakehouse>/<schema>/",
        "a semantic model's views": f"{config.PUBLIC_URL}/odata/models/<workspace id>/<model>/",
        "a semantic model's measures by fields": f"{config.PUBLIC_URL}/odata/models/<workspace id>/<model>/measures/<measure,…>/by/<field,…>/"},
        "sign_in": "Basic: any user name, and a personal access token (Studio > Access tokens) as the password",
        "docs": "docs/excel.md in Poldrix's repository"}, headers=VERSION)


@router.get("/odata/{path:path}")
async def odata(path: str, request: Request):
    segs = [urllib.parse.unquote(s) for s in path.split("/")]
    if segs and segs[-1] == "":
        segs = segs[:-1]
    params = dict(request.query_params)
    try:
        user = await person(request)
        f, rest = await feed_for(user, segs)
        if not rest:
            return JSONResponse(service_document(f), headers=VERSION, media_type=JSON_TYPE)
        if rest == ["$metadata"]:
            return Response(csdl({n: s.props for n, s in f.sets.items()}, {n: s.description for n, s in f.sets.items()}),
                            media_type="application/xml", headers=VERSION)
        if len(rest) == 1:
            return await entity_set(user, f, rest[0], params)
        if len(rest) == 2 and rest[1] == "$count":
            return await entity_set(user, f, rest[0], params, count_only=True)
        raise Problem(501, "the feed answers its service document, $metadata, an entity set and its $count")
    except Problem as p:
        return error(p.status, p.message)


# ── Open in Excel ───────────────────────────────────────────────────────
@router.get("/odata-workbook/{path:path}")
async def workbook_(path: str, request: Request, sets: str = "", heads: str = ""):
    """An .xlsx whose queries read this feed's entity sets (all of them, or those named) when it opens. It holds no
    rows, so it isn't a download: the feed checks downloads and the private data policy when Excel reads it. Columns
    are headed by their display names (heads=technical: by their own)."""
    from . import auth, workbook
    segs = [urllib.parse.unquote(s) for s in path.split("/")]
    if segs and segs[-1] == "":
        segs = segs[:-1]
    try:
        if request.headers.get("authorization"):
            user = await person(request)
        else:
            try:
                user = await auth.current_user(request)
            except auth.LoginRequired:
                raise Problem(401, "sign in to Studio first (or send a personal access token)") from None
        f, rest = await feed_for(user, segs)
        if rest:
            raise Problem(404, "a workbook is of a feed: /odata-workbook/lakehouses/<lakehouse>/<schema>/ or /odata-workbook/models/<workspace id>/<model>/…")
        by_lower = {n.lower(): n for n in f.sets}
        names = [by_lower.get(w.strip().lower()) or by_lower.get(ident(w.strip(), set()).lower()) for w in sets.split(",") if w.strip()] if sets else list(f.sets)
        if None in names:
            raise Problem(404, "the feed has no entity set " + ", ".join(repr(w) for w, n in zip(sets.split(","), names) if n is None)
                          + f" (it has {', '.join(f.sets) or 'none'})")
        if not names:
            raise Problem(404, "the feed has no tables yet" if segs[0] == "lakehouses" else "the model has no views yet: build a question (…/measures/<m>/by/<f>/)")
        if len(names) > workbook.MAX_QUERIES:
            raise Problem(400, f"a workbook takes at most {workbook.MAX_QUERIES} tables: name some (?sets=a,b)")
        if segs[0] == "lakehouses":
            title = f"{segs[1]}.{segs[2]}"
            wanted = names
        else:
            title = segs[2]
            question = [segs[i + 1].replace(",", "_") for i in range(3, len(segs) - 1) if segs[i] in ("measures", "by")]
            wanted = ["_by_".join(question) if n == "result" and question else n for n in names]
        qs = [workbook.odata_query(w, f.root, n, [p.name for p in f.sets[n].props], [p.edm for p in f.sets[n].props],
                                   [p.fmt if kind(p) == "number" else "" for p in f.sets[n].props],
                                   None if heads == "technical" else [p.label for p in f.sets[n].props]) for w, n in zip(wanted, names)]
        body = workbook.build(qs, title)
    except Problem as p:
        return Response(p.message + "\n", status_code=p.status, media_type="text/plain; charset=utf-8")
    file = re.sub(r"[^A-Za-z0-9_.-]+", "_", title if len(names) != 1 or segs[0] != "lakehouses" else f"{title}.{names[0]}")[:80] or "poldrix"
    return Response(body, media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    headers={"Content-Disposition": f'attachment; filename="{file}.xlsx"', "Cache-Control": "no-store"})
