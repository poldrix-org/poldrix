"""Data Wrangler (as in Fabric): cleaning steps picked in a panel become pandas or PySpark code.

A step is a small dict ({"op": "rename", "column": "a", "to": "b"}); `code(steps, kind)` turns the
list into a function the notebook gets (`clean_data(df)`), and `pandas_body(steps)` into the plain
statements the kernel runs on a sample for the preview (poldrix_wrangler.profile). Column names and
values only ever appear as Python literals (json.dumps / repr of a parsed value), never as code.
"""
import json
import re

from .services import ApiError

TYPES = {"int": ("Int64", "bigint"), "float": ("float64", "double"), "str": ("string", "string"),
         "bool": ("boolean", "boolean"), "datetime": ("datetime", "timestamp"), "date": ("date", "date")}
FILTERS = ("==", "!=", ">", ">=", "<", "<=", "contains", "startswith", "isnull", "notnull")
TEXT = {"strip": ("str.strip()", "trim"), "lower": ("str.lower()", "lower"), "upper": ("str.upper()", "upper"),
        "title": ("str.title()", "initcap")}

OPS = {   # op: (label, fields) for the panel
    "drop_columns": ("Drop columns", ["columns"]),
    "select_columns": ("Keep only these columns", ["columns"]),
    "rename": ("Rename column", ["column", "to"]),
    "change_type": ("Change column type", ["column", "type"]),
    "filter": ("Filter rows", ["column", "cmp", "value"]),
    "drop_duplicates": ("Drop duplicate rows", ["columns?"]),
    "drop_missing": ("Drop rows with missing values", ["columns?"]),
    "fill_missing": ("Fill missing values", ["column", "value"]),
    "sort": ("Sort rows", ["column", "ascending"]),
    "text": ("Clean text", ["column", "how"]),
    "round": ("Round numbers", ["column", "decimals"]),
}


def _s(x) -> str:
    return json.dumps(str(x))


def _value(v):
    """A value typed in the panel as the Python value it means: numbers, true/false, else text."""
    if isinstance(v, (int, float, bool)) or v is None:
        return v
    t = str(v).strip()
    if re.fullmatch(r"-?\d+", t):
        return int(t)
    if re.fullmatch(r"-?(\d+\.\d*|\.\d+)([eE]-?\d+)?", t):
        return float(t)
    if t.lower() in ("true", "false"):
        return t.lower() == "true"
    return str(v)


def _lit(v) -> str:
    v = _value(v)
    return _s(v) if isinstance(v, str) else repr(v)


def _cols(step, key="columns", required=True) -> list[str]:
    cols = step.get(key) or []
    if isinstance(cols, str):
        cols = [c for c in cols.split(",") if c.strip()]
    cols = [str(c) for c in cols]
    if required and not cols:
        raise ApiError("Pick at least one column.")
    return cols


def _col(step) -> str:
    c = step.get("column")
    if not c:
        raise ApiError("Pick a column.")
    return str(c)


def _pandas(step: dict) -> list[str]:
    op = step.get("op")
    if op == "drop_columns":
        return [f"df = df.drop(columns=[{', '.join(map(_s, _cols(step)))}])"]
    if op == "select_columns":
        return [f"df = df[[{', '.join(map(_s, _cols(step)))}]]"]
    if op == "rename":
        return [f"df = df.rename(columns={{{_s(_col(step))}: {_s(step.get('to') or '')}}})"]
    if op == "change_type":
        c, t = _s(_col(step)), step.get("type")
        if t not in TYPES:
            raise ApiError("Pick a type.")
        if t == "int":
            return [f"df[{c}] = pd.to_numeric(df[{c}], errors=\"coerce\").round().astype(\"Int64\")"]
        if t == "float":
            return [f"df[{c}] = pd.to_numeric(df[{c}], errors=\"coerce\")"]
        if t == "datetime":
            return [f"df[{c}] = pd.to_datetime(df[{c}], errors=\"coerce\")"]
        if t == "date":
            return [f"df[{c}] = pd.to_datetime(df[{c}], errors=\"coerce\").dt.date"]
        return [f"df[{c}] = df[{c}].astype({_s(TYPES[t][0])})"]
    if op == "filter":
        c, cmp = _s(_col(step)), step.get("cmp")
        if cmp not in FILTERS:
            raise ApiError("Pick a comparison.")
        if cmp == "isnull":
            cond = f"df[{c}].isna()"
        elif cmp == "notnull":
            cond = f"df[{c}].notna()"
        elif cmp == "contains":
            cond = f"df[{c}].astype(\"string\").str.contains({_s(step.get('value', ''))}, na=False, regex=False)"
        elif cmp == "startswith":
            cond = f"df[{c}].astype(\"string\").str.startswith({_s(step.get('value', ''))}, na=False)"
        else:
            cond = f"df[{c}] {cmp} {_lit(step.get('value', ''))}"
        return [f"df = df[{cond}]"]
    if op in ("drop_duplicates", "drop_missing"):
        cols = _cols(step, required=False)
        sub = f"subset=[{', '.join(map(_s, cols))}]" if cols else ""
        return [f"df = df.{'drop_duplicates' if op == 'drop_duplicates' else 'dropna'}({sub})"]
    if op == "fill_missing":
        c = _s(_col(step))
        return [f"df[{c}] = df[{c}].fillna({_lit(step.get('value', ''))})"]
    if op == "sort":
        asc = str(step.get("ascending", "true")).lower() != "false"
        return [f"df = df.sort_values({_s(_col(step))}, ascending={asc})"]
    if op == "text":
        how = step.get("how")
        if how not in TEXT:
            raise ApiError("Pick how to clean the text.")
        c = _s(_col(step))
        return [f"df[{c}] = df[{c}].astype(\"string\").{TEXT[how][0]}"]
    if op == "round":
        c = _s(_col(step))
        return [f"df[{c}] = df[{c}].round({int(_value(step.get('decimals', 0)) or 0)})"]
    raise ApiError(f"Unknown step {op!r}.")


def _spark(step: dict) -> list[str]:
    op = step.get("op")
    if op == "drop_columns":
        return [f"df = df.drop({', '.join(map(_s, _cols(step)))})"]
    if op == "select_columns":
        return [f"df = df.select({', '.join(map(_s, _cols(step)))})"]
    if op == "rename":
        return [f"df = df.withColumnRenamed({_s(_col(step))}, {_s(step.get('to') or '')})"]
    if op == "change_type":
        t = step.get("type")
        if t not in TYPES:
            raise ApiError("Pick a type.")
        c = _s(_col(step))
        return [f"df = df.withColumn({c}, F.col({c}).cast({_s(TYPES[t][1])}))"]
    if op == "filter":
        c, cmp = _s(_col(step)), step.get("cmp")
        if cmp not in FILTERS:
            raise ApiError("Pick a comparison.")
        cond = {"isnull": f"F.col({c}).isNull()", "notnull": f"F.col({c}).isNotNull()",
                "contains": f"F.col({c}).contains({_s(step.get('value', ''))})",
                "startswith": f"F.col({c}).startswith({_s(step.get('value', ''))})"}.get(
            cmp, f"F.col({c}) {cmp} F.lit({_lit(step.get('value', ''))})")
        return [f"df = df.filter({cond})"]
    if op == "drop_duplicates":
        cols = _cols(step, required=False)
        return [f"df = df.dropDuplicates([{', '.join(map(_s, cols))}])" if cols else "df = df.dropDuplicates()"]
    if op == "drop_missing":
        cols = _cols(step, required=False)
        return [f"df = df.dropna(subset=[{', '.join(map(_s, cols))}])" if cols else "df = df.dropna()"]
    if op == "fill_missing":
        return [f"df = df.fillna({{{_s(_col(step))}: {_lit(step.get('value', ''))}}})"]
    if op == "sort":
        asc = str(step.get("ascending", "true")).lower() != "false"
        return [f"df = df.orderBy(F.col({_s(_col(step))}).{'asc' if asc else 'desc'}())"]
    if op == "text":
        how = step.get("how")
        if how not in TEXT:
            raise ApiError("Pick how to clean the text.")
        c = _s(_col(step))
        return [f"df = df.withColumn({c}, F.{TEXT[how][1]}(F.col({c})))"]
    if op == "round":
        c = _s(_col(step))
        return [f"df = df.withColumn({c}, F.round(F.col({c}), {int(_value(step.get('decimals', 0)) or 0)}))"]
    raise ApiError(f"Unknown step {op!r}.")


def describe(step: dict) -> str:
    """One line for the step list."""
    op = step.get("op")
    label = OPS.get(op, (op, []))[0]
    bits = []
    if step.get("column"):
        bits.append(str(step["column"]))
    if step.get("columns"):
        bits.append(", ".join(_cols(step, required=False)))
    for k in ("to", "type", "cmp", "value", "how", "decimals"):
        if step.get(k) not in (None, ""):
            bits.append(f"{k} {step[k]}" if k not in ("cmp", "value") else str(step[k]))
    if op == "sort":
        bits.append("ascending" if str(step.get("ascending", "true")).lower() != "false" else "descending")
    return f"{label}: {' '.join(bits)}" if bits else label


def pandas_body(steps: list[dict]) -> str:
    return "\n".join(line for s in steps for line in _pandas(s))


def code(steps: list[dict], kind: str, source: str) -> str:
    """The notebook cell: a clean_data function with the steps, applied to `source`."""
    if not re.fullmatch(r"[A-Za-z_]\w*", source or ""):
        raise ApiError("Pick a DataFrame.")
    spark = kind == "spark"
    head = ["from pyspark.sql import functions as F", ""] if spark else ["import pandas as pd", ""]
    body = []
    for s in steps:
        # a comment line: column names come from data, so no line breaks or control characters
        body.append("    # " + re.sub(r"[\x00-\x1f\x7f\u2028\u2029]+", " ", describe(s))[:200])
        body += [f"    {line}" for line in (_spark(s) if spark else _pandas(s))]
    copy = source if spark else f"{source}.copy()"
    show = f"{source}_clean.limit(100).toPandas()" if spark else f"{source}_clean.head(100)"
    return "\n".join(head + ["def clean_data(df):", *(body or ["    pass"]), "    return df", "",
                             f"{source}_clean = clean_data({copy})", show])
