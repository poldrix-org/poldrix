"""Query Studio's Promote: a query (its SQL, or its steps) made into something that lasts: a view, a materialized lake
view, a table, a dataflow (the steps with a destination and a schedule), a step of a pipeline, or notebook code (PySpark).
Charts go through the existing "to a report" path (main.sql_report). Everything is made as the person."""
import json
import re

from . import dataflow as df, lakefiles, results, services as svc
from .services import ApiError

KINDS = ("view", "mlv", "table", "dataflow", "pipeline", "notebook")


async def query_of(user, pid: str, target: str, mode: str, sql: str, spec) -> tuple[str, str, dict | None]:
    """(the lakehouse, the query, the steps or None) of an editor's query: one statement that reads."""
    from . import visualquery as vq
    if mode == "visual":
        s = vq.clean(spec)
        query, _, _ = await vq.compiled(user, pid, s)
        return s["source"]["lakehouse"], query, s
    if not str(target or "").startswith("lakehouse:"):
        raise ApiError("Queries on a lakehouse can be promoted.")
    lh = target.split(":", 1)[1]
    if lakefiles.project_of(lh) != pid:
        raise ApiError(f"{lh} isn't a lakehouse of this workspace.")
    if not results.reads(sql) or not re.match(r"^[\s(]*(select|with)\b", sql, re.I):
        raise ApiError("One query that reads (SELECT or WITH) can be promoted: select it in the editor first.")
    return lh, svc.split_sql(sql)[0], None


def name_of(text: str, default_schema: str = "dbo") -> tuple[str, str]:
    n = (text or "").strip().lower()
    parts = n.split(".") if "." in n else [default_schema, n]
    if len(parts) != 2 or not all(lakefiles.IDENT.match(p) for p in parts):
        raise ApiError("Name it <name> or <schema>.<name>: lowercase letters, digits and _.")
    if parts[0] == df.STAGING_SCHEMA:
        raise ApiError(f"Not in {df.STAGING_SCHEMA} (Studio's own).")
    return parts[0], parts[1]


async def make(user, pid: str, kind: str, lh: str, query: str, spec: dict | None, form: dict) -> tuple[str, str]:
    """Make it; (where to go next, what to say)."""
    from . import contracts, dataflows, pipelines as pl
    if kind in ("view", "table", "mlv"):
        sch, name = name_of(form.get("name"))
        contracts.check_sql(f"CREATE OR REPLACE {'VIEW' if kind == 'view' else 'TABLE'} {sch}.{name} AS SELECT 1", lh, svc.DEFAULT_SCHEMA)
        await svc.run_sql(user, f"CREATE SCHEMA IF NOT EXISTS {svc._q(lh, sch)}")
        if kind == "view":
            await svc.run_sql(user, f"CREATE {'OR REPLACE ' if form.get('replace') else ''}VIEW {svc._q(lh, sch, name)} SECURITY INVOKER AS\n{query}", catalog=lh)
            return f"/w/{pid}/lh/{lh}?schema={sch}&table={name}", f"View {sch}.{name} made: it reads the tables live, as whoever looks."
        if kind == "table":
            await svc.run_sql(user, f"CREATE {'OR REPLACE ' if form.get('replace') else ''}TABLE {svc._q(lh, sch, name)} AS\n{query}", catalog=lh, limit=1)
            return f"/w/{pid}/lh/{lh}?schema={sch}&table={name}", f"Table {sch}.{name} made with the query's rows (once: run it again to refresh)."
        await svc.run_sql(user, f"CREATE {'OR REPLACE ' if form.get('replace') else ''}MATERIALIZED LAKE VIEW {sch}.{name} AS\n{query}", catalog=lh, limit=1)
        return f"/w/{pid}/lh/{lh}?pane=lakeviews", f"Materialized lake view {sch}.{name} made: set when it refreshes under Lake views."
    if kind == "dataflow":
        dsch, dname = name_of(form.get("table"))
        steps = spec or {"source": {"kind": "sql", "lakehouse": lh, "sql": query}, "steps": []}
        full = {**steps, "destination": {"lakehouse": lh, "table": f"{dsch}.{dname}", "mode": form.get("mode") or "overwrite"}}
        title = str(form.get("name") or "").strip() or f"{dsch}.{dname}"
        df_id = await dataflows.save(user, pid, title, full, str(form.get("schedule") or ""))
        return f"/w/{pid}/dataflows/{df_id}", f"Dataflow {title} made: it writes {dsch}.{dname}" + (" on its schedule." if form.get("schedule") else ". Run it, or give it a schedule.")
    if kind == "pipeline":
        try:
            p = pl.get(pid, int(form.get("pipeline") or 0))
        except (TypeError, ValueError):
            raise ApiError("Which pipeline.") from None
        sch, name = name_of(form.get("table"))
        contracts.check_sql(f"CREATE OR REPLACE TABLE {sch}.{name} AS SELECT 1", lh, svc.DEFAULT_SCHEMA)
        steps = list(p["steps"])
        label = str(form.get("step") or "").strip()[:80] or f"Write {sch}.{name}"
        if any(s.get("name") == label for s in pl.all_steps(steps)):
            raise ApiError(f"The pipeline has a step called {label} already.")
        steps.append({"kind": "sql", "name": label, "lakehouse": lh,
                      "sql": f"CREATE SCHEMA IF NOT EXISTS {svc._q(lh, sch)};\nCREATE OR REPLACE TABLE {svc._q(lh, sch, name)} AS\n{query}"})
        pl.update(pid, p["id"], p["name"], steps, p.get("schedule") or "", p.get("settings"))
        return f"/w/{pid}/pipelines/{p['id']}/edit", f"Added the step {label} to {p['name']}: it writes {sch}.{name} each run."
    raise ApiError(f"Promote to: {', '.join(KINDS)}.")


# ── PySpark ────────────────────────────────────────────────────────────────
def _py(v) -> str:
    return json.dumps(v, ensure_ascii=False)


def _lit(v, typ: str = "") -> str:
    """A filter value as Python, typed like the column (a number stays one)."""
    s = "" if v is None else str(v)
    if (df.NUMERIC.match(typ or "") or not typ) and re.fullmatch(r"-?\d+(\.\d+)?", s.strip()):
        return s.strip()
    return _py(s)


def _cond(c: dict, types: dict) -> str:
    if c.get("expression"):
        return f"F.expr({_py(c['expression'])})"
    col, op, v = c.get("column"), c.get("compare") or "=", c.get("value")
    x = f"F.col({_py(col)})"
    if op == "is empty":
        return f"{x}.isNull()"
    if op == "is not empty":
        return f"{x}.isNotNull()"
    if op in ("contains", "starts with", "ends with"):
        m = {"contains": "contains", "starts with": "startswith", "ends with": "endswith"}[op]
        return f"{x}.cast('string').{m}({_py(str(v or ''))})"
    if op == "in":
        vals = v if isinstance(v, list) else [x_.strip() for x_ in str(v or "").split(",") if x_.strip()]
        return f"{x}.isin({', '.join(_lit(a, types.get(col, '')) for a in vals)})"
    py = {"=": "==", "!=": "!="}.get(op, op)
    return f"({x} {py} {_lit(v, types.get(col, ''))})"


SPARK_TYPES = {"text": "string", "integer": "bigint", "decimal": "decimal(38,10)", "double": "double", "date": "date", "timestamp": "timestamp", "boolean": "boolean"}
AGG = {"count": "count", "count distinct": "countDistinct", "sum": "sum", "avg": "avg", "min": "min", "max": "max"}


def pyspark(spec: dict, cols_at: list | None = None) -> str:
    """The steps as PySpark DataFrame code for a Poldrix notebook (the same result as the query; SQL steps through
    spark.sql on a temporary view). cols_at: the columns after each step (compile's stats), for typed values."""
    src = spec["source"]
    lh = src.get("lakehouse") or ""
    out = ["import poldrix", "from pyspark.sql import functions as F", "",
           f"spark = poldrix.lakehouse({_py(lh)}).spark()", ""]
    if src.get("kind") == "table":
        out.append(f"df = spark.table({_py(lh + '.' + src['table'])})")
    else:
        out.append(f"df = spark.sql({_py(spark_sql(src.get('sql') or '', lh))})")
    for k, st in enumerate(spec.get("steps") or [], 1):
        if st.get("off"):
            out.append(f"# step {k} is switched off")
            continue
        types = dict((cols_at or [])[k - 1]) if cols_at and k - 1 < len(cols_at) else {}
        op = st.get("op")
        out.append(f"# {k}. {_caption(st)}")
        if op == "filter":
            conds = st.get("conditions") or [st]
            out.append(f"df = df.filter({(' | ' if st.get('match') == 'any' else ' & ').join(_cond(c, types) for c in conds)})")
        elif op == "select":
            out.append(f"df = df.select({', '.join(_py(c) for c in st.get('columns') or [])})")
        elif op == "remove":
            out.append(f"df = df.drop({', '.join(_py(c) for c in st.get('columns') or [])})")
        elif op == "rename":
            for a, b in (st.get("columns") or {}).items():
                out.append(f"df = df.withColumnRenamed({_py(a)}, {_py(b)})")
        elif op == "type":
            out.append(f"df = df.withColumn({_py(st.get('column'))}, F.col({_py(st.get('column'))}).cast({_py(SPARK_TYPES.get(st.get('to'), 'string'))}))")
        elif op == "add":
            out.append(f"df = df.withColumn({_py(st.get('name'))}, F.expr({_py(st.get('expression') or '')}))")
        elif op == "fill":
            out.append(f"df = df.fillna({{{_py(st.get('column'))}: {_lit(st.get('value'), types.get(st.get('column'), ''))}}})")
        elif op == "replace":
            c = st.get("column")
            out.append(f"df = df.withColumn({_py(c)}, F.when(F.col({_py(c)}) == {_lit(st.get('find'), types.get(c, ''))}, "
                       f"F.lit({_lit(st.get('with'), types.get(c, ''))})).otherwise(F.col({_py(c)})))")
        elif op == "sort":
            keys = st.get("columns") or [{"column": st.get("column"), "desc": st.get("desc")}]
            order = [f"F.col({_py(x.get('column'))})." + ("desc()" if x.get("desc") else "asc()") for x in keys]
            out.append(f"df = df.orderBy({', '.join(order)})")
        elif op == "top":
            out.append(f"df = df.limit({int(st.get('n') or 0)})")
        elif op == "distinct":
            out.append(f"df = df.dropDuplicates([{', '.join(_py(c) for c in st['columns'])}])" if st.get("columns") else "df = df.distinct()")
        elif op == "group":
            aggs = []
            for m in st.get("measures") or [{"fn": "count"}]:
                fn = m.get("fn") or "count"
                if fn in ("expression", "measure"):
                    e = f"F.expr({_py(m.get('expression') or '')})"
                elif fn == "count" and not m.get("column"):
                    e = "F.count(F.lit(1))"
                else:
                    e = f"F.{AGG[fn]}({_py(m.get('column'))})"
                default = "rows" if fn == "count" and not m.get("column") else f"{fn.replace(' ', '_')}_{m.get('column') or 'value'}"
                aggs.append(f"{e}.alias({_py(m.get('as') or default)})")
            by = ", ".join(_py(c) for c in st.get("by") or [])
            out.append(f"df = df.groupBy({by}).agg({', '.join(aggs)})" if by else f"df = df.agg({', '.join(aggs)})")
        elif op in ("join", "append"):
            if st.get("path") or st.get("connection"):
                out.append(f"# (a file or connection: stage it into a table first, then read it here)")
                continue
            other = f"spark.table({_py((st.get('lakehouse') or lh) + '.' + str(st.get('table') or ''))})"
            if op == "append":
                out.append(f"df = df.unionByName({other}, allowMissingColumns=True)")
            else:
                on = st.get("on") or []
                right = other
                if st.get("dedupe"):
                    right = f"{other}.dropDuplicates([{', '.join(_py(p.get('right')) for p in on)}])"
                take = st.get("columns") or []
                keep = (f".select({', '.join(_py(p.get('right')) for p in on)}{', ' if take else ''}{', '.join(_py(c) for c in take)})") if take else ""
                cond = " & ".join(f"(df[{_py(p.get('left'))}] == r[{_py(p.get('right'))}])" for p in on)
                out.append(f"r = {right}{keep}")
                how = {"inner": "inner", "left": "left", "right": "right", "full": "full"}.get(st.get("kind") or "inner", "inner")
                same = [p.get("right") for p in on if p.get("left") == p.get("right")]
                out.append(f"df = df.join(r, {cond}, {_py(how)})" + (f".drop(*[r[c] for c in {_py(same)}])" if same else ""))
        elif op == "pivot":
            vals = st.get("values") if isinstance(st.get("values"), list) else [x.strip() for x in str(st.get("values") or "").split(",") if x.strip()]
            keys = [c for c in types if c not in (st.get("column"), st.get("value"))]
            fn = st.get("fn") or "sum"
            agg = "F.count(F.lit(1))" if not st.get("value") else f"F.{AGG.get(fn, 'sum')}({_py(st.get('value'))})"
            out.append(f"df = df.groupBy({', '.join(_py(c) for c in keys)}).pivot({_py(st.get('column'))}, {_py(vals)}).agg({agg})")
        elif op == "unpivot":
            turn = st.get("columns") or [c for c in types if c not in (st.get("keep") or [])]
            keep = [c for c in types if c not in turn] if types else (st.get("keep") or [])
            out.append(f"df = df.unpivot({_py(keep)}, {_py(turn)}, {_py(st.get('name') or 'attribute')}, {_py(st.get('value_name') or 'value')}).filter(F.col({_py(st.get('value_name') or 'value')}).isNotNull())")
        elif op == "split":
            c, d = st.get("column"), str(st.get("delimiter") or ",")
            piece = (lambda e: f"F.trim({e})") if st.get("trim") else (lambda e: e)
            parts = f"F.split(F.col({_py(c)}).cast('string'), {_py(re.escape(d))})"
            if st.get("into") == "rows":
                out.append(f"df = df.withColumn({_py(c)}, {piece('F.explode(' + parts + ')')})")
            else:
                n = int(st.get("n") or 2)
                given = [x for x in st.get("names") or [] if x]
                names = [given[i] if i < len(given) else f"{c}_{i + 1}" for i in range(n)]
                for i in range(n):
                    out.append(f"df = df.withColumn({_py(names[i])}, {piece(parts + f'.getItem({i})')})")
                out.append(f"df = df.drop({_py(c)})")
        elif op == "sql":
            out.append("df.createOrReplaceTempView(\"input\")")
            out.append(f"df = spark.sql({_py(spark_sql(st.get('sql') or '', lh))})")
        else:
            out.append(f"# (no PySpark for a {op} step)")
    out += ["", "display(df)"]
    return "\n".join(out) + "\n"


def _caption(st: dict) -> str:
    from . import visualquery as vq
    return re.sub(r"[\x00-\x1f\x7f\u2028\u2029]", " ", vq.caption(st))[:150]      # (a comment line: nothing may end it)


def spark_sql(sql: str, lh: str) -> str:
    """Trino SQL as Spark SQL (sqlglot), or as it was when it can't be translated."""
    import sqlglot
    try:
        return sqlglot.transpile(sql, read="trino", write="spark", pretty=True)[0]
    except Exception:                                    # noqa: BLE001
        return sql


def pyspark_sql(sql: str, lh: str) -> str:
    """A SQL query as notebook code: spark.sql on the lakehouse (tables as <lakehouse>.<schema>.<table>)."""
    return "\n".join(["import poldrix", "", f"spark = poldrix.lakehouse({_py(lh)}).spark()", "",
                      f"df = spark.sql({_py(spark_sql(sql, lh))})", "display(df)"]) + "\n"
