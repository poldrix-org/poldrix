"""The notebook shell's AI pane: a chat about the open notebook, on the model a platform admin
set up (aiconfig: Anthropic, an OpenAI-compatible endpoint or Ollama).

The model sees the notebook (cells, their outputs cut short, which cell is selected), how
notebooks work here, and can look things up through the MCP server's read-only tools, called as
the person (their own access): the catalog, a lakehouse's tables, a table's columns and first
rows, Files, and read-only SQL. It never changes anything itself: code comes back as an answer
with buttons (insert, replace the cell) that the person clicks.

Streams newline-delimited JSON events: {"t": "text", "v"} · {"t": "tool", "name", "args"} ·
{"t": "error", "v"} · {"t": "done"}.
"""
import json
import logging
import re

log = logging.getLogger("studio.nbai")

EXECUTES = re.compile(r"^[\s(]*explain\b.*?\banalyze\b", re.I | re.S)     # EXPLAIN ANALYZE runs its statement
CONTEXT_CHARS = 24_000       # notebook text sent along (the selected cell's neighbourhood first)
READ_SQL = re.compile(r"^\s*(\(\s*)*(select|with|show|describe|explain|values)\b", re.I)

SYSTEM = """You are the AI assistant inside a notebook of poldrix, a self-hosted platform that works like Microsoft Fabric.
How notebooks work here:
- Kernels: PySpark (default: `spark` is a Spark session on the notebook's default lakehouse, started on first use),
  Python without Spark (pandas, polars, duckdb; `spark` is unavailable), or Spark SQL (every cell is SQL; %%pyspark for Python).
- Predefined: `spark`, `lh` (the default lakehouse: lh.sql("...") runs Trino SQL and returns pandas; lh.table("dbo.t").scan().to_pandas();
  lh.fs / lh.file_key("path") for Files), `poldrix` (poldrix.lakehouse("name") for another lakehouse), `notebookutils` / `mssparkutils`
  (Fabric's: fs.ls/cp/head/put, notebook.run/exit, runtime.context), `%%sql` cells (Spark SQL), `display()`.
- AI functions on text: pdf["text"].ai.summarize() / classify("a", "b") / analyze_sentiment() / extract("city") / translate("Dutch") /
  fix_grammar() / generate_response("instruction") on pandas; df.ai.classify(labels=[…], input_col="text", output_col="kind") on Spark.
- Tables are Apache Iceberg (Fabric writes Delta; here format("delta") and saveAsTable work and become Iceberg).
  Names: lakehouse.schema.table; the default schema is dbo. Spark reads "Files/..." paths from the default lakehouse,
  "<lakehouse>/Files/..." from other lakehouses attached to the notebook.
- The SQL endpoint is Trino (lowercase identifiers, Trino syntax); Spark SQL is Spark's syntax.
Rules:
- Answer briefly and concretely. Prefer working code for this platform over general advice.
- Put code in fenced blocks (```python or ```sql). One cell's worth of code per block. For a Spark SQL cell use ```python with %%sql as its first line.
- When fixing a cell, give the whole corrected cell, and say in one line what was wrong.
- Use the tools only when you need a table, column or file name you can't see in the notebook; don't guess those.
  They are read-only and run as the person. If a lookup fails, say so and answer with what you have.
- You can't run code in the kernel or change anything; the person applies your code with the buttons under it.
"""

TOOLS = [
    ("search_catalog", "Find tables and views by name across every lakehouse the person can see.",
     {"query": ("string", "substring of workspace / lakehouse / schema.table; empty lists all")}, []),
    ("list_tables", "A lakehouse's schemas with their tables and views.",
     {"lakehouse": ("string", "lakehouse name")}, ["lakehouse"]),
    ("describe_table", "Columns (name, type) of a table and its first rows.",
     {"lakehouse": ("string", "lakehouse"), "schema": ("string", "schema, usually dbo"), "table": ("string", "table")},
     ["lakehouse", "schema", "table"]),
    ("list_files", "A folder of a lakehouse's Files area.",
     {"lakehouse": ("string", "lakehouse"), "path": ("string", "folder under Files/, empty for the top")}, ["lakehouse"]),
    ("read_file", "The start of a text file in a lakehouse's Files area (up to 20 kB).",
     {"lakehouse": ("string", "lakehouse"), "path": ("string", "path under Files/")}, ["lakehouse", "path"]),
    ("run_sql", "Run a read-only Trino query (SELECT / WITH / SHOW / DESCRIBE / EXPLAIN) on the SQL endpoint; up to 50 rows.",
     {"sql": ("string", "one statement"), "lakehouse": ("string", "default catalog, optional")}, ["sql"]),
]


def tool_specs() -> list[dict]:
    """The tools in the providers' shared shape (aiproviders): name, description, JSON schema."""
    return [{"name": n, "description": d,
             "parameters": {"type": "object", "required": req,
                            "properties": {k: {"type": t, "description": desc} for k, (t, desc) in props.items()}}}
            for n, d, props, req in TOOLS]


async def call_tool(user, name: str, args: dict) -> str:
    """One read-only MCP tool, as the person; the result as JSON text (cut short)."""
    from . import mcp_server as m
    args = {k: v for k, v in (args or {}).items() if isinstance(k, str)}
    try:
        with m.acting_as(user):
            if name == "search_catalog":
                out = await m.search_catalog(str(args.get("query", "")))
                out["tables"] = out["tables"][:80]
            elif name == "list_tables":
                out = await m.list_tables(str(args["lakehouse"]))
            elif name == "describe_table":
                out = await m.describe_table(str(args["lakehouse"]), str(args.get("schema") or "dbo"),
                                             str(args["table"]), preview_rows=5)
            elif name == "list_files":
                out = await m.list_files(str(args["lakehouse"]), str(args.get("path", "")))
            elif name == "read_file":
                out = await m.read_file(str(args["lakehouse"]), str(args["path"]), max_bytes=20_000)
                out.pop("base64", None)
            elif name == "run_sql":
                sql = str(args["sql"]).strip().rstrip(";")
                if ";" in sql or not READ_SQL.match(sql) or EXECUTES.match(sql):
                    return json.dumps({"error": "Only one read-only query (SELECT, WITH, SHOW, DESCRIBE, EXPLAIN) is allowed here."})
                out = await m.run_sql(sql, str(args.get("lakehouse", "")), max_rows=50)
            else:
                return json.dumps({"error": f"unknown tool {name}"})
    except KeyError as e:
        return json.dumps({"error": f"missing argument {e}"})
    except Exception as e:                       # noqa: BLE001 — the model reads the error and adjusts
        return json.dumps({"error": str(e)[:500]})
    return json.dumps(out, default=str)[:12_000]


def notebook_context(nb: dict, lakehouse: str | None, attached: list[str]) -> str:
    """The notebook as text for the model: the selected cell and its neighbours first if it's long."""
    cells = [c for c in (nb.get("cells") or []) if isinstance(c, dict)]
    active = nb.get("active") if isinstance(nb.get("active"), int) else None

    def fmt(c) -> str:
        i, kind = c.get("index"), c.get("type")
        head = f"--- cell {i} ({kind}){' [SELECTED]' if i == active else ''}"
        out = str(c.get("outputs") or "")
        return head + "\n" + str(c.get("source") or "")[:6000] + (f"\n[output]\n{out[-2000:]}" if out else "")

    order = sorted(cells, key=lambda c: abs((c.get("index") or 0) - (active or 0))) if active is not None else cells
    picked, size = set(), 0
    for c in order:
        t = fmt(c)
        if size + len(t) > CONTEXT_CHARS:
            break
        picked.add(c.get("index"))
        size += len(t)
    body = "\n".join(fmt(c) for c in cells if c.get("index") in picked)
    kernel = {"poldrix-python": "Python (no Spark)", "poldrix-sql": "Spark SQL"}.get(nb.get("kernel_name") or "", "PySpark")
    skipped = len(cells) - len(picked)
    return (f"The notebook ({len(cells)} cells{f', {skipped} far from the selected one left out' if skipped else ''}); "
            f"kernel: {kernel}; default lakehouse: {lakehouse or 'none'}"
            f"{'; also attached: ' + ', '.join(attached) if attached else ''}.\n{body}")


async def chat(user, messages: list[dict], nb: dict, lakehouse: str | None, attached: list[str]):
    """The conversation with the platform's default model (aiconfig), streamed as NDJSON events."""
    from . import aiconfig, aiproviders
    conn = aiconfig.model_for("notebook", with_key=True)
    if conn is None:
        yield json.dumps({"t": "error", "v": "No AI model is set up: a platform admin adds one in Configuration › AI."}) + "\n"
        return
    system = SYSTEM + "\n" + notebook_context(nb, lakehouse, attached)
    msgs = [{"role": m["role"], "content": m["content"][:20_000]} for m in messages[-20:]
            if m.get("role") in ("user", "assistant") and isinstance(m.get("content"), str) and m["content"].strip()]

    async def tool(name, args):
        return await call_tool(user, name, args)
    async for ev in aiproviders.chat(conn, system, msgs, tool_specs(), tool):
        yield json.dumps(ev) + "\n"
