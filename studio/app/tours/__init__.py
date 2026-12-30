"""Guided tours: Fabric tutorials walked through on Poldrix, step by step, by the person.

Starting a tour creates a fresh workspace for the person (lakehouse names get a suffix: they are
global). A panel then rides along on every Studio page: what to do next and why, a "Go there"
link that opens the right page and highlights what to click, a check that looks at the real
platform state (so steps done by hand turn green by themselves) and "Do this step for me", which
does the step as the person through the same code paths the MCP tools use. A third option shows
the step as MCP tool calls (Tour.mcp: step id -> the calls, with this run's names filled in), the
way an AI agent connected to poldrix's MCP server would do it.

Each tour is a module in this package with TOUR = Tour(...). Steps' check/do functions get a Ctx.
"""
import re
import json
import time
from dataclasses import dataclass, field
from typing import Awaitable, Callable

from .. import db
from ..services import ApiError

SCHEMA = """
create table if not exists tour_runs (
  id integer primary key autoincrement, sub text, slug text, pid text, ws_name text, vars text,
  state text, step integer, done text, status text, panel text, started real, updated real);
"""


@dataclass
class Ctx:
    user: object
    run: dict

    @property
    def pid(self) -> str:
        return self.run["pid"]

    @property
    def ws(self) -> str:
        return self.run["ws_name"]

    @property
    def vars(self) -> dict:
        return self.run["vars"]

    @property
    def state(self) -> dict:
        return self.run["state"]

    def save(self):
        db.x("update tour_runs set state=?, updated=? where id=?", json.dumps(self.state), time.time(), self.run["id"])

    def fmt(self, text: str) -> str:
        return text.format(pid=self.pid, ws=self.ws, **self.vars, **{k: v for k, v in self.state.items()
                                                                       if isinstance(v, (str, int))})


Result = tuple[bool, str]          # (done?, what the check saw)


# The lakehouse's SQL editor (Query Studio, opened in its SQL view by ?pane=sql&lens=sql) and its Run button; _SAVE adds Save as query….
LH_SQL = '.qs-lens[data-for="sql"], [data-qs="run"]'
LH_SQL_SAVE = LH_SQL + ', #pane .page-head .actions .pop > summary'


@dataclass
class Step:
    id: str
    title: str
    body: str                                    # HTML; {lh}, {ws}, {pid}, state keys are filled in
    where: str | Callable[[Ctx], str] = ""       # page to open ("Go there"); {placeholders} allowed
    highlight: str = ""                          # CSS selector(s) on that page
    # code/SQL to copy, shown with a Copy button; or several [(label, text)], one Copy button each
    # (parts that go into different fields must not share one: pasting all of it breaks the field)
    snippet: str | list | Callable[[Ctx], str | list] = ""
    snippet_label: str = ""
    check: Callable[[Ctx], Awaitable[Result]] | None = None
    do: Callable[[Ctx], Awaitable[str]] | None = None
    tools: tuple = ()                            # which parts of the platform the step uses
    fabric: str = ""                             # what this is called/done in Fabric


@dataclass
class Tour:
    slug: str
    title: str
    summary: str
    fabric_url: str
    minutes: int
    tools: list
    lakehouses: dict                             # var -> base name (suffixed per run)
    steps: list
    intro: str = ""
    outro: str = ""
    realtime: bool = False
    level: str = "Core"
    order: int = 0
    extra_vars: Callable[[str], dict] | None = None   # per-run vars from the suffix
    mcp: dict = field(default_factory=dict)      # step id -> (ctx -> [(tool, {args})]): the step over MCP


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def all_tours() -> list[Tour]:
    from . import apps, datascience, fraud, lakehouse, medallion, realtime, semanticmodel, warehouse
    tours = [m.TOUR for m in (lakehouse, medallion, warehouse, realtime, datascience, fraud, semanticmodel, apps)]
    return sorted(tours, key=lambda t: t.order)


def tour(slug: str) -> Tour:
    for t in all_tours():
        if t.slug == slug:
            return t
    raise ApiError("No such tour.")


def _row(r: dict) -> dict:
    r = dict(r)
    for k, d in (("vars", "{}"), ("state", "{}"), ("done", "[]")):
        r[k] = json.loads(r[k] or d)
    return r


def runs_for(sub: str) -> list[dict]:
    return [_row(r) for r in db.q("select * from tour_runs where sub=? order by updated desc", sub)]


def get_run(rid: int, sub: str) -> dict:
    rows = db.q("select * from tour_runs where id=? and sub=?", rid, sub)
    if not rows:
        raise ApiError("No such tour run.")
    return _row(rows[0])


def active_run(sub: str) -> dict | None:
    rows = db.q("select * from tour_runs where sub=? and status='active' order by updated desc limit 1", sub)
    return _row(rows[0]) if rows else None


def set_step(run: dict, step: int):
    db.x("update tour_runs set step=?, updated=? where id=?", step, time.time(), run["id"])
    run["step"] = step


def mark_done(run: dict, step_id: str, done: bool = True):
    s = set(run["done"])
    (s.add if done else s.discard)(step_id)
    run["done"] = sorted(s)
    db.x("update tour_runs set done=?, updated=? where id=?", json.dumps(run["done"]), time.time(), run["id"])


def set_status(run: dict, status: str):
    db.x("update tour_runs set status=?, updated=? where id=?", status, time.time(), run["id"])
    run["status"] = status


def set_panel(run: dict, panel: str):
    db.x("update tour_runs set panel=?, updated=? where id=?", panel, time.time(), run["id"])
    run["panel"] = panel


def forget_workspace(pid: str):
    db.x("update tour_runs set status='removed' where pid=?", pid)


async def start(user, slug: str) -> dict:
    """A fresh workspace for the tour (named after it), with pipelines and real-time enabled."""
    from .. import pipelines as pl, realtime as rt, services as svc
    t = tour(slug)
    taken = {w["project-name"] for w in await svc.workspaces(user)}
    name, n = f"{t.title} (tour)", 2
    while name in taken:
        name, n = f"{t.title} (tour {n})", n + 1
    pid = await svc.create_workspace(user, name)
    try:
        await pl.enable(user, pid, name)
    except ApiError as e:
        print(f"studio: tour {slug}: enabling pipelines for {pid} failed: {e}", flush=True)
    if t.realtime:
        try:
            await rt.enable(pid, pl.identity(pid))
        except Exception as e:
            print(f"studio: tour {slug}: enabling real-time for {pid} failed: {e!r}", flush=True)
    suffix = pid.replace("-", "")[-6:]
    vars_ = {k: f"{base}_{suffix}" for k, base in t.lakehouses.items()}
    vars_["suffix"] = suffix
    if t.extra_vars:
        vars_.update(t.extra_vars(suffix))
    now = time.time()
    db.x("insert into tour_runs (sub, slug, pid, ws_name, vars, state, step, done, status, panel, started, updated) "
         "values (?,?,?,?,?,'{}',0,'[]','active','open',?,?)", user.sub, slug, pid, name, json.dumps(vars_), now, now)
    for r in db.q("select id from tour_runs where sub=? and status='active' and pid<>?", user.sub, pid):
        db.x("update tour_runs set status='paused' where id=?", r["id"])
    return active_run(user.sub)


def resume(run: dict, sub: str):
    db.x("update tour_runs set status='paused' where sub=? and status='active' and id<>?", sub, run["id"])
    set_status(run, "active")
    set_panel(run, "open")


def where(ctx: Ctx, step: Step) -> str:
    w = step.where(ctx) if callable(step.where) else step.where
    return ctx.fmt(w) if w else ""


def snippets(ctx: Ctx, step: Step) -> list[tuple[str, str]]:
    """[(label, text)] to show, each with its own Copy button."""
    s = step.snippet(ctx) if callable(step.snippet) else step.snippet
    fmt = (lambda x: x) if callable(step.snippet) else ctx.fmt
    if not s:
        return []
    if isinstance(s, str):
        return [(step.snippet_label or "Copy", fmt(s))]
    return [(label, fmt(text)) for label, text in s if text]


def snippet(ctx: Ctx, step: Step) -> str:
    return "\n\n".join(text for _, text in snippets(ctx, step))


def call(tool: str, **args) -> tuple[str, dict]:
    """One MCP tool call, as an agent would make it (tools/call name + arguments)."""
    return tool, args


def mcp_calls(ctx: Ctx, t: Tour, step: Step) -> list[dict]:
    """The step as MCP tool calls: [{"tool", "args", "json"}] (empty when the step has none)."""
    fn = t.mcp.get(step.id)
    if not fn:
        return []
    return [{"tool": tool, "args": args, "json": json.dumps(args, indent=2, ensure_ascii=False)} for tool, args in fn(ctx)]


def mcp_text(calls: list[dict]) -> str:
    """The calls as one copyable block: `tool {json}` per call."""
    return "\n\n".join(f"{c['tool']} {c['json']}" for c in calls)


# The written guides' MCP pages (docs/tutorials/mcp/*.md, each linked from its guide) and the poldrix
# skill (skills/poldrix/tutorials.md) carry the same calls, generated from here by
# scripts/tour_mcp_docs.py with each guide's example names; a unit test keeps them in step.
DOCS = {"lakehouse": ("lakehouse.md", "Lakehouse tutorial"), "medallion": ("medallion.md", "Medallion tutorial"),
        "warehouse": ("data-warehouse.md", "Data Warehouse tutorial"),
        "realtime": ("real-time.md", "Real-Time Intelligence tutorial"),
        "datascience": ("data-science.md", "Data Science tutorial"),
        "fraud": ("fraud-detection.md", "Fraud detection tutorial"),
        "semanticmodel": ("semantic-model.md", "Semantic model tutorial"),
        "apps": ("data-apps.md", "Data apps tutorial")}
DOC_START, DOC_END = "<!-- mcp-steps:start -->", "<!-- mcp-steps:end -->"


def _doc_ctx(t: Tour) -> tuple[Ctx, dict]:
    ws = DOCS[t.slug][1]
    vars_ = {k: base for k, base in t.lakehouses.items()}
    vars_.update({k: "<your-ntfy-topic>" for k in (t.extra_vars("x") if t.extra_vars else {})})
    return Ctx(user=None, run={"id": 0, "pid": "", "ws_name": ws, "vars": vars_, "state": {}}), vars_


def _tool_label(calls: list[dict], code=lambda x: f"<code>{x}</code>") -> str:
    names = []
    for c in calls:
        if names and names[-1][0] == c["tool"]:
            names[-1][1] += 1
        else:
            names.append([c["tool"], 1])
    return " → ".join(code(tool) + (f" ×{k}" if k > 1 else "") for tool, k in names)


SKILL_FILE = "skills/poldrix/tutorials.md"
CC_BY = "https://creativecommons.org/licenses/by/4.0/"
OWN_TOURS = {"apps"}                             # Poldrix's own tutorials: nothing of Microsoft's to credit
MIT_NOTICE = [
    "Permission is hereby granted, free of charge, to any person obtaining a copy of this software and associated",
    "documentation files (the \"Software\"), to deal in the Software without restriction, including without limitation the",
    "rights to use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the Software, and to permit",
    "persons to whom the Software is furnished to do so, subject to the following conditions:", "",
    "The above copyright notice and this permission notice shall be included in all copies or substantial portions of the",
    "Software.", "",
    "THE SOFTWARE IS PROVIDED \"AS IS\", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE",
    "WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR",
    "COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR",
    "OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE."]


def credit_markdown(t: Tour) -> str:
    """Where a tour's tutorial comes from and under which licence, for the generated pages (docs/tutorials/mcp/ and the
    skill's tutorials.md, which travels without THIRD-PARTY.md). Microsoft Learn's text is CC BY 4.0, the code MIT.
    Empty for Poldrix's own tours."""
    if t.slug in OWN_TOURS:
        return ""
    if "microsoftlearning.github.io" in t.fabric_url:
        return (f"> Adapted from Microsoft's training lab <{t.fabric_url}> ([MicrosoftLearning/mslearn-fabric]"
                "(https://github.com/MicrosoftLearning/mslearn-fabric), Copyright (c) 2023 Microsoft, MIT License), "
                "changed for Poldrix.")
    return (f"> Adapted from Microsoft's tutorial <{t.fabric_url}>: Microsoft Learn text © Microsoft, "
            f"[CC BY 4.0]({CC_BY}); code from it and from [microsoft/fabric-samples]"
            "(https://github.com/microsoft/fabric-samples) © Microsoft Corporation, MIT License. Changed for Poldrix.")


def credit_text(t: Tour) -> str:
    """credit_markdown as one plain line, for Studio's own tour pages (the tours show the adapted text too)."""
    if t.slug in OWN_TOURS:
        return "Poldrix's own tutorial."
    if "microsoftlearning.github.io" in t.fabric_url:
        return "Adapted from Microsoft's training lab (MicrosoftLearning/mslearn-fabric, Copyright (c) 2023 Microsoft, MIT License), changed for Poldrix."
    return ("Adapted from Microsoft's tutorial: Microsoft Learn text © Microsoft, CC BY 4.0; code from it and from "
            "microsoft/fabric-samples © Microsoft Corporation, MIT License. Changed for Poldrix.")


def skill_markdown() -> str:
    """skills/poldrix/tutorials.md: every tour's steps as MCP calls, for an agent to replay."""
    out = ["# Fabric tutorials on Poldrix: every step as MCP calls", "",
           "<!-- generated by scripts/tour_mcp_docs.py from studio/app/tours/ — edit the tour, then rerun -->", "",
           "> Seven of these follow Microsoft's own tutorials for Microsoft Fabric (Microsoft Learn text © Microsoft,",
           f"> [CC BY 4.0]({CC_BY})) and one Microsoft training lab, each linked in its section. The notebook code and",
           "> SQL in the calls come from them, from [microsoft/fabric-samples](https://github.com/microsoft/fabric-samples)",
           "> and from [MicrosoftLearning/mslearn-fabric](https://github.com/MicrosoftLearning/mslearn-fabric) (Copyright (c)",
           "> Microsoft Corporation; MIT License, below), changed for Poldrix. The Data apps tour is Poldrix's own.",
           "> Microsoft Fabric and other Microsoft product names are trademarks of the Microsoft group of companies;",
           "> Poldrix is not affiliated with Microsoft.", "",
           "The seven Fabric tutorials and the Data apps tour of Studio's guided tours, each step as the exact tool calls",
           "(tool name, then its JSON arguments) — the same calls the tours' **Show the MCP calls** and **Do this step for me** make.",
           "Example names: put the person's workspace and lakehouse names in (lakehouse names are global, so a",
           "taken one needs a suffix). `<…>` is a value from an earlier call's result. Long-running calls",
           "(`run_pipeline`, `run_notebook`) return a run id: repeat `get_run(wait_seconds=50)` until `done`.", ""]
    out += [f"- [{t.title}](#{re.sub(r'[^a-z0-9 -]', '', t.title.lower()).replace(' ', '-')}) — {t.summary}" for t in all_tours()]
    for t in all_tours():
        ctx, vars_ = _doc_ctx(t)
        out += ["", f"## {t.title}", "",
                f"Workspace “{ctx.ws}”, lakehouse " + ", ".join(f"`{v}`" for k, v in vars_.items() if k in t.lakehouses)
                + f". Fabric: {t.fabric_url} · guide: `docs/tutorials/{DOCS[t.slug][0]}` in the Poldrix repo.", ""]
        for n, step in enumerate(t.steps, 1):
            calls = mcp_calls(ctx, t, step)
            if calls:
                out += [f"### {n}. {step.title} — {_tool_label(calls, lambda x: f'`{x}`')}", "",
                        "```text", mcp_text(calls), "```", ""]
    out += ["## Licence of the adapted code", "",
            "The code from microsoft/fabric-samples (Copyright (c) Microsoft Corporation) and from",
            "MicrosoftLearning/mslearn-fabric (Copyright (c) 2023 Microsoft) is used under the MIT License:", ""]
    out += ["> " + line if line else ">" for line in MIT_NOTICE]
    return "\n".join(out).rstrip("\n") + "\n"


def doc_markdown(t: Tour) -> str:
    """A tutorial's "Every step over MCP" section (docs/tutorials/mcp/<guide>.md): per step, its calls in a collapsible
    block."""
    ctx, vars_ = _doc_ctx(t)
    ws = ctx.ws
    out = [DOC_START,
           "<!-- generated by scripts/tour_mcp_docs.py from studio/app/tours/ — edit the tour, then rerun -->",
           "## Every step over MCP", "",
           f"The calls an agent makes for each step of the guided tour, as the tour's **Show the MCP calls** shows "
           f"them (workspace “{ws}”, lakehouse " + ", ".join(f"`{v}`" for k, v in vars_.items() if k in t.lakehouses)
           + "). Each block is the tool's name and its JSON arguments; `<…>` comes from an earlier call's result.", ""]
    for n, step in enumerate(t.steps, 1):
        calls = mcp_calls(ctx, t, step)
        if not calls:
            continue
        label = _tool_label(calls)
        out += [f"<details><summary><b>{n}. {step.title}</b> — {label}</summary>", "", "```text", mcp_text(calls), "```", "",
                "</details>", ""]
    out.append(DOC_END)
    return "\n".join(out)


def doc_with_mcp(text: str, t: Tour) -> str:
    """The page with its generated section put in (replaced, or added at the end; scripts/tour_mcp_docs.py)."""
    block = doc_markdown(t)
    if DOC_START in text and DOC_END in text:
        a, rest = text.split(DOC_START, 1)
        return a + block + rest.split(DOC_END, 1)[1]
    marker = "\n## Check it"
    if marker in text:
        a, b = text.split(marker, 1)
        return a.rstrip("\n") + "\n\n" + block + "\n" + marker + b
    return text.rstrip("\n") + "\n\n" + block + "\n"


def workspace_calls(ctx: Ctx) -> list[tuple[str, dict]]:
    """What starting a tour did: the workspace and its identity (pipelines run as it; real-time too)."""
    return [call("create_workspace", name=ctx.ws), call("enable_workspace_identity", workspace=ctx.ws)]


def nb_cells(pairs: list[tuple[str, str]]) -> list[dict]:
    return [{"type": {"md": "markdown", "sql": "sql"}.get(k, "code"), "source": s} for k, s in pairs]


def chart_calls(ctx: Ctx, title: str, lh: str, charts: list[tuple]) -> list[tuple[str, dict]]:
    """create_report + add_chart per chart (the same list add_charts takes)."""
    return [call("create_report", workspace=ctx.ws, title=title)] + [
        call("add_chart", workspace=ctx.ws, report=title, lakehouse=lh, schema=schema, table=table, name=name,
             viz_type=viz, params=params) for name, schema, table, viz, params in charts]


def run_calls(ctx: Ctx, pipeline: str) -> list[tuple[str, dict]]:
    """Start a pipeline and follow it (get_run waits up to 50 s per call; repeat until it's done)."""
    return [call("run_pipeline", workspace=ctx.ws, pipeline=pipeline),
            call("get_run", workspace=ctx.ws, pipeline=pipeline, run_id="<run_id from run_pipeline>", wait_seconds=50)]


async def check(ctx: Ctx, step: Step) -> Result:
    """Run the step's check as the person; never raises (a check that can't tell says so)."""
    from .. import mcp_server
    if step.check is None:
        return True, ""
    try:
        with mcp_server.acting_as(ctx.user):
            ok, detail = await step.check(ctx)
    except Exception as e:
        ok, detail = False, _readable(e)
    if ok:
        mark_done(ctx.run, step.id)
    return ok, detail


async def do(ctx: Ctx, step: Step) -> str:
    from .. import mcp_server
    if step.do is None:
        raise ApiError("This step is yours to do: follow the steps in the panel.")
    with mcp_server.acting_as(ctx.user):
        return await step.do(ctx)


_TAG = re.compile(r"&lt;(/?)(b|i|em|strong|code|kbd|small|br)&gt;")
_Q = r"(?:&quot;|&#34;)"
_LINK = re.compile(r"&lt;a href=" + _Q + r"((?:/(?![/\\])|https://)(?:[^\s&\"<>\\]|&amp;)*)" + _Q
                   + r"((?: target=" + _Q + r"_blank" + _Q + r")?)(?: rel=" + _Q + r"noopener" + _Q + r")?&gt;")


def safe_html(text) -> str:
    """Tour text and check results as HTML: everything escaped, then only plain formatting tags
    and links (relative, or https) put back. Results quote names people chose (pipelines,
    runs, errors), so they must never be rendered raw."""
    from markupsafe import Markup, escape
    out = str(escape(str(text or "")))
    out = _TAG.sub(r"<\1\2>", out)
    out = _LINK.sub(lambda m: f'<a href="{m[1]}"' + (' target="_blank" rel="noopener"' if m[2] else "") + ">", out)
    return Markup(out.replace("&lt;/a&gt;", "</a>"))


def _readable(e: Exception) -> str:
    from .. import reports as rpt
    if isinstance(e, rpt.OAuth2Needed):
        return f'Reports need your OK once: <a href="{e.url}" target="_blank">authorize the lakehouses</a>, then check again.'
    msg = str(e) or e.__class__.__name__
    return msg if len(msg) < 400 else msg[:400] + "…"


# ── helpers the tours share ─────────────────────────────────────────────
async def items(ctx: Ctx, kind: str | None = None) -> list[dict]:
    from .. import mcp_server as m
    its = (await m.get_workspace(ctx.pid))["items"]
    return [i for i in its if kind is None or i["type"] == kind]


async def has_item(ctx: Ctx, kind: str, name: str | None = None) -> bool:
    return any(name is None or i["name"] == name for i in await items(ctx, kind))


async def table_rows(lh: str, table: str) -> int | None:
    """Rows in lakehouse.schema.table, None when it doesn't exist (or can't be read)."""
    from .. import mcp_server as m
    try:
        return (await m.run_sql(f"SELECT count(*) FROM {table}", lakehouse=lh))["rows"][0][0]
    except Exception:
        return None


async def files_in(lh: str, path: str) -> list[dict]:
    from .. import mcp_server as m
    try:
        return (await m.list_files(lh, path))["entries"]
    except Exception:
        return []


async def notebook_exists(ctx: Ctx, name: str) -> bool:
    from .. import nbstore
    n = name if name.endswith(".ipynb") else name + ".ipynb"
    return any(f["name"] == n for f in await nbstore.list_files(ctx.pid))


async def notebook_has(ctx: Ctx, name: str, *said: str) -> bool:
    """Whether the notebook's code has each of these (one made by hand is empty until its code is pasted and saved)."""
    from .. import nbstore
    n = name if name.endswith(".ipynb") else name + ".ipynb"
    raw = json.loads((await nbstore.read(ctx.pid, n))[0])
    code = "\n".join("".join(c.get("source") or "") for c in raw.get("cells", [])).lower()
    return all(s.lower() in code for s in said)


async def write_notebook(ctx: Ctx, name: str, pairs: list[tuple[str, str]], lh: str) -> str:
    from .. import mcp_server as m
    r = await m.write_notebook(ctx.pid, name, nb_cells(pairs), lakehouse=lh)
    return r["notebook"]


async def run_notebook_bg(ctx: Ctx, key: str, notebook: str) -> str:
    """Start a notebook run (headless, as the workspace identity); the check follows it."""
    from .. import mcp_server as m
    r = await m.run_notebook(ctx.pid, notebook, wait_seconds=0)
    ctx.state[key] = {"pipeline": r["pipeline_id"], "run": r["run_id"]}
    ctx.save()
    return f"Started a run of {notebook}: the check below follows it (a few minutes)."


NETWORK = re.compile(r"ConnectionError|ConnectTimeout|ReadTimeout|Network is unreachable|Name or service not known|name resolution|"
                     r"Connection (?:reset|refused|aborted)|\b50[234] Server Error", re.I)


def why_failed(run_id: str) -> str:
    """Why a run failed, for the panel (safe_html escapes it): what it recorded (a step, its error, the cell), and what to try when it was the
    network. "" when it recorded nothing."""
    from .. import runs
    text = ((runs.get(run_id) or {}).get("error") or "").strip()
    lines = [ln for ln in text.splitlines() if ln.strip()]
    if len(lines) > 1 and lines[0].startswith("failed: "):        # ("failed: step1", then each step's own line)
        lines = lines[1:]
    if not lines:
        return ""
    said = lines[0] if len(lines[0]) <= 400 else lines[0][:399] + "…"
    return f"<br><small>{said}</small>" + (
        "<br>That is a connection that failed, not your work: do this step again." if NETWORK.search(text) else "")


async def run_state(ctx: Ctx, key: str) -> tuple[str | None, str]:
    """(status, short text) of a run started by the tour, or (None, '') if there's none."""
    from .. import pipelines as pl
    r = ctx.state.get(key)
    if not r:
        return None, ""
    st = await pl.run_status(r["run"])
    url = f"/w/{ctx.pid}/pipelines/{r['pipeline']}/runs/{r['run']}"
    if st in ("FAILURE", "CANCELED"):                  # nothing to wait for any more
        if ctx.state.get("polling"):
            ctx.state["polling"] = []
            ctx.save()
        return st, f'<a href="{url}">the run</a> ' + ("failed" + (why_failed(r["run"]) or ": open it to see the failing cell") if st == "FAILURE" else "was canceled")
    return st, f'<a href="{url}">the run</a> is {(st or "starting").lower()}'


async def pipeline_by_name(ctx: Ctx, name: str) -> dict | None:
    from .. import pipelines as pl
    return next((p for p in pl.list_for(ctx.pid) if p["name"] == name), None)


async def last_run_ok(pipeline_id: int, ctx: Ctx | None = None) -> tuple[bool, str]:
    """Whether the pipeline's last run went well, with a link to it (given ctx). One that failed or was stopped ends the
    panel's polling: there is nothing to wait for any more."""
    from .. import pipelines as pl
    runs = await pl.runs(pipeline_id, limit=5)
    if not runs:
        return False, "not run yet"
    st = (runs[0].get("status") or "").upper()
    if ctx is None:
        return st == "SUCCESS", f"last run: {st.lower() or 'starting'}"
    if st in ("FAILURE", "CANCELED") and ctx.state.get("polling"):
        ctx.state["polling"] = []
        ctx.save()
    link = f'<a href="/w/{ctx.pid}/pipelines/{pipeline_id}/runs/{runs[0]["id"]}">last run</a>: {st.lower() or "starting"}'
    return st == "SUCCESS", link + ((why_failed(runs[0]["id"]) or " (open it to see the step that failed)") if st == "FAILURE" else "")


def in_order(steps: list[dict], picks: list) -> bool:
    """Whether a pipeline has a step for each pick (step -> bool), each running after the one before it, directly or through
    other steps. More steps than those are fine."""
    from .. import pipelines as pl
    names = {pl.step_name(s, i): i for i, s in enumerate(steps, start=1)}
    before: dict[int, set] = {}
    for i, s in enumerate(steps, start=1):
        up = {names[d["step"]] for d in pl.deps(s, i, steps) if d["step"] in names}
        before[i] = up | {x for u in up for x in before.get(u, ())}
    ends: set | None = None                                    # the steps that can be the last pick so far
    for pick in picks:
        ends = {i for i, s in enumerate(steps, start=1) if pick(s) and (ends is None or ends & before[i])}
        if not ends:
            return False
    return True


async def report_by_title(ctx: Ctx, title: str) -> dict | None:
    from .. import mcp_server as m
    for r in (await m.list_reports(ctx.pid))["reports"]:
        if r["title"] == title:
            return r
    return None


async def ensure_report(ctx: Ctx, title: str) -> int:
    from .. import mcp_server as m
    r = await report_by_title(ctx, title)
    if r:
        return r["report_id"]
    return (await m.create_report(ctx.pid, title))["report_id"]


def metric(col, label, agg="SUM"):
    return {"expressionType": "SIMPLE", "column": {"column_name": col}, "aggregate": agg, "label": label}


async def add_charts(ctx: Ctx, title: str, lh: str, charts: list[tuple]) -> str:
    """charts: (name, schema, table, viz_type, params); skips charts the report already has."""
    from .. import mcp_server as m
    rid = await ensure_report(ctx, title)
    have = {c.get("slice_name") or c.get("name") for c in ((await report_by_title(ctx, title)) or {}).get("charts", [])}
    added = []
    for name, schema, table, viz, params in charts:
        if name in have:
            continue
        r = await m.add_chart(ctx.pid, rid, lh, schema, table, name, viz, params)
        if r["check"].get("error"):
            raise ApiError(f"chart {name!r}: {r['check']['error']}")
        added.append(name)
    ctx.state["report_id"] = rid
    ctx.save()
    return f"Report “{title}” has {len(have) + len(added)} chart(s)" + (f" (added {', '.join(added)})." if added else ".")


async def report_has_charts(ctx: Ctx, title: str, n: int = 1) -> Result:
    r = await report_by_title(ctx, title)
    if not r:
        return False, f"no report called “{title}” yet"
    ctx.state["report_id"] = r["report_id"]
    ctx.save()
    k = len(r["charts"])
    return k >= n, f"“{title}” has {k} chart(s)" + ("" if k >= n else f" — add {n - k} more")
