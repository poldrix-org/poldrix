"""Views made with SQL run as their reader (`SECURITY INVOKER`) unless they say otherwise (backlog 31).

Trino's default is `SECURITY DEFINER`: the view runs as its maker. Through Lakekeeper that breaks, for everyone but the maker,
any such view that reads a view without an owner — a table shortcut, a semantic model's view, any INVOKER view: Trino checks
`CreateViewWithSelectFromColumns` as the maker on it, and Lakekeeper's `view-in-definer-view` check refuses a view without an
owner (whoever may change that view could otherwise read with the maker's rights). It also lets readers see what the maker
sees, past row and column security (the maker's rules, a contributor's: none).

So Studio writes `SECURITY INVOKER` into a `CREATE [OR REPLACE] VIEW` that names no security mode: every reader needs their
own access to what the view reads, row and column security hold for them. An explicit `SECURITY DEFINER` is kept.

And it makes INVOKER stick: Trino stores a DEFINER view's owner as the view property `trino.run-as-owner`, and Iceberg's REST
view replace only sets properties, never removes one, so `CREATE OR REPLACE VIEW … SECURITY INVOKER` over a DEFINER view leaves it
DEFINER. Studio drops such a view first (after checking the new query) and makes it again; if making it
fails, the old definition is put back.
"""
import logging
import re
from dataclasses import dataclass

log = logging.getLogger("studio.viewsec")

_LEAD = re.compile(r"(?:\s+|--[^\n]*(?:\n|$)|/\*.*?\*/)*", re.S)
_HEAD = re.compile(r"create\s+(or\s+replace\s+)?view\s+", re.I)
_IDENT = re.compile(r'"(?:[^"]|"")*"|[A-Za-z_][A-Za-z0-9_@$]*')


@dataclass
class ViewStatement:
    sql: str                       # the statement, with SECURITY INVOKER written in when it named no mode
    replace: bool
    name: list[str]                # as written: 1 to 3 parts, unquoted ("" -> ")
    security: str                  # INVOKER or DEFINER (after the default)
    defaulted: bool                # Studio wrote SECURITY INVOKER in
    body: str                      # the query after AS


def _ws(s: str, i: int) -> int:
    return _LEAD.match(s, i).end()


def _string(s: str, i: int) -> int | None:
    """End of the string literal at i ('…' with '' inside), or None."""
    if i >= len(s) or s[i] != "'":
        return None
    j = i + 1
    while j < len(s):
        if s[j] == "'":
            if j + 1 < len(s) and s[j + 1] == "'":
                j += 2
                continue
            return j + 1
        j += 1
    return None


def _parens(s: str, i: int) -> int | None:
    """End of the balanced ( … ) at i, skipping string literals and quoted names."""
    if i >= len(s) or s[i] != "(":
        return None
    depth, j = 0, i
    while j < len(s):
        c = s[j]
        if c == "'":
            j = _string(s, j)
            if j is None:
                return None
            continue
        if c == '"':
            m = _IDENT.match(s, j)
            if not m:
                return None
            j = m.end()
            continue
        if c == "(":
            depth += 1
        elif c == ")":
            depth -= 1
            if depth == 0:
                return j + 1
        j += 1
    return None


def _word(s: str, i: int, w: str) -> int | None:
    if s[i:i + len(w)].lower() == w and (i + len(w) == len(s) or not (s[i + len(w)].isalnum() or s[i + len(w)] == "_")):
        return i + len(w)
    return None


def parse(sql: str) -> ViewStatement | None:
    """A `CREATE [OR REPLACE] VIEW name [COMMENT '…'] [SECURITY …] [WITH (…)] AS query`, or None for anything else
    (materialized views included). Leading comments are allowed."""
    i = _ws(sql, 0)
    m = _HEAD.match(sql, i)
    if not m:
        return None
    replace = bool(m[1])
    i, name = m.end(), []
    while True:
        p = _IDENT.match(sql, i)
        if not p:
            return None
        t = p[0]
        name.append(t[1:-1].replace('""', '"') if t.startswith('"') else t.lower())
        i = _ws(sql, p.end())
        if i < len(sql) and sql[i] == "." and len(name) < 3:
            i = _ws(sql, i + 1)
            continue
        break
    if (j := _word(sql, i, "comment")) is not None:
        j = _ws(sql, j)
        j = _string(sql, j + 2 if sql[j:j + 2].lower() == "u&" else j)          # (U&'…': a text with \\ codes for its letters)
        if j is None:
            return None
        i = _ws(sql, j)
    at, security = i, None                                  # where SECURITY goes (after COMMENT, before WITH)
    if (j := _word(sql, i, "security")) is not None:
        j = _ws(sql, j)
        for mode in ("definer", "invoker"):
            if (k := _word(sql, j, mode)) is not None:
                security, i = mode.upper(), _ws(sql, k)
                break
        else:
            return None
    if (j := _word(sql, i, "with")) is not None:
        j = _parens(sql, _ws(sql, j))
        if j is None:
            return None
        i = _ws(sql, j)
    if (j := _word(sql, i, "as")) is None:
        return None
    body = sql[_ws(sql, j):]
    if security:
        return ViewStatement(sql, replace, name, security, False, body)
    out = sql[:at].rstrip() + " SECURITY INVOKER " + sql[at:]
    return ViewStatement(out, replace, name, "INVOKER", True, body)


def as_invoker(sql: str) -> str:
    """A view's DDL made to run as its reader (views applied from files: Git, deployments). Whoever applies a SECURITY DEFINER
    view becomes its owner, so somebody who wrote one into a repository could have it read with the rights of whoever brings it
    in. Anything that isn't a CREATE VIEW comes back as it was."""
    v = parse(sql)
    if not v or v.security == "INVOKER":
        return v.sql if v else sql
    head = sql[:len(sql) - len(v.body)]
    m = list(re.finditer(r"(?i)\bSECURITY\s+DEFINER\b", head))[-1]          # (the clause comes after any COMMENT '…')
    return head[:m.start()] + "SECURITY INVOKER" + head[m.end():] + v.body


def qualified(v: ViewStatement, catalog: str | None, schema: str | None) -> list[str] | None:
    """The view's catalog, schema and name, with the session's defaults; None when they're not known."""
    n = v.name
    full = n if len(n) == 3 else [catalog] + n if len(n) == 2 else [catalog, schema] + n
    return full if all(full) else None


def is_definer(show_create: str) -> bool:
    """SHOW CREATE VIEW's text: does the view run as its owner? (Trino always prints the mode.)"""
    head = show_create.split(" AS\n", 1)[0] if " AS\n" in show_create else show_create
    return bool(re.search(r"\bSECURITY\s+DEFINER\b", head, re.I))


async def replace_definer(run, v: ViewStatement, catalog: str | None, schema: str | None, q) -> str | None:
    """Before `CREATE OR REPLACE VIEW … SECURITY INVOKER`: if the view runs as its owner now, check the new query, drop the view,
    and give back its old definition (to put back if making it again fails). None: nothing to do. `run(sql)` runs as the person."""
    if not v.replace or v.security != "INVOKER":
        return None
    full = qualified(v, catalog, schema)
    if not full:
        return None
    name = q(*full)
    try:
        _, rows = await run(f"SHOW CREATE VIEW {name}")
    except Exception:                                       # noqa: BLE001 — not there, not a view, not visible: Trino decides
        return None
    old = str(rows[0][0]) if rows and rows[0] else ""
    if not old or not is_definer(old):
        return None
    await run(f"EXPLAIN (TYPE VALIDATE) {v.body}")          # the new query must work for the person before the old view goes
    await run(f"DROP VIEW {name}")
    log.info("view %s ran as its owner: dropped to make it SECURITY INVOKER", ".".join(full))
    return old


OWNER_REFUSED = re.compile(r"View owner does not have sufficient privileges: View owner '[^']*' cannot create view that selects from (\S+)")


def explain(message: str) -> str | None:
    """Trino's refusal inside a view that runs as its owner, with what to do about it."""
    m = OWNER_REFUSED.search(message or "")
    if not m:
        return None
    return (f"{message} — A view that runs as its maker (SECURITY DEFINER) read {m[1]}, which runs as its reader (a table shortcut, "
            "a semantic model's view or a SECURITY INVOKER view): only its maker can read it. Make the outer view again without "
            "SECURITY DEFINER (CREATE OR REPLACE VIEW …: Studio makes it SECURITY INVOKER, so each reader's own access counts), "
            "or make it a materialized lake view.")


def quote(*parts: str) -> str:
    return ".".join('"' + p.replace('"', '""') + '"' for p in parts)


def run_view(run, sql: str, catalog: str | None, schema: str | None, log_to=None):
    """The same for code that talks to Trino itself, without Studio (notebooks' lh.sql, pipeline SQL steps; this file is copied
    into those images): `run(sql)` runs a statement and returns its rows. A statement that isn't a CREATE VIEW runs as it is."""
    v = parse(sql)
    if not v:
        return run(sql)
    old = None
    if v.replace and v.security == "INVOKER" and (full := qualified(v, catalog, schema)):
        name = quote(*full)
        try:
            rows = run(f"SHOW CREATE VIEW {name}")
            old = str(rows[0][0]) if rows and rows[0] else ""
        except Exception:                                   # noqa: BLE001 — not there, not a view: Trino decides
            old = None
        if old and is_definer(old):
            run(f"EXPLAIN (TYPE VALIDATE) {v.body}")
            run(f"DROP VIEW {name}")
            (log_to or log.info)(f"view {'.'.join(full)} ran as its owner: made again as SECURITY INVOKER")
        else:
            old = None
    try:
        return run(v.sql)
    except Exception:
        if old:
            try:
                run(old)
            except Exception as e:                          # noqa: BLE001
                log.warning("couldn't put back view %s: %s", ".".join(v.name), e)
        raise
