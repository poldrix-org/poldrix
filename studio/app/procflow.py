"""Control flow in stored procedures (Fabric warehouse T-SQL: IF, WHILE, variables), run by Studio statement by statement
on the SQL endpoint, as whoever runs the procedure.

    DECLARE @n = (SELECT count(*) FROM sales.orders WHERE day = current_date);
    IF @n = 0 THEN
        INSERT INTO ops.alerts VALUES ('no orders today', current_timestamp);
    ELSE
        INSERT INTO ops.daily SELECT current_date, @n;
    END IF;
    SET @i = 0;
    WHILE @i < 3 DO
        INSERT INTO ops.ticks VALUES (@i);
        SET @i = @i + 1;
    END WHILE;

Also T-SQL's  IF … BEGIN … END [ELSE BEGIN … END]  and  WHILE … BEGIN … END,  ELSEIF,  BREAK,  CONTINUE,  RETURN.
Conditions and values are SQL expressions Trino evaluates (SELECT <expr>); a variable goes into later statements as a
literal of its value, never as SQL text. Limits: 10,000 statements a run, 1,000 rounds of a loop.
"""
import datetime as dt
import re
from decimal import Decimal

from .services import ApiError

MAX_STATEMENTS, MAX_ROUNDS = 10_000, 1_000
VAR = re.compile(r"@([A-Za-z_]\w{0,62})")
FLOW = re.compile(r"^\s*(IF\b|ELSE\b|ELSEIF\b|END\s+IF\b|END\s+WHILE\b|END\s*$|WHILE\b|DECLARE\s+@|SET\s+@|BREAK\s*$|CONTINUE\s*$|RETURN\s*$|BEGIN\s*$)", re.I)


def has_flow(statements: list[str]) -> bool:
    return any(FLOW.match(s or "") for s in statements)


def _outside(text: str):
    """(index, char, depth) of the text's characters outside quotes and comments, with the parenthesis depth."""
    i, depth, n = 0, 0, len(text)
    while i < n:
        ch = text[i]
        if ch in "'\"":
            j = i + 1
            while j < n and not (text[j] == ch and text[j + 1:j + 2] != ch):
                j += 2 if text[j] == ch else 1
            i = j + 1
            continue
        if text.startswith("--", i):
            j = text.find("\n", i)
            i = n if j < 0 else j
            continue
        if text.startswith("/*", i):
            j = text.find("*/", i + 2)
            i = n if j < 0 else j + 2
            continue
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        yield i, ch, depth
        i += 1


def _split_at(text: str, words: tuple[str, ...]) -> tuple[str, str, str] | None:
    """text = <before> <word> <after>, the first of words at depth 0 outside quotes; None when there's none."""
    pat = re.compile(r"\b(" + "|".join(words) + r")\b", re.I)
    spots = {i for i, _, d in _outside(text) if d == 0}
    for m in pat.finditer(text):
        if m.start() in spots and (m.start() == 0 or not (text[m.start() - 1].isalnum() or text[m.start() - 1] == "_")):
            return text[:m.start()], m[1].upper(), text[m.end():]
    return None


def tokens(statements: list[str]) -> list[tuple]:
    """The statements (split at ;) as control tokens and plain SQL."""
    out: list[tuple] = []
    for s in statements:
        rest = (s or "").strip()
        while rest:
            m = re.match(r"^(ELSE\s+IF|ELSEIF|IF|WHILE)\b\s*(.*)$", rest, re.I | re.S)
            if m:
                kind = {"IF": "if", "WHILE": "while"}.get(m[1].upper(), "elif")
                cut = _split_at(m[2], ("THEN", "BEGIN") if kind != "while" else ("DO", "BEGIN"))
                if cut is None:
                    raise ApiError(f"{m[1].upper()} needs {'THEN' if kind != 'while' else 'DO'} (or BEGIN) after its condition.")
                out.append((kind, cut[0].strip(), "begin" if cut[1] == "BEGIN" else "then"))
                rest = cut[2].strip()
                continue
            m = re.match(r"^ELSE\b(\s+BEGIN\b)?\s*(.*)$", rest, re.I | re.S)
            if m:
                out.append(("else", "begin" if m[1] else "then"))
                rest = m[2].strip()
                continue
            m = re.match(r"^END(\s+IF|\s+WHILE)?\b\s*(.*)$", rest, re.I | re.S)
            if m:
                out.append(("end",))
                rest = m[2].strip()
                continue
            m = re.match(r"^BEGIN\s*$", rest, re.I)
            if m:
                rest = ""
                continue
            m = re.match(r"^(DECLARE|SET)\s+@([A-Za-z_]\w{0,62})(?:\s+[A-Za-z]+(?:\([\d, ]+\))?)?\s*(?:=\s*(.*))?$", rest, re.I | re.S)
            if m:
                out.append(("set", m[2], (m[3] or "NULL").strip()))
                rest = ""
                continue
            m = re.match(r"^(BREAK|CONTINUE|RETURN)\s*$", rest, re.I)
            if m:
                out.append((m[1].lower(),))
                rest = ""
                continue
            # plain SQL, up to a block end that follows it on the same piece (… END ELSE …)
            cut = _split_at(rest, ("END", "ELSE"))
            if cut and cut[0].strip() and re.match(r"^\s*(END(\s+IF|\s+WHILE)?|ELSE)\b", cut[1] + cut[2], re.I) and not re.match(r"(?is).*\bCASE\b", cut[0]):
                out.append(("sql", cut[0].strip()))
                rest = (cut[1] + cut[2]).strip()
                continue
            out.append(("sql", rest))
            rest = ""
    return out


def tree(toks: list[tuple]) -> list:
    """Tokens as nested blocks: ("if", [(cond, block), ...], else_block), ("while", cond, block), and the rest as they are."""
    pos = 0

    def block(stops: tuple[str, ...]) -> tuple[list, str]:
        nonlocal pos
        out = []
        while pos < len(toks):
            t = toks[pos]
            if t[0] in stops:
                return out, t[0]
            pos += 1
            if t[0] == "if":
                # IF c THEN … [ELSEIF c THEN …] [ELSE …] END IF, or T-SQL's IF c BEGIN … END [ELSE IF c BEGIN … END] [ELSE BEGIN … END]:
                # a BEGIN block's END closes that arm only, so an ELSE right after it goes on with the same IF
                arms, other, style = [], [], t[2]
                body, end = block(("elif", "else", "end"))
                arms.append((t[1], body))
                while True:
                    if end == "end" and style == "begin":
                        pos += 1
                        nxt = toks[pos][0] if pos < len(toks) else ""
                        if nxt in ("elif", "else"):
                            end = nxt
                            continue
                        break
                    if end == "end":
                        pos += 1
                        break
                    if end == "elif":
                        cond, style = toks[pos][1], toks[pos][2]
                        pos += 1
                        body, end = block(("elif", "else", "end"))
                        arms.append((cond, body))
                        continue
                    if end == "else":
                        pos += 1
                        other, end = block(("end",))
                        if end != "end":
                            raise ApiError("An IF has no END IF.")
                        pos += 1
                        break
                    raise ApiError("An IF has no END IF.")
                out.append(("if", arms, other))
            elif t[0] == "while":
                body, end = block(("end",))
                if end != "end":
                    raise ApiError("A WHILE has no END WHILE.")
                pos += 1
                out.append(("while", t[1], body))
            elif t[0] in ("elif", "else", "end"):
                raise ApiError(f"{t[0].upper()} without an IF or WHILE before it.")
            else:
                out.append(t)
        return out, ""
    body, end = block(())
    return body


def literal(v) -> str:
    """A value as a SQL literal. Numbers in parentheses: bound next to an operator, a negative one would otherwise start a
    -- comment (10-@n with @n = -1: "10--1", the rest of the line gone)."""
    import math
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return "TRUE" if v else "FALSE"
    if isinstance(v, (int, float, Decimal)):
        if isinstance(v, float) and not math.isfinite(v) or isinstance(v, Decimal) and not v.is_finite():
            raise ApiError(f"A variable holds {v}: not a number SQL can take.")
        return f"({v})"
    if isinstance(v, dt.datetime):
        return f"TIMESTAMP '{v.isoformat(sep=' ')}'"
    if isinstance(v, dt.date):
        return f"DATE '{v.isoformat()}'"
    if isinstance(v, dt.time):
        return f"TIME '{v.isoformat()}'"
    if isinstance(v, (bytes, bytearray)):
        return "X'" + bytes(v).hex() + "'"
    if not isinstance(v, str):
        raise ApiError(f"A variable holds a {type(v).__name__} (a row, list or map): use a single value.")
    return "'" + v.replace("'", "''") + "'"


def bind(sql: str, values: dict) -> str:
    """The statement with each @variable (outside quotes) as a literal of its value."""
    spots = {i for i, _, _ in _outside(sql)}
    out, last = [], 0
    for m in VAR.finditer(sql):
        if m.start() not in spots:
            continue
        if m[1] not in values:
            raise ApiError(f"@{m[1]} isn't declared (DECLARE @{m[1]} = … first).")
        out += [sql[last:m.start()], literal(values[m[1]])]
        last = m.end()
    return "".join(out) + sql[last:]


class _Stop(Exception):
    def __init__(self, kind):
        self.kind = kind


async def run(statements: list[str], execute) -> tuple:
    """Run a procedure with control flow. execute(sql) -> (cols, rows). The last result is the procedure's."""
    prog = tree(tokens(statements))
    values: dict = {}
    state = {"n": 0, "last": ([], [])}

    async def scalar(expr: str):
        cols, rows = await execute(f"SELECT {bind(expr, values)}")
        return rows[0][0] if rows and rows[0] else None

    async def truth(cond: str) -> bool:
        return bool(await scalar(f"CASE WHEN {cond} THEN TRUE ELSE FALSE END"))

    async def go(block):
        for node in block:
            state["n"] += 1
            if state["n"] > MAX_STATEMENTS:
                raise ApiError(f"More than {MAX_STATEMENTS:,} statements in one run: a loop that doesn't end?")
            kind = node[0]
            if kind == "sql":
                state["last"] = await execute(bind(node[1], values))
            elif kind == "set":
                values[node[1]] = await scalar(node[2])
            elif kind == "if":
                for cond, body in node[1]:
                    if await truth(cond):
                        await go(body)
                        break
                else:
                    await go(node[2])
            elif kind == "while":
                rounds = 0
                while await truth(node[1]):
                    rounds += 1
                    if rounds > MAX_ROUNDS:
                        raise ApiError(f"A WHILE went round more than {MAX_ROUNDS:,} times: stopped.")
                    try:
                        await go(node[2])
                    except _Stop as s:
                        if s.kind == "break":
                            break
                        if s.kind == "return":
                            raise
                        continue                           # (continue: the next round)
            elif kind in ("break", "continue", "return"):
                raise _Stop(kind)
    try:
        await go(prog)
    except _Stop as s:
        if s.kind != "return":
            raise ApiError(f"{s.kind.upper()} outside a WHILE.") from None
    return state["last"]
