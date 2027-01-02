"""A query on a connection's database, as the process for databases runs it (dbwork.py, started by dbapart.py): only the drivers, nothing
of Studio's. What a database sends is measured value by value."""
import re

MAX_BYTES = 64 * 2**20
_CLIENT_SSL = 2048                                     # (the MySQL protocol's CLIENT_SSL capability)


class Said(Exception):
    """What went wrong, for the person."""


def held(v) -> int:
    """What a value counts for in a result's limit: a text its length; and a quarter of what Python keeps around every value (some 50
    bytes around a text, 30 for a number), so a result of very many small ones takes at most four times the limit."""
    if isinstance(v, (str, bytes, bytearray, memoryview)):
        return 12 + len(v)
    if v is None or isinstance(v, (bool, float)):
        return 8
    size, todo = 0, [v]
    while todo:
        x = todo.pop()
        if isinstance(x, dict):
            size += 50 + 25 * len(x)
            todo += x.keys()
            todo += x.values()
        elif isinstance(x, (list, tuple, set)):
            size += 16 + 2 * len(x)
            todo += x
        elif isinstance(x, (str, bytes)):
            size += 12 + len(x)
        elif x is None or isinstance(x, (bool, float)):
            size += 8
        elif type(x).__name__ in ("Range", "Multirange") or hasattr(x, "_lower"):           # (psycopg's)
            size += 8
            todo += list(x) if type(x).__name__ == "Multirange" else [x._lower, x._upper]
        else:
            size += 8 + max(0, x.__sizeof__() - 104)       # (a number of thousands of digits)
    return size


def weight(row) -> int:
    return 16 + sum(held(v) for v in row)


def cell(v):
    import datetime as dt
    import decimal
    import uuid
    if isinstance(v, (dt.datetime, dt.date, dt.time)):
        return v.isoformat()
    if isinstance(v, decimal.Decimal):
        return str(v)
    if isinstance(v, (bytes, bytearray, memoryview)):
        import base64
        return {"base64": base64.b64encode(bytes(v)).decode()}
    if isinstance(v, uuid.UUID):
        return str(v)
    return v


def capped(rows_in, max_rows: int) -> tuple[list, bool]:
    """Rows until max_rows or MAX_BYTES (roughly): (rows, truncated)."""
    rows, size = [], 0
    for r in rows_in:
        size += weight(r)
        if len(rows) >= max_rows or size > MAX_BYTES:
            return rows, True
        rows.append(r)
    return rows, False


def _batches(fetch):
    while batch := fetch(20):
        yield from batch


def mssql_error(e) -> str:
    """What SQL Server said, without the driver's noise (which drops the text of an error it has had before)."""
    args = e.args[0] if e.args and isinstance(e.args[0], tuple) else e.args
    code, text = args[:2] if len(args) > 1 else ("", str(e))
    text = text.decode(errors="replace") if isinstance(text, bytes) else str(text)
    text = " ".join(ln for ln in text.splitlines() if ln.strip() and not ln.startswith(("General SQL Server error", "TDS server connection", "Adaptive Server")) ).split("DB-Lib error")[0].strip()
    return text or {18456: "Login failed: the user or the password isn't right.", 4060: "Login failed: the database can't be opened (its name, or the user's rights).",
                    20009: "The server can't be reached (host, port, firewall)."}.get(code, f"SQL Server error {code}.")


def named(host: str, ca: str):
    """TLS with the certificate checked against the saved host name (the socket goes to the checked address)."""
    import ssl

    class _Named(ssl.SSLContext):
        def wrap_socket(self, sock, *a, server_hostname=None, **kw):
            return super().wrap_socket(sock, *a, server_hostname=host, **kw)
    ctx = _Named(ssl.PROTOCOL_TLS_CLIENT)              # (CERT_REQUIRED and check_hostname)
    ctx.load_verify_locations(ca)
    return ctx


def mysql(kw: dict, tls: dict):
    """pymysql.connect. PyMySQL 1.x goes on without TLS when the server doesn't offer it, and whoever sits in between can take that
    offer out: with the check on, such a server is refused before the login goes."""
    import pymysql
    if not tls:
        return pymysql.connect(**kw)

    class TLSRequired(pymysql.connections.Connection):
        def _request_authentication(self):
            if self.ssl and not self.server_capabilities & _CLIENT_SSL:
                raise pymysql.err.OperationalError(2026, "The server doesn't offer TLS: not connected (its login would go "
                                                         "unencrypted). For a test server: don't check the certificate.")
            return super()._request_authentication()
    return TLSRequired(**kw, **tls)


def reads(sql: str) -> bool:
    """A statement that gives rows, as far as its words tell."""
    s = re.sub(r"/\*.*?(?:\*/|\Z)|--[^\n]*|'[^']*(?:'|\Z)|\"[^\"]*(?:\"|\Z)", " x ", sql, flags=re.S)
    s = re.sub(r"^(?: x |[\s(])+", "", s).lstrip(" \t\r\n(")
    return bool(re.match(r"(?i)(select|values|table|show|explain)\b", s)) and not re.search(r"(?i)\binto\b", s) \
        or bool(re.match(r"(?i)with\b", s)) and not re.search(r"(?i)\b(insert|update|delete|merge)\b", s)


def read(c: dict) -> dict:
    """{columns, rows, truncated, rowcount}; Said when it can't."""
    sql, params, max_rows, seconds = c["sql"], c["params"], c["max_rows"], c["seconds"]
    if c["kind"] == "postgres":
        import psycopg
        try:
            d = psycopg.connect(host=c["host"], hostaddr=c["addr"], port=c["port"], dbname=c["database"], user=c["username"], password=c["password"],
                                connect_timeout=8, autocommit=True, options=f"-c statement_timeout={seconds * 1000}", **c["pg"])
        except psycopg.Error as e:
            raise Said(f"Couldn't connect: {str(e).strip().splitlines()[0][:300]}") from None
        try:
            class One(psycopg.Cursor):                      # (the protocol that takes one statement only; never as a prepared statement with a
                def _execute_send(self, query, **kw):       # name: behind a pooler that name can be another's, and an earlier write runs again)
                    super()._execute_send(query, **{**kw, "force_extended": True})
            cur = One(d)
            try:                                            # (row by row from the server: a huge result never piles up here)
                if reads(sql):
                    rows, truncated = capped(cur.stream(sql, params), max_rows)
                else:                                       # (stream() is for results only: an INSERT went through and gave an error)
                    cur.execute(sql, params, prepare=False)
                    rows, truncated = capped(cur, max_rows) if cur.description else ([], False)
            except psycopg.Error as e:
                raise Said(str(e).strip().split("\n")[0][:500]) from None
            cols = [x.name for x in cur.description] if cur.description else []
            count = len(rows)
            if not cols and cur.statusmessage:
                tail = cur.statusmessage.split()[-1]
                count = int(tail) if tail.isdigit() else count
        finally:
            d.close()                                       # (a result cut short: closing ends it at the server)
    elif c["kind"] == "mysql":
        import pymysql
        import pymysql.cursors
        try:
            d = mysql(dict(host=c["addr"] or c["host"], port=c["port"], database=c["database"], user=c["username"], password=c["password"],
                              connect_timeout=8, read_timeout=seconds + 5, write_timeout=seconds, autocommit=True,
                              cursorclass=pymysql.cursors.SSCursor), {"ssl": named(c["host"], c["ca"])} if c["ca"] else {})
        except pymysql.Error as e:
            raise Said(f"Couldn't connect: {str(e)[:300]}") from None
        try:
            cur = d.cursor()
            for limit in (f"SET SESSION max_statement_time = {seconds}", f"SET SESSION MAX_EXECUTION_TIME = {seconds * 1000}"):
                try:                                        # (MariaDB's, then MySQL's: the server stops it, not just us)
                    cur.execute(limit)
                    break
                except pymysql.Error:
                    continue
            try:
                cur.execute(sql, params)
                cols = [x[0] for x in cur.description] if cur.description else []
                rows, truncated = capped(_batches(cur.fetchmany), max_rows) if cols else ([], False)
            except pymysql.Error as e:
                raise Said(str(e)[:500]) from None
            count = cur.rowcount if not cols else len(rows)
        finally:
            d.close()                                       # (not the cursor: that would read the rest of a cut result)
    else:
        import pymssql
        try:
            d = pymssql.connect(server=c["addr"] or c["host"], port=str(c["port"]), database=c["database"], user=c["username"], password=c["password"],
                                login_timeout=8, timeout=seconds, encryption="require", autocommit=True)
        except pymssql.Error as e:
            raise Said(mssql_error(e)) from None
        try:
            cur = d.cursor()
            try:
                cur.execute(sql, params)
                cols = [x[0] for x in cur.description] if cur.description else []
                rows, truncated = capped(_batches(cur.fetchmany), max_rows) if cols else ([], False)
            except pymssql.Error as e:
                raise Said(mssql_error(e)) from None
            count = cur.rowcount if not cols else len(rows)
        finally:
            d.close()
    for i, r in enumerate(rows):
        rows[i] = [cell(v) for v in r]
    return {"columns": cols, "rows": rows, "truncated": truncated, "rowcount": count}
