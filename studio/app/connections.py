"""Connections: stored credentials for external databases (Fabric: "Manage connections").

Per workspace. Passwords are encrypted at rest (crypto.py, STUDIO_ENCRYPTION_KEY)
and never shown again. Only a pipeline run of the same workspace, running as the
workspace identity, whose steps use the connection, can fetch it (Copy / Mirror steps).

Shared connections (docs/sharing.md, "One connection, landing per team"): a workspace admin of the owning workspace
makes a database, REST, SFTP or S3 connection usable by other named workspaces (connection_shares). They name it in Copy
steps, copy jobs and mirrors as if it were theirs (their own connection of the same name wins); its secret goes to their
pipeline runs that use it, as for their own, and nowhere else: they can't see, change or share it. The owner sees who
uses it and stops it (the next run that asks for it is refused).
"""
import asyncio
import re
import time


from . import crypto, config, db
from .auth import User
from .services import ApiError, Forbidden

SCHEMA = """
create table if not exists connections (
  project_id text, name text, kind text, host text, port integer, database text, username text,
  secret text, options text, created_by text, created_at real, primary key (project_id, name));
create table if not exists connection_shares (
  owner_pid text, name text, to_pid text, shared_by text, shared_at real, primary key (owner_pid, name, to_pid));
create index if not exists connection_shares_to on connection_shares (to_pid, name);
create table if not exists connection_upgrades (name text primary key, at real, changed integer);
"""
KINDS = {"postgres": ("PostgreSQL", 5432), "mysql": ("MySQL / MariaDB", 3306), "mssql": ("SQL Server / Azure SQL", 1433),
         "s3": ("S3 / S3-compatible storage", 443),
         # an API key or token for Web steps (secret('<name>') in their headers, body or URL), only ever sent
         # over HTTPS to the API host and port stored with it (plain HTTP only when saved so: an API on the LAN)
         "secret": ("Secret (API key or token)", 443),
         # outside stream sources for eventstreams (pipelines' sources.py)
         "kafka": ("Kafka (Confluent, Redpanda, MSK, …)", 9092), "mqtt": ("MQTT broker", 8883), "amqp": ("RabbitMQ / AMQP", 5671),
         "kinesis": ("Amazon Kinesis", 443), "pubsub": ("Google Cloud Pub/Sub", 443),
         # sources for copy steps (pipelines' copysources.py): an HTTP API, an SFTP server
         "rest": ("REST API", 443), "sftp": ("SFTP server", 22)}
STREAM_KINDS = ("kafka", "mqtt", "amqp", "kinesis", "pubsub")
TCP_TESTED = STREAM_KINDS + ("rest", "sftp")       # (Studio's test: that the host answers; the run talks the protocol)
# A REST connection's auth, kept in `username`: none, bearer, basic:<user>, header:<Name>, query:<param>
REST_AUTH = re.compile(r"^(none|bearer|basic:[^:\s]{1,100}|header:[A-Za-z0-9-]{1,60}|query:[A-Za-z0-9_.-]{1,60})$")
RESERVED_HEADERS = {"host", "content-length", "content-type", "transfer-encoding", "connection", "accept", "accept-encoding", "te",
                    "upgrade", "cookie", "proxy-authorization", "expect"}
SSH_FP = re.compile(r"^SHA256:[A-Za-z0-9+/]{43}=?$")
PLAIN_PORTS = {"mqtt": 1883, "amqp": 5672, "secret": 80}
KAFKA_MECHS = ("PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512")
NAME_RE = re.compile(r"^[a-z][a-z0-9_-]{0,62}$")
# S3 credentials end up in SeaweedFS shell commands (Files shortcuts to buckets): no spaces,
# quotes or line breaks, only what real access keys / secrets / regions contain
S3_KEY_RE = re.compile(r"^[A-Za-z0-9+/=._-]{1,256}$")
S3_REGION_RE = re.compile(r"^[a-z0-9-]{1,40}$")
HOST_RE = re.compile(r"^[A-Za-z0-9.-]{1,253}$")


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
    from . import sourceguard
    sourceguard.init()                     # (slots: how many queries at once)
    tls_upgrade()


TLS_UPGRADE = "tls-verify"
TLS_UPGRADE_SAID = "Kept a connection's certificate unchecked, as before the upgrade"


def tls_upgrade() -> list[tuple[str, str]]:
    """Once, on the upgrade that turned on the certificate check for Postgres and MySQL: the connections that exist then go on
    as they worked before (the certificate not checked: the badge and the warning show it, the audit log says the upgrade did
    it), so none breaks; new ones are checked, and an admin unticks the option per connection once its server has a proper
    certificate. Remembered as done, so a later start never ticks a connection again."""
    import json
    marked = []
    with db.conn() as c:
        if c.execute("select 1 from connection_upgrades where name=?", (TLS_UPGRADE,)).fetchone():
            return []
        for r in c.execute("select project_id, name, options from connections where kind in ('postgres', 'mysql')").fetchall():
            o = _options(dict(r))
            if o.get("tls_unverified"):
                continue
            o["tls_unverified"] = True
            c.execute("update connections set options=? where project_id=? and name=?", (json.dumps(o), r["project_id"], r["name"]))
            marked.append((r["project_id"], r["name"]))
        c.execute("insert into connection_upgrades (name, at, changed) values (?,?,?)", (TLS_UPGRADE, time.time(), len(marked)))
    from . import audit
    for pid, name in marked:
        audit.record("upgrade", "", "upgrade", TLS_UPGRADE_SAID, pid, f"connection:{name}",
                     detail={"why": "made before the certificate check; untick it once the server has a proper certificate"})
    if marked:
        print(f"studio: {len(marked)} Postgres/MySQL connection(s) made before the certificate check keep it off "
              "(each shows it; untick per connection)", flush=True)
    return marked



def list_for(pid):
    return db.q("select project_id, name, kind, host, port, database, username, options, created_by, created_at "
                "from connections where project_id=? order by name", pid)


def is_plain(c: dict) -> bool:
    """A connection without TLS (plain HTTP or a plain broker), as saved in its options."""
    o = c.get("options") or ""
    return '"plain": true' in o or '"http": true' in o


# ── TLS to outside databases ──
# Postgres and MySQL connections check the server's certificate (a public CA's, for the host name saved): credentials and
# query results cross networks Poldrix doesn't control. A test server without a proper certificate is saved with
# "tls_unverified" (said in the form, warned about and audited): then TLS is used when the server offers it, unchecked.
UNVERIFIED_WARNING = ("The server's certificate isn't checked for this connection: whoever can see or change the traffic "
                      "between Poldrix and the server can read its login and data. For test servers only.")


def tls_unverified(c: dict) -> bool:
    """A database connection saved to skip the server's certificate check (a test server)."""
    return bool(_options(c).get("tls_unverified"))


def _ca_file() -> str:
    import certifi
    return certifi.where()


def pg_tls(c: dict) -> dict:
    """psycopg.connect arguments for a connection's TLS. With host (the name) and hostaddr (the checked address) libpq
    connects to the address and checks the certificate against the name."""
    if tls_unverified(c):
        return {"sslmode": "prefer"}
    return {"sslmode": "verify-full", "sslrootcert": _ca_file()}


def mysql_tls(c: dict) -> dict:
    """pymysql.connect arguments for a connection's TLS: TLS required, the certificate checked against the saved host name
    (the socket goes to the checked address, so PyMySQL's own check would compare the certificate with an IP address)."""
    if tls_unverified(c):
        return {}
    import ssl

    class _Named(ssl.SSLContext):
        def wrap_socket(self, sock, *a, server_hostname=None, **kw):
            return super().wrap_socket(sock, *a, server_hostname=c["host"], **kw)
    ctx = _Named(ssl.PROTOCOL_TLS_CLIENT)              # (CERT_REQUIRED and check_hostname)
    ctx.load_verify_locations(_ca_file())
    return {"ssl": ctx}


_CLIENT_SSL = 2048                                     # (the MySQL protocol's CLIENT_SSL capability)


def mysql_connect(c: dict, **kw):
    """pymysql.connect with the connection's TLS (mysql_tls). PyMySQL 1.x goes on without TLS when the server doesn't offer it,
    and whoever sits in between can take that offer out: with the check on, such a server is refused before the login goes."""
    import pymysql
    tls = mysql_tls(c)
    if not tls:
        return pymysql.connect(**kw)

    class TLSRequired(pymysql.connections.Connection):
        def _request_authentication(self):
            if self.ssl and not self.server_capabilities & _CLIENT_SSL:
                raise pymysql.err.OperationalError(2026, "The server doesn't offer TLS: not connected (its login would go "
                                                         "unencrypted). For a test server: don't check the certificate.")
            return super()._request_authentication()
    return TLSRequired(**kw, **tls)


def get(pid, name, with_secret=False):
    """A connection of the workspace by name (its own: get_usable also finds the ones shared with it)."""
    rows = db.q("select * from connections where project_id=? and name=?", pid, name)
    if not rows:
        if shared_owner(pid, name):
            raise ApiError(f"{name!r} is shared with this workspace by another one: it can be used in Copy steps, copy jobs and mirrors only.")
        raise ApiError(f"no connection {name!r} in this workspace")
    c = dict(rows[0])
    if with_secret:
        c["password"] = crypto.unseal(c["secret"])
    c.pop("secret", None)
    return c


def _validate(kind, name, host, port, database, username):
    if kind not in KINDS:
        raise ApiError("Connection type: " + ", ".join(KINDS) + ".")
    if not NAME_RE.match(name):
        raise ApiError("Connection names: lowercase letters, digits, - and _.")
    if kind == "secret":
        if not HOST_RE.match(host or ""):
            raise ApiError("The API host the secret may be sent to, e.g. api.example.com.")
        if not (0 < int(port) < 65536):
            raise ApiError("The port the secret may be sent to: 1 to 65535 (empty: 443, or 80 with plain HTTP).")
        return
    if not HOST_RE.match(host) or not (0 < int(port) < 65536):
        raise ApiError("Host name / port look wrong.")
    if kind == "s3":
        if not S3_KEY_RE.match(username or ""):
            raise ApiError("S3 access key: letters, digits and + / = . _ - only.")
        if database and not S3_REGION_RE.match(database):
            raise ApiError("S3 region: lowercase letters, digits and - (e.g. eu-west-1).")
    elif kind == "rest":
        if database and not re.match(r"^/[\w.~%!$&'()*+,;=:@/-]{0,200}$", database):
            raise ApiError("REST: the base path starts with / (e.g. /v1), no spaces or query.")
        if not REST_AUTH.match(username or "none"):
            raise ApiError("REST auth: none, bearer, basic:<user>, header:<Header-Name> or query:<parameter>.")
        if (username or "").lower().startswith("header:") and username.split(":", 1)[1].lower() in RESERVED_HEADERS:
            raise ApiError(f"REST: {username.split(':', 1)[1]} is a header HTTP itself uses: pick the API's key header (e.g. X-API-Key).")
    elif kind == "sftp":
        if not username:
            raise ApiError("SFTP needs a user.")
        if database and not SSH_FP.match(database):
            raise ApiError("SFTP host key: SHA256:… as ssh-keygen -lf shows it (or leave it empty).")
    elif kind == "kafka":
        if database and database.upper() not in KAFKA_MECHS:
            raise ApiError("Kafka's SASL mechanism: " + ", ".join(KAFKA_MECHS) + " (or empty without SASL).")
    elif kind == "mqtt":
        pass                                       # (user and password optional)
    elif kind == "amqp":
        if not username:
            raise ApiError("RabbitMQ needs a user.")
        if len(database or "") > 255:
            raise ApiError("The virtual host is up to 255 characters.")
    elif kind == "kinesis":
        if not re.match(r"^kinesis(-fips)?\.[a-z0-9-]+\.amazonaws\.com(\.cn)?$", host) and not database:
            raise ApiError("Kinesis: the host kinesis.<region>.amazonaws.com (or give the region).")
        if database and not S3_REGION_RE.match(database):
            raise ApiError("Kinesis region: lowercase letters, digits and - (e.g. eu-west-1).")
        if not S3_KEY_RE.match(username or ""):
            raise ApiError("Kinesis: the AWS access key id.")
    elif kind == "pubsub":
        if database and not re.match(r"^[a-z][a-z0-9-]{4,29}$", database):
            raise ApiError("Pub/Sub: the Google Cloud project id.")
    elif not database or not username:
        raise ApiError("Database and user are required.")


def _local_networks():
    """The networks Studio's own interfaces are on (the platform's internal Docker networks)."""
    import ipaddress
    import socket
    import struct
    nets = []
    try:
        for line in open("/proc/net/route").read().splitlines()[1:]:
            f = line.split()
            dest, mask = int(f[1], 16), int(f[7], 16)
            if dest and mask:
                nets.append(ipaddress.ip_network(
                    (socket.inet_ntoa(struct.pack("<I", dest)), socket.inet_ntoa(struct.pack("<I", mask)))))
    except (OSError, ValueError, IndexError):
        pass
    return nets


TEST_HOSTS = ("poldrix-test-pg", "poldrix-test-mssql", "poldrix-test-cdc-pg", "poldrix-test-mysql", "poldrix-test-s3", "poldrix-test-kafka",
              "poldrix-test-mqtt", "poldrix-test-rabbit", "poldrix-test-api", "poldrix-test-sftp")


def allow_hosts() -> list[str]:
    """What POLDRIX_CONNECTION_ALLOW_HOSTS lets past the checks; without it, on a test site only (POLDRIX_TEST_SITE=1), the
    test helpers' names (scripts/test-fixtures.sh), and those only while they are on one of Studio's own networks
    (is_test_host). Anywhere else: nothing."""
    import os
    env = os.environ.get("POLDRIX_CONNECTION_ALLOW_HOSTS")
    default = ",".join(TEST_HOSTS) if config.TEST_SITE else ""
    return [h.strip() for h in (env if env is not None else default).split(",") if h.strip()]


def is_test_host(host: str) -> bool:
    """host skips the address checks: named in POLDRIX_CONNECTION_ALLOW_HOSTS, or (without it, on a test site) a test helper's
    name that resolves only into Studio's own networks, where scripts/test-fixtures.sh starts them. Never the SQL databases'
    server: Studio's own work on it doesn't go through here (internal), and a person's connection there would log in from
    the one network where its superuser may."""
    import ipaddress
    import os
    import socket
    if os.environ.get("POLDRIX_CONNECTION_ALLOW_HOSTS") is not None:
        return host in allow_hosts()
    if not config.TEST_SITE or host not in TEST_HOSTS:
        return False
    try:
        addrs = {ipaddress.ip_address(a[4][0].split("%")[0]) for a in socket.getaddrinfo(host, None)}
    except (socket.gaierror, ValueError):
        return False
    nets = _local_networks()
    return bool(addrs) and all(any(a in n for n in nets) for a in addrs)


def check_host(host: str, port: int = 0, internal: bool = False) -> str | None:
    """Connections are for databases outside the platform: the platform's own services (its Docker
    networks, loopback) are off limits, or a connection test would be a scanner for them. Servers on a
    private network (the LAN) need a gateway entry for host:port (Configuration → Gateway, gateway.py), which
    also opens them to pipeline runs and notebooks. Test databases: is_test_host. internal: Studio's own connection to a SQL
    database's server (sqldb.py), never a person's."""
    import ipaddress
    import os
    import socket
    from . import gateway
    if internal and host == os.environ.get("SQLDB_HOST", "sqldb"):
        return None
    if is_test_host(host):
        return None
    try:
        addrs = sorted({ipaddress.ip_address(a[4][0].split("%")[0]) for a in socket.getaddrinfo(host, None)}, key=lambda a: (a.version, str(a)))
    except socket.gaierror:
        raise ApiError(f"Can't resolve {host!r}.")
    gateway.check(host, port, addrs, "connections")
    return str(addrs[0])          # the address that was checked: connect to it, so DNS can't answer otherwise in between


def s3_endpoint(c: dict) -> str:
    """https://host[:port] (plain http when the connection says so, e.g. a MinIO on the LAN)."""
    import json
    http = json.loads(c.get("options") or "{}").get("http")
    return f"{'http' if http else 'https'}://{c['host']}:{c['port']}"


def s3_path_style(c: dict) -> bool:
    return not c["host"].endswith("amazonaws.com")


def mssql_error(e) -> str:
    """What SQL Server said, without the driver's noise (which drops the text of an error it has had before)."""
    args = e.args[0] if e.args and isinstance(e.args[0], tuple) else e.args
    code, text = args[:2] if len(args) > 1 else ("", str(e))
    text = text.decode(errors="replace") if isinstance(text, bytes) else str(text)
    text = " ".join(ln for ln in text.splitlines() if ln.strip() and not ln.startswith(("General SQL Server error", "TDS server connection", "Adaptive Server")) ).split("DB-Lib error")[0].strip()
    return text or {18456: "Login failed: the user or the password isn't right.", 4060: "Login failed: the database can't be opened (its name, or the user's rights).",
                    20009: "The server can't be reached (host, port, firewall)."}.get(code, f"SQL Server error {code}.")


def test_failure(kind: str, e: Exception) -> str:
    """Why a connection test failed, in words of our own: what a server answers (banners, versions, its internals) is
    never repeated, so a test can't be used to read other servers."""
    if isinstance(e, ApiError):
        return str(e)                                  # (ours: e.g. SQL Server's own reason, already without its noise)
    t = str(e).lower()
    if isinstance(e, TimeoutError) or "timed out" in t or "timeout" in t:
        return "no answer in time (the host, the port, or a firewall)."
    if "refused" in t:
        return "the server refused the connection on that port (nothing listens there, or a firewall)."
    if any(w in t for w in ("name or service not known", "nodename nor servname", "getaddrinfo", "could not translate host")):
        return "the host name can't be resolved."
    if any(w in t for w in ("unreachable", "no route")):
        return "the host can't be reached from the platform."
    if any(w in t for w in ("certificate", "ssl", "tls", "handshake")):
        return "the secure connection failed (the server's certificate or TLS settings)."
    if any(w in t for w in ("password", "authentication", "access denied", "login failed", "not authorized", "invalidaccesskey",
                            "signaturedoesnotmatch", "invalid credentials", "28p01", "1045")):
        return "the server refused the login (the user, the password or the key)."
    if any(w in t for w in ("does not exist", "unknown database", "3d000", "1049", "4060", "nosuchbucket")):
        return "the login works, but the database doesn't exist (or this user may not open it)."
    return f"the server answered, but not as a {KINDS.get(kind, (kind,))[0] if kind in KINDS else kind} server should (check the host, port and kind)."


def _test(kind, host, port, database, username, password, options="", addr=None):
    """Try the connection; at addr (what check_host checked) when given, so the name isn't looked up again."""
    at = addr or host
    if kind in TCP_TESTED:                         # (a TCP connection only: talking Kafka from here would follow whatever brokers it names)
        import socket
        socket.create_connection((at, int(port)), timeout=8).close()
        return
    if kind == "s3":
        import botocore.session
        from botocore.config import Config
        from botocore.exceptions import ClientError
        c = {"host": host, "port": port, "options": options}
        s3 = botocore.session.get_session().create_client(
            "s3", endpoint_url=s3_endpoint(c), region_name=database or "us-east-1",
            aws_access_key_id=username, aws_secret_access_key=password,
            config=Config(connect_timeout=8, read_timeout=15, retries={"max_attempts": 1}, proxies={},
                          s3={"addressing_style": "path" if s3_path_style(c) else "auto"}))
        if addr:                                   # (sent to the checked address, http or https: botocore would look the name up again)
            s3.meta.events.register("before-send.s3", _pinned_sender(host, int(port), addr, '"http": true' not in (options or "")))
        try:
            s3.list_buckets()
        except ClientError as e:            # keys limited to one bucket can't list: still fine
            if e.response.get("Error", {}).get("Code") not in ("AccessDenied", "AllAccessDisabled"):
                raise
        return
    if kind == "postgres":
        import psycopg
        with psycopg.connect(host=host, hostaddr=addr, port=port, dbname=database, user=username, password=password,
                             connect_timeout=8, **pg_tls({"host": host, "options": options})) as c:
            c.execute("select 1")
    elif kind == "mssql":
        import pymssql
        try:
            c = pymssql.connect(server=at, port=str(port), database=database, user=username, password=password, login_timeout=8, timeout=15, encryption="require")
            c.cursor().execute("select 1")
            c.close()
        except pymssql.Error as e:
            raise ApiError(mssql_error(e)) from e
    else:
        c = mysql_connect({"host": host, "options": options}, host=at, port=port, database=database, user=username,
                          password=password, connect_timeout=8)
        c.cursor().execute("select 1")
        c.close()


async def _may_repoint(user, pid, name, kind, host, port, database, username, options):
    """Saving a connection again under its name with another server or login (kind, host, port, database, user, plain or not)
    while other workspaces use it (shares) or the workspace's functions may (the switch): those were a workspace admin's
    decisions about that server and login, so pointing them elsewhere is one too (read_grants). A new password alone isn't."""
    import json
    rows = db.q("select kind, host, port, database, username, options from connections where project_id=? and name=?", pid, name)
    if not rows:
        return
    o = rows[0]
    plain = lambda opts: {k: v for k, v in (json.loads(opts) if opts else {}).items() if k not in ("functions", "limits")}   # noqa: E731
    same = (o["kind"], o["host"], int(o["port"] or 0), o["database"] or "", o["username"] or "", plain(o["options"])) == \
        (kind, host, int(port or 0), database or "", username or "", plain(options))
    if same or not (shares_of(pid, name) or name in for_functions(pid)):
        return
    from . import services as svc
    await svc.require(user, pid, "read_grants", "point a connection that other workspaces or functions use at another server or login")


class _Body:
    def __init__(self, data: bytes):
        self.data = data

    def stream(self, **kw):
        yield self.data


def _pinned_sender(host: str, port: int, addr: str, https: bool):
    """A botocore before-send handler: the signed request goes to the address check_host checked (with the name for SNI, the
    certificate and the Host header), never through a proxy, no redirects; at most 1 MB of the answer is read."""
    import ssl
    from urllib.parse import urlsplit
    import urllib3
    from botocore.awsrequest import AWSResponse
    t = urllib3.Timeout(connect=8, read=15)
    if https:
        ctx = ssl.create_default_context()
        try:
            import certifi
            ctx.load_verify_locations(certifi.where())
        except ImportError:
            pass
        pool = urllib3.HTTPSConnectionPool(addr, port, timeout=t, retries=False, maxsize=1, ssl_context=ctx,
                                           server_hostname=host, assert_hostname=host)
    else:
        pool = urllib3.HTTPConnectionPool(addr, port, timeout=t, retries=False, maxsize=1)

    def send(request, **kw):
        u = urlsplit(request.url)
        if (u.hostname or "").lower() != host.lower():
            raise ApiError("The S3 request would go to another host.")
        head = {k: v for k, v in request.headers.items() if k.lower() != "host"}
        head["Host"] = u.netloc
        try:
            r = pool.urlopen(request.method, (u.path or "/") + (f"?{u.query}" if u.query else ""), body=request.body, headers=head,
                             redirect=False, retries=False, preload_content=False, assert_same_host=False)
            try:
                data = r.read(1 << 20, decode_content=False)
            finally:
                r.release_conn()
        finally:
            pool.close()
        return AWSResponse(request.url, r.status, dict(r.headers), _Body(data))
    return send


async def save(pid, kind, name, host, port, database, username, password, user: User, test=True,
               http: bool = False, internal: bool = False, tls_unverified: bool = False):
    """tls_unverified: a Postgres or MySQL test server whose certificate isn't checked (UNVERIFIED_WARNING; the audit record
    of the save says so: audit.FIELDS). A SQL
    database's own connection (internal) is on the platform's own network, where there are no certificates to check."""
    import json
    if name.lower().startswith("sqldb-") and not internal:
        raise ApiError("Names starting with sqldb- are the platform's own (SQL databases' mirrors): pick another.")
    options = json.dumps({"http": True}) if kind == "s3" and http else json.dumps({"plain": True}) if kind in ("kafka", "mqtt", "amqp", "rest", "secret") and http else ""
    if kind in ("postgres", "mysql") and (tls_unverified or internal):
        options = json.dumps({"tls_unverified": True})
    if kind == "rest":
        username = username or "none"
        if username != "none" and not password:
            raise ApiError("REST: the token, password or key for that auth.")
        if not port and http:
            port = 80
    if kind == "sftp" and not password:
        raise ApiError("SFTP: a password or a private key.")
    port = int(port or (80 if kind == "s3" and options else PLAIN_PORTS.get(kind) if options and kind in PLAIN_PORTS else KINDS.get(kind, ("", 0))[1]))
    if kind == "pubsub":
        try:
            sa = json.loads(password or "")
            assert sa.get("type") == "service_account" and sa.get("private_key") and sa.get("client_email")
        except (ValueError, AssertionError, AttributeError):
            raise ApiError("Pub/Sub: paste the service account's JSON key as the secret.") from None
        database = database or str(sa.get("project_id") or "")
    if kind == "kafka":
        database = (database or "").upper()
    if kind == "s3" and not S3_KEY_RE.match(password or ""):
        raise ApiError("S3 secret key: letters, digits and + / = . _ - only.")
    _validate(kind, name, host, port, database, username)
    if not internal:
        await _may_repoint(user, pid, name, kind, host, port, database, username, options)
    if kind == "secret":
        if not password:
            raise ApiError("The secret's value is required.")
        test = False                      # nothing to test: it's a value; it's used only with https://`host`:`port` URLs
    else:
        addr = await asyncio.to_thread(check_host, host, port, **({"internal": True} if internal else {}))
    if test:
        try:
            await asyncio.to_thread(_test, kind, host, port, database, username, password, options, addr)
        except Exception as e:
            raise ApiError(f"Couldn't connect: {test_failure(kind, e)}")
    if kind in QUERY_KINDS and name in for_functions(pid):          # (saved again: a function may still use it)
        options = json.dumps({**(json.loads(options) if options else {}), "functions": True})
    if kind in QUERY_KINDS and not internal:                        # (saved again: its limits stay; a new one starts with some)
        from . import sourceguard
        had = db.q("select options from connections where project_id=? and name=?", pid, name)
        if limits := sourceguard.of(had[0]) if had else sourceguard.NEW:
            options = json.dumps({**(json.loads(options) if options else {}), "limits": limits})
    secret = crypto.seal(password)
    db.x("insert or replace into connections values (?,?,?,?,?,?,?,?,?,?,?)", pid, name, kind, host, port,
         database, username, secret, options, user.username, time.time())


def slot_name(pid: str, step: dict) -> str:
    """The replication slot (and publication) of a CDC mirror: as its runs call it (poldrix_pipelines/cdc.py)."""
    import hashlib
    x = "|".join((pid, step.get("connection", ""), step.get("source_url") or "", step.get("lakehouse", ""), step.get("target", "")))
    return "poldrix_" + hashlib.sha256(x.encode()).hexdigest()[:16]


def _drop_slot(c: dict, slot: str):
    import psycopg
    from psycopg import sql as S
    addr = check_host(c["host"], c["port"])         # (as every other connect: the checked address, so DNS can't point it inside)
    with psycopg.connect(host=c["host"], hostaddr=addr, port=c["port"], dbname=c["database"], user=c["username"], password=c["password"], connect_timeout=8, autocommit=True,
                         **pg_tls(c)) as db_:
        for _ in range(5):
            r = db_.execute("select active from pg_replication_slots where slot_name=%s", (slot,)).fetchone()
            if r is None:
                break
            if not r[0]:
                db_.execute("select pg_drop_replication_slot(%s)", (slot,))
                break
            time.sleep(1)
        db_.execute(S.SQL("drop publication if exists {}").format(S.Identifier(slot)))


_dropping: set = set()


def mirrors_changed(pid: str, old: list[dict]):
    """A pipeline was changed: the slots of its CDC mirrors as they were go, unless they're still in use."""
    if any(s.get("kind") == "mirror" and s.get("mode") in ("cdc", "stream") for s in old):
        try:
            job = asyncio.get_running_loop().create_task(mirror_deleted(pid, old))
        except RuntimeError:                             # (no server: tests)
            return
        _dropping.add(job)
        job.add_done_callback(_dropping.discard)


async def mirror_deleted(pid: str, steps: list[dict], all_of_it: bool = False):
    """A CDC mirror of Postgres is gone: its slot would keep the source's changes (its disk) forever. (all_of_it: the whole
    workspace goes, otherwise a slot that another mirror uses stays.)"""
    from . import pipelines as pl
    used = set() if all_of_it else {slot_name(pid, s) for p in pl.list_for(pid) for s in p["steps"] if s.get("kind") == "mirror" and s.get("mode") in ("cdc", "stream")}
    for s in steps:
        if s.get("kind") != "mirror" or s.get("mode") not in ("cdc", "stream") or slot_name(pid, s) in used:
            continue
        try:
            from . import sqldb
            d = sqldb.by_connection(pid, s["connection"])
            if d:                                        # (a SQL database's: Studio keeps that slot)
                await sqldb.drop_slot(d, slot_name(pid, s))
                continue
            c = get_usable(pid, s["connection"], with_secret=True)    # (a shared connection's slot is this workspace's too)
            if c["kind"] == "postgres":
                await asyncio.to_thread(check_host, c["host"], c["port"])
                await asyncio.wait_for(asyncio.to_thread(_drop_slot, c, slot_name(pid, s)), 30)
        except Exception as e:                           # noqa: BLE001 — the source may be away: said where somebody looks
            print(f"studio: replication slot {slot_name(pid, s)} at {s['connection']!r} wasn't dropped: {str(e)[:200]}", flush=True)


def delete(pid, name):
    db.x("delete from connections where project_id=? and name=?", pid, name)
    db.x("delete from connection_shares where owner_pid=? and name=?", pid, name)


# ── shared connections: usable by other workspaces (docs/sharing.md, "One connection, landing per team") ──
SHAREABLE = ("postgres", "mysql", "mssql", "rest", "sftp", "s3")
SHARED_STEPS = ("copy", "mirror")              # (the steps a shared connection may be named in)
SQLDB_STEPS = ("mirror",)                      # (the steps a SQL database's own connection may be named in)


def sqldb_own(name: str) -> bool:
    """A SQL database's own connection (sqldb.mirror: its read-only `_repl` login, for its mirror runs only). Nobody's SQL runs
    on it: Postgres lets any login set its own password (a DO block can COMMIT out of a read-only default first), so a
    statement on a login several people use could take it over, and keep reading after its taker lost their role.
    People read the database with their own login (Connect) or Studio's editor."""
    return name.lower().startswith("sqldb-")


def refuse_sqldb_own(name: str):
    if sqldb_own(name):
        raise ApiError("That's a SQL database's own connection, for its mirror only: use the database's SQL editor, or your own login to it (Connect).")


def get_usable(pid, name, with_secret=False):
    """As get, for Copy steps, copy jobs and mirrors: the workspace's own connection by that name, else one another workspace
    shares with it, then with `shared_by` (the owner's id; `project_id` is the owner's too)."""
    try:
        return get(pid, name, with_secret=True) if with_secret else get(pid, name)
    except ApiError:
        owner = shared_owner(pid, name)
        if not owner:
            raise
    c = get(owner, name, with_secret=True) if with_secret else get(owner, name)
    return {**c, "shared_by": owner}


def _deleted_workspaces() -> set:
    from . import recycle
    return recycle.workspaces()


def shared_owner(pid: str, name: str) -> str | None:
    """The workspace that shares its connection `name` with `pid` (None: none does). A deleted workspace's don't count, nor
    kinds that aren't shareable (a grant outlives nothing: its connection must still be there)."""
    import sqlite3
    try:
        rows = db.q("select s.owner_pid from connection_shares s join connections c on c.project_id = s.owner_pid and c.name = s.name "
                    "where s.to_pid=? and s.name=? and c.kind in (%s) order by s.shared_at" % ",".join("?" * len(SHAREABLE)), pid, name, *SHAREABLE)
    except sqlite3.OperationalError:                   # (no table yet: init() hasn't run, e.g. a module used on its own)
        return None
    gone = _deleted_workspaces() if rows else set()
    return next((r["owner_pid"] for r in rows if r["owner_pid"] not in gone and pid not in gone), None)


def shared_in(pid: str) -> list[dict]:
    """The connections other workspaces share with this one (without the ones its own connections' names hide), as list_for
    lists them, with shared_by (the owner's id). Read-only here: no secret, no changing them."""
    own = {r["name"] for r in db.q("select name from connections where project_id=?", pid)}
    gone = _deleted_workspaces()
    out, seen = [], set()
    for r in db.q("select c.project_id, c.name, c.kind, c.host, c.port, c.database, c.username, c.options, c.created_by, c.created_at, "
                  "s.owner_pid as shared_by, s.shared_at from connection_shares s join connections c on c.project_id = s.owner_pid and c.name = s.name "
                  "where s.to_pid=? order by c.name, s.shared_at", pid):
        if r["kind"] in SHAREABLE and r["name"] not in own and r["name"] not in seen and r["shared_by"] not in gone:
            seen.add(r["name"])
            out.append(dict(r))
    return out


def usable(pid: str) -> list[dict]:
    """Its own connections and the ones shared with it (shared_by set), by name: what Copy steps, copy jobs and mirrors pick from."""
    return sorted([dict(r) for r in list_for(pid)] + shared_in(pid), key=lambda c: c["name"])


async def owner_names(rows: list[dict]) -> list[dict]:
    """Shared ones get shared_by_name, the owner workspace's name (for "shared by …")."""
    from . import datagov
    names = await datagov.workspace_names() if any(r.get("shared_by") for r in rows) else {}
    for r in rows:
        if r.get("shared_by"):
            r["shared_by_name"] = names.get(r["shared_by"], "another workspace")
    return rows


def shares_of(pid: str, name: str | None = None) -> list[dict]:
    """Who uses this workspace's connections (or one of them): [{name, to_pid, shared_by, shared_at}]."""
    if name is None:
        return [dict(r) for r in db.q("select name, to_pid, shared_by, shared_at from connection_shares where owner_pid=? order by name, shared_at", pid)]
    return [dict(r) for r in db.q("select name, to_pid, shared_by, shared_at from connection_shares where owner_pid=? and name=? order by shared_at", pid, name)]


async def share(user, pid: str, name: str, to_pid: str) -> dict:
    """Make this workspace's connection usable by another workspace the person is in (workspace admins); audited."""
    from . import audit, services as svc
    await svc.require(user, pid, "read_grants", "share a connection with other workspaces")
    r = db.q("select kind from connections where project_id=? and name=?", pid, name)
    if not r:
        raise ApiError(f"No connection {name[:80]} in this workspace" + (" (a shared one can't be shared further)." if shared_owner(pid, name) else "."))
    if r[0]["kind"] not in SHAREABLE:
        raise ApiError("Only database, REST API, SFTP and S3 connections can be shared.")
    if name.startswith("sqldb-"):
        raise ApiError("A SQL database's own connection isn't shared: share the tables of its mirror instead.")
    names = {w["project-id"]: w["project-name"] for w in await svc.workspaces(user)}
    if to_pid == pid:
        raise ApiError("It's this workspace's own connection already.")
    if to_pid not in names or not await svc.in_workspace(user, to_pid):          # (a role there: not only a table shared from it)
        raise ApiError("Pick a workspace you're in.")
    other = shared_owner(to_pid, name)
    if other and other != pid:
        raise ApiError(f"Another workspace shares a connection called {name} with {names[to_pid]} already: rename this one first.")
    note = ""
    if db.q("select 1 from connections where project_id=? and name=?", to_pid, name):
        note = f"{names[to_pid]} has a connection of its own called {name}: that one is what its steps use, until it's renamed or deleted."
    db.x("insert or replace into connection_shares values (?,?,?,?,?)", pid, name, to_pid, user.username, time.time())
    audit.record(user.username, user.sub, "studio", "Shared a connection", pid, name, detail={"with": names[to_pid], "with_id": to_pid})
    return {"connection": name, "with": names[to_pid], "with_id": to_pid, **({"note": note} if note else {})}


async def unshare(user, pid: str, name: str, to_pid: str) -> dict:
    """Stop another workspace using this workspace's connection (workspace admins): its next run that needs it is refused; audited."""
    from . import audit, datagov, services as svc
    await svc.require(user, pid, "read_grants", "stop other workspaces using a connection")
    if not db.q("select 1 from connection_shares where owner_pid=? and name=? and to_pid=?", pid, name, to_pid):
        raise ApiError(f"{name[:80]} isn't shared with that workspace.")
    db.x("delete from connection_shares where owner_pid=? and name=? and to_pid=?", pid, name, to_pid)
    label = (await datagov.workspace_names(to_pid)).get(to_pid, to_pid)
    audit.record(user.username, user.sub, "studio", "Stopped sharing a connection", pid, name, detail={"with": label, "with_id": to_pid})
    return {"connection": name, "stopped": label, "with_id": to_pid}


def forget_workspace(pid: str):
    """A workspace deleted for good: what it shared, and what was shared with it."""
    db.x("delete from connection_shares where owner_pid=? or to_pid=?", pid, pid)


def named_in(steps, kinds: tuple | None = None) -> set[str]:
    """The connections a pipeline's steps may read: the ones a step names, and the ones a Web step uses as a secret. kinds:
    only steps of these kinds count (a shared connection: Copy and Mirror steps)."""
    from . import pipeline_templates as T, pipelines as pl
    out = set()
    for s in pl.all_steps(steps):
        if kinds is not None and s.get("kind") not in kinds:
            continue
        if s.get("connection"):
            out.add(s["connection"])
        if s.get("kind") == "web":
            for k in ("headers", "body", "source_url"):
                if T.has_template(s.get(k)):
                    try:
                        out |= set(T.secrets_used(s[k]))
                    except T.TemplateProblem:
                        pass
    return out


def steps_use(steps, name, kinds: tuple | None = None) -> bool:
    """A pipeline may read a connection (named_in)."""
    return name in named_in(steps, kinds)


def _kind_of(p: dict) -> str:
    st = p.get("settings") or {}
    if st.get("copy_job"):
        return "copy job"
    if st.get("dataflow"):
        return "dataflow"
    return "mirror" if p["steps"] and all(s.get("kind") == "mirror" for s in p["steps"]) else "pipeline"


def used_in(pid: str, others: list[str] = ()) -> dict[str, dict]:
    """What uses each connection of a workspace: {name: {here: [{id, name, kind, url, last, failing}], there: {workspace id: [names]}}}.
    here: its own pipelines, copy jobs, mirrors and dataflows, with their last run (monitor.latest) and whether they still fail, by the rule
    of Monitor and the workspace's page (monitor.still_failing: not a failure of weeks ago); there: the ones of the
    workspaces it's shared with (others) whose Copy and Mirror steps get this one by that name, not one of their own."""
    from . import monitor, pipelines as pl
    out: dict[str, dict] = {}
    last = monitor.latest([pid])
    failing = {r["pipeline_id"] for r in monitor.still_failing({pid: ""})["failing"]}
    at = lambda name: out.setdefault(name, {"here": [], "there": {}})                         # noqa: E731
    for p in pl.list_for(pid):
        for name in named_in(p["steps"]):
            at(name)["here"].append({"id": p["id"], "name": p["name"], "kind": _kind_of(p), "url": f"/w/{pid}/pipelines/{p['id']}",
                                     "last": (last.get(p["id"]) or [None])[0], "failing": p["id"] in failing})
    for to in dict.fromkeys(others):
        mine = {r["name"] for r in shared_in(to) if r["shared_by"] == pid}
        for p in pl.list_for(to) if mine else []:
            for name in named_in(p["steps"], SHARED_STEPS) & mine:
                at(name)["there"].setdefault(to, []).append(p["name"])
    return out


def used_words(rows: list[dict]) -> str:
    """"4 copy jobs, 1 mirror": how many of each kind use a connection."""
    n: dict[str, int] = {}
    for r in rows:
        n[r["kind"]] = n.get(r["kind"], 0) + 1
    return ", ".join(f"{c} {k if c == 1 else k + 's'}" for k, c in sorted(n.items(), key=lambda x: -x[1]))


# ── a connection used from code: the query runs here, the password never leaves Studio ──
QUERY_KINDS = ("postgres", "mysql", "mssql")


# ── user data functions (udf.py): a database connection a workspace admin lets its functions use ──
def _options(c: dict) -> dict:
    import json
    try:
        return json.loads(c.get("options") or "") or {}
    except (ValueError, TypeError):
        return {}


def for_functions(pid: str) -> list[str]:
    """The database connections of a workspace its user data functions may use (@udf.connection(argName, alias=<name>)):
    each a workspace admin switched on. A function then runs statements on it with the connection's own login, for
    whoever calls it (as a stored procedure does), so the switch is the admin's decision, not the function writer's."""
    return [r["name"] for r in db.q("select name, kind, options from connections where project_id=? order by name", pid)
            if r["kind"] in QUERY_KINDS and _options(r).get("functions") and not sqldb_own(r["name"])]


async def set_tls_check(user, pid: str, name: str, check: bool) -> dict:
    """Check a Postgres or MySQL connection's server certificate again (untick "don't check": first tried with the check, so a
    server without a proper certificate isn't cut off), or stop checking it (a test server: UNVERIFIED_WARNING). The caller
    checks that the person writes in the workspace. Audited."""
    import json
    from . import audit
    c = get(pid, name, with_secret=True)
    if c["kind"] not in ("postgres", "mysql"):
        raise ApiError("Only Postgres and MySQL connections have this setting.")
    refuse_sqldb_own(name)
    o = _options(c)
    o.pop("tls_unverified", None)
    if not check:
        o["tls_unverified"] = True
    else:
        addr = check_host(c["host"], c["port"])
        try:
            await asyncio.to_thread(_test, c["kind"], c["host"], c["port"], c["database"], c["username"], c["password"],
                                    json.dumps(o), addr)
        except Exception as e:                          # noqa: BLE001 — said to the person; nothing changed
            raise ApiError(f"With the certificate checked, {name} doesn't connect ({str(e)[:200]}): it stays unchecked. Give "
                           "the server a certificate from a public CA for its name, then try again.") from None
    db.x("update connections set options=? where project_id=? and name=?", json.dumps(o) if o else "", pid, name)
    audit.record(user.username, user.sub, "studio", "Checked a connection's certificate again" if check
                 else "Stopped checking a connection's certificate", pid, f"connection:{name}",
                 detail={} if check else {"warning": UNVERIFIED_WARNING})
    return {"connection": name, "certificate_checked": check, **({} if check else {"warning": UNVERIFIED_WARNING})}


async def set_functions(user, pid: str, name: str, on: bool) -> dict:
    """Let this workspace's functions use a database connection, or stop them (workspace admins); audited."""
    import json
    from . import audit, services as svc
    await svc.require(user, pid, "read_grants", "let functions use a connection")
    r = db.q("select kind, options from connections where project_id=? and name=?", pid, name)
    if not r:
        raise ApiError(f"No connection {name[:80]} in this workspace.")
    if r[0]["kind"] not in QUERY_KINDS:
        raise ApiError("Only database connections (Postgres, MySQL/MariaDB, SQL Server) can be used by functions.")
    if on:
        refuse_sqldb_own(name)
    o = _options(r[0])
    o.pop("functions", None)
    if on:
        o["functions"] = True
    db.x("update connections set options=? where project_id=? and name=?", json.dumps(o) if o else "", pid, name)
    audit.record(user.username, user.sub, "studio", "Let functions use a connection" if on else "Stopped functions using a connection", pid, name)
    return {"connection": name, "functions": bool(on)}
MAX_QUERY_ROWS, QUERY_SECONDS = 100_000, 60


def _cell(v):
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


MAX_QUERY_BYTES = 64 * 2**20
_pool = None
_slots = None


def _size(r) -> int:
    return sum(len(v) if isinstance(v, (str, bytes, bytearray)) else 8 for v in r) + 8


def _capped(rows_in, max_rows: int) -> tuple[list, bool]:
    """Rows until max_rows or MAX_QUERY_BYTES (roughly): (rows, truncated)."""
    rows, size = [], 0
    for r in rows_in:
        size += _size(r)
        if len(rows) >= max_rows or size > MAX_QUERY_BYTES:
            return rows, True
        rows.append(r)
    return rows, False


def _batches(fetch):
    while batch := fetch(1000):
        yield from batch


def query_sync(c: dict, sql: str, params=None, max_rows: int = 10_000) -> dict:
    """One statement on the connection's database, with its stored login (at the address the gateway checked): {columns, rows,
    truncated, rowcount}. Whatever the login may do there is what the statement may do. Rows stream in (never all of a huge
    result in memory); the server stops the statement after QUERY_SECONDS."""
    if c["kind"] not in QUERY_KINDS:
        raise ApiError("Only database connections (Postgres, MySQL/MariaDB, SQL Server) run queries.")
    sql = (sql or "").strip().rstrip(";")
    if not sql or len(sql) > 200_000:
        raise ApiError("One statement (up to 200,000 characters).")
    if params is not None and not isinstance(params, (list, dict)):
        raise ApiError("params: a list (positional %s) or an object (named %(name)s).")
    from . import sourceguard
    limits = sourceguard.of(c)
    max_rows = max(1, min(int(max_rows or 10_000), MAX_QUERY_ROWS, limits.get("rows") or MAX_QUERY_ROWS))
    seconds = min(QUERY_SECONDS, limits.get("seconds") or QUERY_SECONDS)
    with sourceguard.turn(c, seconds):
        return _query(c, sourceguard.tagged(sql, c.get("label") or sourceguard.label("", "studio", c.get("project_id"))), params, max_rows, seconds)


def _gives_rows(sql: str) -> bool:
    """False for one statement that writes (INSERT, CREATE, WITH … UPDATE). Several at once are left to stream(), which refuses them."""
    from .services import split_sql
    parts = split_sql(sql)
    if len(parts) != 1:
        return True
    bare = re.sub(r"'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"|--[^\n]*|/\*.*?\*/", " ", parts[0], flags=re.S).strip(" (\n\t\r").lower()
    word = (re.match(r"[a-z]+", bare) or [""])[0]
    return word in ("select", "table", "values", "show", "explain", "fetch") or word == "with" and not re.search(r"\b(insert|update|delete|merge)\b", bare)


def _query(c: dict, sql: str, params, max_rows: int, seconds: int) -> dict:
    addr = check_host(c["host"], c["port"])
    if c["kind"] == "postgres":
        import psycopg
        try:
            d = psycopg.connect(host=c["host"], hostaddr=addr, port=c["port"], dbname=c["database"], user=c["username"], password=c["password"],
                                connect_timeout=8, autocommit=True, options=f"-c statement_timeout={seconds * 1000}", **pg_tls(c))
        except psycopg.Error as e:
            raise ApiError(f"Couldn't connect: {str(e).strip().splitlines()[0][:300]}") from None
        try:
            cur = d.cursor()
            try:                                            # (row by row from the server: a huge result never piles up here)
                if _gives_rows(sql):
                    rows, truncated = _capped(cur.stream(sql, params), max_rows)
                else:                                       # (stream() says a statement without rows failed, after it was done)
                    cur.execute(sql, params)
                    rows, truncated = _capped(cur, max_rows) if cur.description else ([], False)
            except psycopg.Error as e:
                raise ApiError(str(e).strip().split("\n")[0][:500]) from None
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
            d = mysql_connect(c, host=addr or c["host"], port=c["port"], database=c["database"], user=c["username"], password=c["password"],
                              connect_timeout=8, read_timeout=seconds + 5, write_timeout=seconds, autocommit=True,
                              cursorclass=pymysql.cursors.SSCursor)
        except pymysql.Error as e:
            raise ApiError(f"Couldn't connect: {str(e)[:300]}") from None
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
                rows, truncated = _capped(_batches(cur.fetchmany), max_rows) if cols else ([], False)
            except pymysql.Error as e:
                raise ApiError(str(e)[:500]) from None
            count = cur.rowcount if not cols else len(rows)
        finally:
            d.close()                                       # (not the cursor: that would read the rest of a cut result)
    else:
        import pymssql
        try:
            d = pymssql.connect(server=addr or c["host"], port=str(c["port"]), database=c["database"], user=c["username"], password=c["password"],
                                login_timeout=8, timeout=seconds, encryption="require", autocommit=True)
        except pymssql.Error as e:
            raise ApiError(mssql_error(e)) from None
        try:
            cur = d.cursor()
            try:
                cur.execute(sql, params)
                cols = [x[0] for x in cur.description] if cur.description else []
                rows, truncated = _capped(_batches(cur.fetchmany), max_rows) if cols else ([], False)
            except pymssql.Error as e:
                raise ApiError(mssql_error(e)) from None
            count = cur.rowcount if not cols else len(rows)
        finally:
            d.close()
    return {"columns": cols, "rows": [[_cell(v) for v in r] for r in rows], "truncated": truncated, "rowcount": count}


async def query(user, pid: str, name: str, sql: str, params=None, max_rows: int = 10_000, via: str = "api") -> dict:
    """As a contributor of the workspace (they can run any SQL on it in a copy step already); audited, whatever the outcome.
    At most 4 at a time on their own threads (a slow server never takes Studio's)."""
    import concurrent.futures
    from . import audit, nbstore
    global _pool, _slots
    if not (await nbstore.access(user, pid))[1]:
        raise Forbidden("Contributors and up use connections from code; viewers don't.")
    refuse_sqldb_own(name)
    from . import sourceguard
    c = await sourceguard.marked(get(pid, name, with_secret=True), user, pid, f"query:{via}")
    if _pool is None:
        _pool, _slots = concurrent.futures.ThreadPoolExecutor(4, thread_name_prefix="conn-query"), asyncio.Semaphore(4)
    outcome, out = "error", None
    try:
        try:
            await asyncio.wait_for(_slots.acquire(), 10)
        except asyncio.TimeoutError:
            outcome = "busy"
            raise ApiError("Other queries on connections are running: try again in a moment.") from None
        fut = asyncio.get_running_loop().run_in_executor(_pool, query_sync, c, sql, params, max_rows)
        fut.add_done_callback(lambda _: _slots.release())    # (the slot is free when the thread is, not when we stop waiting)
        try:
            out = await asyncio.wait_for(asyncio.shield(fut), QUERY_SECONDS + 20)
        except asyncio.TimeoutError:
            outcome = "timeout"
            raise ApiError(f"{name} didn't answer within {QUERY_SECONDS} seconds.") from None
        outcome = "ok"
        return out
    finally:
        audit.record(user.username, user.sub, via, "Queried a connection", pid, name,
                     detail={"sql": sql[:300], "outcome": outcome, "rows": len(out["rows"]) if out else 0})


# ── an HTTP API connection used from code: the request goes out from here with the stored credentials ──
# poldrix.connection("erp-api").post("/orders", json={...}): Studio adds the connection's auth, sends the request only to the
# connection's own scheme, host and port (under a REST connection's base path), follows no redirect (one could carry the
# credentials elsewhere), and masks the credentials in what comes back (an API that echoes a request's headers).
HTTP_KINDS = ("rest", "secret")
HTTP_METHODS = ("GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS")
HTTP_SECONDS, MAX_HTTP_SECONDS = 60, 300
MAX_HTTP_BODY, MAX_HTTP_ANSWER = 16 * 2**20, 32 * 2**20
# headers code doesn't set: HTTP's own, and the one the connection's auth goes in
HTTP_OWN_HEADERS = {"host", "content-length", "transfer-encoding", "connection", "te", "upgrade", "proxy-authorization",
                    "proxy-connection", "expect", "keep-alive", "trailer"}
_HEADER_NAME = re.compile(r"^[A-Za-z0-9!#$%&'*+.^_`|~-]{1,100}$")
_PATH_ODD = re.compile(r"[\s\\\x00-\x1f\x7f#]")
_http_pool = None
_http_slots = None
_NO_BODY = object()


def _http_auth(c: dict, auth: str | None) -> tuple[dict, dict, list[str]]:
    """(headers, query parameters) the connection's credentials go in, and every form of them to mask in answers. A REST
    connection's auth is its own (basic:<user>, bearer, header:<Name>, query:<param>, none); a secret connection's value goes
    where `auth` says, in the same words (bearer when not said)."""
    import base64
    if c["kind"] == "rest":
        if auth not in (None, "", c.get("username") or "none"):
            raise ApiError(f"{c['name']}'s auth is saved with the connection ({c.get('username') or 'none'}): leave auth out.")
        style = c.get("username") or "none"
    else:
        style = auth or "bearer"
        if style == "none" or not REST_AUTH.match(style):
            raise ApiError("auth: bearer, basic:<user>, header:<Header-Name> or query:<parameter> (where the secret goes).")
    kind, _, name = style.partition(":")
    secret = c.get("password") or ""
    if kind == "header" and name.lower() in RESERVED_HEADERS | HTTP_OWN_HEADERS:
        raise ApiError(f"{name} is a header HTTP itself uses: pick the API's key header (e.g. X-API-Key).")
    forms = [secret]
    if kind == "bearer":
        return {"Authorization": f"Bearer {secret}"}, {}, forms
    if kind == "basic":
        token = base64.b64encode(f"{name}:{secret}".encode()).decode()
        return {"Authorization": f"Basic {token}"}, {}, forms + [token, f"{name}:{secret}"]
    if kind == "header":
        return {name: secret}, {}, forms
    if kind == "query":
        return {}, {name: secret}, forms
    return {}, {}, []


MIN_SECRET = 8      # (a credential shorter than this can't be masked in an answer without masking ordinary text too)


def _masks(forms: list[str]) -> list[bytes]:
    """Each credential as it may come back: itself, percent-encoded (in a URL), escaped (in JSON, also with / as \\/); longest
    first."""
    import json
    import urllib.parse
    out = set()
    for v in forms:
        if v and len(v) >= MIN_SECRET:              # (request_sync refuses a shorter secret: it couldn't be masked)
            esc = json.dumps(v)[1:-1]
            out |= {v, urllib.parse.quote(v, safe=""), urllib.parse.quote_plus(v, safe=""), esc, esc.replace("/", "\\/")}
    return sorted((x.encode() for x in out), key=len, reverse=True)


def _mask(data: bytes, masks: list[bytes]) -> bytes:
    for m in masks:
        data = data.replace(m, b"***")
    return data


def _http_target(c: dict, path: str, params) -> str:
    """The request's path and query under the connection: a REST connection's base path, then `path` (never ".." out of
    it), its own query and `params`."""
    import urllib.parse
    path = str(path if path is not None else "")
    if len(path) > 8000 or _PATH_ODD.search(path) or "://" in path or path.startswith("//"):
        raise ApiError("path: the part after the connection's address (/v1/items?x=1), without spaces, backslashes or #; "
                       "the host is the connection's.")
    p, _, query = path.partition("?")
    if any(seg in (".", "..") for seg in urllib.parse.unquote(p).replace("\\", "/").split("/")):
        raise ApiError("path: no . or .. parts (requests stay under the connection's address).")
    base = (c.get("database") or "").rstrip("/") if c["kind"] == "rest" else ""
    full = base + "/" + p.lstrip("/") if p else (base or "/")
    pairs = urllib.parse.parse_qsl(query, keep_blank_values=True)
    if params:
        if isinstance(params, dict):
            items = params.items()
        elif isinstance(params, list) and all(isinstance(x, (list, tuple)) and len(x) == 2 for x in params):
            items = params
        else:
            raise ApiError("params: an object ({\"page\": 2}) or a list of [name, value] pairs.")
        for k, v in items:
            for x in (v if isinstance(v, list) else [v]):
                if x is None:
                    continue
                pairs.append((str(k), "true" if x is True else "false" if x is False else str(x)))
    return full + ("?" + urllib.parse.urlencode(pairs) if pairs else "")


def _http_headers(given, auth_headers: dict) -> dict:
    if given is None:
        return {}
    if not isinstance(given, dict) or len(given) > 50:
        raise ApiError("headers: an object of up to 50 {\"Name\": \"value\"}.")
    taken = {k.lower() for k in auth_headers}
    out = {}
    for k, v in given.items():
        k, v = str(k), "" if v is None else str(v)
        if not _HEADER_NAME.match(k) or len(v) > 8000 or re.search(r"[\r\n\x00]", v):
            raise ApiError(f"headers: {k[:60]!r} isn't a header name and value one can send.")
        if k.lower() in HTTP_OWN_HEADERS or k.lower() in taken:
            raise ApiError(f"headers: {k} is set by the connection or by HTTP itself.")
        out[k] = v
    return out


def _http_error(c: dict, e: Exception) -> str:
    """Why the request failed, in our words: never the exception's text, which quotes the URL (and a query's API key)."""
    t = f"{type(e).__name__} {e}".lower()
    at = f"{c['host']}:{c['port']}"
    if "timeout" in t or "timed out" in t:
        return f"{at} didn't answer in time."
    if "refused" in t:
        return f"{at} refused the connection (nothing listens there, or a firewall)."
    if any(w in t for w in ("certificate", "ssl", "tls", "handshake")):
        return (f"the secure connection to {at} failed (its certificate or TLS settings; an API on your own network "
                "without TLS: save the connection again with Plain HTTP).")
    if any(w in t for w in ("unreachable", "no route", "name or service", "resolve")):
        return f"{at} can't be reached from the platform."
    return f"calling {at} failed ({type(e).__name__})."


def request_sync(c: dict, method: str, path: str = "/", params=None, headers=None, body=_NO_BODY, data: bytes | None = None,
                 timeout: int = HTTP_SECONDS, auth: str | None = None) -> dict:
    """One HTTP request to the connection's API with its credentials (at the address the gateway checked): {status, reason,
    headers, text or base64}, the credentials masked in all of it. body: JSON to send; data: bytes as they are."""
    import base64
    import json
    import ssl
    import urllib3
    if c["kind"] not in HTTP_KINDS:
        raise ApiError("Only REST API and secret connections take HTTP requests; database connections run queries (.query).")
    method = str(method or "GET").upper()
    if method not in HTTP_METHODS:
        raise ApiError("method: " + ", ".join(HTTP_METHODS) + ".")
    timeout = max(1, min(int(timeout or HTTP_SECONDS), MAX_HTTP_SECONDS))
    auth_headers, auth_params, forms = _http_auth(c, auth)
    if forms and len(forms[0]) < MIN_SECRET:
        raise ApiError(f"This connection's secret is shorter than {MIN_SECRET} characters: an API that repeats it in its answer "
                       "couldn't have it masked, so it isn't sent from code. Give the connection a longer one (its admins).")
    masks = _masks(forms)
    target = _http_target(c, path, params)
    if auth_params:
        import urllib.parse
        target += ("&" if "?" in target else "?") + urllib.parse.urlencode(auth_params)
    head = _http_headers(headers, auth_headers)
    payload = None
    if body is not _NO_BODY and data is not None:
        raise ApiError("Send json or data, not both.")
    if body is not _NO_BODY:
        payload = json.dumps(body, ensure_ascii=False).encode()
        if not any(k.lower() == "content-type" for k in head):
            head["Content-Type"] = "application/json"
    elif data is not None:
        payload = bytes(data)
    if payload is not None and len(payload) > MAX_HTTP_BODY:
        raise ApiError(f"A request body up to {MAX_HTTP_BODY // 2**20} MB.")
    plain = is_plain(c)
    port = int(c["port"] or (80 if plain else 443))
    addr = check_host(c["host"], port)
    host_header = c["host"] + ("" if port == (80 if plain else 443) else f":{port}")
    head = {"Accept": "application/json, */*;q=0.5", "User-Agent": "Poldrix", **head, **auth_headers, "Host": host_header}
    t = urllib3.Timeout(connect=10, read=timeout)
    if plain:
        pool = urllib3.HTTPConnectionPool(addr or c["host"], port, timeout=t, retries=False, maxsize=1)
    else:                                          # (the checked address, with the name for SNI and the certificate)
        ctx = ssl.create_default_context()
        try:
            import certifi
            ctx.load_verify_locations(certifi.where())
        except ImportError:
            pass
        pool = urllib3.HTTPSConnectionPool(addr or c["host"], port, timeout=t, retries=False, maxsize=1, ssl_context=ctx,
                                           server_hostname=c["host"], assert_hostname=c["host"])
    deadline = time.monotonic() + timeout + 10
    try:
        try:
            r = pool.urlopen(method, target, body=payload, headers=head, redirect=False, retries=False, preload_content=False,
                             assert_same_host=True)
        except Exception as e:                     # noqa: BLE001 — urllib3's messages quote the URL: ours instead
            raise ApiError(_mask(_http_error(c, e).encode(), masks).decode()) from None
        try:
            chunks, size = [], 0
            while chunk := r.read(256 * 1024, decode_content=True):
                size += len(chunk)
                if size > MAX_HTTP_ANSWER:
                    raise ApiError(f"An answer over {MAX_HTTP_ANSWER // 2**20} MB: ask the API for less (a page, a filter).")
                if time.monotonic() > deadline:
                    raise ApiError(f"{c['host']}:{port} kept sending for over {timeout} seconds: ask for less, or raise timeout.")
                chunks.append(chunk)
        except ApiError:
            raise
        except Exception as e:                     # noqa: BLE001
            raise ApiError(_mask(_http_error(c, e).encode(), masks).decode()) from None
        finally:
            r.release_conn()
    finally:
        pool.close()
    raw = _mask(b"".join(chunks), masks)
    out_headers = {}
    for k, v in r.headers.items():
        k = k.lower()
        out_headers[k] = (out_headers[k] + ", " if k in out_headers else "") + _mask(v.encode("latin-1", "replace"), masks).decode("latin-1")
    out = {"status": r.status, "reason": _mask(str(r.reason or "").encode("latin-1", "replace"), masks).decode("latin-1")[:200],
           "headers": out_headers}
    try:
        out["text"] = raw.decode("utf-8")
    except UnicodeDecodeError:
        out["base64"] = base64.b64encode(raw).decode()
    return out


async def request(user, pid: str, name: str, method: str, path: str = "/", params=None, headers=None, body=_NO_BODY,
                  data: bytes | None = None, timeout: int = HTTP_SECONDS, auth: str | None = None, via: str = "api") -> dict:
    """An HTTP request to a REST API or secret connection of the workspace, as query() runs SQL: contributors and up, the
    workspace's own connections, audited whatever the outcome; at most 8 at a time on their own threads."""
    import concurrent.futures
    from . import audit, nbstore
    global _http_pool, _http_slots
    if not (await nbstore.access(user, pid))[1]:
        raise Forbidden("Contributors and up use connections from code; viewers don't.")
    c = get(pid, name, with_secret=True)
    if _http_pool is None:
        _http_pool, _http_slots = concurrent.futures.ThreadPoolExecutor(8, thread_name_prefix="conn-http"), asyncio.Semaphore(8)
    outcome, out = "error", None
    wait = max(1, min(int(timeout or HTTP_SECONDS), MAX_HTTP_SECONDS)) + 30
    try:
        try:
            await asyncio.wait_for(_http_slots.acquire(), 10)
        except asyncio.TimeoutError:
            outcome = "busy"
            raise ApiError("Other requests on connections are running: try again in a moment.") from None
        fut = asyncio.get_running_loop().run_in_executor(_http_pool, request_sync, c, method, path, params, headers, body, data, timeout, auth)
        fut.add_done_callback(lambda _: _http_slots.release())
        try:
            out = await asyncio.wait_for(asyncio.shield(fut), wait)
        except asyncio.TimeoutError:
            outcome = "timeout"
            raise ApiError(f"{name} didn't answer within {wait - 30} seconds.") from None
        outcome = "ok"
        return out
    finally:
        rpc = body.get("method") if isinstance(body, dict) and isinstance(body.get("method"), str) else None   # (JSON-RPC: what was called)
        audit.record(user.username, user.sub, via, "Called a connection's API", pid, name,
                     detail={"request": f"{str(method or 'GET').upper()[:10]} {str(path or '/').split('?')[0][:150]}",
                             **({"rpc": rpc[:60]} if rpc else {}), "outcome": outcome, "status": out["status"] if out else ""})
