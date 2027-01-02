"""Real-time (Fabric "Real-Time Intelligence"): event streams on Apache Kafka, an eventhouse on
RisingWave, results streamed into the lakehouse.

Per workspace (tag = last 12 hex digits of the project id):
* Kafka: SCRAM user `ws-<tag>` with read/write ACLs on topics and groups prefixed `ws.<tag>.`: Studio's and
  RisingWave's, never shown. Apps send and read with named Kafka keys (kafkakeys.py).
* RisingWave: database `ws_<tag>`, users `ws_<tag>_rw` (contributors) and `ws_<tag>_ro`
  (viewers: SELECT only), and two secrets owned by the rw user: the Kafka password and the
  workspace identity's client credential. Definitions only ever show `secret <name>`;
  RisingWave sits on an internal network, so a secret can't be sent anywhere outside.
* Sinks write Iceberg tables through Lakekeeper *as the workspace identity* (vended
  credentials), so lakehouse permissions apply as everywhere else.
"""
import asyncio
import json
import re
import secrets
import time

import psycopg

from . import config, crypto, db
from .services import ApiError

KAFKA_INTERNAL = "kafka:9092"
KAFKA_PUBLIC = f"kafka.{config.DOMAIN}:9093"
RW = {"host": "risingwave", "port": 4566}
IDENT = re.compile(r"^[a-z][a-z0-9_]{0,62}$")
# Every sink commit adds a snapshot plus small data files (and, for upsert, two delete files).
# Committing once a minute and expiring snapshots older than an hour keeps a table readable;
# Studio compacts the files (maintain_sinks) because RisingWave's own compaction needs a
# dedicated Iceberg compactor node.
SINK_UPKEEP = {"commit_checkpoint_interval": "60", "enable_snapshot_expiration": "true",
               "snapshot_expiration_max_age_millis": "3600000",
               "snapshot_expiration_retain_last": "5"}
MAINTAIN_EVERY = 1800

SCHEMA = """
create table if not exists realtime (
  project_id text primary key, tag text, kafka_user text, kafka_password text,
  rw_password text, ro_password text, shown integer not null default 0);
create table if not exists kafka_users_left (username text primary key, at real);
create table if not exists kafka_keys_left (username text primary key, at real);
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        cols = {r[1] for r in c.execute("pragma table_info(realtime)")}
        if "shown" not in cols:
            c.execute("alter table realtime add column shown integer not null default 0")
        if "retired" not in cols:          # when the workspace password stopped being one anyone saw (null: it was shown, before Kafka keys)
            c.execute("alter table realtime add column retired real")


def tag_for(pid: str) -> str:
    return pid.replace("-", "")[-12:]


def info(pid):
    rows = db.q("select * from realtime where project_id=?", pid)
    if not rows:
        return None
    r = rows[0]
    for k in ("kafka_password", "rw_password", "ro_password"):
        r[k] = crypto.unseal(r[k])
    t = r["tag"]
    r.update(database=f"ws_{t}", rw_user=f"ws_{t}_rw", ro_user=f"ws_{t}_ro", prefix=f"ws.{t}.",
             bootstrap=KAFKA_PUBLIC)
    return r


# ── RisingWave ──────────────────────────────────────────────────────────
def _rw_exec(user, password, database, statements, fetch_last=False, limit=500):
    with psycopg.connect(**RW, user=user, password=password, dbname=database, autocommit=True,
                         connect_timeout=10) as c:
        cur = c.cursor()
        res = None
        for sql in statements:
            cur.execute(sql)
        if fetch_last and cur.description:                 # (Studio's own queries; people's: people())
            res = ([d.name for d in cur.description], cur.fetchmany(limit))
        return res


async def rw(user, password, database, statements, fetch_last=False, limit=500):
    try:
        return await asyncio.to_thread(_rw_exec, user, password, database, statements, fetch_last, limit)
    except psycopg.Error as e:
        raise ApiError(rw_error(str(e)) or repr(e))


async def people(who: str, user, password, database, query: str, limit: int = 500):
    """(columns, rows) of somebody's SQL, or None when it gives none (dbapart.py)."""
    from . import dbapart, dbwork
    from .services import MAX_RESULT
    try:
        cols, rows, _ = await dbapart.run(who, {
            "connect": {**RW, "user": user, "password": password, "dbname": database, "autocommit": True, "connect_timeout": 10},
            "before": [], "sql": query, "limit": limit, "most": MAX_RESULT, "commit": False, "cut": dbwork.plain(query)}, 3600)
    except (dbapart.Failed, dbapart.BadLogin) as e:
        raise ApiError(rw_error(str(e)) or repr(e)) from None
    except ApiError as e:                                  # (too large)
        raise ApiError(str(e) if dbwork.plain(query) else f"{e} What the statement changed may be done: look before you run it again.") from None
    return (cols, rows) if cols else None


def rw_error(text: str) -> str:
    """The line of a RisingWave error that says what went wrong: its last cause, not the bug-report
    trailer a panic ends with (only a GitHub link) and not the SQL pointer trailer (`LINE N:` / `^`)."""
    lines = [x.strip() for x in text.strip().splitlines()]
    cut = next((i for i, x in enumerate(lines) if x.startswith("This is a bug") or re.match(r"^LINE\s+\d+:", x)), len(lines))
    lines = [x for x in lines[:cut] if x and not re.match(r"^https?://\S+$", x) and not re.match(r"^\^+$", x)]
    panic = next((x for x in lines if "panicked" in x.lower()), "")
    if panic:
        return f"{panic} (a RisingWave bug: write the query another way)"
    return lines[-1] if lines else ""


def _q(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


async def _root(database, statements, fetch_last=False):
    return await rw("root", config.RISINGWAVE_ROOT_PASSWORD, database, statements, fetch_last)


DROP_ORDER = (("rw_sinks", "SINK"), ("rw_materialized_views", "MATERIALIZED VIEW"), ("rw_tables", "TABLE"), ("rw_sources", "SOURCE"))


async def _drop_jobs(database: str):
    """Every sink, materialized view, table and source of a workspace's database dropped on its own, in that order (what
    depends on something goes before it). Whatever fails is left to the DROP DATABASE … CASCADE after."""
    def go():
        try:
            c = psycopg.connect(**RW, user="root", password=config.RISINGWAVE_ROOT_PASSWORD, dbname=database, autocommit=True, connect_timeout=10)
        except psycopg.Error:
            return                                         # (no such database: nothing to drop)
        from psycopg import sql as S
        with c:
            for catalog, kind in DROP_ORDER:
                try:
                    rows = c.execute(f"SELECT s.name, o.name FROM rw_catalog.{catalog} o JOIN rw_catalog.rw_schemas s ON s.id = o.schema_id "
                                     "WHERE s.name NOT IN ('rw_catalog', 'pg_catalog', 'information_schema')").fetchall()
                except psycopg.Error:
                    continue
                for schema, name in rows:
                    try:
                        c.execute(S.SQL("DROP " + kind + " IF EXISTS {} CASCADE").format(S.Identifier(schema, name)))
                    except psycopg.Error as e:
                        print(f"studio: dropping {kind.lower()} {schema}.{name} in {database}: {str(e).splitlines()[0][:200]}", flush=True)
    await asyncio.wait_for(asyncio.to_thread(go), 180)


async def refresh_kafka_jobs(database: str) -> list[str]:
    """Every Kafka source, table and sink of a workspace's database told the kafka_password secret again (ALTER … CONNECTOR
    WITH): RisingWave reads a secret when a job starts, so after ALTER SECRET the running ones (and their split
    enumerators) keep the old password and fail to sign in, retrying for good, until this. What couldn't be told: [name]."""
    def go():
        try:
            c = psycopg.connect(**RW, user="root", password=config.RISINGWAVE_ROOT_PASSWORD, dbname=database, autocommit=True, connect_timeout=10)
        except psycopg.Error:
            return []
        from psycopg import sql as S
        left = []
        with c:
            jobs = []
            try:
                for name, schema, table_id in c.execute(
                        "SELECT o.name, s.name, o.associated_table_id FROM rw_catalog.rw_sources o JOIN rw_catalog.rw_schemas s ON s.id = o.schema_id "
                        "WHERE lower(o.connector) = 'kafka'").fetchall():
                    jobs.append(("TABLE" if table_id else "SOURCE", schema, name))
                for name, schema in c.execute(
                        "SELECT o.name, s.name FROM rw_catalog.rw_sinks o JOIN rw_catalog.rw_schemas s ON s.id = o.schema_id "
                        "WHERE lower(o.connector) = 'kafka'").fetchall():
                    jobs.append(("SINK", schema, name))
            except psycopg.Error as e:
                print(f"studio: Kafka jobs of {database} not listed: {str(e).splitlines()[0][:200]}", flush=True)
                return ["(all)"]
            for kind, schema, name in jobs:
                try:
                    c.execute(S.SQL("ALTER " + kind + " {} CONNECTOR WITH (properties.sasl.password = secret kafka_password)")
                              .format(S.Identifier(schema, name)))
                except psycopg.Error as e:
                    left.append(name)
                    print(f"studio: {kind.lower()} {schema}.{name} in {database} kept its old Kafka password: {str(e).splitlines()[0][:200]}", flush=True)
        return left
    return await asyncio.wait_for(asyncio.to_thread(go), 180)


# ── Kafka ───────────────────────────────────────────────────────────────
def _kadmin():
    from confluent_kafka.admin import AdminClient
    return AdminClient({"bootstrap.servers": KAFKA_INTERNAL, "security.protocol": "SASL_PLAINTEXT",
                        "sasl.mechanism": "PLAIN", "sasl.username": "admin",     # (PLAIN: deploy/kafka.properties)
                        "sasl.password": config.KAFKA_ADMIN_PASSWORD})


SCRAM_ITERATIONS = 8192


async def kafka_login(user: str, password: str):
    """Make a Kafka login (SCRAM-SHA-256), or give it a new password."""
    from confluent_kafka.admin import ScramCredentialInfo, ScramMechanism, UserScramCredentialUpsertion
    up = UserScramCredentialUpsertion(user, ScramCredentialInfo(ScramMechanism.SCRAM_SHA_256, SCRAM_ITERATIONS), password.encode())
    try:
        await asyncio.to_thread(_admin_call, lambda a: a.alter_user_scram_credentials([up]))
    except Exception as e:                                     # noqa: BLE001 — said as Studio's error
        raise ApiError(f"Kafka login {user}: {e}"[:300]) from e


async def drop_kafka_login(user: str):
    """A Kafka login goes (gone already: fine)."""
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import ScramMechanism, UserScramCredentialDeletion
    def go(a):
        try:
            _wait(a.alter_user_scram_credentials([UserScramCredentialDeletion(user, ScramMechanism.SCRAM_SHA_256)]))
        except KafkaException as e:
            if e.args[0].code() != KafkaError.RESOURCE_NOT_FOUND:
                raise
    try:
        await asyncio.to_thread(_admin_call, go)
    except Exception as e:                                     # noqa: BLE001
        raise ApiError(f"Kafka login {user} not deleted: {e}"[:300]) from e


async def kafka_logins() -> set[str]:
    """Every Kafka login (admin's too)."""
    def go():
        a = _kadmin()                                          # (kept until the answer: a client let go cancels its calls)
        return set(a.describe_user_scram_credentials().result(timeout=30))
    return await asyncio.to_thread(go)


def _acls(prefix, user):
    """The workspace's own login (RisingWave's): what an app's key gets, and deleting its consumer groups. RisingWave deletes a
    dropped source's group; refused, its Kafka admin client stays behind (3.1). Apps' keys don't get it: an app could delete
    RisingWave's groups."""
    from confluent_kafka.admin import AclBinding, AclOperation, AclPermissionType, ResourcePatternType, ResourceType
    from .kafkakeys import acls
    return acls(user, prefix) + [AclBinding(ResourceType.GROUP, prefix, ResourcePatternType.PREFIXED, f"User:{user}", "*",
                                            AclOperation.DELETE, AclPermissionType.ALLOW)]


def forget_clients(pid: str):
    """Kafka clients kept for a workspace (its password changed)."""
    from . import eventkeys
    eventkeys._producers.pop(pid, None)


def _wait(futures):
    for f in futures.values():
        f.result(timeout=30)


def _admin_call(fn):
    """Run fn(admin) with the AdminClient kept alive until its futures resolve."""
    a = _kadmin()
    out = fn(a)
    if isinstance(out, dict):
        _wait(out)
    return out


# ── provisioning ────────────────────────────────────────────────────────
async def enable(pid: str, identity: dict | None):
    """Idempotent. `identity` is the workspace identity (pipelines.identity(pid))."""
    if identity is None:
        raise ApiError("Enable pipelines first: real-time sinks write as the workspace identity.")
    r = info(pid)
    if r is None:
        t = tag_for(pid)
        db.x("insert into realtime (project_id, tag, kafka_user, kafka_password, rw_password, ro_password, retired) "
             "values (?,?,?,?,?,?,?)", pid, t, f"ws-{t}",
             *(crypto.seal(secrets.token_urlsafe(24)) for _ in range(3)), time.time())     # (never shown: nothing to retire)
        r = info(pid)
    # Kafka user + ACLs (a login kept from when real-time was turned off before: replaced)
    if db.q("select 1 from kafka_users_left where username=?", r["kafka_user"]):
        db.x("delete from kafka_users_left where username=?", r["kafka_user"])
    await kafka_login(r["kafka_user"], r["kafka_password"])
    await asyncio.to_thread(_admin_call, lambda a: a.create_acls(_acls(r["prefix"], r["kafka_user"])))
    # RisingWave database, users, grants
    dbn, rwu, rou = r["database"], r["rw_user"], r["ro_user"]
    exists = await _root("dev", [f"SELECT 1 FROM rw_catalog.rw_databases WHERE name = {_q(dbn)}"], True)
    if not exists[1]:
        await _root("dev", [f"CREATE DATABASE {dbn}"])
    users = {u for (u,) in (await _root("dev", ["SELECT name FROM rw_catalog.rw_users"], True))[1]}
    for u, pw in ((rwu, r["rw_password"]), (rou, r["ro_password"])):
        if u not in users:
            await _root("dev", [f"CREATE USER {u} WITH PASSWORD {_q(pw)}"])
    await _root(dbn, [f"GRANT ALL PRIVILEGES ON DATABASE {dbn} TO {rwu}",
                      f"GRANT ALL PRIVILEGES ON SCHEMA public TO {rwu}",
                      f"GRANT CONNECT ON DATABASE {dbn} TO {rou}",
                      f"GRANT USAGE ON SCHEMA public TO {rou}"])
    # secrets, owned by the rw user (referenced in its connectors; values never shown)
    names = {n for (n,) in (await rw(rwu, r["rw_password"], dbn,
                                     ["SELECT name FROM rw_catalog.rw_secrets"], True))[1]}
    want = {"kafka_password": r["kafka_password"],
            "workspace_identity": f"{identity['client_id']}:{identity['secret']}"}
    for name, value in want.items():
        stmt = "ALTER" if name in names else "CREATE"
        await rw(rwu, r["rw_password"], dbn,
                 [f"{stmt} SECRET {name} WITH (backend = 'meta') AS {_q(value)}"])
    return r


def mark_shown(pid: str):
    db.x("update realtime set shown=1 where project_id=?", pid)


async def in_use(pid: str, has_topics: bool) -> bool:
    """Whether the eventhouse is listed as a workspace item. Every workspace gets one in the
    background (eventstreams need it), but like Fabric's it shows only once it's used: created
    from New item, or holding a table, source, view or sink, or the workspace has an eventstream.
    Once shown it stays shown."""
    r = info(pid)
    if r is None:
        return False
    if r.get("shown"):
        return True
    used = has_topics
    if not used:
        try:
            res = await rw(r["ro_user"], r["ro_password"], r["database"], [
                "SELECT count(*) FROM rw_catalog.rw_relations WHERE schema_id = "
                "(SELECT id FROM rw_catalog.rw_schemas WHERE name = 'public')"], True)
            used = bool(res[1] and res[1][0][0])
        except ApiError:
            return False
    if used:
        mark_shown(pid)
    return used


async def kafka_ready():
    """Kafka answers, or ApiError: what removes a workspace's or eventstream's Kafka part (keys, topics, rights) waits for it,
    so nothing is said gone that a holder of a key can still use (the recycle bin tries again)."""
    try:
        await asyncio.to_thread(lambda: _kadmin().list_topics(timeout=10))
    except Exception:                                          # noqa: BLE001
        raise ApiError("Kafka isn't answering: its keys, topics and rights are removed once it does (tried again later).") from None


async def disable(pid: str):
    r = info(pid)
    if r is None:
        return
    from . import kafkakeys
    await kafka_ready()
    await kafkakeys.forget(pid)
    def kafka_cleanup():
        a = _kadmin()
        topics = [t for t in a.list_topics(timeout=10).topics if t.startswith(r["prefix"])]
        if topics:
            _wait(a.delete_topics(topics))
        from confluent_kafka.admin import AclBindingFilter, ResourcePatternType, ResourceType, AclOperation, AclPermissionType
        _wait(a.delete_acls([AclBindingFilter(rt, r["prefix"], ResourcePatternType.PREFIXED,
                                              f"User:{r['kafka_user']}", "*", AclOperation.ANY,
                                              AclPermissionType.ANY)
                             for rt in (ResourceType.TOPIC, ResourceType.GROUP)]))
    # streaming jobs first: with their Kafka user gone first, RisingWave's Kafka clients keep
    # retrying with dead credentials even after the database is dropped (leaked until restart).
    # Each job on its own before the database (sinks, then views, tables, sources): a DROP DATABASE
    # CASCADE alone leaves some sources' Kafka clients running (RisingWave 3.1).
    await _drop_jobs(r["database"])
    try:
        await _root("dev", [f"DROP DATABASE IF EXISTS {r['database']} CASCADE"])
    except ApiError:
        await _root("dev", [f"DROP DATABASE IF EXISTS {r['database']}"])
    try:
        await asyncio.to_thread(kafka_cleanup)
    except Exception as e:                                     # noqa: BLE001 — leftovers are said, not hidden
        print(f"studio: Kafka topics/ACLs of {pid} not all removed: {e!r}", flush=True)
    # The login itself stays until RisingWave next starts: a Kafka client RisingWave left behind (a dropped source's admin client)
    # keeps signing in with it, and fails every few seconds once it's gone. Its ACLs are gone above, and only RisingWave has its
    # password (this row goes now): it reaches nothing. purge_kafka_users deletes it after RisingWave's next start.
    db.x("insert or replace into kafka_users_left (username, at) values (?, ?)", r["kafka_user"], time.time())
    for u in (r["rw_user"], r["ro_user"]):
        try:
            await _root("dev", [f"DROP USER IF EXISTS {u}"])
        except ApiError:
            pass
    db.x("delete from realtime where project_id=?", pid)
    from . import eventkeys
    eventkeys.forget(pid)


# ── event streams ───────────────────────────────────────────────────────
async def topics(pid) -> list[dict]:
    r = info(pid)
    md = await asyncio.to_thread(_admin_call, lambda a: a.list_topics(timeout=10))
    from . import recycle
    gone = recycle.names(pid, "eventstream")
    return sorted(({"name": n, "short": n[len(r["prefix"]):], "partitions": len(t.partitions)}
                   for n, t in md.topics.items() if n.startswith(r["prefix"]) and n[len(r["prefix"]):] not in gone),
                  key=lambda t: t["name"])


async def check_deletable(pid, short: str, can_write: bool) -> str:
    """An eventstream's topic. Refused while eventhouse tables still read from it: they'd break silently."""
    r = info(pid)
    if r is None:
        raise ApiError("Real-time isn't enabled in this workspace.")
    topic = r["prefix"] + short
    if not re.match(r"^[a-z0-9][a-z0-9._-]{0,100}$", short):
        raise ApiError("Not an eventstream of this workspace.")
    if sinks := await feeding_stream(pid, topic, strict=True):
        raise ApiError(f"The eventhouse writes to this eventstream ({', '.join(n for n, _ in sinks)}): drop that first (in the eventhouse: DROP SINK …).")
    feeding = await tables_for_topic(pid, topic, can_write)
    if feeding:
        raise ApiError(f"Eventhouse table(s) {', '.join(feeding)} read from this eventstream: drop them first "
                       "(in the eventhouse: DROP TABLE …).")
    if short not in {t["short"] for t in await topics(pid)}:
        raise ApiError("Not an eventstream of this workspace.")
    return topic


async def drop_topic(pid, short: str):
    """The topic gone (one that's gone already is fine: a purge tried again after a failure part-way)."""
    r = info(pid)
    if r:
        from confluent_kafka import KafkaError, KafkaException
        try:
            await asyncio.to_thread(_admin_call, lambda a: a.delete_topics([r["prefix"] + short]))
        except KafkaException as e:
            if not (e.args and getattr(e.args[0], "code", lambda: None)() == KafkaError.UNKNOWN_TOPIC_OR_PART):
                raise


async def create_topic(pid, short: str, partitions=1):
    if not re.match(r"^[a-z0-9][a-z0-9._-]{0,100}$", short):
        raise ApiError("Topic names: lowercase letters, digits, '.', '_' and '-'.")
    from confluent_kafka.admin import NewTopic
    from . import recycle
    if short in recycle.names(pid, "eventstream"):
        raise ApiError(f"A deleted eventstream called {short} is in the recycle bin: restore it, delete it for good, or use another name.")
    name = info(pid)["prefix"] + short
    await asyncio.to_thread(_admin_call, lambda a: a.create_topics(
        [NewTopic(name, num_partitions=partitions, replication_factor=1)]))
    return name


def _client_conf(r, internal=True):
    return {"bootstrap.servers": KAFKA_INTERNAL, "security.protocol": "SASL_PLAINTEXT",
            "sasl.mechanism": "SCRAM-SHA-256", "sasl.username": r["kafka_user"],
            "sasl.password": r["kafka_password"]}


async def produce(pid, topic, value: str):
    r = info(pid)
    if not topic.startswith(r["prefix"]):
        raise ApiError("not a topic of this workspace")
    def go():
        from confluent_kafka import Producer
        p = Producer(_client_conf(r))
        p.produce(topic, value.encode())
        if p.flush(15) != 0:
            raise ApiError("message not delivered")
    await asyncio.to_thread(go)
    from . import observatory
    observatory.streamed(pid, topic, 1)


async def produce_many(pid, topic, values: list[str], key_field: str = "") -> int:
    """Several JSON messages in one producer session (agents, the MCP server)."""
    r = info(pid)
    if not topic.startswith(r["prefix"]):
        raise ApiError("not a topic of this workspace")
    def go():
        import json as _json
        from confluent_kafka import Producer
        p = Producer(_client_conf(r))
        errors = []                                  # (what the broker refused: said, never taken for delivered)
        for v in values:
            key = None
            if key_field:
                try:
                    key = str(_json.loads(v).get(key_field, "")).encode() or None
                except (ValueError, AttributeError):
                    key = None
            p.produce(topic, v.encode(), key=key, on_delivery=lambda err, msg: errors.append(err) if err else None)
            p.poll(0)
        if p.flush(30) != 0:
            raise ApiError("not every message was delivered")
        if errors:
            raise ApiError(f"{len(errors)} message(s) weren't taken: {errors[0]}")
        return len(values)
    n = await asyncio.to_thread(go)
    from . import observatory
    if not topic.endswith(".workspace_events"):          # (the workspace's own events: they're on the screen already)
        observatory.streamed(pid, topic, n)
    return n


FLOW = {"hour": ("Hour", 60, 60), "day": ("Day", 900, 96), "week": ("7 days", 3 * 3600, 56)}      # (label, seconds per slot, slots)


def slots(bounds: list[dict], ends: dict) -> list[int]:
    """How many events came between each two moments: from the offsets at them, per partition (-1 or missing: nothing came since)."""
    at = [sum(max(lo, min(hi, b[p])) if b.get(p, -1) >= 0 else hi for p, (lo, hi) in ends.items()) for b in bounds]
    at.append(sum(hi for _, hi in ends.values()))
    return [max(0, b - a) for a, b in zip(at, at[1:])]


async def flow(pid, topic: str, range_: str) -> dict:
    """An eventstream's events per slot of time, asked of the broker (nothing is sampled or kept)."""
    import time as _t
    r = info(pid)
    if not topic.startswith(r["prefix"]):
        raise ApiError("not a topic of this workspace")
    _, secs, n = FLOW[range_]
    now = _t.time()
    starts = [(now // secs - (n - 1 - i)) * secs for i in range(n)]

    def go():
        from confluent_kafka import Consumer, TopicPartition
        c = Consumer({**_client_conf(r), "group.id": f"{r['prefix']}studio-peek", "enable.auto.commit": False})
        try:
            parts = list(c.list_topics(topic, timeout=10).topics[topic].partitions)
            ends = {p: c.get_watermark_offsets(TopicPartition(topic, p), timeout=10) for p in parts}
            bounds = [{t.partition: t.offset for t in c.offsets_for_times([TopicPartition(topic, p, int(s * 1000)) for p in parts], timeout=10)} for s in starts]
            cut = None
            first = [TopicPartition(topic, p, lo) for p, (lo, hi) in ends.items() if lo and hi > lo]
            if first:                                        # (older ones are gone: what's kept starts here)
                c.assign(first)
                got = {}
                for _ in range(25):
                    m = c.poll(0.2)
                    if m is not None and not m.error():
                        got.setdefault(m.partition(), m.timestamp()[1] / 1000)
                        if len(got) == len(first):
                            break
                cut = max(got.values(), default=None)
            return bounds, ends, cut
        finally:
            c.close()
    bounds, ends, cut = await asyncio.to_thread(go)
    counts = slots(bounds, ends)
    per = {60: "minute", 900: "15 minutes", 10800: "3 hours"}[secs]
    return {"slots": [{"at": s, "n": k} for s, k in zip(starts, counts)], "total": sum(counts), "per": per, "cut": cut if cut and cut > starts[0] else None}


async def numbers(pid, topic: str) -> dict:
    """An eventstream in numbers: events kept, per minute / hour / day, the newest, and how far behind
    each Kafka reader is (groups with committed positions)."""
    import time as _t
    r = info(pid)
    if not topic.startswith(r["prefix"]):
        raise ApiError("not a topic of this workspace")

    def go():
        from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, TopicPartition
        c = Consumer({**_client_conf(r), "group.id": f"{r['prefix']}studio-peek", "enable.auto.commit": False})
        try:
            parts = list(c.list_topics(topic, timeout=10).topics[topic].partitions)
            ends = {p: c.get_watermark_offsets(TopicPartition(topic, p), timeout=10) for p in parts}

            def since(secs):
                at = int((_t.time() - secs) * 1000)
                got = c.offsets_for_times([TopicPartition(topic, p, at) for p in parts], timeout=10)
                return sum(max(0, ends[t.partition][1] - t.offset) for t in got if t.offset >= 0)       # (-1: nothing since)
            out = {"events": sum(hi - lo for lo, hi in ends.values()), "total": sum(hi for _, hi in ends.values()), "partitions": len(parts),
                   "minute": since(60), "hour": since(3600), "day": since(86400), "newest": None, "readers": []}
            last = [TopicPartition(topic, p, hi - 1) for p, (lo, hi) in ends.items() if hi > lo]
            if last:
                c.assign(last)
                for _ in range(20):
                    m = c.poll(0.2)
                    if m is not None and not m.error():
                        out["newest"] = max(out["newest"] or 0, m.timestamp()[1] / 1000)
                        if out["newest"] and len(parts) == 1:
                            break
        finally:
            c.close()
        a = _kadmin()
        groups = [g.group_id for g in a.list_consumer_groups(request_timeout=10).result().valid
                  if g.group_id.startswith(r["prefix"]) and not g.group_id.endswith("studio-peek")]
        for g in groups[:20]:
            try:
                got = a.list_consumer_group_offsets([ConsumerGroupTopicPartitions(g, [TopicPartition(topic, p) for p in parts])])[g].result(10)
            except Exception:                  # noqa: BLE001 — one group never hides the others
                continue
            pos = {t.partition: t.offset for t in got.topic_partitions if t.offset is not None and t.offset >= 0}
            if pos:
                out["readers"].append({"group": g.removeprefix(r["prefix"]), "behind": sum(max(0, ends[p][1] - o) for p, o in pos.items())})
        return out
    return await asyncio.to_thread(go)


async def read_from(pid, short: str, offsets: dict | None, limit: int, max_bytes: int):
    """(events as (text, time), the offsets after them, stopped at a limit?) of a stream from these
    offsets on; with offsets None: just where it ends now."""
    r = info(pid)
    topic = r["prefix"] + short

    def go():
        from confluent_kafka import Consumer, TopicPartition
        c = Consumer({**_client_conf(r), "group.id": f"{r['prefix']}studio-peek", "enable.auto.commit": False})
        try:
            at, parts, left = {}, [], 0
            for p in c.list_topics(topic, timeout=10).topics[topic].partitions:
                lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
                was = hi if offsets is None else int(offsets.get(str(p), 0))
                start = lo if was > hi else max(lo, was)           # (past its end: the stream was made anew)
                at[str(p)] = start
                if start < hi:
                    parts.append(TopicPartition(topic, p, start))
                    left += hi - start
            out, size, full = [], 0, False
            if parts and offsets is not None:
                c.assign(parts)
                end = time.monotonic() + 15
                while left > 0 and time.monotonic() < end:
                    m = c.poll(0.5)
                    if m is None or m.error():
                        continue
                    v = m.value() or b""
                    if len(out) >= limit or (out and size + len(v) > max_bytes):
                        full = True
                        break
                    out.append((v[:max_bytes].decode(errors="replace"), m.timestamp()[1] / 1000))
                    size += len(v)
                    at[str(m.partition())] = m.offset() + 1
                    left -= 1
            return out, at, full
        finally:
            c.close()
    return await asyncio.to_thread(go)


async def peek(pid, topic, n=10) -> list[str]:
    """Last n messages of a topic, read as the workspace's Kafka user."""
    return [text for text, _ in await peek_at(pid, topic, n)]


async def peek_at(pid, topic, n=10) -> list[tuple[str, float | None]]:
    """peek, each with when the broker got it (None: it doesn't say), oldest first."""
    r = info(pid)
    if not topic.startswith(r["prefix"]):
        raise ApiError("not a topic of this workspace")
    def go():
        from confluent_kafka import Consumer, TopicPartition
        c = Consumer({**_client_conf(r), "group.id": f"{r['prefix']}studio-peek",
                      "enable.auto.commit": False})
        try:
            md = c.list_topics(topic, timeout=10).topics[topic]
            parts, expected = [], 0
            for p in md.partitions:
                lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
                parts.append(TopicPartition(topic, p, max(lo, hi - n)))
                expected += hi - max(lo, hi - n)
            c.assign(parts)
            out, empty = [], 0
            for _ in range(max(50, min(expected, 2 * n) + 20)):        # (one message a poll; quiet polls: the end)
                m = c.poll(0.2)
                if m is not None and not m.error():
                    out.append(((m.value() or b"").decode(errors="replace"), m.timestamp()[1] / 1000 if m.timestamp()[1] > 0 else None))
                    empty = 0
                else:
                    empty += 1
                if len(out) >= min(expected, n * len(parts)) or (out and empty >= 10):
                    break
            return sorted(out, key=lambda x: x[1] or 0)[-n:]      # (partitions come one after the other)
        finally:
            c.close()
    return await asyncio.to_thread(go)


_MOMENT = re.compile(r"^\d{4}-\d\d-\d\d([T ]\d\d:\d\d.*)?$")


def _short(v, most: int = 110) -> str:
    v = str(v)
    return v if len(v) <= most else v[:most - 1].rstrip() + "…"


def event_table(msgs: list[tuple[str, float | None]], first: list[str] = (), most: int = 4) -> dict:
    """Events as a table, newest first: {"cols": up to `most` fields, "rows": [{"at", "cells", "full": the whole event}]}. Nothing is assumed of
    what they hold: the fields in `first` (what the stream's alerts test) come before others, plain values that most events have
    before long codes and moments, and a field that holds sentences (a message) always gets a column, the last; an event that isn't
    a JSON object is shown as its text."""
    from . import streamrules
    events, seen = [streamrules._json(text) for text, _ in msgs], {}
    objects = [e for e in events if isinstance(e, dict)]
    for e in objects:
        for k, v in e.items():
            if v not in (None, "") and not isinstance(v, (dict, list)):
                seen.setdefault(str(k), []).append(str(v))
    code = lambda vs: all((len(v) > 20 and not re.search(r"\s", v)) or _MOMENT.match(v) for v in vs)               # noqa: E731
    named = [f for f in dict.fromkeys(first) if any(streamrules.field(e, f) is not None for e in objects)]
    rest = sorted((k for k, vs in seen.items() if k not in named and len(vs) * 2 >= len(objects)), key=lambda k: code(seen[k]))
    cols = (named + rest)[:most]
    prose = [k for k in rest if sum(len(v) > 30 and v.count(" ") > 3 for v in seen[k]) * 2 > len(seen[k])]
    said = max(prose, key=lambda k: sum(map(len, seen[k])) / len(seen[k]), default=None)      # (a message rather than its subject)
    if said:
        cols = [c for c in cols if c != said] + [said]
    rows = [{"at": at, "text": "" if isinstance(e, dict) else text[:300], "full": json.dumps(e, indent=2, ensure_ascii=False) if e is not None else text,
             "cells": [_short(streamrules.said(e[c] if c in e else streamrules.field(e, c))) for c in cols] if isinstance(e, dict) else []} for (text, at), e in zip(msgs, events)]
    return {"cols": cols, "rows": rows[::-1]}


# ── eventhouse ──────────────────────────────────────────────────────────
MAX_SQL = 500_000                     # characters


async def sql(pid, can_write: bool, query: str, limit: int = 500):
    """People's SQL on the workspace's eventhouse (never the cluster's system views: rwguard)."""
    from . import rwguard
    if len(query or "") > MAX_SQL:
        raise ApiError(f"The eventhouse's SQL is at most {MAX_SQL:,} characters (events come in through an eventstream).")
    if (bad := rwguard.blocked(query) or rwguard.outbound(query)):
        raise ApiError(rwguard.message(bad))
    if uses_secret(query):
        raise ApiError("The eventhouse's secrets (the workspace identity's credential, the Kafka password) are Studio's own: "
                       "a source over a lakehouse table is made with read_lakehouse_table_in_eventhouse (it checks the table's "
                       "rules), one over an eventstream with ingest_eventstream.")
    r = info(pid)
    u, pw = (r["rw_user"], r["rw_password"]) if can_write else (r["ro_user"], r["ro_password"])
    res = await people(pid, u, pw, r["database"], query, limit)
    if can_write:
        await _grant_readers(r)
    return res or ([], [])


def uses_secret(query: str) -> bool:
    """People's SQL naming one of the database's secrets (`… = secret workspace_identity`), or making, changing or dropping
    one: the secrets are owned by the login contributors' SQL runs as, so a source made with the workspace identity's
    credential would read tables past their rules and show them to every eventhouse reader (rtlake.create refuses those)."""
    from . import rwguard
    return any(_names_secret(s) for s in rwguard.readings(query))


def _names_secret(s: str) -> bool:
    return bool(re.search(r"=\s*secret\s+[a-z_]", s) or re.search(r"\bsecret\s+(?:workspace_identity|kafka_password)\b", s)
                or re.search(r"\b(?:create|alter|drop)\s+(?:or\s+replace\s+)?secrets?\b", s))


async def _grant_readers(r):
    await rw(r["rw_user"], r["rw_password"], r["database"], [
        f"GRANT SELECT ON ALL TABLES IN SCHEMA public TO {r['ro_user']}",
        f"GRANT SELECT ON ALL MATERIALIZED VIEWS IN SCHEMA public TO {r['ro_user']}",
        f"GRANT SELECT ON ALL SOURCES IN SCHEMA public TO {r['ro_user']}"])


async def relations(pid) -> list[str]:
    """Tables and (materialized) views people can chart."""
    r = info(pid)
    if r is None:
        return []
    res = await rw(r["ro_user"], r["ro_password"], r["database"], [
        "SELECT name FROM rw_catalog.rw_relations WHERE relation_type IN ('table', 'materialized view', 'view') AND schema_id = "
        "(SELECT id FROM rw_catalog.rw_schemas WHERE name = 'public') ORDER BY 1"], True)
    return [n for (n,) in (res or ([], []))[1]]


async def columns(pid, name: str) -> list[dict]:
    r = info(pid)
    if r is None:
        raise ApiError("Real-time isn't enabled in this workspace.")
    res = await rw(r["ro_user"], r["ro_password"], r["database"], [
        "SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = 'public' AND table_name = " + _q(name) + " ORDER BY ordinal_position"], True)
    return [{"name": n, "type": t} for n, t in (res or ([], []))[1] if not n.startswith("_rw_")]


async def objects(pid, can_write: bool) -> dict:
    r = info(pid)
    u, pw = (r["rw_user"], r["rw_password"]) if can_write else (r["ro_user"], r["ro_password"])
    out = {}
    for kind, view in (("tables", "rw_tables"), ("sources", "rw_sources"),
                       ("materialized views", "rw_materialized_views"), ("sinks", "rw_sinks")):
        try:
            res = await rw(u, pw, r["database"], [
                f"SELECT name FROM rw_catalog.{view} WHERE schema_id = "
                f"(SELECT id FROM rw_catalog.rw_schemas WHERE name = 'public') ORDER BY name"], True)
            out[kind] = [n for (n,) in res[1]]
        except ApiError:
            out[kind] = []
    return out


async def tables_for_topic(pid, topic, can_write) -> list[str]:
    r = info(pid)
    u, pw = (r["rw_user"], r["rw_password"]) if can_write else (r["ro_user"], r["ro_password"])
    out = []
    for view in ("rw_tables", "rw_sources"):                   # (a source on the topic stops with it too)
        try:
            res = await rw(u, pw, r["database"], [f"SELECT name, definition FROM rw_catalog.{view}"], True)
        except ApiError:
            continue
        out += [n for n, d in res[1] if f"'{topic}'" in (d or "") and n not in out]
    return out


async def ingest_topic(pid, topic: str, table: str, columns: str):
    """A table fed continuously from a topic (JSON messages)."""
    r = info(pid)
    if not topic.startswith(r["prefix"]):
        raise ApiError("not a topic of this workspace")
    if not IDENT.match(table):
        raise ApiError("Table names: lowercase letters, digits and _.")
    cols = []
    for c in columns.split(","):
        parts = c.strip().split(None, 1)                      # (a type may be words: double precision, timestamp with time zone)
        if len(parts) != 2 or not IDENT.match(parts[0]) or not re.match(r"^[a-z][a-z0-9 ()]*$", parts[1].strip().lower()):
            raise ApiError(f"Column definition {c.strip()!r}: use 'name type', e.g. 'id int, item varchar'.")
        cols.append(f'"{parts[0]}" {" ".join(parts[1].lower().split())}')      # (quoted: JSON fields such as user or order are SQL words)
    await rw(r["rw_user"], r["rw_password"], r["database"], [
        f"CREATE TABLE {table} ({', '.join(cols)}) WITH ("
        f"connector = 'kafka', topic = {_q(topic)}, properties.bootstrap.server = '{KAFKA_INTERNAL}', "
        f"scan.startup.mode = 'earliest', properties.security.protocol = 'SASL_PLAINTEXT', "
        f"properties.sasl.mechanism = 'SCRAM-SHA-256', properties.sasl.username = {_q(r['kafka_user'])}, "
        f"properties.sasl.password = secret kafka_password, group.id.prefix = {_q(r['prefix'] + 'rw')}"
        f") FORMAT PLAIN ENCODE JSON"])
    await _grant_readers(r)


async def derive_stream(pid, source: str, stream: str, mode: str = "append-only", key: str = "") -> str:
    """A table or materialized view of the eventhouse, sent on as a new eventstream (JSON events), continuously.
    append-only: every new or changed row is an event (what goes away isn't sent); upsert: an event per change with the key
    as the message's key, and an empty one when a row goes away."""
    r = info(pid)
    if not IDENT.match(source) or source not in await relations(pid):
        raise ApiError(f"There's no table or materialized view {source[:80]} in the eventhouse.")
    if mode not in ("append-only", "upsert"):
        raise ApiError("mode must be append-only or upsert")
    keys = [k.strip() for k in key.split(",") if k.strip()]
    have = {c["name"] for c in await columns(pid, source)}
    if mode == "upsert" and (not keys or any(k not in have for k in keys)):
        raise ApiError(f"upsert needs key column(s) of {source}: {', '.join(sorted(have))[:300]}")
    if stream in {t["short"] for t in await topics(pid)}:
        raise ApiError(f"There's an eventstream called {stream} already: the result needs a new one.")
    topic = await create_topic(pid, stream)
    opts = {"connector": "kafka", "topic": topic, "properties.bootstrap.server": KAFKA_INTERNAL, "properties.security.protocol": "SASL_PLAINTEXT",
            "properties.sasl.mechanism": "SCRAM-SHA-256", "properties.sasl.username": r["kafka_user"], **({"primary_key": ",".join(keys)} if mode == "upsert" else {})}
    with_ = ", ".join(f"{k} = {_q(v)}" for k, v in opts.items())
    fmt = "FORMAT UPSERT ENCODE JSON" if mode == "upsert" else "FORMAT PLAIN ENCODE JSON (force_append_only = 'true')"
    name = f"{source}_to_stream_{re.sub('[^a-z0-9_]', '_', stream)}"[:60]
    try:
        await rw(r["rw_user"], r["rw_password"], r["database"], [f"CREATE SINK {name} FROM {source} WITH ({with_}, properties.sasl.password = secret kafka_password) {fmt}"])
    except Exception:
        await drop_topic(pid, stream)
        raise
    return topic


async def feeding_stream(pid, topic: str, strict: bool = False) -> list[tuple[str, str]]:
    """(sink, what it reads) of the eventhouse that write to a topic."""
    r = info(pid)
    try:
        # (as the owner: to others the sinks aren't listed)
        res = await rw(r["rw_user"], r["rw_password"], r["database"], ["SELECT name, definition FROM rw_catalog.rw_sinks"], True)
    except ApiError:
        if strict:
            raise
        return []
    return [(n, (re.search(r"\bFROM\s+([\w.\"]+)", d or "", re.I) or [None, ""])[1]) for n, d in (res or ([], []))[1] if f"'{topic}'" in (d or "") and "kafka" in (d or "")]


async def sink_to_lakehouse(pid, source: str, lakehouse: str, namespace: str, table: str,
                            mode: str, primary_key: str):
    """Stream a table/MV into an Iceberg table of a lakehouse, as the workspace identity."""
    r = info(pid)
    for ident in (source, namespace, table):
        if not IDENT.match(ident):
            raise ApiError(f"invalid name {ident!r}")
    if mode not in ("append-only", "upsert"):
        raise ApiError("mode must be append-only or upsert")
    opts = {
        "connector": "iceberg", "type": mode,
        "catalog.type": "rest", "catalog.uri": f"https://catalog.{config.DOMAIN}/catalog",
        "warehouse.path": f"{pid}/{lakehouse}",
        "catalog.oauth2_server_uri": f"{config.REALM}/token", "catalog.scope": "openid",
        "vended_credentials": "true", "s3.region": "us-east-1",
        "database.name": namespace, "table.name": table,
        "create_table_if_not_exists": "true", **SINK_UPKEEP,
    }
    if mode == "upsert":
        if not all(IDENT.match(c.strip()) for c in primary_key.split(",")):
            raise ApiError("upsert needs primary key column(s)")
        opts["primary_key"] = primary_key.replace(" ", "")
    else:
        opts["force_append_only"] = "true"
    with_ = ", ".join(f"{k} = {_q(v)}" for k, v in opts.items())
    await rw(r["rw_user"], r["rw_password"], r["database"], [
        f"CREATE SINK {source}_to_{namespace}_{table} FROM {source} WITH "
        f"({with_}, catalog.credential = secret workspace_identity)"])


# ── Tables that sinks write (all workspaces) ─────────────────────────────
_SINK_TABLES: dict = {"at": 0.0, "tables": frozenset()}


async def sink_tables(max_age: float = 120) -> frozenset:
    """(lakehouse, schema, table) of every Iceberg table an eventhouse sink writes, in any workspace (as root; cached).
    Such a table's schema mustn't change under the sink: RisingWave (3.1) stops committing to it, without an error
    anyone sees ("schema evolution not supported"), until the sink is made again."""
    if time.time() - _SINK_TABLES["at"] < max_age:
        return _SINK_TABLES["tables"]
    out = set()
    for row in db.q("select project_id from realtime"):
        r = info(row["project_id"])
        if r is None:
            continue
        res = await _root(r["database"], ["SELECT definition FROM rw_catalog.rw_sinks"], True)
        for (definition,) in (res[1] if res else []):
            if _opt(definition, "connector") != "iceberg":
                continue
            lh = (_opt(definition, "warehouse.path") or "").partition("/")[2]
            ns, table = _opt(definition, "database.name"), _opt(definition, "table.name")
            if lh and ns and table:
                out.add((lh.lower(), ns.lower(), table.lower()))
    _SINK_TABLES.update(at=time.time(), tables=frozenset(out))
    return _SINK_TABLES["tables"]


# ── Sinks that stopped committing ────────────────────────────────────────
STALL_AFTER = 1800              # failing, and nothing committed for 30 minutes: stalled
STALLED: dict[str, str] = {}    # sink → what's wrong (platformalerts mails the platform admins)


async def failing_sinks(seconds: int = STALL_AFTER + 300) -> list[tuple[str, float]]:
    """(text, when) of RisingWave's sink failures of the last `seconds` (the whole cluster's event log, as root)."""
    res = await _root("dev", [f"SELECT CAST(info AS varchar), extract(epoch FROM timestamp) FROM rw_catalog.rw_event_logs WHERE event_type = 'SINK_FAIL' "
                              f"AND timestamp > now() - INTERVAL '{int(seconds)} seconds'"], True)
    return [(t, float(at)) for t, at in (res[1] if res else []) if t]


FAILED: dict[str, float] = {}   # sink → when it last failed (RisingWave tells of a commit it keeps retrying about hourly)
UNREAD: dict[str, float] = {}   # sink → since when its table's last commit can't be read
FAIL_KEPT = 3 * 3600
LOST_FILE = ("ICEBERG_MISSING_METADATA", "Failed to get status for file", "Metadata not found in metadata location", "ICEBERG_INVALID_METADATA")


def stalled(sink: str, fails: list[tuple[str, float]], last_commit: float | None, now: float) -> bool:
    """A sink is stalled when it failed lately (and hasn't committed since) and its table has taken nothing for STALL_AFTER seconds."""
    at = [when for text, when in fails if sink in text]
    if at:                                       # (when it failed, not when we looked: it may have committed since)
        FAILED[sink] = max(*at, FAILED.get(sink, 0))
    failed = FAILED.get(sink)
    if failed is None or now - failed > FAIL_KEPT or (last_commit is not None and last_commit >= failed):
        FAILED.pop(sink, None)
        return False
    return last_commit is None or now - last_commit > STALL_AFTER


def sink_problem(sink: str, table: str, pid: str, fails: list[tuple[str, float]], last_commit: float | None, error: str, now: float) -> str | None:
    """What's wrong with a sink, for the platform admins; None: nothing known. error: why the table's last commit couldn't be
    read ("" when it could). A table that lost a file is told at once: nobody can read it, and nothing can be written to it.
    Any other error (the SQL engine is away) counts as not known, until it has lasted STALL_AFTER while the sink fails."""
    if not error:
        UNREAD.pop(sink, None)
        if not stalled(sink, fails, last_commit, now):
            return None
        since = f"for {int((now - last_commit) / 60)} minutes" if last_commit else "yet"
        return (f"Eventhouse sink {sink} (workspace {pid}) keeps failing and hasn't written {table} {since}: "
                "see RisingWave's log (a changed table schema needs the sink made again)")
    since = UNREAD.setdefault(sink, now)
    if any(x in error for x in LOST_FILE):
        return (f"{table} (workspace {pid}) can't be read: a file its newest snapshot needs is missing from storage. Eventhouse sink "
                f"{sink} can't write to it either. See docs/operate.md, \"A table lost a file\"")
    if stalled(sink, fails, None, now) and now - since > STALL_AFTER:
        return (f"Eventhouse sink {sink} (workspace {pid}) keeps failing, and the last write to {table} hasn't been readable "
                f"for {int((now - since) / 60)} minutes: {error[:200]}")
    return None


# ── Upkeep of the tables sinks write ────────────────────────────────────
def _opt(definition: str, key: str) -> str | None:
    m = re.search(rf"\b{re.escape(key)}\s*=\s*'([^']*)'", definition)
    return m.group(1) if m else None


async def maintain_workspace(pid, fails: list[tuple[str, float]] | None = None) -> list[str]:
    """Bring old sinks up to SINK_UPKEEP and compact the Iceberg tables they write (as the
    workspace identity, so lakehouse permissions apply). Returns the tables compacted."""
    from . import pipelines, services
    r = info(pid)
    if r is None:
        return []
    res = await rw(r["rw_user"], r["rw_password"], r["database"],
                   ["select name, definition from rw_catalog.rw_sinks"], fetch_last=True)
    done, token = [], None
    for name, definition in (res[1] if res else []):
        if _opt(definition, "connector") != "iceberg":
            continue
        stale = {k: v for k, v in SINK_UPKEEP.items() if _opt(definition, k) != v}
        if stale:
            with_ = ", ".join(f"{k} = {_q(v)}" for k, v in stale.items())
            await rw(r["rw_user"], r["rw_password"], r["database"],
                     [f"ALTER SINK {name} CONNECTOR WITH ({with_})"])
        lakehouse = (_opt(definition, "warehouse.path") or "").partition("/")[2]
        ns, table = _opt(definition, "database.name"), _opt(definition, "table.name")
        if not all(IDENT.match(x or "") for x in (lakehouse, ns, table)):
            continue
        token = token or (await pipelines.identity_token(pid))["access_token"]
        if fails is not None:                 # (the watchdog: failing and not committing)
            key = f"{name} → {lakehouse}.{ns}.{table}"
            last_commit, error = None, ""
            try:
                _, rows = await asyncio.to_thread(services._run_sql, token,
                                                  f'SELECT to_unixtime(max(committed_at)) FROM "{lakehouse}"."{ns}"."{table}$snapshots"', None, None, 1)
                last_commit = float(rows[0][0]) if rows and rows[0][0] is not None else None
            except Exception as e:            # noqa: BLE001 — sink_problem() tells a lost file from an engine that's away
                error = str(e) or type(e).__name__
            problem = sink_problem(name, f"{lakehouse}.{ns}.{table}", pid, fails, last_commit, error, time.time())
            if problem:
                STALLED[key] = problem
            else:
                STALLED.pop(key, None)
        sql = f'ALTER TABLE "{lakehouse}"."{ns}"."{table}" EXECUTE optimize'
        for attempt in range(3):          # the sink may commit in between: retry on conflict
            try:
                await asyncio.to_thread(services._run_sql, token, sql, None, None, 0)
                done.append(f"{lakehouse}.{ns}.{table}")
                break
            except Exception as e:
                if attempt == 2:
                    print(f"studio: compacting {lakehouse}.{ns}.{table} failed: {e}"[:400], flush=True)
                await asyncio.sleep(5)
    return done


async def _risingwave_started() -> float | None:
    """When the RisingWave container last started (sysmon), or None."""
    from . import status
    try:
        for c in (await status.collector("/v1/containers")).get("containers", []):
            if "risingwave" in c.get("name", ""):
                return status._iso(c.get("started_at"))
    except Exception:                                          # noqa: BLE001 — not known now: the next round
        return None
    return None


async def purge_kafka_users() -> list[str]:
    """Logins of deleted workspaces, kept while RisingWave might still hold clients with them: deleted once it started since.
    And Kafka keys whose removal failed when their workspace or eventstream went (kafkakeys.forget): tried again each round."""
    from . import kafkakeys
    done = []
    for row in db.q("select username from kafka_keys_left"):
        try:
            await kafkakeys._gone(row["username"])
        except Exception as e:                                 # noqa: BLE001 — next round
            print(f"studio: Kafka key {row['username']} still not removed: {e!r}"[:300], flush=True)
            continue
        db.x("delete from kafka_keys_left where username=?", row["username"])
        done.append(row["username"])
    left = db.q("select username, at from kafka_users_left")
    started = await _risingwave_started() if left else None
    for row in left:
        if started is None or started <= row["at"]:
            continue
        try:
            await drop_kafka_login(row["username"])
        except ApiError as e:
            print(f"studio: {e}"[:300], flush=True)
            continue
        db.x("delete from kafka_users_left where username=?", row["username"])
        done.append(row["username"])
    return done


LOST_KEYS: dict[str, str] = {}  # Kafka key login → what's wrong (platformalerts mails the platform admins)


async def reconcile_kafka():
    """Once at the start: every workspace's own Kafka login exists, with its rights (on a new broker; and rights given since,
    such as deleting its consumer groups). Kafka keys whose login isn't there (a new broker: a key's password was shown once,
    never kept, so it can't be made again) are told to the platform admins until revoked."""
    have = await kafka_logins()
    for row in db.q("select project_id from realtime"):
        r = info(row["project_id"])
        try:
            if r["kafka_user"] not in have:
                await kafka_login(r["kafka_user"], r["kafka_password"])
                print(f"studio: Kafka login {r['kafka_user']} made again", flush=True)
            await asyncio.to_thread(_admin_call, lambda a, r=r: a.create_acls(_acls(r["prefix"], r["kafka_user"])))
        except Exception as e:                                 # noqa: BLE001
            print(f"studio: Kafka login and rights of {r['kafka_user']}: {e}"[:300], flush=True)
    LOST_KEYS.clear()
    lost = [k for k in db.q("select project_id, label, username from kafka_keys") if k["username"] not in have]
    names = {}
    if lost:
        from . import datagov
        try:
            names = await datagov.workspace_names()
        except Exception:                                      # noqa: BLE001 — the id then
            pass
    for k in lost:
        ws = names.get(k["project_id"]) or k["project_id"]
        LOST_KEYS[k["username"]] = (f"Kafka key {k['label']} ({k['username']}) of workspace {ws} has no login on the broker: "
                                    "revoke it on the eventstream and make a new one")


async def reconcile_kafka_at_start(tries: int = 60, every: float = 10):
    """At Studio's start (essential: a drill's copy too): reconcile_kafka once Kafka answers. The eventhouse can't read its
    streams until the workspaces' logins exist (a new broker), so this doesn't wait for anything else. Nothing to do (no
    real-time workspace, no Kafka key): Kafka isn't asked."""
    if not db.q("select 1 from realtime limit 1") and not db.q("select 1 from kafka_keys limit 1"):
        return
    for i in range(tries):
        try:
            await reconcile_kafka()
            return
        except Exception as e:                                 # noqa: BLE001 — Kafka still starting: again
            if i == tries - 1:
                print(f"studio: Kafka logins and rights: {e}"[:300], flush=True)
                return
            await asyncio.sleep(every)


async def maintain_sinks():
    """Background loop: every MAINTAIN_EVERY seconds, upkeep for every real-time workspace (not those in the recycle bin:
    their lakehouses are gone, and each round's compactions failed, 88 queries an hour); logins of deleted workspaces go
    once RisingWave has started since. (The workspaces' own logins: reconcile_kafka_at_start.)"""
    await asyncio.sleep(120)
    try:                                                       # (this RisingWave's system views: refused unless allowed)
        from . import rwguard
        res = await _root("dev", ["SELECT name FROM rw_catalog.rw_system_tables"], True)
        rwguard.learn(n for (n,) in (res[1] if res else []))
    except Exception as e:                                     # noqa: BLE001
        print(f"studio: RisingWave system views: {e}"[:300], flush=True)
    while True:
        try:
            gone = await purge_kafka_users()
            if gone:
                print(f"studio: Kafka logins of deleted workspaces removed: {', '.join(gone)}", flush=True)
        except Exception as e:                                 # noqa: BLE001
            print(f"studio: Kafka logins of deleted workspaces: {e}"[:300], flush=True)
        try:
            fails = await failing_sinks()
        except Exception as e:                                 # noqa: BLE001
            fails = None
            print(f"studio: sink failures: {e}"[:300], flush=True)
        from . import recycle
        binned = recycle.workspaces()                          # (a deleted workspace's lakehouse is gone: nothing to keep up)
        for row in db.q("select project_id from realtime"):
            if row["project_id"] in binned:
                continue
            try:
                done = await maintain_workspace(row["project_id"], fails)
                if done:
                    print(f"studio: compacted {', '.join(done)}", flush=True)
            except Exception as e:
                print(f"studio: sink upkeep for {row['project_id']} failed: {e}"[:400], flush=True)
        await asyncio.sleep(MAINTAIN_EVERY)
