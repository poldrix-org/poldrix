"""The eventhouse's system views that show other workspaces, kept out of people's SQL.

Every workspace has its own RisingWave database, but some of RisingWave's system views are the whole
cluster's: the event log (every workspace's sink errors and storage paths), databases, users, streaming
jobs and their actors, fragments and DDL. RisingWave (3.1) can't revoke a system view, so Studio
refuses queries that name one, and the reports service does the same for its eventhouse databases
(superset_config.py keeps an identical copy of ALLOWED and blocked(): tests/unit/test_rwguard.py).

An allow-list: the views that only show the workspace's own database stay usable; every other
RisingWave system view is refused, also ones a newer RisingWave adds (any rw_* name read through
rw_catalog, and the names Studio learns from rw_system_tables at start).

And nothing in people's SQL reaches another server: RisingWave runs on the platform's internal networks (Kafka, Studio,
Traefik, the reports service, the storage), so a connector or table function pointed at an address there would be the
platform calling it for them. Refused: the table functions that read from elsewhere (OUTBOUND: file_scan's s3/gcs/azblob
take any endpoint), and in writers' SQL (outbound()) any connector (CREATE SOURCE/SINK, CREATE TABLE … WITH (connector …),
ALTER … CONNECTOR WITH), CREATE CONNECTION, secrets (Studio's own, which its connectors name), FORMAT … ENCODE options (a
schema registry or schema.location URL), external or embedded-language functions (USING LINK, LANGUAGE other than SQL) and
table engines. Studio makes the sources and sinks people need itself, on its own addresses (ingest_topic, derive_stream,
sink_to_lakehouse, rtlake).
"""
import functools
import re

# rw_catalog views filtered to the current database (checked on RisingWave 3.1.1 with two databases)
ALLOWED = frozenset({
    "rw_relations", "rw_tables", "rw_materialized_views", "rw_views", "rw_sources", "rw_sinks", "rw_indexes",
    "rw_columns", "rw_schemas", "rw_functions", "rw_secrets", "rw_subscriptions", "rw_types", "rw_description",
    "rw_depend", "rw_connections", "rw_system_tables", "rw_features", "rw_relation_info", "rw_table_stats",
})
# RisingWave 3.1.1's other rw_catalog views (the whole cluster's, or internals): refused
BLOCKED = frozenset({
    "rw_event_logs", "rw_databases", "rw_users", "rw_user_secrets", "rw_streaming_jobs", "rw_streaming_job_info",
    "rw_streaming_job_config", "rw_streaming_parallelism", "rw_actors", "rw_actor_infos", "rw_actor_splits",
    "rw_actor_id_to_ddl", "rw_fragments", "rw_fragment_infos", "rw_fragment_id_to_ddl", "rw_fragment_parallelism",
    "rw_fragment_backfill_progress", "rw_table_fragments", "rw_internal_tables", "rw_internal_table_info",
    "rw_ddl_progress", "rw_backfill_info", "rw_cdc_progress", "rw_recovery_info", "rw_meta_snapshot",
    "rw_worker_nodes", "rw_worker_actor_count", "rw_resource_groups", "rw_rate_limit", "rw_refresh_table_state",
    "rw_sink_decouple", "rw_sink_log_store_tables", "rw_kafka_job_lag", "rw_kafka_source_metrics",
    "rw_unmigrated_tables", "rw_iceberg_all_files", "rw_iceberg_files", "rw_iceberg_snapshots",
    "rw_iceberg_compaction_schedules", "iceberg_tables", "iceberg_namespace_properties",
    "rw_hummock_branched_objects", "rw_hummock_checkpoint_version", "rw_hummock_compact_task_assignment",
    "rw_hummock_compact_task_progress", "rw_hummock_compaction_group_configs", "rw_hummock_current_version",
    "rw_hummock_meta_configs", "rw_hummock_pinned_versions", "rw_hummock_snapshot", "rw_hummock_sstables",
    "rw_hummock_table_change_log", "rw_hummock_table_watermark", "rw_hummock_version_deltas",
    # pg_catalog views of the whole cluster (other workspaces' databases and users) and view definitions by id
    "pg_database", "pg_roles", "pg_user", "pg_shadow", "pg_authid", "pg_auth_members", "pg_stat_activity",
    "pg_locks", "pg_shdescription", "pg_tablespace", "pg_get_viewdef", "pg_get_indexdef",
})

# table functions that read from other servers (checked on RisingWave 3.1.1: a non-superuser may call them)
OUTBOUND = frozenset({"file_scan", "postgres_query", "mysql_query"})
BLOCKED = BLOCKED | OUTBOUND

_extra: set[str] = set()                    # names learnt from the running RisingWave (learn())
_WORD = re.compile(r"[a-z_][a-z0-9_$]*")


def learn(names):
    """System view names of the running RisingWave (rw_system_tables) that aren't allowed: refused too."""
    _extra.update(n.lower() for n in names if n and n.lower().startswith(("rw_", "iceberg_")) and n.lower() not in ALLOWED)
    # (only RisingWave's own names: information_schema's "columns" or "tables" are ordinary words in people's SQL)


# What a statement may start with: RisingWave has others that aren't about a database of one's own (KILL and CANCEL JOBS stop any
# workspace's queries, RECOVER restarts everybody's), and doesn't check whose they are.
STARTS = frozenset("""select with values table explain describe desc analyze create drop alter insert update delete truncate comment show set
    reset flush refresh begin start commit rollback abort end grant revoke wait declare fetch close discard""".split())
SHOWS = frozenset("""tables views materialized internal sources sinks indexes index columns create schemas functions subscriptions
    connections secrets time timezone search_path server_version transaction cursors subscription function""".split())                # (not: processlist, jobs, databases, cluster, parameters, all, …)
_FIRST = re.compile(r"\s*([a-z_]\w*|\S)?\s*([a-z_]\w*|\S)?")      # (however much space is before or between them)
CLUSTER = "statements about the whole eventhouse"


def started(sql: str) -> str | None:
    """CLUSTER when a statement of `sql` isn't one of STARTS, or shows what's the whole cluster's."""
    for d in (True, False):
        for e in (True, False):
            for part in _scan(sql or "", d, e, texts=False).lower().split(";"):
                first, second = _FIRST.match(part).groups()
                if first is None or not d and first == "$":                   # (nothing; or the rest of a $$ … ; … $$, read as if it weren't one)
                    continue
                if first != "(" and first not in STARTS or first == "show" and second and second not in SHOWS \
                        or first in ("describe", "desc", "explain") and second == "fragment" \
                        or first == "alter" and second in ("system", "fragment", "worker", "compaction", "resource"):
                    return CLUSTER
    return None


def blocked(sql: str) -> str | None:
    """The first system view `sql` names that it may not, or None."""
    s = (sql or "").lower()
    if re.search(r"\bu&['\"]", s):           # escaped identifiers could spell one
        return "U& escapes"
    s = s.replace('"', "")                    # "rw_event_logs" is rw_event_logs
    words = _WORD.findall(s)
    for w in words:
        if w in BLOCKED or w in _extra:
            return w
    if (bad := started(sql)):
        return bad
    for m in (m for x in readings(sql) for m in re.finditer(r"\brw_catalog\s*\.\s*([a-z_][a-z0-9_$]*)", x)):
        if m.group(1) not in ALLOWED:         # (a newer RisingWave's view: closed until it's checked)
            return m.group(1)
    return None


_OUT = [
    (re.compile(r"\bconnector\b"), "connectors"),
    (re.compile(r"\b(create|alter|drop)\s+(?:(?:or|replace|temp|temporary|global|local)\s+)*(connection|secret)s?\b"), "connections and secrets"),
    (re.compile(r"\bformat\s+[a-z_]+\s+encode\b"), "FORMAT … ENCODE options"),
    (re.compile(r"\busing\s+link\b"), "external functions (USING LINK)"),
    (re.compile(r"\blanguage\s+(?!sql\b|'sql')['a-z_]"), "functions in languages other than SQL"),
    (re.compile(r"\bengine\s*="), "table engines"),
]


_MAKING = ("functions in languages other than SQL", "table engines")
_COMMENT = re.compile(r"--[^\n]*|/\*.*?(?:\*/|\Z)", re.S)
_TEXT = re.compile(r"'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"|" + _COMMENT.pattern, re.S)


def _nested(s: str) -> str:
    """Without block comments, those within others too."""
    out, depth, at = [], 0, 0
    for m in re.finditer(r"/\*|\*/", s):
        if m[0] == "/*":
            if not depth:
                out.append(s[at:m.start()])
            depth += 1
        elif depth:
            depth -= 1
            at = m.end()
    return " ".join([*out, *([] if depth else [s[at:]])])


_PIECE = re.compile(r"""(?P<word>[a-z_0-9\u0080-\U0010ffff][\w$]*)|(?P<text>'(?:[^']|'')*')|(?P<name>"(?:[^"]|"")*")|(?P<line>--[^\n]*)|(?P<open>/\*)|(?P<dollar>\$(?:[a-z_]\w*)?\$)""", re.I)
_ESCAPED = re.compile(r"'(?:[^'\\]|\\.|'')*'", re.S)
_EDGE = re.compile(r"/\*|\*/")


def _scan(s: str, dollars: bool, escapes: bool, nested: bool = True, texts: bool = True) -> str:
    """The text without its comments (texts=False: nor what's in quotes), read from left to right as an engine does: a comment in a string isn't one, nor is a string in a
    comment. Where engines differ ($…$ texts, E'…\\'…', comments in comments) the caller asks both ways. In the case it's written in: $A$ isn't $a$."""
    out, at, i = [], 0, 0
    while (m := _PIECE.search(s, i)):
        i, kind = m.end(), m.lastgroup
        if kind == "word" and escapes and m[0] in ("e", "E") and (t := _ESCAPED.match(s, i)):
            i = t.end()
            if not texts:
                out.append(s[at:m.start()] + " ''")
                at = i
        elif kind in ("text", "name") and not texts:
            out.append(s[at:m.start()] + (" ''" if kind == "text" else ' "x"'))
            at = i
        elif kind == "dollar":
            if dollars:
                before = m.start()
                end = s.find(m[0], i)
                i = len(s) if end < 0 else end + len(m[0])
                if not texts:
                    out.append(s[at:before] + " ''")
                    at = i
            else:
                i = m.start() + 1
        elif kind in ("line", "open"):
            out.append(s[at:m.start()])
            if kind == "open":
                depth = 1
                while depth and (e := _EDGE.search(s, i)):
                    i, depth = e.end(), depth - 1 if e[0] == "*/" else depth + 1 if nested else depth
                if depth:
                    i = len(s)
            at = i
    return " ".join([*out, s[at:]])


@functools.lru_cache(maxsize=2)                             # (one statement is read for several things)
def readings(sql: str) -> list[str]:
    """People's SQL (lower case, names without their quotes) as a guard has to read it: as written, without comments (create/**/connection;
    nested ones), and without strings and comments (a '/*' or '--' in a string hides nothing)."""
    s = (sql or "").lower()
    return [x.replace('"', " ") for x in dict.fromkeys(
        (s, *((_scan(sql, d, e, n).lower() for d in (True, False) for e in (True, False) for n in (True, False)) if "--" in s or "/*" in s else ()), _COMMENT.sub(" ", s), _nested(s), _TEXT.sub(lambda m: m[0] if m[0][0] == '"' else " ", s)))]


def outbound(sql: str) -> str | None:
    """What in a writer's statement could make RisingWave reach another server (or Studio's own secrets), or None."""
    s = (sql or "").lower()
    if re.search(r"\bu&['\"]", s):
        return "U& escapes"
    reads = readings(sql)
    makes = re.search(r"\b(create|alter)\b", s)            # (LANGUAGE and ENGINE = are ordinary words in a question)
    return next((what for rx, what in _OUT if (makes or what not in _MAKING) and any(rx.search(x) for x in reads)), None)


def message(name: str) -> str:
    if name in OUTBOUND or name in {what for _, what in _OUT}:
        return (f"Not in the eventhouse's SQL: {name} (it reaches other servers). Eventstreams and lakehouse tables come in "
                "through Studio (ingest_eventstream, read_lakehouse_table_in_eventhouse) and go out through it "
                "(derive_eventstream, sink_to_lakehouse).")
    if name == CLUSTER:
        return ("Not in the eventhouse's SQL: statements about the whole eventhouse, which other workspaces use too (KILL, CANCEL JOBS, SHOW "
                "PROCESSLIST, SHOW JOBS, SHOW DATABASES, …). SHOW works for this workspace's own tables, views, sources and sinks.")
    return (f"{name} isn't available here: it shows other workspaces' eventhouse data. "
            "This workspace's own tables, views and sinks are in rw_relations, rw_sinks and information_schema.")
