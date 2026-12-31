"""poldrix -> OpenMetadata, every SYNC_INTERVAL seconds.

Identity: the Keycloak service account `openmetadata-sync`.
* OpenMetadata accepts its Keycloak token (an admin principal), so ingestion needs no
  OpenMetadata bot token.
* Lakehouses are scanned through Trino *as that account*: it gets `describe` (metadata
  only, no data) in every workspace, granted here each round by `poldrix-ops`, and OPA/
  OpenFGA enforce it like any other user.
"""
import base64
import json
import os
import re
import subprocess
import sys
import time
import traceback

import requests

DOMAIN = os.environ["POLDRIX_DOMAIN"]
REALM = f"https://auth.{DOMAIN}/realms/poldrix/protocol/openid-connect/token"
MGMT = f"https://catalog.{DOMAIN}/management/v1"
OM_API = os.environ.get("OM_API", "http://openmetadata-server:8585/api")
INTERVAL = int(os.environ.get("SYNC_INTERVAL", "3600"))


def token(client_id, secret):
    r = requests.post(REALM, data={"grant_type": "client_credentials", "client_id": client_id,
                                   "client_secret": secret, "scope": "openid"}, timeout=30)
    r.raise_for_status()
    return r.json()["access_token"]


def sub_of(jwt):
    return json.loads(base64.urlsafe_b64decode(jwt.split(".")[1] + "=="))["sub"]


def grant_describe(scanner_sub):
    """Metadata-only access for the scanner in every workspace (idempotent)."""
    ops = {"Authorization": f"Bearer {token('poldrix-ops', os.environ['OPS_CLIENT_SECRET'])}"}
    user = f"oidc~{scanner_sub}"
    for p in requests.get(f"{MGMT}/project-list", headers=ops, timeout=30).json()["projects"]:
        h = {**ops, "x-project-id": p["project-id"]}
        have = requests.get(f"{MGMT}/permissions/project/assignments", headers=h, timeout=30).json()
        if any(a.get("user") == user and a["type"] == "describe" for a in have.get("assignments", [])):
            continue
        r = requests.post(f"{MGMT}/permissions/project/assignments", headers=h, timeout=30,
                          json={"writes": [{"type": "describe", "user": user}]})
        print(f"describe on {p['project-name']}: {r.status_code}", flush=True)


def workflow(service_type, name, config, om_token, filters=None):
    from metadata.workflow.metadata import MetadataWorkflow
    wf = MetadataWorkflow.create({
        "source": {"type": config["type"].lower(), "serviceName": name,
                   "serviceConnection": {"config": config},
                   "sourceConfig": {"config": {"type": f"{service_type}Metadata", **(filters or {})}}},
        "sink": {"type": "metadata-rest", "config": {}},
        "workflowConfig": {"loggerLevel": "WARN", "openMetadataServerConfig": {
            "hostPort": OM_API, "authProvider": "openmetadata",
            "securityConfig": {"jwtToken": om_token}}},
    })
    wf.execute()
    status = wf.result_status()
    wf.stop()
    return status


def _retype(tok, path, name, kind):
    """A service ingested before as another kind (an event stream service registered under another broker type) goes, so
    ingestion makes it again as this kind (OpenMetadata keeps a service's type)."""
    h = {"Authorization": f"Bearer {tok}"}
    r = requests.get(f"{OM_API}/v1/{path}/name/{name}", headers=h, timeout=60)
    if r.status_code == 200 and r.json().get("serviceType") != kind:
        _om_delete(h, path, r.json()["id"], f"{name} ({r.json().get('serviceType')}, now {kind})")


# ── reconcile: OpenMetadata keeps what ingestion saw once; drop what no longer exists ──
EXCLUDED_CATALOGS = {"system", "tpch", "tpcds", "jmx", "memory"}


def _om_list(h, path, **params):
    out, after = [], None
    while True:
        p = {"limit": 500, **params, **({"after": after} if after else {})}
        r = requests.get(f"{OM_API}/v1/{path}", headers=h, params=p, timeout=60)
        r.raise_for_status()
        j = r.json()
        out += j.get("data", [])
        after = j.get("paging", {}).get("after")
        if not after:
            return out


def _om_delete(h, path, entity_id, what):
    if os.environ.get("RECONCILE_DRY"):
        print(f"reconcile (dry run): would remove {what}", flush=True)
        return
    r = requests.delete(f"{OM_API}/v1/{path}/{entity_id}", headers=h, timeout=120,
                        params={"hardDelete": "true", "recursive": "true"})
    print(f"reconcile: removed {what} ({r.status_code})", flush=True)


def reconcile(tok, native_reports=None):
    import trino
    from confluent_kafka.admin import AdminClient
    import psycopg2
    h = {"Authorization": f"Bearer {tok}"}
    # H8: Never reconcile dashboards/charts if native reports couldn't be read from Studio (avoids wiping OM metadata!)
    if native_reports is None:
        native_reports = _native_reports()
    # lakehouses = Trino catalogs the scanner can see
    conn = trino.dbapi.connect(host=f"trino.{DOMAIN}", port=443, http_scheme="https", user=sub_of(tok),
                               auth=trino.auth.JWTAuthentication(tok))
    cur = conn.cursor()
    cur.execute("SHOW CATALOGS")
    catalogs = {c for (c,) in cur.fetchall()} - EXCLUDED_CATALOGS
    if not catalogs:
        raise RuntimeError("Trino shows no lakehouse catalogs: not removing anything")
    for d in _om_list(h, "databases", service="lakehouses", include="all"):
        if d["name"] not in catalogs or d.get("deleted"):
            _om_delete(h, "databases", d["id"], f"lakehouse {d['name']}")
    for e in _om_list(h, "databaseSchemas", include="all"):     # Trino's own schemas, deleted ones
        if e["name"] in ("information_schema", "system") or e.get("deleted"):
            _om_delete(h, "databaseSchemas", e["id"], f"schema {e['fullyQualifiedName']}")
    for e in _om_list(h, "tables", include="deleted"):
        _om_delete(h, "tables", e["id"], f"table {e['fullyQualifiedName']}")
    # reports = Superset dashboards + Poldrix Native Reports (OpenMetadata names them by id)
    with psycopg2.connect(host="poldrix-db", dbname="superset", user="superset",
                          password=os.environ["SUPERSET_DB_PASSWORD"]) as pg, pg.cursor() as c:
        c.execute("select id from dashboards")
        dashboards = {str(i) for (i,) in c.fetchall()}
        c.execute("select id from slices")
        charts = {str(i) for (i,) in c.fetchall()}
    for nr in native_reports:
        dashboards.add(str(nr["id"]))
        for ch in nr.get("charts") or []:
            charts.add(f"native-{ch['id']}")
    for e in _om_list(h, "dashboards", service="reports", include="all"):
        if e["name"] not in dashboards or e.get("deleted"):
            _om_delete(h, "dashboards", e["id"], f"dashboard {e.get('displayName') or e['name']}")
    for e in _om_list(h, "charts", service="reports", include="all"):
        if e["name"] not in charts or e.get("deleted"):
            _om_delete(h, "charts", e["id"], f"chart {e.get('displayName') or e['name']}")
    # event streams = Kafka topics
    admin = AdminClient({"bootstrap.servers": "kafka:9092", "security.protocol": "SASL_PLAINTEXT",
                         "sasl.mechanism": "PLAIN", "sasl.username": "admin",
                         "sasl.password": os.environ["KAFKA_ADMIN_PASSWORD"]})
    topics = set(admin.list_topics(timeout=15).topics)
    for e in _om_list(h, "topics", service="event-streams", include="all"):
        if e["name"] not in topics or e["name"].startswith("_") or e.get("deleted"):
            _om_delete(h, "topics", e["id"], f"topic {e['name']}")
    # pipelines: no longer ingested as entities of their own (Studio runs them; they show in tables' lineage), so what an
    # earlier ingestion left in the service "pipelines" goes
    for e in _om_list(h, "pipelines", service="pipelines", include="all"):
        _om_delete(h, "pipelines", e["id"], f"pipeline {e['name']}")


# ── the search index: OpenMetadata's UI lists and searches it, not the database ──────────────
# Deleting through the API removes an entity from the database, but entities deleted with their
# parent (charts with a dashboard, tables with a schema) can stay in the index and keep showing
# in OpenMetadata. Each round compares the index with the database per entity type and, where
# they differ, has OpenMetadata rebuild that index from the database (SearchIndexingApplication
# with recreateIndex).
SEARCH = [  # (API path, list params, search index, the reindex app's entity name)
    ("databases", {"service": "lakehouses"}, "database_search_index", "database"),
    ("databaseSchemas", {}, "database_schema_search_index", "databaseSchema"),
    ("tables", {}, "table_search_index", "table"),
    ("dashboards", {"service": "reports"}, "dashboard_search_index", "dashboard"),
    ("charts", {"service": "reports"}, "chart_search_index", "chart"),
    ("topics", {"service": "event-streams"}, "topic_search_index", "topic"),
    ("pipelines", {"service": "pipelines"}, "pipeline_search_index", "pipeline"),
]


def _indexed(h, index) -> set[str]:
    out, start = set(), 0
    while True:
        r = requests.get(f"{OM_API}/v1/search/query", headers=h, timeout=60,
                         params={"q": "*", "index": index, "from": start, "size": 1000, "deleted": "false"})
        r.raise_for_status()
        hits = r.json().get("hits", {}).get("hits", [])
        out |= {x["_source"].get("fullyQualifiedName") for x in hits}
        if len(hits) < 1000 or start > 50_000:
            return out
        start += 1000


def search_cleanup(tok):
    h = {"Authorization": f"Bearer {tok}"}
    redo = []
    for path, params, index, entity in SEARCH:
        try:
            live = {e["fullyQualifiedName"] for e in _om_list(h, path, **params)}
            shown = _indexed(h, index)
        except requests.RequestException as e:
            print(f"search index check ({entity}): {e}", flush=True)
            continue
        stale, missing = shown - live, live - shown
        if stale or missing:
            print(f"search index: {entity}: {len(stale)} deleted still shown, {len(missing)} not shown"
                  + (f" (e.g. {sorted(stale)[0]})" if stale else ""), flush=True)
            redo.append(entity)
    if not redo:
        return
    if os.environ.get("RECONCILE_DRY"):
        print(f"search index (dry run): would rebuild {', '.join(redo)}", flush=True)
        return
    r = requests.post(f"{OM_API}/v1/apps/trigger/SearchIndexingApplication", headers=h, timeout=60,
                      json={"entities": redo, "recreateIndex": True, "batchSize": "100"})
    print(f"search index: rebuilding {', '.join(redo)} ({r.status_code})", flush=True)


# ── lineage Poldrix knows exactly (the connectors can't follow lakehouse = Trino catalog) ──
MARK = "poldrix: report uses this table"
_THREE = re.compile(r'^\s*select\s+\*\s+from\s+("(?:[^"]|"")+"|[\w$]+)\.("(?:[^"]|"")+"|[\w$]+)\.("(?:[^"]|"")+"|[\w$]+)\s*;?\s*$', re.I)


def _ident(p):
    return p[1:-1].replace('""', '"') if p.startswith('"') else p.lower()


def dataset_tables(row) -> list[tuple]:
    """(catalog, schema, table) a Superset dataset reads: a physical dataset's own, or for a
    virtual one the tables its SQL names (Studio writes `SELECT * FROM "lh"."schema"."table"`)."""
    catalog, schema, name, sql = row
    if not (sql or "").strip():
        return [(catalog, schema, name)] if catalog and schema and name else []
    m = _THREE.match(sql)
    if m:
        return [tuple(_ident(x) for x in m.groups())]
    try:                                    # anything else: the parser, then split "lh.schema"
        from metadata.ingestion.lineage.parser import LineageParser
        from metadata.ingestion.lineage.models import Dialect
        out = []
        for t in LineageParser(f"INSERT INTO dummy_table {sql}", dialect=Dialect.TRINO).source_tables:
            parts = [x for x in str(t.schema.raw_name or "").split(".") if x and x != "<default>"]
            if len(parts) == 2:
                out.append((parts[0], parts[1], t.raw_name))
            elif len(parts) == 1 and catalog:
                out.append((catalog, parts[0], t.raw_name))
        return out
    except Exception:
        return []


def _native_reports() -> list[dict]:
    """H8: Read native reports & charts metadata from Studio for OpenMetadata ingestion & lineage.
    Raises RuntimeError if Studio does not answer cleanly so reconcile() is skipped rather than
    hard-deleting OpenMetadata dashboards/charts during a brief Studio outage."""
    secret = os.environ.get("OPENMETADATA_SYNC_SECRET", "")
    if not secret:
        raise RuntimeError("OPENMETADATA_SYNC_SECRET is not set; cannot read native reports from Studio")
    r = requests.get("http://studio:8000/api/v1/internal/native-reports",
                     headers={"X-Poldrix-Sync": secret}, timeout=20)
    if not r.ok:
        raise RuntimeError(f"Studio native-reports endpoint answered {r.status_code}: {r.text[:160]}")
    body = r.json()
    if not isinstance(body, dict) or not isinstance(body.get("reports"), list):
        raise RuntimeError("Studio native-reports endpoint returned an unexpected payload")
    return body["reports"]


def sync_native_reports(tok, native_reports: list[dict]):
    """H8: Register Poldrix Native Reports and their charts inside OpenMetadata's `reports` dashboard service."""
    if not native_reports:
        return
    h = {"Authorization": f"Bearer {tok}", "Content-Type": "application/json"}
    created_d = created_c = 0
    for nr in native_reports:
        report_url = f"https://{DOMAIN}/w/{nr['project_id']}/report/{nr['id']}"
        chart_fqns = []
        for ch in nr.get("charts") or []:
            cname = f"native-{ch['id']}"
            r = requests.put(f"{OM_API}/v1/charts", headers=h, timeout=30, json={
                "name": cname,
                "displayName": ch.get("name") or cname,
                "service": "reports",
                "sourceUrl": report_url,
            })
            if not r.ok:
                raise RuntimeError(f"OpenMetadata PUT /v1/charts ({cname}) failed with {r.status_code}: {r.text[:160]}")
            created_c += 1
            chart_fqns.append(f"reports.{cname}")
        rd = requests.put(f"{OM_API}/v1/dashboards", headers=h, timeout=30, json={
            "name": str(nr["id"]),
            "displayName": nr.get("title") or f"Report {nr['id']}",
            "service": "reports",
            "sourceUrl": report_url,
            "charts": chart_fqns,
        })
        if not rd.ok:
            raise RuntimeError(f"OpenMetadata PUT /v1/dashboards ({nr['id']}) failed with {rd.status_code}: {rd.text[:160]}")
        created_d += 1
    print(f"native reports: {created_d} dashboards, {created_c} charts synced to OpenMetadata", flush=True)


def report_lineage(tok, native_reports: list[dict] | None = None):
    """table → report (dashboard) and table → chart edges, from Superset's own tables (every
    dashboard, laid out or not; physical or SQL datasets), by exact name; ours are marked, so
    edges for charts or datasets that changed are removed."""
    import psycopg2
    h = {"Authorization": f"Bearer {tok}", "Content-Type": "application/json"}
    with psycopg2.connect(host="poldrix-db", dbname="superset", user="superset",
                          password=os.environ["SUPERSET_DB_PASSWORD"]) as pg, pg.cursor() as c:
        c.execute("select id, catalog, schema, table_name, sql from tables")
        datasets = {i: dataset_tables((cat, sch, name, sql)) for i, cat, sch, name, sql in c.fetchall()}
        c.execute("select id, datasource_id from slices where datasource_type = 'table'")
        charts = dict(c.fetchall())
        c.execute("select dashboard_id, slice_id from dashboard_slices")
        on = c.fetchall()
    ids: dict[tuple, str | None] = {}

    def entity_id(kind, fqn):
        if (kind, fqn) not in ids:
            r = requests.get(f"{OM_API}/v1/{kind}/name/{fqn}", headers=h, timeout=30)
            ids[(kind, fqn)] = r.json()["id"] if r.status_code == 200 else None
        return ids[(kind, fqn)]
    want: dict[tuple, set] = {}                  # (to_type, to_id) -> {table ids}
    for dash, chart in on:
        for cat, sch, tbl in datasets.get(charts.get(chart), []):
            t = entity_id("tables", f"lakehouses.{cat}.{sch}.{tbl}")
            if not t:
                continue
            for kind, path, fqn in (("dashboard", "dashboards", f"reports.{dash}"), ("chart", "charts", f"reports.{chart}")):
                e = entity_id(path, fqn)
                if e:
                    want.setdefault((kind, e), set()).add(t)
    # H8: Include native reports -> lakehouse tables lineage edges
    for nr in (native_reports if native_reports is not None else _native_reports()):
        d_id = entity_id("dashboards", f"reports.{nr['id']}")
        for ch in nr.get("charts") or []:
            tref = str(ch.get("table_ref") or "")
            if tref.count(".") != 2 or tref.startswith("~eventhouse."):
                continue
            cat, sch, tbl = tref.split(".")
            t = entity_id("tables", f"lakehouses.{cat}.{sch}.{tbl}")
            if not t:
                continue
            if d_id:
                want.setdefault(("dashboard", d_id), set()).add(t)
            c_id = entity_id("charts", f"reports.native-{ch['id']}")
            if c_id:
                want.setdefault(("chart", c_id), set()).add(t)
    added = removed = 0
    for (kind, to_id), tables in want.items():
        for t in tables:
            r = requests.put(f"{OM_API}/v1/lineage", headers=h, timeout=30, json={"edge": {
                "fromEntity": {"id": t, "type": "table"}, "toEntity": {"id": to_id, "type": kind},
                "lineageDetails": {"description": MARK, "source": "DashboardLineage"}}})
            added += r.ok
            if not r.ok:
                print(f"report lineage: {r.status_code} {r.text[:160]}", flush=True)
    # ours that no longer hold (chart moved to another dataset, removed from the report, …)
    for kind, path in (("dashboard", "dashboards"), ("chart", "charts")):
        for e in _om_list(h, path, service="reports"):
            g = requests.get(f"{OM_API}/v1/lineage/{kind}/{e['id']}", headers=h, timeout=30,
                             params={"upstreamDepth": 1, "downstreamDepth": 0}).json()
            for edge in g.get("upstreamEdges") or []:
                if (edge.get("lineageDetails") or {}).get("description") != MARK:
                    continue
                if edge["fromEntity"] in want.get((kind, e["id"]), set()):
                    continue
                requests.delete(f"{OM_API}/v1/lineage/table/{edge['fromEntity']}/{kind}/{e['id']}", headers=h, timeout=30)
                removed += 1
    print(f"report lineage: {added} edges written, {removed} stale removed", flush=True)


def name_in_lakekeeper(ops_tok, name, sub=None):
    """How an account shows in Studio's member lists (Lakekeeper's own record of it; else only its id): the operator's own,
    or (sub) another account's, written by the operator (the scanner's token isn't for Lakekeeper). Idempotent."""
    body = {"name": name, "update-if-exists": True}
    if sub:
        body |= {"id": f"oidc~{sub}", "user-type": "application"}
    r = requests.post(f"{MGMT}/user", headers={"Authorization": f"Bearer {ops_tok}"}, timeout=30, json=body)
    if r.status_code >= 400:
        print(f"lakekeeper name {name!r}: {r.status_code} {r.text[:120]}", flush=True)


def sync_round():
    tok = token("openmetadata-sync", os.environ["OPENMETADATA_SYNC_SECRET"])
    scanner = sub_of(tok)
    ops_tok = token("poldrix-ops", os.environ["OPS_CLIENT_SECRET"])
    name_in_lakekeeper(ops_tok, "Platform operator (poldrix-ops)")
    name_in_lakekeeper(ops_tok, "Governance metadata scanner (metadata only)", scanner)
    grant_describe(scanner)
    try:
        _retype(tok, "messagingServices", "event-streams", "Kafka")
    except Exception:
        print("event-streams service type: FAILED", flush=True)
        traceback.print_exc()
    jobs = [
        ("Database", "lakehouses", {
            "type": "Trino", "scheme": "trino", "hostPort": f"trino.{DOMAIN}:443",
            "username": scanner, "authType": {"jwt": tok},
            "connectionArguments": {"http_scheme": "https"}}, {
            # (filters belong to the ingestion's sourceConfig, not the connection)
            "databaseFilterPattern": {"excludes": [f"^{c}$" for c in sorted(EXCLUDED_CATALOGS)]},
            "schemaFilterPattern": {"excludes": ["^information_schema$", "^system$"]}}),
        ("Dashboard", "reports", {
            "type": "Superset", "hostPort": f"https://reports.{DOMAIN}",
            "connection": {"type": "Postgres", "username": "superset",
                           "authType": {"password": os.environ["SUPERSET_DB_PASSWORD"]},
                           "hostPort": "poldrix-db:5432", "database": "superset"}},
         # Native reports share the `reports` service; reconcile() handles deletions against both Superset and Studio
         {"markDeletedDashboards": False, "markDeletedCharts": False}),
        ("Messaging", "event-streams", {
            "type": "Kafka", "bootstrapServers": "kafka:9092",
            "securityProtocol": "SASL_PLAINTEXT", "saslMechanism": "PLAIN",
            "saslUsername": "admin", "saslPassword": os.environ["KAFKA_ADMIN_PASSWORD"]},
         {"topicFilterPattern": {"excludes": ["^_"]}}),
    ]
    for kind, name, cfg, *flt in jobs:
        t0 = time.time()
        try:
            status = workflow(kind, name, cfg, tok, flt[0] if flt else None)
            print(f"{name}: status {status} in {time.time() - t0:.0f}s", flush=True)
        except Exception:
            print(f"{name}: FAILED", flush=True)
            traceback.print_exc()
    native_reports = None
    native_sync_ok = False
    try:
        native_reports = _native_reports()
        sync_native_reports(tok, native_reports)
        native_sync_ok = True
    except Exception:
        print("native reports sync: FAILED (will skip reconcile to preserve OpenMetadata metadata)", flush=True)
        traceback.print_exc()
    if native_sync_ok and native_reports is not None:
        try:
            report_lineage(tok, native_reports)
        except Exception:
            print("report lineage: FAILED", flush=True)
            traceback.print_exc()
        try:
            reconcile(tok, native_reports)
        except Exception:
            print("reconcile: FAILED", flush=True)
            traceback.print_exc()
    try:
        search_cleanup(tok)
    except Exception:
        print("search index check: FAILED", flush=True)
        traceback.print_exc()


if __name__ == "__main__":
    # wait for OpenMetadata
    for _ in range(120):
        try:
            if requests.get(f"{OM_API}/v1/system/version", timeout=5).ok:
                break
        except requests.RequestException:
            pass
        time.sleep(5)
    if "--once" in sys.argv:
        sync_round()
        sys.exit(0)
    while True:
        # each round in a process of its own: what the ingestion framework loads (~400 MB) is given back
        # between rounds, which take 20 s of every 15 minutes
        try:
            subprocess.run([sys.executable, "-u", os.path.abspath(__file__), "--once"], timeout=3600, check=True)
        except (subprocess.SubprocessError, OSError):
            traceback.print_exc()
        open("/tmp/last-sync", "w").write(str(time.time()))
        time.sleep(INTERVAL)
