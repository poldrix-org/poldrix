# /// script
# requires-python = ">=3.11"
# dependencies = ["requests", "confluent-kafka>=2.6"]
# ///
"""Microsoft Fabric's Real-Time Intelligence tutorial, replayed on Poldrix.

https://learn.microsoft.com/fabric/real-time-intelligence/tutorial-introduction
(London bicycles sample). KQL becomes streaming SQL (RisingWave); the real-time dashboard is
Superset on a lakehouse table the eventhouse streams into; Activator becomes an Alert.

  1. workspace "Fabric RTI tutorial" with real-time enabled (its eventhouse) and lakehouse "bikes"
  2. eventstream "bicycles" with the Bicycles sample source -> eventhouse table tutorialtable
  3. queries: take 10, count by neighbourhood; a materialized view with the latest state per
     bike point (arg_max) plus the tutorial's transformation (bikes to be filled, action)
  4. stream the view into the lakehouse (upsert), a dashboard on it
  5. an alert when a bike point runs empty

    uv run tests/tutorial_rti.py
"""
import html
import json
import re
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from studio_e2e import STUDIO, Ctx, check  # noqa: E402

WS, LH = "Fabric RTI tutorial", "bikes"
COLS = ("bikepointid varchar, street varchar, neighbourhood varchar, latitude double, longitude double, "
        "no_bikes int, no_empty_docks int, timestamp timestamptz")


def plain(h):
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", h))).strip()


def main():
    t0 = time.time()
    c = Ctx(dev=True)
    c.lh = LH
    c.login(c.s, f"{STUDIO}/login", c.user)

    def find_ws():
        m = re.search(r'href="/w/([0-9a-f-]{36})"[^>]*>(?:(?!</a>).)*?' + re.escape(WS) + "<",
                      c.s.get(f"{STUDIO}/workspaces").text, re.S)
        return m.group(1) if m else None
    c.pid = find_ws()
    if not c.pid:
        c.s.post(f"{STUDIO}/workspaces", data={"name": WS})
        c.pid = find_ws()
    check(f"workspace {WS!r}", bool(c.pid))
    W = f"{STUDIO}/w/{c.pid}"
    if f"/lh/{LH}" not in c.s.get(W).text:
        c.s.post(f"{W}/lakehouses", data={"name": LH})
    c.s.post(f"{W}/pipelines/enable")
    if c.s.get(f"{W}/eventhouse").status_code != 200 or "Eventhouse" not in c.s.get(f"{W}/eventhouse").text:
        c.s.post(f"{W}/realtime/enable")
    check("eventhouse (real-time enabled)", "Eventhouse" in c.s.get(f"{W}/eventhouse").text)

    # 2. eventstream + Bicycles sample + destination table
    if c.s.get(f"{W}/eventstreams/bicycles").status_code != 200:
        c.s.post(f"{W}/realtime/topics", data={"name": "bicycles", "partitions": "1"})
    es = c.s.get(f"{W}/eventstreams/bicycles").text
    check("eventstream bicycles", "Kafka topic" in es, plain(es)[:300])
    topic = re.search(r"Kafka topic <code>([^<]+)</code>", es).group(1)
    if "running" not in es:
        c.s.post(f"{W}/eventstreams/bicycles/sample", data={"kind": "bicycles", "minutes": "30"})
    check("Bicycles sample source running", "events sent" in c.s.get(f"{W}/eventstreams/bicycles").text)
    objs = plain(c.s.get(f"{W}/eventhouse").text)
    if "tutorialtable" not in objs:
        r = c.s.post(f"{W}/realtime/ingest", data={"topic": topic, "table": "tutorialtable", "columns": COLS})
        check("destination table tutorialtable", r.ok, plain(r.text)[:300])
    time.sleep(8)

    # 3. queries (KQL in Fabric; streaming SQL here)
    def q(sql):
        return plain(c.rsql(sql))
    out = q("SELECT * FROM tutorialtable LIMIT 10")            # TutorialTable | take 10
    check("take 10", "BikePoints_" in out, out[:400])
    out = q("SELECT neighbourhood, count(*) AS n FROM tutorialtable GROUP BY 1 ORDER BY 2 DESC")
    print("   count by neighbourhood:", out[:200])
    check("summarize count() by Neighbourhood", "rows" in out and "Bloomsbury" in out, out[:300])
    if "bikes_latest" not in plain(c.s.get(f"{W}/eventhouse").text):
        # materialized view ... arg_max(Timestamp, *) by BikepointID, plus the tutorial's transformation
        out = q("""CREATE MATERIALIZED VIEW bikes_latest AS
SELECT bikepointid, street, neighbourhood, latitude, longitude, no_bikes, no_empty_docks, timestamp,
       no_empty_docks - no_bikes AS bikes_to_be_filled,
       CASE WHEN no_empty_docks - no_bikes > 0 THEN 'Bikes to be filled' ELSE 'Remove some bikes' END AS action
FROM (SELECT *, row_number() OVER (PARTITION BY bikepointid ORDER BY timestamp DESC) AS rn FROM tutorialtable) t
WHERE rn = 1""")
        check("materialized view bikes_latest (arg_max by bike point)", "rror" not in out, out[:300])
    time.sleep(3)
    out = q("SELECT count(*) FROM bikes_latest")
    check("view keeps one row per bike point", "20" in out or re.search(r"\b1\d\b", out), out[:200])

    # 4. into the lakehouse (upsert), for the dashboard and the alert
    if "bikes_latest_to_rt_bikes" not in plain(c.s.get(f"{W}/eventhouse").text):
        r = c.s.post(f"{W}/realtime/sink", data={"source": "bikes_latest", "lakehouse": LH,
                                                "target": "rt.bikes", "mode": "upsert",
                                                "primary_key": "bikepointid"})
        check("sink bikes_latest -> bikes.rt.bikes (upsert)", r.ok, plain(r.text)[:300])
    n = 0
    for _ in range(18):
        n = c.count("rt.bikes") or 0
        if n:
            break
        time.sleep(5)
    check(f"lakehouse table rt.bikes is fed ({n} bike points)", n > 0)

    title = "London bikes (real-time)"
    rows, err = c.superset_query(c.s, c.user, "SELECT 1 AS ok")
    check("Superset authorized", rows is not None, str(err))
    if title not in c.s.get(W).text:
        r = c.s.post(f"{W}/lh/{LH}/visualize", params={"schema": "rt", "table": "bikes"}, headers={"Origin": STUDIO})
        m = re.search(r"datasource_id(?:=|%3D)(\d+)", r.text)
        check("dataset rt.bikes", bool(m), plain(r.text)[:300])
        ds = int(m.group(1))
        r = c.s.post(f"{W}/reports", data={"title": title})
        dash = int(re.search(r"/report/(\d+)", r.url).group(1))

        def metric(col, label, agg="SUM"):
            return {"expressionType": "SIMPLE", "column": {"column_name": col}, "aggregate": agg, "label": label}
        charts = [
            ("Bikes by neighbourhood", "echarts_timeseries_bar",
             {"x_axis": "neighbourhood", "metrics": [metric("no_bikes", "Bikes")], "row_limit": 20}),
            ("Bike points", "table",
             {"query_mode": "raw", "all_columns": ["street", "neighbourhood", "no_bikes", "no_empty_docks",
                                                   "action", "timestamp"], "row_limit": 50}),
            ("Bikes to be filled", "big_number_total", {"metric": metric("bikes_to_be_filled", "To fill")}),
        ]
        for name, viz, params in charts:
            r = c.superset_api("POST", "/api/v1/chart/", json={
                "slice_name": name, "viz_type": viz, "datasource_id": ds, "datasource_type": "table",
                "dashboards": [dash], "params": json.dumps({"viz_type": viz, **params})})
            check(f"chart {name!r}", r.status_code == 201, r.text[:300])
        r = c.s.post(f"{W}/report/{dash}/refresh", data={"seconds": "10"})
        check("dashboard auto-refreshes every 10 s", r.ok and 'value="10" selected' in r.text, r.url)
    check("real-time dashboard in the workspace", title in c.s.get(W).text)

    # 5. Activator: alert when a bike point is empty
    if "Empty bike point" not in c.s.get(W).text:
        r = c.s.post(f"{W}/alerts", data={
            "name": "Empty bike point", "lakehouse": LH, "schedule": "",
            "sql": "SELECT street, neighbourhood, no_bikes FROM rt.bikes WHERE no_bikes = 0",
            "webhook": "http://poldrix-test-hook:8080/bikes"})
        check("alert 'Empty bike point'", "/pipelines/" in r.url, plain(r.text)[:300])
    check("alert listed", "Empty bike point" in c.s.get(W).text)
    print(f"\nDone in {int(time.time() - t0)}s: {W}")


if __name__ == "__main__":
    main()
