# /// script
# requires-python = ">=3.11"
# dependencies = ["requests", "confluent-kafka>=2.6"]
# ///
"""Microsoft Fabric's Data Warehouse tutorial, replayed on Poldrix.

https://learn.microsoft.com/fabric/data-warehouse/tutorial-introduction (Wide World Importers).
T-SQL becomes Trino SQL on Iceberg; COPY INTO becomes pipeline Copy steps; the stored procedure
becomes a SQL step in the same pipeline; zero-copy CLONE becomes a CTAS copy (see the parity doc).

  1. workspace "Fabric DW tutorial", warehouse (lakehouse) "wideworldimporters"
  2. pipeline: COPY INTO dimension_city and fact_sale (Azure Blob parquet), then
     "populate_aggregate_sale_by_city" (CREATE OR REPLACE TABLE ... AS SELECT)
  3. time travel (UPDATE, then FOR TIMESTAMP AS OF), table copy, cross-database query
  4. saved query + report

    uv run tests/tutorial_dw.py
"""
import html
import json
import re
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from studio_e2e import STUDIO, Ctx, check  # noqa: E402

WS, LH = "Fabric DW tutorial", "wideworldimporters"
SRC = "https://fabrictutorialdata.blob.core.windows.net/sampledata/WideWorldImportersDW/tables"
AGG = """CREATE OR REPLACE TABLE dbo.aggregate_sale_by_city AS
SELECT FS.invoicedatekey AS date, DC.city, DC.stateprovince, DC.salesterritory,
       SUM(FS.totalexcludingtax) AS sumoftotalexcludingtax, SUM(FS.taxamount) AS sumoftaxamount,
       SUM(FS.totalincludingtax) AS sumoftotalincludingtax, SUM(FS.profit) AS sumofprofit
FROM dbo.fact_sale FS JOIN dbo.dimension_city DC ON FS.citykey = DC.citykey
GROUP BY FS.invoicedatekey, DC.city, DC.stateprovince, DC.salesterritory"""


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
    check(f"warehouse {LH}", f"/lh/{LH}" in c.s.get(W).text)
    c.s.post(f"{W}/pipelines/enable")

    # 2. load (COPY INTO) + "stored procedure"
    m = re.search(r'href="/w/[^"]+/pipelines/(\d+)">(?:(?!</a>).)*?Load Wide World Importers<', c.s.get(W).text, re.S)
    if m:
        pl_id = m.group(1)
    else:
        def step(kind, **kw):
            base = {"kind": kind, "notebook": "", "script": "", "lakehouse": LH, "source_url": "",
                    "target": "", "mode": "overwrite", "sql": "", "connection": ""}
            base.update(kw)
            return list(base.items())
        r = c.s.post(f"{W}/pipelines", data=[("name", "Load Wide World Importers")]
                     + step("copy", source_url=f"{SRC}/dimension_city.parquet", target="dbo.dimension_city")
                     + step("copy", source_url=f"{SRC}/fact_sale.parquet", target="dbo.fact_sale")
                     + step("sql", sql=AGG) + [("schedule", "")])
        m = re.search(r"/pipelines/(\d+)$", r.url)
        check("pipeline: 2 x COPY INTO + populate_aggregate_sale_by_city", bool(m), plain(r.text)[:300])
        pl_id = m.group(1)
    st, lines = "success", []
    if "--skip-pipeline" not in sys.argv:
        r = c.s.post(f"{W}/pipelines/{pl_id}/run")
        m = re.search(r"/runs/([0-9a-f-]{36})", r.url)
        check("pipeline run launched", bool(m), plain(r.text)[-400:])
        run, last = m.group(1), ""
        for _ in range(180):
            t = html.unescape(c.s.get(f"{W}/pipelines/{pl_id}/runs/{run}").text)
            st = (re.search(r'class="status (\w+)"', t) or [None, ""])[1]
            lines = re.findall(r"(?m)^(?:info|error|warning)\s+(.+)$", t)
            if lines and lines[-1] != last:
                last = lines[-1]
                print(f"   [{int(time.time() - t0)}s] {st}: {last[:150]}", flush=True)
            if st in ("success", "failure", "canceled"):
                break
            time.sleep(10)
    check(f"pipeline run {st}", st == "success", "\n".join(lines[-12:]))
    for tb in ("dimension_city", "fact_sale", "aggregate_sale_by_city"):
        n = c.count(f"dbo.{tb}")
        check(f"dbo.{tb}: {n} rows", bool(n))

    # 3. time travel: change a row, read the table as it was
    c.sql("UPDATE dbo.dimension_city SET salesterritory = 'Southeast' WHERE city = 'Bazemore'")
    time.sleep(2)
    before = plain(c.sql("SELECT CAST(current_timestamp AS varchar)"))
    ts = re.search(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d+ \S+", before).group(0)
    time.sleep(2)
    c.sql("UPDATE dbo.dimension_city SET salesterritory = 'Tutorial' WHERE city = 'Bazemore'")
    now = plain(c.sql("SELECT DISTINCT salesterritory FROM dbo.dimension_city WHERE city = 'Bazemore'"))
    then = plain(c.sql(f"SELECT DISTINCT salesterritory FROM dbo.dimension_city FOR TIMESTAMP AS OF "
                       f"TIMESTAMP '{ts}' WHERE city = 'Bazemore'"))
    check("UPDATE applied", "Tutorial" in now, now[:200])
    check("time travel: FOR TIMESTAMP AS OF shows the old value", "Tutorial" not in then and "Southeast" in then, then[:200])
    c.sql("UPDATE dbo.dimension_city SET salesterritory = 'Southeast' WHERE city = 'Bazemore'")

    # clone (Fabric: zero-copy CLONE OF; here a copy)
    c.sql("CREATE OR REPLACE TABLE dbo.dimension_city_clone AS SELECT * FROM dbo.dimension_city")
    check("table copy (clone)", c.count("dbo.dimension_city_clone") == c.count("dbo.dimension_city"))

    # cross-database query (Fabric: warehouse + lakehouse in one query)
    out = plain(c.sql("SELECT w.salesterritory, round(w.profit) AS warehouse_profit, round(l.profit) AS lakehouse_profit "
                      "FROM (SELECT salesterritory, sum(sumofprofit) profit FROM dbo.aggregate_sale_by_city GROUP BY 1) w "
                      "JOIN (SELECT salesterritory, sum(sumofprofit) profit FROM wwilakehouse.dbo.aggregate_sale_by_date_city "
                      "GROUP BY 1) l ON w.salesterritory = l.salesterritory ORDER BY 2 DESC LIMIT 3"))
    print("   ", out[:240])
    check("cross-database query with the tutorial lakehouse", "rows" in out and "rror" not in out, out[:300])

    # 4. saved query + report
    q = ("SELECT salesterritory, round(sum(sumofprofit)) AS profit FROM dbo.aggregate_sale_by_city "
         "GROUP BY 1 ORDER BY 2 DESC")
    if "Profit by territory" not in c.s.get(W).text:
        c.s.post(f"{W}/queries", data={"name": "Profit by territory", "target": f"lakehouse:{LH}", "sql": q})
    print("   ", plain(c.sql(q))[:240])
    title = "Wide World Importers sales"
    rows, err = c.superset_query(c.s, c.user, "SELECT 1 AS ok")
    check("Superset authorized", rows is not None, str(err))
    if title not in c.s.get(W).text:
        r = c.s.post(f"{W}/lh/{LH}/visualize", params={"schema": "dbo", "table": "aggregate_sale_by_city"}, headers={"Origin": STUDIO})
        ds = int(re.search(r"datasource_id(?:=|%3D)(\d+)", r.text).group(1))
        dash = int(re.search(r"/report/(\d+)", c.s.post(f"{W}/reports", data={"title": title}).url).group(1))
        metric = {"expressionType": "SIMPLE", "column": {"column_name": "sumofprofit"}, "aggregate": "SUM",
                  "label": "Profit"}
        for name, viz, params in [
            ("Profit by territory", "pie", {"groupby": ["salesterritory"], "metric": metric}),
            ("Top cities", "table", {"query_mode": "aggregate", "groupby": ["city", "stateprovince"],
                                     "metrics": [metric], "order_desc": True, "row_limit": 15}),
        ]:
            r = c.superset_api("POST", "/api/v1/chart/", json={
                "slice_name": name, "viz_type": viz, "datasource_id": ds, "datasource_type": "table",
                "dashboards": [dash], "params": json.dumps({"viz_type": viz, **params})})
            check(f"chart {name!r}", r.status_code == 201, r.text[:300])
    check("report listed", title in c.s.get(W).text)
    print(f"\nDone in {int(time.time() - t0)}s: {W}")


if __name__ == "__main__":
    main()
