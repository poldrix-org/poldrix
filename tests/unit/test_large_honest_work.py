"""Large but ordinary work goes: no limit on its size or number refuses it, and it ends in a reasonable time."""
import asyncio
import io
import json
import time

import pytest

from app import apart, boxes, columnlineage, dbread, definitions, lakefiles, nativereports, pipelines, procedures, procflow, services as svc


@pytest.fixture(autouse=True)
def soon():
    t = time.process_time()
    yield
    assert time.process_time() - t < 40


def test_a_very_wide_table():
    names = [f"column_{i}" for i in range(12_000)]
    t = lakefiles._to_arrow((",".join(names) + "\n" + ",".join("1" for _ in names) + "\n").encode(), "wide.csv")
    assert t.num_columns == 12_000
    sql = "select " + ", ".join(f"cast({n} as varchar) as {n}" for n in names[:5000]) + " from lh.s.t"
    assert len(columnlineage.sql_column_edges(sql, "lh.s.v", "lh")) == 5000


def test_a_huge_script():
    one = "insert into lh.s.t values (1, 'a;b', \"c\")"
    script = ";\n".join([one] * 150_000)
    assert len(script) > 6_000_000 and len(svc.split_sql(script)) == 150_000
    assert procedures.check_text(script) is None
    assert len(procflow.tokens([one] * 20_000)) == 20_000


def test_a_pipeline_of_many_steps(monkeypatch):
    steps = [{"kind": "sql", "name": f"s{i}", "lakehouse": "lh", "sql": f"select {i} as a", **({"after": json.dumps([{"step": f"s{i - 1}", "on": "success"}])} if i else {})}
             for i in range(1500)]
    monkeypatch.setattr(pipelines, "_validate_rendered", lambda *a, **k: None)
    monkeypatch.setattr(pipelines, "_resolve_items", lambda *a, **k: None)
    pipelines.validate("p", steps, "")
    nb = {"steps": [{"kind": "sql", "sql": "select 1"}] * 1500}
    assert len(definitions._json("pipelines/a.json", json.dumps(nb).encode())["steps"]) == 1500


def test_a_chart_with_many_columns_and_values():
    got = nativereports.compile_chart_sql("lh.s.t", "table", {"all_columns": [f"c{i}" for i in range(1500)], "query_mode": "raw", "adhoc_filters": [
        {"expressionType": "SIMPLE", "clause": "WHERE", "subject": "c1", "operator": "IN", "comparator": [str(i) for i in range(30_000)]}]})
    assert "c1499" in got["sql"] and "29999" in got["sql"]


def test_a_long_notebook_as_a_page_shows_all_of_it():
    cells = [{"cell_type": "code", "metadata": {}, "source": f"value_{i} = {i}\n" * 20, "outputs": [], "execution_count": None} for i in range(800)]
    raw = json.dumps({"nbformat": 4, "nbformat_minor": 4, "metadata": {}, "cells": cells}).encode()
    try:
        page = asyncio.run(apart.page("ann", "plain", raw))
    finally:
        for b in apart._boxes:
            b.stop()
    assert "value_799" in page


def test_a_file_that_unpacks_to_much_is_tried():
    import pyarrow as pa
    import pyarrow.parquet as pq
    out = io.BytesIO()
    pq.write_table(pa.table({"a": pa.array(["x" * 200]).take(pa.array([0] * 1_500_000))}), out)
    assert lakefiles._to_arrow(out.getvalue(), "a.parquet").num_rows == 1_500_000


def test_memory_follows_the_server(monkeypatch, tmp_path):
    limit = tmp_path / "memory.max"
    real = open
    monkeypatch.setattr("builtins.open", lambda p, *a, **k: real(limit if p == "/sys/fs/cgroup/memory.max" else p, *a, **k))
    limit.write_text(str(1536 * 2**20))
    small = boxes.memory(0.6)
    limit.write_text(str(6144 * 2**20))
    assert boxes.memory(0.6) >= min(4 * small, boxes.memory(0.6)) > small
    limit.write_text("max")
    assert boxes.memory(0.5) > small


def test_small_values_count_for_little():
    assert dbread.weight((1, 2.5, None, "ab")) == 64 + 3 * 32 + 2
