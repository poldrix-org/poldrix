"""Data quality, learned: a target that's what's usual for the check, the checks that fell below their usual, and the
checks as an Open Data Contract Standard (ODCS v3) quality section, out and back in."""
import json
import time

import yaml

from app import datagov, db, quality as q, qualityodcs as odcs, qualityrules as qr

from test_quality import w, U, save, run  # noqa: F401


def _history(cid, tid, pcts):
    for i, p in enumerate(pcts):
        db.x("insert into quality_results (table_id, check_id, run, at, ok, value, text, in_scope, passed, pct) values (?,?,?,?,?,?,?,?,?,?)",
             tid, cid, "r", time.time() - (len(pcts) - i) * 3600, 1, 0, "", 1000, int(p * 10), p)


def test_a_learned_target_is_the_lower_edge_of_whats_usual(w):
    assert qr.clean({"kind": "not_null", "columns": ["id"], "target": "learned"})["params"]["target"] == "learned"
    t = save([{"kind": "not_null", "columns": ["name"], "target": "learned"}])
    c = q.check(t["checks"][0]["id"])
    assert c["learned_target"] is None and qr.target(c) == 0                   # (learning: it passes)
    assert "as usual" in q.describe(c)
    _history(c["id"], t["id"], [97.0, 97.2, 96.9, 97.1, 97.0, 97.05])
    c = q.check(c["id"])
    assert 96 < c["learned_target"] < 97 and qr.target(c) == c["learned_target"]
    assert q.outcome(c, 1000, 950)["ok"] is False and q.outcome(c, 1000, 969)["ok"] is True


def test_unusual_lists_checks_below_their_usual_even_when_they_pass(w):
    t = save([{"kind": "not_null", "columns": ["name"], "target": 90}])
    cid = t["checks"][0]["id"]
    _history(cid, t["id"], [99.9, 99.8, 99.9, 99.85, 99.9, 99.9, 95.0])
    got = q.unusual("p")
    assert [(u["check_id"], u["pct"]) for u in got] == [(cid, 95.0)]
    assert got[0]["median"] == 99.9


def test_odcs_round_trip_loses_nothing(w, monkeypatch):
    from app import apps

    async def checked(user, pid, sql):
        return sql
    monkeypatch.setattr(apps, "checked", checked)
    datagov.init()
    checks = [{"kind": "not_null", "columns": ["name"], "target": 99},
              {"kind": "unique", "columns": ["id"]},
              {"kind": "in_list", "columns": ["status"], "values": ["open", "paid"]},
              {"kind": "pattern", "columns": ["name"], "pattern": "^[A-Z]"},
              {"kind": "range", "columns": ["amount"], "min": 0, "max": 1000, "severity": "warn"},
              {"kind": "rule", "condition": "amount >= 0", "where": "status = 'paid'"},
              {"kind": "volume", "min": 10, "max": 100}]
    t = save(checks)
    text = odcs.export(q.find("p", "lh", "s", "t"), "lh", "s", "t")
    doc = yaml.safe_load(text)
    assert doc["apiVersion"].startswith("v3") and doc["kind"] == "DataContract"
    obj = doc["schema"][0]
    name_rules = next(p for p in obj["properties"] if p["name"] == "name")["quality"]
    assert name_rules[0]["metric"] == "nullValues" and name_rules[0]["mustBeLessOrEqualTo"] == 1 and name_rules[0]["unit"] == "percent"
    assert next(p for p in obj["properties"] if p["name"] == "status")["quality"][0]["arguments"] == {"validValues": ["open", "paid"]}
    assert {r.get("metric") for r in obj["quality"]} >= {"rowCount"}
    back, skipped = odcs.parse(text, "lh", "s", "t")
    assert not skipped
    key = lambda c: q._key(qr.clean(c))
    assert sorted(map(key, back)) == sorted(key(c) for c in t["checks"])


def test_odcs_from_another_tool(w):
    text = """
apiVersion: v3.0.2
kind: DataContract
schema:
  - name: orders
    quality:
      - type: sql
        query: SELECT count(*) FROM ${object} WHERE amount < 0
        mustBe: 0
        dimension: conformity
      - type: text
        description: Orders are reviewed by finance
      - metric: rowCount
        mustBeGreaterThan: 100
    properties:
      - name: id
        quality:
          - metric: duplicateValues
            mustBe: 0
      - name: email
        quality:
          - metric: nullValues
            mustBeLessThan: 5
            unit: percent
            severity: warning
          - metric: invalidValues
            mustBe: 3
"""
    got, skipped = odcs.parse(text, "lh", "s", "orders")
    kinds = {c["kind"]: c for c in got}
    assert kinds["sql"]["sql"] == 'SELECT * FROM "lh"."s"."orders" WHERE amount < 0' and kinds["sql"]["dimension"] == "validity"
    assert kinds["volume"]["min"] == 100
    assert kinds["unique"]["columns"] == ["id"]
    assert (kinds["not_null"]["target"], kinds["not_null"]["severity"]) == (95, "warn")
    assert len(skipped) == 2 and any("text rule" in s for s in skipped) and any("number of rows" in s or "validValues" in s for s in skipped)
