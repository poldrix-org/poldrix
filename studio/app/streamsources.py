"""Outside stream sources of an eventstream (Fabric: eventstream sources from Kafka, MQTT, RabbitMQ, Kinesis, Pub/Sub).

A source is a pipeline of one step, a mirror "into an eventstream" on a Kafka / MQTT / AMQP / Kinesis / Pub/Sub connection,
run every minute: each run takes what arrived for up to 45 seconds, Studio writes it to the eventstream, and only then is it
acknowledged at the source (pipelines' poldrix_pipelines/sources.py). It reaches the internet, and servers on the LAN that a
platform admin allowed under Configuration → Gateway, like every pipeline run. The pipeline shows its runs, failures and alerts.
"""
import re

from . import connections as cn, db, pipelines as pl
from .services import ApiError

WRITERS = ("admin", "member", "contributor")


def list_for(pid: str, short: str) -> list[dict]:
    kinds = {c["name"]: c["kind"] for c in cn.list_for(pid)}
    out = []
    for p in pl.list_for(pid):
        for s in p["steps"]:
            if s.get("kind") == "mirror" and s.get("mode") == "stream" and s.get("target") == short and kinds.get(s.get("connection")) in cn.STREAM_KINDS:
                out.append({"pipeline": p["id"], "name": p["name"], "connection": s["connection"], "kind": kinds[s["connection"]],
                            "source": s.get("source_url", ""), "schedule": p.get("schedule") or "", "paused": bool(p.get("paused"))})
    return out


async def add(user, pid: str, short: str, connection: str, source: str) -> dict:
    from . import dataroles, realtime as rt
    if await dataroles.role_of(user, pid) not in WRITERS:
        raise ApiError("Contributors and up add sources to eventstreams.")
    if rt.info(pid) is None or short not in {t["short"] for t in await rt.topics(pid)}:
        raise ApiError("No such eventstream here.")
    c = cn.get(pid, connection)
    if c["kind"] not in cn.STREAM_KINDS:
        raise ApiError("Pick a Kafka, MQTT, RabbitMQ, Kinesis or Pub/Sub connection (Connections → New connection).")
    if pl.identity(pid) is None:
        raise ApiError("Pipelines aren't enabled in this workspace (Settings).")
    source = (source or "").strip()
    name = re.sub(r"\s+", " ", f"{connection} {source} → {short}")[:80]
    if db.q("select id from pipelines where project_id=? and name=?", pid, name):
        raise ApiError(f"There's a source like that already: {name}.")
    step = {"kind": "mirror", "mode": "stream", "connection": connection, "source_url": source, "target": short, "name": "source"}
    pipe = pl.create(pid, name, [step], "* * * * *", user)          # (validated there: the source's name per kind)
    return {"pipeline": pipe, "name": name}
