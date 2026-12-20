"""Outside stream sources into an eventstream (Fabric: eventstream sources): a mirror step "to an eventstream" whose
connection is a Kafka, MQTT, RabbitMQ (AMQP), Kinesis or Google Pub/Sub source. Each run (every minute) takes what arrived,
for up to SECONDS, hands it to Studio a batch at a time (Studio writes the eventstream: the run holds no Kafka credentials of
the platform) and only then acknowledges it at the source, so nothing is lost when a run fails: at least once.

An event is the message itself when it's a JSON object; otherwise {"value": its text (or base64)}. MQTT subscriptions with
wildcards add "_topic". Where a source starts: Kafka and Kinesis from new messages on (the first run), MQTT from the first
run's subscription (a persistent session keeps what arrives between runs), RabbitMQ and Pub/Sub from what the queue or
subscription holds.
"""
import base64
import json
import time

KINDS = ("kafka", "mqtt", "amqp", "kinesis", "pubsub")
SECONDS, IDLE, BATCH, MAX_EVENTS = 45, 5, 2000, 200_000


def event(payload: bytes, topic: str = "", wildcard: bool = False) -> dict:
    try:
        v = json.loads(payload)
    except (ValueError, UnicodeDecodeError):
        v = None
    if isinstance(v, dict):
        if wildcard and "_topic" not in v:
            v["_topic"] = topic
        return v
    try:
        out = {"value": payload.decode("utf-8") if v is None else v}
    except UnicodeDecodeError:
        out = {"value": base64.b64encode(payload).decode(), "base64": True}
    if wildcard:
        out["_topic"] = topic
    return out


def _plain(conn) -> bool:
    try:
        return bool(json.loads(conn.get("options") or "{}").get("plain"))
    except ValueError:
        return False


class _Clock:
    def __init__(self):
        self.start = self.last = time.monotonic()

    def got(self):
        self.last = time.monotonic()

    def over(self) -> bool:
        now = time.monotonic()
        return now - self.start > SECONDS or now - self.last > IDLE


def pull(kind: str, conn: dict, source: str, state: dict, note, send, log, client_id: str) -> dict:
    """What arrived at `source` since the last run, into the eventstream (send(events)); state/note: what the step keeps."""
    return {"kafka": _kafka, "mqtt": _mqtt, "amqp": _amqp, "kinesis": _kinesis, "pubsub": _pubsub}[kind](
        conn, source, state, note, send, log, client_id)


# ── Kafka (and anything that speaks it: Confluent, Redpanda, MSK, Event Hubs' Kafka endpoint) ────────────────────────
def _kafka(conn, topic, state, note, send, log, client_id):
    from confluent_kafka import Consumer, KafkaException
    plain, sasl = _plain(conn), bool(conn.get("username"))
    conf = {"bootstrap.servers": f"{conn['host']}:{conn['port']}", "group.id": client_id, "client.id": client_id,
            "enable.auto.commit": False, "session.timeout.ms": 15000,
            # (new messages on, the first time; after that from where the group is, which every clean run commits)
            "auto.offset.reset": "earliest" if state.get("kafka_started") else "latest",
            "security.protocol": ("SASL_" if sasl else "") + ("PLAINTEXT" if plain else "SSL")}
    if sasl:
        conf.update({"sasl.mechanism": (conn.get("database") or "PLAIN").upper(), "sasl.username": conn["username"], "sasl.password": conn["password"]})
    c = Consumer(conf)
    n, clock, batch, assigned = 0, _Clock(), [], [False]
    c.subscribe([topic], on_assign=lambda cons, parts: assigned.__setitem__(0, True))
    try:
        while not (assigned[0] and clock.over()) and time.monotonic() - clock.start < SECONDS + 15:
            m = c.poll(1.0)
            if m is None:
                continue
            if m.error():
                if m.error().fatal():
                    raise KafkaException(m.error())
                log(f"kafka: {m.error()}")
                continue
            clock.got()
            batch.append(event(m.value() or b""))
            if len(batch) >= BATCH:
                send(batch); c.commit(asynchronous=False); n += len(batch); batch = []      # noqa: E702
            if n + len(batch) >= MAX_EVENTS:
                break
        if batch:
            send(batch); c.commit(asynchronous=False); n += len(batch)                     # noqa: E702
        if not assigned[0]:
            log(f"kafka: no partitions of {topic} were assigned within a minute (does the topic exist?)")
        else:                                            # (everything taken was sent: where each partition is now, committed)
            from confluent_kafka import TopicPartition
            at = []
            for p in c.position(c.assignment()):
                if p.offset >= 0:
                    at.append(p)
                elif not state.get("kafka_started"):    # (nothing fetched yet on the first run: "new messages on" means from here)
                    at.append(TopicPartition(p.topic, p.partition, c.get_watermark_offsets(p, timeout=10)[1]))
            if at:
                c.commit(offsets=at, asynchronous=False)
            note({"kafka_started": "1"})
    finally:
        c.close()
    return {"events": n}


# ── MQTT ─────────────────────────────────────────────────────────────────────────────────────────────────────────────
def _mqtt(conn, topic, state, note, send, log, client_id):
    import threading
    import paho.mqtt.client as mqtt
    got, lock, ready, fail = [], threading.Lock(), threading.Event(), []
    cl = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id, clean_session=False, protocol=mqtt.MQTTv311, manual_ack=True)
    if conn.get("username"):
        cl.username_pw_set(conn["username"], conn.get("password") or None)
    if not _plain(conn):
        cl.tls_set()
    clock = _Clock()

    def on_connect(c, ud, flags, rc, props=None):
        if rc.is_failure:
            fail.append(str(rc)); ready.set(); return                                    # noqa: E702
        c.subscribe(topic, qos=1)

    def on_subscribe(c, ud, mid, codes, props=None):
        if any(getattr(x, "is_failure", False) for x in codes):
            fail.append(f"the broker refused the subscription to {topic}")
        ready.set()

    def on_message(c, ud, m):
        with lock:
            got.append(m)
        clock.got()
    cl.on_connect, cl.on_subscribe, cl.on_message = on_connect, on_subscribe, on_message
    cl.connect(conn["host"], int(conn["port"]), keepalive=30)
    cl.loop_start()
    wild, n = "#" in topic or "+" in topic, 0
    try:
        if not ready.wait(15):
            raise RuntimeError("the MQTT broker didn't answer the subscription within 15 seconds")
        if fail:
            raise RuntimeError(f"MQTT: {fail[0]}")
        clock.got()
        while True:
            time.sleep(0.2)
            with lock:
                quiet = time.monotonic() - clock.last > 0.2
                take = got[:] if got and (len(got) >= 500 or quiet) else []
                del got[:len(take)]
            if take:                                     # (sent, then acknowledged: brokers hold only so many unacknowledged)
                send([event(m.payload, m.topic, wild) for m in take])
                for m in take:
                    cl.ack(m.mid, m.qos)
                n += len(take)
            if clock.over() or n >= MAX_EVENTS:
                with lock:
                    if not got:
                        break
    finally:
        cl.disconnect()
        cl.loop_stop()
    return {"events": n}


# ── RabbitMQ / AMQP 0-9-1 ────────────────────────────────────────────────────────────────────────────────────────────
def _amqp(conn, queue, state, note, send, log, client_id):
    import ssl
    import pika
    params = pika.ConnectionParameters(host=conn["host"], port=int(conn["port"]), virtual_host=conn.get("database") or "/",
                                       credentials=pika.PlainCredentials(conn["username"], conn.get("password") or ""),
                                       ssl_options=None if _plain(conn) else pika.SSLOptions(ssl.create_default_context(), conn["host"]),
                                       connection_attempts=1, socket_timeout=10, blocked_connection_timeout=30,
                                       client_properties={"connection_name": client_id})
    c = pika.BlockingConnection(params)
    n, start = 0, time.monotonic()
    try:
        ch = c.channel()
        while time.monotonic() - start < SECONDS and n < MAX_EVENTS:
            batch, last = [], None
            while len(batch) < BATCH:
                method, props, body = ch.basic_get(queue, auto_ack=False)
                if method is None:
                    break
                batch.append(event(body or b""))
                last = method.delivery_tag
            if not batch:
                break
            send(batch)
            ch.basic_ack(last, multiple=True)
            n += len(batch)
    finally:
        try:
            c.close()                                    # (unacknowledged messages go back to the queue)
        except Exception:                                # noqa: BLE001
            pass
    return {"events": n}


# ── Amazon Kinesis Data Streams ──────────────────────────────────────────────────────────────────────────────────────
def _kinesis(conn, stream, state, note, send, log, client_id):
    import boto3
    region = conn.get("database") or conn["host"].split(".")[1]
    k = boto3.client("kinesis", region_name=region, aws_access_key_id=conn["username"], aws_secret_access_key=conn["password"],
                     endpoint_url=f"https://{conn['host']}" if conn["host"] != f"kinesis.{region}.amazonaws.com" else None)
    seqs = json.loads(state.get("kinesis") or "{}")
    since = float(state.get("kinesis_since") or 0)
    if not since:                                        # (the first run: from now on, and from then on in later runs)
        since = time.time()
        note({"kinesis_since": str(since)})
    shards, tok = [], None
    while True:
        r = k.list_shards(NextToken=tok) if tok else k.list_shards(StreamName=stream)
        shards += [s["ShardId"] for s in r["Shards"]]
        tok = r.get("NextToken")
        if not tok:
            break
    its = {}
    for s in shards:
        its[s] = k.get_shard_iterator(StreamName=stream, ShardId=s, **(
            {"ShardIteratorType": "AFTER_SEQUENCE_NUMBER", "StartingSequenceNumber": seqs[s]} if s in seqs else
            {"ShardIteratorType": "AT_TIMESTAMP", "Timestamp": since}))["ShardIterator"]
    n, start = 0, time.monotonic()
    while its and time.monotonic() - start < SECONDS and n < MAX_EVENTS:
        busy = False
        for s, it in list(its.items()):
            r = k.get_records(ShardIterator=it, Limit=1000)
            if r["Records"]:
                send([event(x["Data"]) for x in r["Records"]])
                seqs[s] = r["Records"][-1]["SequenceNumber"]
                note({"kinesis": json.dumps(seqs)})          # (noted only once sent)
                n += len(r["Records"])
            if r.get("NextShardIterator"):
                its[s] = r["NextShardIterator"]
            else:
                its.pop(s)                               # (a closed shard, read to its end)
            busy = busy or r.get("MillisBehindLatest", 0) > 0
        if not busy:
            break
        time.sleep(0.2)                                  # (5 reads a second per shard at most)
    return {"events": n, "shards": len(shards)}


# ── Google Cloud Pub/Sub (a pull subscription) ───────────────────────────────────────────────────────────────────────
def _pubsub(conn, subscription, state, note, send, log, client_id):
    import requests
    import google.auth.transport.requests
    from google.oauth2 import service_account
    creds = service_account.Credentials.from_service_account_info(json.loads(conn["password"]), scopes=["https://www.googleapis.com/auth/pubsub"])
    creds.refresh(google.auth.transport.requests.Request())
    project = conn.get("database") or creds.project_id
    sub = subscription if subscription.startswith("projects/") else f"projects/{project}/subscriptions/{subscription}"
    base, h = f"https://{conn['host']}/v1/{sub}", {"Authorization": f"Bearer {creds.token}"}
    n, start = 0, time.monotonic()
    while time.monotonic() - start < SECONDS and n < MAX_EVENTS:
        r = requests.post(f"{base}:pull", json={"maxMessages": 1000}, headers=h, timeout=30)
        if r.status_code != 200:
            raise RuntimeError(f"Pub/Sub pull: {r.status_code} {r.text[:200]}")
        msgs = r.json().get("receivedMessages") or []
        if not msgs:
            break
        send([event(base64.b64decode(m["message"].get("data") or "")) for m in msgs])
        a = requests.post(f"{base}:acknowledge", json={"ackIds": [m["ackId"] for m in msgs]}, headers=h, timeout=30)
        if a.status_code != 200:
            log(f"Pub/Sub acknowledge: {a.status_code} (they come again: at least once)")
        n += len(msgs)
    return {"events": n}
