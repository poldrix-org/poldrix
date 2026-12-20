"""The pipelines' Web step (images/pipelines/poldrix_pipelines: _run_web): a JSON body that isn't JSON is refused before
it's sent, with where it breaks; without a secret along, an error answer's reason and text show in the log and the
failure, secrets masked; with one, only the address, the status and where a JSON body breaks. A secret (_SecretGuard)
goes only to its connection's address: HTTPS, its host and its port."""
import ast
import asyncio
import json
import re
import types
import urllib.parse

import pytest
from support import repo_path

SRC = repo_path("images/pipelines/poldrix_pipelines/__init__.py").read_text()


class Failure(Exception):
    pass


def _load(secrets: set, connections: dict | None = None):
    tree = ast.parse(SRC)
    want = {"_run_web", "_redact", "_status_name", "_URL_ODD", "_url_origin", "_secret_origin", "_show_origin", "_SecretGuard",
            "SENSITIVE"}
    code = ast.Module([n for n in tree.body if (isinstance(n, (ast.FunctionDef, ast.ClassDef)) and n.name in want)
                       or (isinstance(n, ast.Assign) and any(getattr(t, "id", "") in want for t in n.targets))], [])
    sent = []

    class Answer:
        def __init__(self, status, reason, text):
            self.status_code, self.reason, self.text = status, reason, text

        def json(self):
            return json.loads(self.text)

    answer = {"r": Answer(200, "OK", "{}")}

    class RequestException(Exception):
        pass

    class ConnectionError(RequestException):
        pass

    def request(method, url, **kw):
        sent.append((method, url, kw))
        if isinstance(answer["r"], Exception):
            raise answer["r"]
        return answer["r"]

    ns = {"json": json, "re": re, "urllib": urllib, "Failure": Failure, "_SECRETS": secrets,
          "requests": types.SimpleNamespace(request=request, RequestException=RequestException, ConnectionError=ConnectionError),
          "_connection": lambda context, token, name: (connections or {})[name]}
    exec(compile(code, "poldrix_pipelines", "exec"), ns)
    _load.ns = ns
    return ns["_run_web"], sent, answer, Answer


class Log:
    def __init__(self):
        self.lines = []

    def info(self, m):
        self.lines.append(m)

    warning = info


def _step(body, headers=None):
    return types.SimpleNamespace(method="POST", source_url="https://studio.example/api/v1/events", timeout=None,
                                 headers=json.dumps(headers or {"Content-Type": "application/json"}), body=body)


class Guard:
    def __init__(self):
        self.used = {"key": "studio.example"}

    def check(self, url, label):
        pass


def test_a_json_body_that_isnt_json_is_refused_before_it_is_sent_and_says_where():
    run, sent, _, _ = _load({"s3cr3t-value"})
    ctx = types.SimpleNamespace(log=Log())
    with pytest.raises(Failure) as e:      # (a lookup that found nothing: "details": then nothing)
        run(ctx, _step('{"count": 0, "details": }'), "to_log")
    assert "isn't valid JSON" in str(e.value) and '"details": }' in str(e.value)
    assert not sent


def test_the_refusal_masks_secrets_near_the_break():
    run, sent, _, _ = _load({"s3cr3t-value"})
    with pytest.raises(Failure) as e:
        run(types.SimpleNamespace(log=Log()), _step('{"key": "s3cr3t-value", "x": }'), "to_log")
    assert "s3cr3t-value" not in str(e.value) and "•••" in str(e.value)


def test_a_body_that_isnt_sent_as_json_is_not_checked():
    run, sent, _, _ = _load(set())
    run(types.SimpleNamespace(log=Log()), _step("not json at all", {"Content-Type": "text/plain"}), "to_log")
    assert len(sent) == 1


def test_an_error_answer_shows_its_reason_and_text_without_a_secret_along_secrets_masked():
    run, sent, answer, Answer = _load({"s3cr3t-value"})
    answer["r"] = Answer(400, "Bad Request", '{"detail": "The body isn\'t JSON; key s3cr3t-value"}')
    log = Log()
    with pytest.raises(Failure) as e:
        run(types.SimpleNamespace(log=log), _step('{"ok": true}'), "to_log")
    assert "400 Bad Request" in str(e.value) and "The body isn't JSON" in str(e.value) and "s3cr3t-value" not in str(e.value)
    assert any("The body isn't JSON" in m for m in log.lines) and not any("s3cr3t-value" in m for m in log.lines)


def test_with_a_secret_along_an_error_shows_only_its_status_never_the_answer():
    """The answer is the remote server's text (it may echo the key, encoded or cut short where masking misses it):
    the status and its standard name only; the server's own reason phrase isn't used either."""
    run, sent, answer, Answer = _load({"s3cr3t-value"})
    answer["r"] = Answer(401, "Bad key czNjcjN0LXZhbHVl", '{"detail": "wrong key czNjcjN0LXZhbHVl", "echo": "s3cr3t-val"}')
    log = Log()
    with pytest.raises(Failure) as e:
        run(types.SimpleNamespace(log=log), _step('{"ok": true}'), "to_log", guard=Guard())
    said = str(e.value) + "\n".join(log.lines)
    assert "401 Unauthorized" in str(e.value) and "isn't shown" in str(e.value)
    assert "czNjcjN0" not in said and "s3cr3t" not in said and "wrong key" not in said and "Bad key" not in said
    answer["r"] = Answer(599, "Weird", "")
    with pytest.raises(Failure, match="599 server error"):
        run(types.SimpleNamespace(log=Log()), _step('{"ok": true}'), "to_log", guard=Guard())


def test_with_a_secret_along_the_request_line_shows_only_where_it_went():
    run, sent, _, _ = _load({"s3cr3t-value"})
    step = _step('{"ok": true}')
    step.source_url = "https://studio.example/bot" + urllib.parse.quote("s3cr3t-value/x") + "/send?k=1"
    log = Log()
    run(types.SimpleNamespace(log=log), step, "to_log", guard=Guard())
    assert log.lines[0] == "to_log: POST https://studio.example (a secret goes along: only where to is logged)"
    assert not any("bot" in m or "s3cr3t" in m for m in log.lines)


def test_with_a_secret_along_a_request_that_fails_says_what_kind_not_its_url():
    run, sent, answer, _ = _load({"s3cr3t-value"})
    ns = _load.ns
    answer["r"] = ns["requests"].ConnectionError("HTTPSConnectionPool(host='studio.example', port=443): Max retries exceeded "
                                                 "with url: /bot" + urllib.parse.quote("s3cr3t-value/") + "x")
    with pytest.raises(Failure) as e:
        run(types.SimpleNamespace(log=Log()), _step('{"ok": true}'), "to_log", guard=Guard())
    assert str(e.value) == "to_log: POST https://studio.example failed: ConnectionError (a secret goes along: the details aren't shown)"
    with pytest.raises(ns["requests"].ConnectionError):                    # (without a secret: as it was)
        run(types.SimpleNamespace(log=Log()), _step('{"ok": true}'), "to_log")


def test_with_a_secret_along_a_body_that_isnt_json_says_where_not_what():
    run, sent, _, _ = _load({"s3cr3t-value"})
    with pytest.raises(Failure) as e:      # (the key, base64-encoded by hand: masking can't know it)
        run(types.SimpleNamespace(log=Log()), _step('{"auth": "czNjcjN0LXZhbHVl", "x": }'), "to_log", guard=Guard())
    assert "Expecting value, at character 34" in str(e.value) and "czNjcjN0" not in str(e.value) and "body isn't shown" in str(e.value)
    assert not sent


def test_masking_covers_encoded_secrets_and_texts_cut_short():
    run, sent, answer, Answer = _load({"s3cr3t/value+1"})
    cut = "x" * 990 + "s3cr3t/value+1"                    # (the 1,000-character cut would leave "s3cr3t/va")
    answer["r"] = Answer(500, "Oops s3cr3t%2Fvalue%2B1\r\nX-Injected: 1", cut)
    log = Log()
    with pytest.raises(Failure) as e:
        run(types.SimpleNamespace(log=log), _step('{"ok": true}'), "to_log")
    said = str(e.value) + "\n".join(log.lines)
    assert "s3cr3t" not in said and "\r" not in said and "\n" not in str(e.value) and "Oops ••• X-Injected: 1" in str(e.value)
    _load({'s3cr3t/va"lue+1'})
    redact = _load.ns["_redact"]
    assert redact(json.dumps({"k": 's3cr3t/va"lue+1'})) == '{"k": "•••"}'                     # (escaped in JSON)
    assert redact("a=" + urllib.parse.quote('s3cr3t/va"lue+1', safe="") + "&b=" + urllib.parse.quote_plus('s3cr3t/va"lue+1')) == "a=•••&b=•••"
    _load({"s3cr3t/value+1"})
    redact = _load.ns["_redact"]
    assert redact("ab s3cr3t/value+1 cd", keep_length=True) == "ab " + "•" * 14 + " cd"


def test_a_good_answer_with_a_secret_along_still_isnt_logged():
    run, sent, answer, Answer = _load({"s3cr3t-value"})
    answer["r"] = Answer(202, "Accepted", '{"accepted": 1, "echo": "private"}')
    log = Log()
    out = run(types.SimpleNamespace(log=log), _step('{"ok": true}'), "to_log", guard=Guard())
    assert out["status"] == 202 and not any("private" in m for m in log.lines)


def test_a_good_answer_with_a_secret_along_is_marked_sensitive_and_without_one_isnt():
    run, sent, answer, Answer = _load({"s3cr3t-value"})
    answer["r"] = Answer(200, "OK", '{"access_token": "eyJ-from-the-api"}')
    out = run(types.SimpleNamespace(log=Log()), _step('{"ok": true}'), "to_log", guard=Guard())
    assert out[_load.ns["SENSITIVE"]] is True and out["json"] == {"access_token": "eyJ-from-the-api"}
    out = run(types.SimpleNamespace(log=Log()), _step('{"ok": true}'), "to_log")
    assert _load.ns["SENSITIVE"] not in out


def _done_of_run():
    """_Run._done, with what it uses, on a stand-in run."""
    tree = ast.parse(SRC)
    run_cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "_Run")
    done = next(n for n in run_cls.body if isinstance(n, ast.FunctionDef) and n.name == "_done")
    want = {"_recorded", "_redact", "MAX_RECORD", "SENSITIVE"}
    code = ast.Module([n for n in tree.body if (isinstance(n, ast.FunctionDef) and n.name in want)
                       or (isinstance(n, ast.Assign) and any(getattr(t, "id", "") in want for t in n.targets))] + [done], [])
    saved = []
    ns = {"json": json, "re": re, "urllib": urllib, "_SECRETS": set(), "_save_record": lambda c, t, r: saved.append(json.dumps(r))}
    exec(compile(code, "poldrix_pipelines", "exec"), ns)
    log = Log()
    me = types.SimpleNamespace(names=["call_api"], label=lambda i: "call_api", state={}, ctx={"steps": {}}, prefix="",
                               record={}, token="t", context=types.SimpleNamespace(log=log))
    return ns, me, log, saved


def test_a_sensitive_output_is_kept_for_the_next_steps_but_not_logged_or_stored_for_a_rerun():
    """The answer to a request that carried a secret is the remote server's (an access token, personal data): the steps
    after it get it, the run's log and its stored record (for a rerun from a failed step) don't; such a rerun sends the
    request again."""
    ns, me, log, saved = _done_of_run()
    out = {"status": 200, "body": '{"access_token": "eyJ-from-the-api"}', "json": {"access_token": "eyJ-from-the-api"},
           ns["SENSITIVE"]: True}
    ns["_done"](me, 0, out, {})
    assert me.ctx["steps"]["call_api"]["json"]["access_token"] == "eyJ-from-the-api"
    assert ns["SENSITIVE"] not in me.ctx["steps"]["call_api"]
    assert me.record["call_api"] == {"state": "success", "partial": True}
    said = "\n".join(log.lines) + "".join(saved)
    assert "eyJ-from-the-api" not in said and "not logged or kept for a rerun" in said
    # without the mark: as before (the output logged, secrets masked, and kept)
    ns, me, log, saved = _done_of_run()
    ns["_done"](me, 0, {"status": 200, "json": {"n": 3}}, {})
    assert '"n": 3' in "\n".join(log.lines) and me.record["call_api"]["out"]["json"] == {"n": 3}


# ── a secret goes only to its connection's address: HTTPS, its host, its port ──

def _guard(**conns):
    _load(set(), {n: {"kind": "secret", "password": "s3cr3t-value", **c} for n, c in conns.items()})
    g = _load.ns["_SecretGuard"](types.SimpleNamespace(), "tok")
    for n in conns:
        g(n)
    return g


@pytest.mark.parametrize("url", ["https://api.example.com/v1/x?q=1", "https://API.example.com:443/v1", "https://api.example.com./v1",
                                 "https://user:pw@api.example.com/v1"])
def test_a_secret_goes_over_https_to_its_host_and_port(url):
    _guard(key={"host": "api.example.com", "port": 443, "options": ""}).check(url, "call")


@pytest.mark.parametrize("url, says", [
    ("http://api.example.com/v1", "HTTPS only"),                         # plain http: the secret readable on the way
    ("http://api.example.com:443/v1", "HTTPS only"),
    ("https://api.example.com:8443/v1", "not https://api.example.com:8443"),   # another port of the same host
    ("https://other.example.com/v1", "not https://other.example.com"),
    ("https://evil.example\\@api.example.com/v1", "read one way only"),    # Python: api.example.com; requests: evil.example
    ("https://api.example.com /v1", "read one way only"),
    ("https://api.example.com:99999/", "read one way only"),
    ("ftp://api.example.com/", "read one way only"),
])
def test_a_secret_is_refused_anywhere_else(url, says):
    g = _guard(key={"host": "api.example.com", "port": 443, "options": ""})
    with pytest.raises(Failure, match="secret key may only be sent to https://api.example.com") as e:
        g.check(url, "call")
    assert says in str(e.value) and "s3cr3t" not in str(e.value)


def test_a_connection_saved_before_ports_counted_still_means_https_443():
    g = _guard(key={"host": "api.example.com", "port": None})          # (no port, no options: as old rows may be)
    g.check("https://api.example.com/x", "call")
    with pytest.raises(Failure):
        g.check("http://api.example.com/x", "call")


def test_a_port_of_its_own_and_plain_http_only_when_saved_so():
    g = _guard(key={"host": "api.example.com", "port": 8443, "options": ""})
    g.check("https://api.example.com:8443/x", "call")
    with pytest.raises(Failure, match="https://api.example.com:8443"):
        g.check("https://api.example.com/x", "call")
    lan = _guard(lan={"host": "erp.lan", "port": 80, "options": '{"plain": true}'})
    lan.check("http://erp.lan/x", "call")
    with pytest.raises(Failure, match="http://erp.lan"):
        lan.check("http://erp.lan:8080/x", "call")


def test_every_secret_of_the_step_must_agree():
    g = _guard(a={"host": "api.example.com", "port": 443}, b={"host": "other.example.com", "port": 443})
    with pytest.raises(Failure, match="secret b may only be sent to https://other.example.com"):
        g.check("https://api.example.com/x", "call")


def test_the_web_step_checks_before_sending():
    run, sent, _, _ = _load({"s3cr3t-value"}, {"key": {"kind": "secret", "password": "s3cr3t-value", "host": "studio.example", "port": 443}})
    g = _load.ns["_SecretGuard"](types.SimpleNamespace(), "tok")
    g("key")
    step = _step('{"ok": true}')
    step.source_url = "http://studio.example/api/v1/events"
    with pytest.raises(Failure, match="HTTPS only"):
        run(types.SimpleNamespace(log=Log()), step, "to_log", guard=g)
    assert not sent
    step.source_url = "https://studio.example/api/v1/events"
    run(types.SimpleNamespace(log=Log()), step, "to_log", guard=g)
    assert len(sent) == 1 and sent[0][2]["allow_redirects"] is False


def test_saving_a_secret_keeps_its_port_and_says_whether_plain(monkeypatch):
    from app import connections as cn
    saved = []
    monkeypatch.setattr(cn.db, "x", lambda *a: saved.append(a))
    U = type("U", (), {"username": "ann"})()
    asyncio.run(cn.save("w1", "secret", "key", "api.example.com", 0, "", "", "tok", U, test=False))
    assert saved[-1][5] == 443 and saved[-1][9] == ""                   # (port, options)
    asyncio.run(cn.save("w1", "secret", "lan", "erp.lan", 0, "", "", "tok", U, test=False, http=True))
    assert saved[-1][5] == 80 and json.loads(saved[-1][9]) == {"plain": True}
    asyncio.run(cn.save("w1", "secret", "alt", "api.example.com", 8443, "", "", "tok", U, test=False))
    assert saved[-1][5] == 8443
