"""AI on the platform, as a platform admin configures it (Studio: Configuration › AI).

* Connections: one per model a feature may use. Providers: Anthropic (Claude, through the
  official SDK), OpenAI-compatible endpoints (OpenAI, Gemini's OpenAI endpoint, Azure-hosted or
  self-hosted vLLM / LM Studio, OpenRouter, Mistral, Groq, ...) and Ollama. API keys are
  encrypted at rest (crypto.seal) and never shown again; one connection is the default.
* Access: AI on or off for everyone, then per person overrides (on / off). People who have AI
  off see no AI features and the endpoints refuse them.

Features (the notebook assistant, the SQL editors, why a run failed) use the default connection. `./poldrix setup` can
name an Ollama server and model (POLDRIX_AI_URL / POLDRIX_AI_MODEL in .env): while Studio has no AI connection yet, its
start makes that the first one, the default, with AI on for everyone. After that, Configuration › AI & Runtime is where AI is set up.
"""
import json
import logging
import time

from . import config, crypto, db

log = logging.getLogger("studio.ai")

PROVIDERS = {
    "anthropic": {"label": "Anthropic (Claude)", "base_url": "", "model": "claude-opus-5-5", "key": True,
                  "hint": "Claude models through the Anthropic API. Base URL only for a gateway; leave empty."},
    "openai": {"label": "OpenAI-compatible", "base_url": "https://api.openai.com/v1", "model": "", "key": True,
               "hint": "OpenAI, or any /chat/completions endpoint with tool calling: Gemini "
                       "(https://generativelanguage.googleapis.com/v1beta/openai), OpenRouter "
                       "(https://openrouter.ai/api/v1), Mistral, Groq, vLLM, LM Studio."},
    "ollama": {"label": "Ollama", "base_url": "http://localhost:11434", "model": "", "key": False,
               "hint": "An Ollama server; the model must support tool calling."},
}
# what the platform uses a model for: key -> (label, what it needs from a model). Each can have a model of its own
# (Configuration › AI); without one it uses the default.
FEATURES = {
    "notebook": ("Notebook assistant", "The ✦ AI pane in notebooks: code for this platform, looks up tables with tools."),
    "complete": ("Code suggestions as you type", "Inline suggestions in notebooks: has to answer in about a second."),
    "sql": ("Ask AI in the SQL editors", "Writes, explains and fixes SQL from the tables' columns; quick answers."),
    "whyfailed": ("Why a run failed", "Reads a failed run's log and says why, on Monitor and run pages."),
    "agents": ("Data agents", "Answers questions about data with queries it runs as the person: accuracy first."),
    "apps": ("App builder", "Writes whole Streamlit apps, tries them and fixes them: the strongest coder."),
    "functions": ("AI functions on text", "summarize, classify, extract, translate… on many rows: fast and consistent."),
    "modeling": ("Semantic models: describe in words", "Turns a sentence into a measure's SQL expression."),
    "observatory_ask": ("Observatory: questions", "Answers questions about what the platform is doing, with tools."),
    "observatory_narrate": ("Observatory: narration", "A sentence or two about what's happening, every few minutes."),
    "demo": ("Showcase demo agent", "Picks the next thing the showcase agent does (a short JSON answer)."),
    "docs": ("Documentation drafts", "Drafts a table's description and its columns' descriptions and glossary terms, for the owner to accept."),
    "search": ("Search by meaning", "Embeddings for Find, the Catalog and search_catalog: an embedding model, not a chat model."),
    "dataflow": ("Dataflows: describe in words", "Turns a sentence into a dataflow's steps (JSON), for the person to look at and add."),
    "quality": ("Data quality: describe in words", "Drafts quality checks from a sentence or from the table's columns, measured on the data before anyone saves them."),
}
FEATURE_KEYS = tuple(FEATURES)
# the model each use is best served by in the measured comparison (docs/ai-models.md, "Model comparison: one measured
# example": the hardware, the suites and the scores). key -> {"model", "why"}. "Use the recommended models" picks them on
# an Ollama connection that has them. On other hardware the evals (Configuration › AI) say how a model does there.
_G = "gemma4:26b"
_SAME = "one model loaded for all uses (docs/ai-models.md)."
RECOMMENDED: dict[str, dict] = {
    "notebook": {"model": _G, "why": "Right in the code and data-question tests of the comparison; " + _SAME},
    "complete": {"model": _G, "why": "The best suggestions in the comparison (other models repeated what's at the cursor); " + _SAME},
    "sql": {"model": _G, "why": "Right in every SQL test of the comparison (joins, top per group, running totals, growth); " + _SAME},
    "whyfailed": {"model": _G, "why": "Not tested apart: the best reader and coder in the other tests; " + _SAME},
    "agents": {"model": _G, "why": "Right in every data question of the comparison; " + _SAME},
    "apps": {"model": _G, "why": "Built every test app with the logic right; " + _SAME},
    "functions": {"model": _G, "why": "Right in every function test of the comparison; " + _SAME},
    "modeling": {"model": _G, "why": "SQL expressions: right in every SQL test of the comparison; " + _SAME},
    "observatory_ask": {"model": _G, "why": "Right in every data question with tools; " + _SAME},
    "observatory_narrate": {"model": _G, "why": "Any tested model writes a sentence; " + _SAME},
    "demo": {"model": _G, "why": "A short JSON choice; " + _SAME},
    "docs": {"model": _G, "why": "Not tested apart: the best reader and writer in the other tests; " + _SAME},
    "dataflow": {"model": _G, "why": "Not tested apart: a short JSON answer from columns, as the SQL and docs uses; " + _SAME},
    "quality": {"model": _G, "why": "Not tested apart: a short JSON answer from columns and samples; " + _SAME},
    "search": {"model": "nomic-embed-text:latest", "why": "A small embedding model (0.3 GB), quick on the tables' descriptions; used when nothing is picked."},
}

SCHEMA = """
create table if not exists ai_models (
  id integer primary key autoincrement, name text, provider text, base_url text, model text,
  api_key text, options text default '{}', enabled integer default 1, created_by text, created_at real,
  last_test text);
create table if not exists ai_answers (conn integer, model text, at real, primary key (conn, model));
create table if not exists ai_settings (key text primary key, value text);
create table if not exists ai_access (sub text primary key, enabled integer, by text, at real);
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
    if not db.q("select 1 from ai_models limit 1") and config.AI_URL and config.AI_MODEL:
        mid = save(None, {"name": f"Ollama · {config.AI_MODEL}", "provider": "ollama", "base_url": config.AI_URL,
                          "model": config.AI_MODEL, "options": {"num_ctx": 32768}}, "setup")
        set_setting("default_model", str(mid))
        set_setting("access_default", "on")


# ── settings ──────────────────────────────────────────────────────────────
def setting(key: str, default: str = "") -> str:
    rows = db.q("select value from ai_settings where key=?", key)
    return rows[0]["value"] if rows else default


def set_setting(key: str, value: str):
    db.x("insert into ai_settings (key, value) values (?, ?) on conflict(key) do update set value=excluded.value",
         key, value)


# ── connections ───────────────────────────────────────────────────────────
def _row(r) -> dict:
    d = dict(r)
    d["options"] = json.loads(d.get("options") or "{}")
    d["has_key"] = bool(d.pop("api_key", None))
    d["last_test"] = json.loads(d["last_test"]) if d.get("last_test") else None
    return d


def models() -> list[dict]:
    return [_row(r) for r in db.q("select * from ai_models order by id")]


def model(mid: int | str | None, with_key: bool = False) -> dict | None:
    if mid in (None, ""):
        return None
    rows = db.q("select * from ai_models where id=?", int(mid))
    if not rows:
        return None
    d = _row(rows[0])
    if with_key:
        d["api_key"] = crypto.unseal(rows[0]["api_key"]) or ""
    return d


def save(mid: int | None, data: dict, by: str) -> int:
    """Create or update a connection. An empty api_key keeps the stored one ("clear_key" removes it), unless the provider or
    base URL changes: then a key is given again (or removed)."""
    provider = data.get("provider")
    if provider not in PROVIDERS:
        raise ValueError("Pick a provider.")
    from . import tenant
    if provider != "ollama" and not tenant.on("external_ai"):
        raise ValueError("AI models outside the platform are turned off (Configuration > Tenant settings).")
    name = (data.get("name") or "").strip()[:80]
    model_id = (data.get("model") or "").strip()[:200]
    base = (data.get("base_url") or "").strip().rstrip("/")[:500]
    if not name or not model_id:
        raise ValueError("A name and a model are required.")
    if base and not base.startswith(("http://", "https://")):
        raise ValueError("The base URL starts with http:// or https://.")
    if provider != "anthropic" and not base:
        raise ValueError("This provider needs a base URL.")
    opts = data.get("options") or {}
    if isinstance(opts, str):
        opts = json.loads(opts or "{}")
    clean = {}
    for k, kind in (("num_ctx", int), ("max_tokens", int), ("effort", str)):
        v = opts.get(k)
        if v not in (None, ""):
            clean[k] = kind(v)
    if clean.get("effort") and clean["effort"] not in ("low", "medium", "high", "xhigh", "max"):
        raise ValueError("Effort is low, medium, high, xhigh or max.")
    key = data.get("api_key") or ""
    if mid is None:
        return db.x("insert into ai_models (name, provider, base_url, model, api_key, options, enabled, created_by, created_at) "
                    "values (?,?,?,?,?,?,?,?,?)", name, provider, base, model_id, crypto.seal(key) if key else None,
                    json.dumps(clean), 1 if data.get("enabled", True) else 0, by, time.time())
    old = db.q("select provider, base_url, api_key from ai_models where id=?", int(mid))
    if old and old[0]["api_key"] and not key and not data.get("clear_key") and \
            (old[0]["provider"], (old[0]["base_url"] or "").rstrip("/")) != (provider, base):
        # (as git links: a stored key goes only to the server it was given for, never to another one named later)
        raise ValueError("The provider or base URL changed: give the API key again (the stored one is never sent to another "
                         "server), or remove it.")
    db.x("update ai_models set name=?, provider=?, base_url=?, model=?, options=?, enabled=? where id=?",
         name, provider, base, model_id, json.dumps(clean), 1 if data.get("enabled", True) else 0, int(mid))
    if key:
        db.x("update ai_models set api_key=? where id=?", crypto.seal(key), int(mid))
    elif data.get("clear_key"):
        db.x("update ai_models set api_key=null where id=?", int(mid))
    return int(mid)


def delete(mid: int):
    db.x("delete from ai_models where id=?", int(mid))
    db.x("delete from ai_answers where conn=?", int(mid))
    if setting("default_model") == str(mid):
        set_setting("default_model", "")


def record_test(mid: int, result: dict):
    db.x("update ai_models set last_test=? where id=?", json.dumps({**result, "at": time.time()}), int(mid))


def answered(conn: dict):
    """A model just answered a call (chat, or vectors for search): when, per connection and model. Never in the caller's way."""
    if not conn.get("id"):                                  # (a connection that isn't saved yet)
        return
    try:
        db.x("insert into ai_answers (conn, model, at) values (?, ?, ?) on conflict(conn, model) do update set at=excluded.at", int(conn["id"]), conn["model"], time.time())
    except Exception:                                      # noqa: BLE001
        log.warning("when %s answered wasn't kept", conn.get("model"), exc_info=True)


def last_answers() -> dict[int, dict]:
    """{connection id: {at, model}}: the last time a model of each connection answered."""
    return {r["conn"]: dict(r) for r in db.q("select conn, model, max(at) at from ai_answers group by conn")}


def default_model(with_key: bool = False) -> dict | None:
    m = model(setting("default_model"), with_key)
    return m if m and m["enabled"] else None


def choice(feature: str) -> dict:
    """What an admin picked for a feature: {"conn": id, "model": "" (the connection's own) or another model on it}, or {}."""
    try:
        v = json.loads(setting(f"feature:{feature}") or "{}")
    except ValueError:
        v = {}
    return v if isinstance(v, dict) else {}


def set_choice(feature: str, conn: str, model_name: str = ""):
    if feature not in FEATURES:
        raise ValueError("No such AI use.")
    if not conn:
        db.x("delete from ai_settings where key=?", f"feature:{feature}")
        return
    if model(conn) is None:
        raise ValueError("No such connection.")
    set_setting(f"feature:{feature}", json.dumps({"conn": int(conn), "model": (model_name or "").strip()[:200]}))


def apply_recommended(available: dict[int, list[str]] | None = None) -> int:
    """Each use with a recommendation gets it, on an enabled Ollama connection whose server has that model (`available`:
    connection id -> models on its server; without it, the default connection if it's Ollama). Returns how many were set."""
    conns = [m for m in models() if m["enabled"] and m["provider"] == "ollama"]
    d = setting("default_model")
    n = 0
    for k, r in RECOMMENDED.items():
        if k not in FEATURES:
            continue
        on = [m for m in conns if (available or {}).get(m["id"]) and r["model"] in available[m["id"]]] if available else \
             [m for m in conns if str(m["id"]) == d]
        if on:
            set_choice(k, str(on[0]["id"]), "" if on[0]["model"] == r["model"] else r["model"])
            n += 1
    return n


def recommendation(feature: str) -> dict | None:
    """The recommended model of a use, why, and whether that's what it gets now (as_is)."""
    r = RECOMMENDED.get(feature)
    if not r:
        return None
    if feature == "search" and not choice(feature):        # (nothing picked: that model on the default connection, when it's Ollama)
        gets = r["model"] if (default_model() or {}).get("provider") == "ollama" else ""
    else:
        gets = (model_for(feature) or {}).get("model") or ""
    return {**r, "gets": gets, "as_is": gets.removesuffix(":latest") == r["model"].removesuffix(":latest")}


def model_for(feature: str, with_key: bool = False) -> dict | None:
    """The model a feature uses: the one an admin picked for it (a connection, or another model on that connection's
    server), else the default. A picked connection that's off or gone falls back to the default."""
    try:
        c = choice(feature)
    except Exception:                                      # noqa: BLE001 — (no settings yet: nothing picked)
        c = {}
    m = model(c.get("conn"), with_key) if c.get("conn") else None
    if not m or not m["enabled"]:
        return default_model(with_key=with_key)
    return {**m, "model": c["model"]} if c.get("model") else m


# ── access ────────────────────────────────────────────────────────────────
def access_default() -> bool:
    return setting("access_default", "on") == "on"


def overrides() -> dict[str, bool]:
    return {r["sub"]: bool(r["enabled"]) for r in db.q("select sub, enabled from ai_access")}


def set_access(sub: str, value: str, by: str):
    """value: "on", "off" or "default" (follow the platform setting)."""
    if value == "default":
        db.x("delete from ai_access where sub=?", sub)
    else:
        db.x("insert into ai_access (sub, enabled, by, at) values (?,?,?,?) on conflict(sub) do update set "
             "enabled=excluded.enabled, by=excluded.by, at=excluded.at", sub, 1 if value == "on" else 0, by, time.time())


def allowed(user) -> bool:
    """AI features for this person: a model is set up, and AI is on for them."""
    if user is None or default_model() is None:
        return False
    o = db.q("select enabled from ai_access where sub=?", user.sub)
    return bool(o[0]["enabled"]) if o else access_default()


def quick(conn: dict) -> dict:
    """The connection, answering without silent thinking first (Ollama's reasoning models otherwise
    take a minute or two before they answer; without it, seconds)."""
    return {**conn, "options": {**(conn.get("options") or {}), "think": False}}


def describe(m: dict | None) -> str:
    """Where requests go, for people: "claude-opus-5-5 at Anthropic", "qwen3:14b at ollama.example.com"."""
    if not m:
        return ""
    from urllib.parse import urlparse
    where = "Anthropic" if m["provider"] == "anthropic" and not m["base_url"] else (urlparse(m["base_url"]).hostname or "?")
    return f"{m['model']} at {where}"
