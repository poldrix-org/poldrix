"""Each AI use gets the model an admin picked for it, else the default."""
from app import aiconfig, db


def test_a_model_per_use(monkeypatch):
    db.init(); aiconfig.init()
    db.x("delete from ai_models"); db.x("delete from ai_settings")
    a = aiconfig.save(None, {"name": "Ollama", "provider": "ollama", "base_url": "http://o:11434", "model": "big:1"}, "t")
    b = aiconfig.save(None, {"name": "Other", "provider": "openai", "base_url": "https://x/v1", "model": "gpt-x"}, "t")
    aiconfig.set_setting("default_model", str(a))
    assert aiconfig.model_for("apps")["model"] == "big:1"                       # (nothing picked: the default)
    aiconfig.set_choice("complete", str(a), "small:1")
    aiconfig.set_choice("agents", str(b))
    assert aiconfig.model_for("complete")["model"] == "small:1" and aiconfig.model_for("complete")["base_url"] == "http://o:11434"
    assert aiconfig.model_for("agents")["model"] == "gpt-x"
    db.x("update ai_models set enabled=0 where id=?", b)                       # (a connection that's off: back to the default)
    assert aiconfig.model_for("agents")["model"] == "big:1"
    aiconfig.set_choice("complete", "")
    assert aiconfig.model_for("complete")["model"] == "big:1"
    monkeypatch.setattr(aiconfig, "RECOMMENDED", {"sql": {"model": "fast:1", "why": "x"}, "nope": {"model": "x", "why": ""}})
    assert aiconfig.apply_recommended({a: ["big:1", "fast:1"]}) == 1 and aiconfig.model_for("sql")["model"] == "fast:1"
    assert aiconfig.apply_recommended({a: ["big:1"]}) == 0                     # (not on any server: left as it was)
