"""A page names the model its feature uses (Configuration → AI & Runtime picks one per feature), not the default: the data agent page
said the old model after the admin switched the agents' model, although the agent used the new one."""
import re
from support import repo_path

SRC = repo_path("studio/app")


def test_every_page_asks_for_its_features_model():
    bare = []
    for f in [SRC / "main.py", *(SRC / "web").glob("*.py"), *(SRC / "templates").glob("*.html")]:
        for n, line in enumerate(f.read_text().splitlines(), 1):
            if re.search(r'ai_for"?\]?\(user\)', line):
                bare.append(f"{f.name}:{n}")
    assert not bare, f"ai_for(user) without a feature shows the default model: {bare}"
