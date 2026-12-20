#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Write each tutorial's "Every step over MCP" page (docs/tutorials/mcp/<guide>.md) and the Poldrix
skill's tutorials.md from the guided tours (studio/app/tours/), so the guides and the skill show the
same calls as the tours' panel. Each guide (docs/tutorials/<guide>.md) links to its page.

    scripts/tour_mcp_docs.py           # update them (runs in Studio's image: its imports)
    scripts/tour_mcp_docs.py --check   # exit 1 if one is out of date or a guide lacks its link

Installed copies of the skill (~/.claude/skills/poldrix) need `cp -r skills/poldrix ~/.claude/skills/`.
"""
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

INNER = r"""
import sys, types
sys.modules["pytest"] = types.SimpleNamespace(fixture=lambda *a, **k: (lambda f: f))   # conftest's only use
sys.path.insert(0, "/srv/studio/tests")
import conftest                                  # the unit tests' settings: Studio imports without a platform
from pathlib import Path
from app import tours
check, stale, bad = sys.argv[1] == "check", [], []
for t in tours.all_tours():
    name = tours.DOCS[t.slug][0]
    guide = Path("/srv/docs/tutorials") / name
    text = guide.read_text()
    if f"](mcp/{name})" not in text or tours.DOC_START in text:      # the guide links its page and doesn't repeat it
        bad.append(name)
    p = Path("/srv/docs/tutorials/mcp") / name
    credit = tours.credit_markdown(t)
    head = f"# {t.title}: every step over MCP\n\n" + (credit + "\n\n" if credit else "") + f"Back to the guide: [{name}](../{name}).\n"
    old = p.read_text() if p.exists() else head
    new = tours.doc_with_mcp(old, t)
    if new != old or not p.exists():
        stale.append("mcp/" + name)
        if not check:
            p.parent.mkdir(exist_ok=True)
            p.write_text(new)
p = Path("/srv/skills/poldrix/tutorials.md")
new = tours.skill_markdown()
if not p.exists() or p.read_text() != new:
    stale.append("skills/poldrix/tutorials.md")
    if not check:
        p.write_text(new)
print(("out of date: " if check else "updated: ") + (", ".join(stale) or "none"))
if bad:
    print("fix by hand (link to mcp/<guide>, no generated block in the guide): " + ", ".join(bad))
sys.exit(1 if bad or (check and stale) else 0)
"""


def main():
    check = "--check" in sys.argv
    subprocess.run(["docker", "build", "-q", "-t", "poldrix-studio-test", str(ROOT / "studio")], check=True,
                   stdout=subprocess.DEVNULL)
    r = subprocess.run(["docker", "run", "--rm", "-u", f"{os.getuid()}:{os.getgid()}",
                        "-v", f"{ROOT}/docs:/srv/docs" + (":ro" if check else ""),
                        "-v", f"{ROOT}/skills:/srv/skills" + (":ro" if check else ""),
                        "-v", f"{ROOT}/tests/unit:/srv/studio/tests:ro",
                        "-e", "PYTHONDONTWRITEBYTECODE=1", "poldrix-studio-test",
                        "python", "-c", INNER, "check" if check else "write"])
    sys.exit(r.returncode)


if __name__ == "__main__":
    main()
