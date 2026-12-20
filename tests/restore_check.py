# /// script
# dependencies = ["requests", "httpx", "mcp==2.3.0", "confluent-kafka>=2.6", "pyotp"]
# ///
"""After a restore (docs/backup.md): every table and view in every workspace the dev user can
see is queried through the SQL endpoint, opening every data file a table references
(count(distinct "$path")), and each workspace's items are counted.

    uv run tests/restore_check.py            # report
    uv run tests/restore_check.py --json     # machine-readable (for comparing two runs)
"""
import json, subprocess, sys
from pathlib import Path

HERE = Path(__file__).parent


def call(tool, args):
    r = subprocess.run(["uv", "run", "-q", str(HERE / "mcp_client.py"), "call", tool, json.dumps(args)],
                       capture_output=True, text=True, timeout=600)
    try:
        return json.loads(r.stdout)
    except ValueError:
        raise RuntimeError((r.stdout or r.stderr)[-300:])


out = {"tables": {}, "workspaces": {}, "failed": []}
for w in call("list_workspaces", {})["workspaces"]:
    d = call("get_workspace", {"workspace": w["id"]})
    out["workspaces"][w["name"]] = {k: len(v) for k, v in d.items() if isinstance(v, list)}
for t in call("search_catalog", {})["tables"]:
    name = f'"{t["lakehouse"]}"."{t["schema"]}"."{t["name"]}"'
    files = 'count(distinct "$path")' if t["kind"] == "table" else "0"
    try:
        n, f = call("run_sql", {"sql": f"select count(*), {files} from {name}"})["rows"][0]
        out["tables"][f'{t["workspace"]} / {t["lakehouse"]}.{t["schema"]}.{t["name"]}'] = {"rows": n, "files": f}
    except Exception as e:  # noqa: BLE001
        out["failed"].append(f"{name}: {e}")

if "--json" in sys.argv:
    print(json.dumps(out, indent=1, sort_keys=True))
else:
    for k, v in sorted(out["tables"].items()):
        print(f"✓ {k}: {v['rows']} rows, {v['files']} files")
    for k, v in sorted(out["workspaces"].items()):
        print(f"  workspace {k}: {v}")
    for f in out["failed"]:
        print(f"✗ {f}")
    print(f"{len(out['tables'])} tables readable ({sum(v['rows'] for v in out['tables'].values())} rows), "
          f"{len(out['failed'])} failed")
sys.exit(1 if out["failed"] else 0)
