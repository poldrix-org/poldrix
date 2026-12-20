"""Hourly MLflow garbage collection, per workspace: experiments and runs that were deleted more
than GC_OLDER_THAN ago (MLflow's own trash keeps them until then) are removed for good, with their
artifacts. `mlflow gc` works on one workspace at a time (MLFLOW_WORKSPACE), so this walks them all.
Studio deletes the MLflow workspace of a deleted Studio workspace once it is empty."""
import json
import os
import subprocess
import time
import urllib.request

TRACKING = os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000/mlflow")
EVERY = int(os.environ.get("GC_EVERY_SECONDS", "3600"))
OLDER = os.environ.get("GC_OLDER_THAN", "1d")


def workspaces() -> list[str]:
    with urllib.request.urlopen(f"{TRACKING}/api/3.0/mlflow/workspaces", timeout=30) as r:
        return [w["name"] for w in json.load(r).get("workspaces", [])]


def gc(ws: str):
    env = {**os.environ, "MLFLOW_WORKSPACE": ws, "MLFLOW_ENABLE_WORKSPACES": "true",
           "MLFLOW_TRACKING_URI": TRACKING}
    p = subprocess.run(["mlflow", "gc", "--backend-store-uri", os.environ["BACKEND_STORE_URI"],
                        "--older-than", OLDER], env=env, capture_output=True, text=True, timeout=1800)
    done = [l for l in p.stdout.splitlines() + p.stderr.splitlines() if "permanently deleted" in l]
    if p.returncode != 0:
        print(f"gc {ws}: exit {p.returncode}: {p.stderr.strip().splitlines()[-1:]}", flush=True)
    elif done:
        print(f"gc {ws}: {len(done)} removed", flush=True)


if __name__ == "__main__":
    time.sleep(120)                     # let the tracking server come up
    while True:
        try:
            for ws in workspaces():
                gc(ws)
        except Exception as e:
            print(f"gc round failed: {e!r}", flush=True)
        time.sleep(EVERY)
