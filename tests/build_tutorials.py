# /// script
# requires-python = ">=3.11"
# dependencies = ["requests", "httpx", "mcp==2.3.0", "confluent-kafka>=2.6"]
# ///
"""Build the four Fabric tutorials as demo workspaces, through the MCP server only (as the dev
user), under their plain names: "Lakehouse tutorial", "Real-Time Intelligence tutorial",
"Data Science tutorial", "Data Warehouse tutorial". The real-time sample runs for 4 hours.

    uv run tests/build_tutorials.py            # all four (~20 min)
    uv run tests/build_tutorials.py rti ds     # some of them

Afterwards people add themselves to the workspaces (Settings -> Members).
"""
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import mcp_tutorials as t  # noqa: E402
from mcp_client import Client, dev_token  # noqa: E402

t.WWI_WS, t.WWI_LH = "Lakehouse tutorial", "wwilakehouse"
t.RTI_WS, t.RTI_LH = "Real-Time Intelligence tutorial", "bikes"
t.DS_WS, t.DS_LH, t.DS_MODEL = "Data Science tutorial", "churnlakehouse", "churn-model"
t.DW_WS, t.DW_LH = "Data Warehouse tutorial", "wideworldimporters"
t.SAMPLE_MINUTES = 240

ORDER = {"wwi": t.tutorial_wwi, "rti": t.tutorial_rti, "ds": t.tutorial_ds, "dw": t.tutorial_dw}


def main():
    names = [a for a in sys.argv[1:] if a in ORDER] or list(ORDER)
    m = Client(dev_token())
    t0 = time.time()
    for n in names:
        s = time.time()
        ORDER[n](m)
        print(f"   {n}: {int(time.time() - s)}s", flush=True)
    print(f"\nbuilt in {int(time.time() - t0)}s, {m.calls} tool calls")
    for w in m("list_workspaces")["workspaces"]:
        if w["name"].endswith("tutorial"):
            print(f"  {w['name']}: {w['url']}")


if __name__ == "__main__":
    main()
