"""monitor_runs: lake-view refreshes and jobs (no pipeline_id) don't break the listing."""
from app.mcp_server import monitor_row


def test_rows_without_pipeline_id():
    assert monitor_row({"kind": "lakeview", "id": 5, "pipeline": "Refresh lake views (x)", "status": "SUCCESS"})["pipeline_id"] is None
    assert monitor_row({"kind": "job", "id": "j1", "pipeline": "Copy", "status": "STARTED"})["kind"] == "job"
    r = monitor_row({"id": "r", "pipeline": "P", "pipeline_id": 7, "workspace": "W", "status": "SUCCESS", "start": 1, "end": 2, "trigger": "manual", "by": "me"})
    assert (r["kind"], r["pipeline_id"], r["run_id"]) == ("pipeline", 7, "r")
