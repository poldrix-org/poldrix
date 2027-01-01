"""Audit log: who did what, when. Every change made through Studio's pages, its API (JupyterLab saves,
pipelines' own calls excepted) and MCP tools, downloads of data, and sign-ins; kept KEEP_DAYS.

A middleware notes the request after it was answered: the person, the action (its route), the
workspace, and the few form fields in FIELDS (names and roles; never contents, queries or secrets).
SQL itself is in query insights (insights.py). Platform admins see everything, workspace admins
their own workspace."""
import asyncio
import contextvars
import csv
import datetime as dt
import functools
import io
import json
import logging
import re
import sqlite3
import time
import urllib.parse

from . import db

log = logging.getLogger("studio.audit")
KEEP_DAYS = 90
MAX_ROWS = 500_000
COALESCE = 300                          # the same person repeating the same action on the same thing
SCHEMA = """
create table if not exists audit (id integer primary key autoincrement, at real, sub text, who text, via text, action text,
  project_id text, target text, ok integer, detail text, n integer default 1);
create table if not exists audit_signins (key text primary key, at real);
create index if not exists ix_audit_at on audit(at);
create index if not exists ix_audit_project on audit(project_id, at);
create index if not exists ix_audit_action on audit(action, at);
"""
FIELDS = ("name", "to", "ref", "role", "member", "member_id", "user_id", "email", "kind", "schema", "table", "mode", "state", "tags", "path", "new_name",
          "target", "keep_days", "enabled", "workspaces", "label", "schedule", "format", "status", "catalog", "lakehouse",
          "workspace", "report", "pipeline", "connection", "repo", "branch", "folder", "message", "id", "confirm_name", "stream", "topic", "group", "person",
          "tls_unverified")

# route (without /w/{pid}) -> what it's called; anything not here is named after its route
NAMES = {
    "POST /workspaces": "Created a workspace", "POST /rename": "Renamed the workspace", "POST /delete": "Deleted the workspace",
    "POST /workspaces/{pid}/restore": "Restored the workspace", "POST /workspaces/{pid}/purge": "Deleted the workspace for good",
    "POST /joins/{rid}": "Answered a request to join the workspace",
    "POST /members": "Added a member", "POST /members/role": "Changed a member's role", "POST /members/remove": "Removed a member",
    "POST /lakehouses": "Created a lakehouse", "POST /lh/{catalog}/delete": "Deleted a lakehouse", "POST /lakehouses/{wid}/delete": "Deleted a lakehouse",
    "POST /lh/{catalog}/drop": "Dropped a table", "POST /lh/{catalog}/new-table": "Created a table",
    "POST /lh/{catalog}/table/history/restore": "Restored a table", "POST /lh/{catalog}/table/history/copy": "Copied a table's earlier state",
    "POST /lh/{catalog}/maintenance": "Changed maintenance", "POST /lh/{catalog}/maintenance/run": "Ran maintenance",
    "POST /domain": "Chose the workspace's domain",
    "POST /governance/t/{pid}/{catalog}/{schema}/{table}/about": "Described a table", "POST /governance/t/{pid}/{catalog}/{schema}/{table}/people": "Named a table's owner and steward",
    "POST /governance/several/{pid}/{catalog}/{schema}/draft": "Drafted descriptions with AI", "POST /governance/t/{pid}/{catalog}/{schema}/{table}/certify": "Endorsed or certified a table", "POST /governance/t/{pid}/{catalog}/{schema}/{table}/columns": "Described a table's columns",
    "POST /governance/t/{pid}/{catalog}/{schema}/{table}/ask": "Asked for a table to be certified", "POST /governance/t/{pid}/{catalog}/{schema}/{table}/domain": "Chose a table's domain", "POST /governance/t/{pid}/{catalog}/{schema}/{table}/answer": "Answered a request to certify a table",
    "POST /governance/t/{pid}/{catalog}/{schema}/{table}/withdraw": "Took back a request to certify a table",
    "POST /governance/domains": "Made a domain", "POST /governance/domains/{did}": "Changed a domain", "POST /governance/domains/{did}/people": "Named a domain's owner or steward",
    "POST /governance/domains/{did}/workspaces/{pid}": "Moved the workspace into or out of a domain", "POST /governance/domains/{did}/delete": "Deleted a domain",
    "POST /governance/glossary": "Saved a glossary term", "POST /governance/glossary/{tid}/delete": "Deleted a glossary term", "POST /lh/{catalog}/files/upload": "Uploaded files",
    "POST /lh/{catalog}/files/delete": "Deleted files", "POST /lh/{catalog}/files/load": "Loaded a file into a table",
    "POST /lh/{catalog}/table/security": "Changed row and column security", "POST /lh/{catalog}/table/quality/add": "Added quality checks", "POST /lh/{catalog}/table/quality/remove": "Removed a quality check", "POST /lh/{catalog}/table/quality/repair": "Repaired a quality check", "POST /quality/incidents/{iid}/tell": "Told the owners of what an incident affects", "POST /lh/{catalog}/table/quality/settings": "Changed quality checks",
    "POST /lh/{catalog}/table/quality/run": "Ran quality checks", "POST /lh/{catalog}/files-sql/save": "Saved a query over Files as a table", "GET /lh/{catalog}/files/download": "Downloaded a file", "POST /sql-download": "Downloaded query results",
    "POST /items/delete": "Deleted an item", "POST /shortcuts/remove": "Removed shortcuts", "POST /shortcuts/heal": "Made a stale shortcut again", "POST /items/rename": "Renamed an item", "POST /items/mark": "Endorsed or tagged",
    "POST /items/move": "Moved an item", "POST /approvals/{aid}": "Answered an approval of a pipeline run", "POST /lh/{catalog}/table/share": "Shared a table with another workspace, renewed a share, or stopped", "POST /recycle/tables/{tid}/restore": "Restored a dropped table", "POST /recycle/tables/{tid}/purge": "Deleted a dropped table for good", "POST /lh/{catalog}/bin/empty": "Deleted dropped tables for good", "POST /lh/{catalog}/bin/{tid}/{what}": "Restored a dropped table, or deleted it for good", "POST /recycle/{rid}/restore": "Restored an item", "POST /recycle/{rid}/purge": "Deleted an item for good",
    "POST /pipelines/save": "Saved a pipeline", "POST /pipelines": "Saved a pipeline", "POST /pipelines/{pipeline_id}/run": "Ran a pipeline",
    "POST /pipelines/{pipeline_id}/schedules/{n}/switch": "Switched a pipeline's schedule on or off",
    "POST /pipelines/{pipeline_id}/delete": "Deleted a pipeline", "POST /pipelines/{pipeline_id}/runs/{run_id}/cancel": "Canceled a run",
    "POST /pipelines/{pipeline_id}/runs/{run_id}/resume": "Continued a failed run", "POST /connections": "Saved a connection",
    "POST /connections/{name}/delete": "Deleted a connection", "POST /alerts": "Created an alert", "POST /alerts/{pipeline_id:int}": "Changed an alert", "POST /alerts/take": "Took an alert",
    "POST /queries": "Created a query", "POST /queries/{qid}": "Saved a query", "POST /queries/{qid}/delete": "Deleted a query",
    "POST /reports": "Created a report", "POST /report/{dash_id}/subscriptions": "Saved a report subscription",
    "POST /report/{dash_id}/subscriptions/{pipeline_id}/delete": "Deleted a report subscription",
    "POST /eventstreams/{short}/keys": "Created an event key", "POST /eventstreams/{short}/keys/{kid}/revoke": "Revoked an event key",
    "POST /eventstreams/{short}/kafkakeys": "Created a Kafka key", "POST /eventstreams/{short}/kafkakeys/{kid}/revoke": "Revoked a Kafka key",
    "POST /kafkakeys/{kid}/{what}": "Kept or revoked a Kafka key (its maker left)", "POST /realtime/retire": "Retired the shared Kafka password",
    "POST /eventkeys/{kid}/{what}": "Kept or revoked an event key (its maker left)",
    "POST /realtime/topics": "Created an eventstream", "POST /environment": "Changed the environment", "POST /import": "Imported a bundle",
    "GET /export": "Exported the workspace", "POST /notebooks": "Created a notebook", "POST /nb/{name}/run": "Ran a notebook", "POST /nb/{name}/schedule": "Scheduled a notebook",
    "POST /nb/{name}/versions/{vid}/restore": "Restored a notebook version", "POST /folders": "Created a folder",
    "PUT /api/v1/workspaces/{pid}/files/{name}": "Saved a file", "DELETE /api/v1/workspaces/{pid}/files/{name}": "Deleted a file",
    "POST /api/v1/workspaces/{pid}/files/{name}/rename": "Renamed a file",
    "POST /git/link": "Linked a Git repository", "POST /git/unlink": "Unlinked the Git repository", "POST /git/commit": "Committed to Git", "POST /git/update": "Updated from Git",
    "POST /deployments": "Created a deployment pipeline", "POST /deployments/{did}": "Changed a deployment pipeline", "POST /deployments/{did}/mapping": "Mapped lakehouses",
    "POST /deployments/{did}/deploy": "Deployed items", "POST /deployments/{did}/delete": "Deleted a deployment pipeline", "POST /models": "Created a semantic model", "POST /models/{mid}": "Changed a semantic model", "POST /models/{mid}/publish": "Published a semantic model",
    "POST /history/version": "Saved a version", "POST /history/keep": "Kept a text in the history", "POST /lh/{catalog}/anomalies/query": "Created a query", "POST /history/{sha}/branch": "Branched out to a new workspace", "POST /history/{sha}/restore": "Restored items from the history", "POST /storage/count": "Counted storage", "POST /realtime/retention": "Changed an eventhouse table's retention", "POST /realtime/derive": "Made an eventstream from the eventhouse", "POST /sql-report": "Put a query in a report",
    "POST /ml/models/{name}/score": "Made a scoring notebook", "POST /lh/{catalog}/automl": "Made a notebook that trains a model", "POST /lh/{catalog}/table/private": "Looked for private data", "POST /rules": "Created a streaming alert", "POST /rules/{rid:int}": "Changed a streaming alert", "POST /rules/{rid}/switch": "Switched a streaming alert", "POST /scorecards": "Created a scorecard", "POST /scorecards/{sid}": "Changed a scorecard", "POST /scorecards/{sid}/refresh": "Measured a scorecard", "POST /scorecards/{sid}/checkin": "Checked in on a goal",
    "POST /functions": "Created user data functions", "POST /functions/{uid}": "Changed user data functions", "POST /functions/{uid}/call": "Called a user data function", "POST /functions/{uid}/try": "Tried a user data function",
    "POST /api/v1/lakehouses/{catalog}/quality/run": "Ran quality checks", "POST /api/v1/workspaces/{pid}/functions/{name}/{function}": "Called a user data function", "POST /libraries": "Created a variable library", "POST /libraries/{lid}": "Changed a variable library", "POST /agents": "Created a data agent", "POST /agents/{aid}": "Changed a data agent", "POST /tokens": "Created an access token", "POST /tokens/{tid}/revoke": "Revoked an access token",
    "POST /settings/events": "Switched the workspace's events", "POST /settings/monitoring": "Changed the workspace's monitoring", "POST /admin/gateway": "Allowed a private server (gateway)", "POST /admin/gateway/remove": "Removed a private server from the gateway",
    "POST /admin/invite": "Invited a person", "POST /admin/people/{sub}/kind": "Changed a person's kind", "POST /admin/people/{sub}/quota": "Changed a person's quota",
    "POST /admin/people/{sub}/enabled": "Enabled or disabled a person", "POST /admin/people/{sub}/hand-over": "Handed over what a person looked after", "POST /admin/groups": "Made a group", "POST /admin/groups/{gid}/rename": "Renamed a group",
    "POST /admin/groups/{gid}/delete": "Deleted a group", "POST /admin/groups/{gid}/members": "Put a person in a group", "POST /admin/groups/{gid}/members/remove": "Took a person out of a group",
    "POST /monitor/cancel": "Canceled a run", "POST /monitor/rerun": "Ran a pipeline again", "POST /monitor/maintain": "Ran maintenance",
    "POST /monitor/queries/stop": "Stopped a query", "POST /monitor/kernels/stop": "Stopped a kernel",
}
NAMES.update({
    "DELETE /api/livy/w/{workspace}/batches/{batch_id}": "Deleted a Spark batch (Livy)",
    "DELETE /api/livy/w/{workspace}/lakehouses/{lakehouse}/batches/{batch_id}": "Deleted a Spark batch (Livy)",
    "DELETE /api/livy/w/{workspace}/lakehouses/{lakehouse}/sessions/{session_id}": "Ended a Spark session (Livy)",
    "DELETE /api/livy/w/{workspace}/sessions/{session_id}": "Ended a Spark session (Livy)",
    "POST /api/livy/w/{workspace}/batches": "Started a Spark batch (Livy)",
    "POST /api/livy/w/{workspace}/lakehouses/{lakehouse}/batches": "Started a Spark batch (Livy)",
    "POST /api/livy/w/{workspace}/lakehouses/{lakehouse}/sessions": "Started a Spark session (Livy)",
    "POST /api/livy/w/{workspace}/sessions": "Started a Spark session (Livy)",
    "POST /api/livy/w/{workspace}/lakehouses/{lakehouse}/sessions/{session_id}/statements": "Ran a Spark statement (Livy)",
    "POST /api/livy/w/{workspace}/sessions/{session_id}/statements": "Ran a Spark statement (Livy)",
    "POST /api/livy/w/{workspace}/lakehouses/{lakehouse}/sessions/{session_id}/statements/{statement_id}/cancel": "Canceled a Spark statement (Livy)",
    "POST /api/livy/w/{workspace}/sessions/{session_id}/statements/{statement_id}/cancel": "Canceled a Spark statement (Livy)",
    "POST /scim/v2/Groups": "The directory added a group",
    "PUT /scim/v2/Groups/{rid}": "The directory changed a group",
    "PATCH /scim/v2/Groups/{rid}": "The directory changed a group",
    "DELETE /scim/v2/Groups/{rid}": "The directory removed a group",
    "POST /scim/v2/Users": "The directory added a person",
    "PUT /scim/v2/Users/{rid}": "The directory changed a person",
    "PATCH /scim/v2/Users/{rid}": "The directory changed a person",
    "DELETE /scim/v2/Users/{rid}": "The directory removed a person",
    "POST /admin/ai-apps": "Changed the app guidelines, safety rules or theme",
    "POST /admin/ai-apps/packages": "Approved a package",
    "POST /admin/ai-apps/packages/remove": "Removed a package",
    "POST /admin/ai/access": "Changed who may use AI",
    "POST /admin/ai/access/{sub}": "Changed whether a person may use AI",
    "POST /admin/ai/evals": "Started the AI evals",
    "POST /admin/ai/evals/automatic": "Changed when the AI evals run",
    "POST /admin/ai/features": "Chose the model of an AI use",
    "POST /admin/ai/models": "Added an AI model",
    "POST /admin/ai/models/{mid}": "Changed an AI model",
    "POST /admin/ai/models/{mid}/default": "Made an AI model the default",
    "POST /admin/ai/models/{mid}/delete": "Deleted an AI model",
    "POST /admin/brands": "Saved a brand",
    "POST /admin/brands/svg": "Previewed a brand's logo",
    "POST /admin/brands/{bid}/delete": "Deleted a brand",
    "POST /admin/directory/scim-token": "Made a SCIM token",
    "POST /admin/directory/scim-token/{tid}/retire": "Retired a SCIM token",
    "POST /admin/directory/sync": "Applied the directory",
    "POST /admin/directory/todos/done": "Marked a directory to-do as done",
    "POST /admin/governance/policy": "Changed the platform's private data policy",
    "POST /governance/policy": "Changed the platform's private data policy",
    "POST /admin/groups/bring-in": "Brought in a directory group",
    "POST /admin/groups/{gid}/domain": "Chose a group's domain",
    "POST /admin/invites/resend": "Sent an invitation again",
    "POST /admin/invites/revoke": "Revoked an invitation",
    "POST /admin/observatory/demo": "Switched the Observatory's demo mode",
    "POST /admin/people/{sub}/reset-2fa": "Reset a person's second factor",
    "POST /admin/runs/{run_id}/cancel": "Canceled a run as platform admin",
    "POST /admin/tenant": "Switched a feature on or off",
    "POST /admin/tenant/embed": "Changed the sites that may show reports",
    "POST /admin/tenant/help": "Changed the help links",
    "POST /account/status-bar": "Turned the status bar on or off",
    "POST /showcases/{slug}/import": "Imported a showcase",
    "POST /admin/workspaces/{pid}/delete": "Deleted a workspace as platform admin",
    "POST /admin/workspaces/{pid}/join": "Joined a workspace as platform admin",
    "POST /admin/workspaces/{pid}/limit": "Set how many runs a workspace may have at once",
    "POST /api/v1/connections/{name}/changes/{op}": "Read a SQL database's changes for a mirror",
    "POST /api/v1/connections/{name}/turn/{op}": "Waited for a turn on a connection",
    "POST /api/v1/connections/{pid}/{name}/query": "Queried a connection",
    "POST /api/v1/connections/{pid}/{name}/request": "Sent a request through a connection",
    "POST /api/v1/functions/{pid}/{item}/{function}": "Called a user data function",
    "POST /api/v1/models/{pid}/{model}/predict": "Asked a model for predictions",
    "POST /api/v1/workspaces/{pid}/semantic-models/{mid}/publish": "Published a semantic model",
    "POST /excel-addin/api/signout": "Signed out of the Excel add-in",
    "POST /excel-addin/connect": "Connected the Excel add-in",
    "POST /w/{pid}/lh/{catalog}/visualize": "Opened a table in a report",
    "POST /governance/domains/{did}/brand": "Chose a domain's brand",
    "POST /governance/domains/{did}/group-roles": "Changed a group's role in a domain",
    "POST /governance/domains/{did}/groups": "Made a group in a domain",
    "POST /governance/domains/{did}/groups/bring-in": "Brought in a directory group for a domain",
    "POST /governance/domains/{did}/groups/requests/{rid}": "Answered a request to change a group",
    "POST /governance/domains/{did}/groups/{gid}/propose": "Asked to change a group's people",
    "POST /governance/domains/{did}/policy": "Changed a domain's private data policy",
    "POST /governance/quality/templates": "Saved a quality template",
    "POST /governance/quality/templates/{tid}/delete": "Deleted a quality template",
    "POST /governance/quality/templates/{tid}/use": "Used a quality template",
    "POST /governance/quality/uses/{uid}/delete": "Stopped using a quality template",
    "POST /governance/t/{pid}/{catalog}/{schema}/{table}/contract": "Changed a table's contract",
    "POST /governance/t/{pid}/{catalog}/{schema}/{table}/copies": "Dismissed a copy flag",
    "POST /governance/t/{pid}/{catalog}/{schema}/{table}/draft": "Drafted a table's descriptions with AI",
    "POST /governance/t/{pid}/{catalog}/{schema}/{table}/drafts": "Answered drafted descriptions",
    "POST /handover": "Planned or did a handover",
    "POST /logout": "Signed out",
    "POST /me/query-lens": "Switched between the visual and SQL view",
    "POST /products": "Drafted a data product",
    "POST /products/{ref}": "Changed a data product",
    "POST /products/join": "Asked to join the workspaces of data products they own", "POST /products/hand-over": "Handed several data products to someone",
    "POST /products/{ref}/certify": "Certified or promoted a data product",
    "POST /products/{ref}/changes": "Said how subscribers move to a new version",
    "POST /products/{ref}/measure": "Measured a data product",
    "POST /products/{ref}/owner": "Handed a data product to someone",
    "POST /products/{ref}/public": "Changed who may subscribe to a data product",
    "POST /products/{ref}/purge": "Removed a data product",
    "POST /products/{ref}/subs/{sid}/{act}": "Changed a data product subscription",
    "POST /products/{ref}/subscribe": "Asked for a data product",
    "POST /products/{ref}/versions/{version}/{act}": "Changed a data product version's retirement",
    "POST /products/{ref}/{act}": "Reviewed, published or deleted a data product",
    "POST /second-factor/start": "Started setting up a second factor",
    "POST /apps": "Created an app",
    "POST /apps/{aid}/describe": "Described an app",
    "POST /apps/{aid}/draft": "Saved an app's draft",
    "POST /apps/{aid}/publish": "Published an app",
    "POST /apps/{aid}/rename": "Renamed an app",
    "POST /apps/{aid}/restore": "Restored an app's version",
    "POST /apps/{aid}/subscriptions": "Saved an app subscription",
    "POST /apps/{aid}/subscriptions/allow": "Allowed subscriptions to an app",
    "POST /apps/{aid}/subscriptions/withdraw": "Stopped subscriptions to an app",
    "POST /apps/{aid}/subscriptions/{pipeline_id}/delete": "Deleted an app subscription",
    "POST /coedit": "Opened a notebook to edit together",
    "POST /connections/{name}/functions": "Changed whether functions may use a connection",
    "POST /connections/{name}/limits": "Changed a connection's limits",
    "POST /connections/{name}/share": "Shared a connection",
    "POST /connections/{name}/tls": "Changed a connection's certificate check",
    "POST /connections/{name}/unshare": "Stopped sharing a connection",
    "POST /copyjobs": "Created a copy job",
    "POST /copyjobs/tables": "Looked at a source's tables",
    "POST /copyjobs/{pipeline_id:int}": "Changed a copy job",
    "POST /dataflows/editor": "Edited a dataflow",
    "POST /dataflows/save": "Saved a dataflow",
    "POST /dataflows/{df_id}/delete": "Deleted a dataflow",
    "POST /dataflows/{df_id}/run": "Ran a dataflow",
    "POST /environment/named": "Changed a named environment",
    "POST /eventhouse/lake": "Let the eventhouse read a lakehouse table",
    "POST /eventhouse/lake/{name}/delete": "Took a lakehouse table out of the eventhouse",
    "POST /eventhouse/transform": "Created an event transformation",
    "POST /eventhouse/transform/preview": "Previewed an event transformation",
    "POST /eventstreams/{short}/sample": "Started or stopped sample events",
    "POST /eventstreams/{short}/schema": "Worked out an eventstream's schema",
    "POST /eventstreams/{short}/sources": "Added a source to an eventstream",
    "POST /folders/{fid}/delete": "Deleted a folder",
    "POST /folders/{fid}/rename": "Renamed a folder",
    "POST /group-roles": "Changed a group's role",
    "POST /invites/revoke": "Revoked an invitation",
    "POST /lh/{catalog}/access": "Saved a data access role",
    "POST /lh/{catalog}/access/delete": "Deleted a data access role",
    "POST /lh/{catalog}/files/ai-transform": "Set up an AI step for a folder's files",
    "POST /lh/{catalog}/files/from-url": "Uploaded a file from a link",
    "POST /lh/{catalog}/files/mkdir": "Created a folder in Files",
    "POST /lh/{catalog}/files/shortcut": "Created a shortcut in Files",
    "POST /lh/{catalog}/files/shortcut/sync": "Updated a shortcut in Files",
    "POST /lh/{catalog}/lakeviews/onchange": "Changed whether lake views refresh when data changes",
    "POST /lh/{catalog}/lakeviews/refresh": "Refreshed lake views",
    "POST /lh/{catalog}/lakeviews/schedule": "Scheduled lake views",
    "POST /lh/{catalog}/lakeviews/schedule/{pipeline_id}": "Changed the lake views' schedule",
    "POST /lh/{catalog}/table/maintenance": "Ran maintenance on a table",
    "POST /lh/{catalog}/table/quality/accept-values": "Accepted new values in a quality check",
    "POST /lh/{catalog}/table/quality/odcs": "Imported quality checks",
    "POST /lh/{catalog}/table/quality/preview": "Previewed a quality check",
    "POST /lh/{catalog}/table/quality/suggest": "Drafted quality checks with AI",
    "POST /mirrors": "Created a mirror",
    "POST /ml/experiments": "Created an experiment",
    "POST /ml/models/{name}/endpoint": "Changed a model's endpoint",
    "POST /ml/models/{name}/predict": "Tried a model's predictions",
    "POST /models/ossie": "Uploaded a semantic model",
    "POST /models/{mid:int}": "Changed a semantic model",
    "POST /models/{mid}/drafts/{measure}": "Answered a drafted measure",
    "POST /nb/{name}/comments": "Commented on a notebook",
    "POST /nb/{name}/comments/{cid}/{what}": "Changed a comment on a notebook",
    "POST /nb/{name}/versions": "Saved a notebook version",
    "POST /pipelines/enable": "Switched pipelines on for the workspace",
    "POST /pipelines/{pipeline_id}/grants": "Let another workspace start a pipeline",
    "POST /pipelines/{pipeline_id}/grants/{gid}/stop": "Stopped another workspace starting a pipeline",
    "POST /qs/counts": "Counted a visual query's rows",
    "POST /qs/from-sql": "Turned SQL into a visual query",
    "POST /qs/preview": "Previewed a visual query",
    "POST /qs/promote": "Made a query into a view, table, dataflow or pipeline step",
    "POST /quality/incidents/{iid}": "Acted on a quality incident",
    "POST /queries/{qid}/copy": "Copied a query",
    "POST /queries/{qid}/run-all": "Ran a query set",
    "POST /realtime/enable": "Switched real-time on for the workspace",
    "POST /realtime/ingest": "Sent events to the eventhouse",
    "POST /realtime/sink": "Wrote an eventhouse table to a lakehouse",
    "POST /report/{dash_id}/charts": "Added a chart to a report",
    "PUT /report/{dash_id}/charts/{chart_id}": "Changed a chart on a report",
    "DELETE /report/{dash_id}/charts/{chart_id}": "Removed a chart from a report",
    "POST /report/{dash_id}/charts/{chart_id}/duplicate": "Duplicated a chart on a report",
    "PUT /report/{dash_id}/layout": "Changed a report's layout or filters",
    "POST /report/{dash_id}/convert-native": "Converted a report to a native report",
    "POST /report/{dash_id}/refresh": "Refreshed a report",
    "POST /report/{dash_id}/subscriptions/allow": "Allowed subscriptions to a report",
    "POST /report/{dash_id}/subscriptions/withdraw": "Stopped subscriptions to a report",
    "POST /reports/link": "Added a report to the workspace",
    "POST /reports/{dash_id}/unlink": "Took a report out of the workspace",
    "POST /shares": "Shared an item",
    "POST /shares/{sid}/stop": "Stopped sharing an item",
    "POST /shortcuts": "Created a shortcut",
    "POST /sparkjobs": "Created a Spark job",
    "POST /sparkjobs/{pipeline_id:int}": "Changed a Spark job",
    "POST /sparkjobs/{pipeline_id:int}/start": "Started a streaming job",
    "POST /sparkjobs/{pipeline_id:int}/stop": "Stopped a streaming job",
    "POST /sql-explain": "Looked at how a query runs",
    "POST /sql-format": "Formatted a query",
    "POST /sql-profile": "Profiled a query's result",
    "POST /sql-refine": "Refined a query from its result",
    "POST /sql-stop": "Stopped a query",
    "POST /sqldb": "Created a SQL database",
    "POST /sqldb/{did}/connect": "Got a login to a SQL database",
    "POST /sqldb/{did}/mirror": "Mirrored a SQL database",
    "POST /writebacks/{rid}": "Answered a write-back request",
})
READS = ("GET /w/{pid}/lh/{catalog}/files/download", "GET /w/{pid}/export",
         "GET /w/{pid}/report/{dash_id}/charts/{chart_id}/csv")     # data leaving the platform
# changes nothing, or is somebody's own comfort, or is the platform talking to itself
SKIP = re.compile(r"/(complete|data-line|inline-ai|anomalies/alert|find/star|workspaces/\{pid\}/pin|git-(?:upload|receive)-pack|settings/history/(?:search|remove|wipe)|status/needs/(?:hide|show)|modeling/\{what\}|recent/gone|report/\{dash_id\}/alert|report/\{dash_id\}/charts/(?:\{chart_id\}/data|preview)|sql|files-sql|sql-ai|ask|explain|ai|close|code|panel|check|step|theme|table/preview|discover|test|notify-test|produce|realtime/sql|"
                  r"queries/\{qid\}/run|sql-history/clear)$|^\S+ /(tours|monitor/explain|mlflow|mcp)|^\S+ /api/v1/(openlineage|ai|events|pipelines|internal|lakehouses|trino)|^\S+ /api/(rest|cli)/|/lake-views/sql$|/governance/several/.*/people$")        # (the last: an entry per table, web/governance.py)


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


# ── writing ───────────────────────────────────────────────────────────────
_note: contextvars.ContextVar = contextvars.ContextVar("audit", default=None)


def failed(message: str):
    """The request being handled is refused (a page that redirects with an error)."""
    n = _note.get()
    if n is not None:
        n["error"] = message


_renames: contextvars.ContextVar = contextvars.ContextVar("audit_renames", default=None)


_noted: contextvars.ContextVar = contextvars.ContextVar("audit_noted", default=None)


def renaming():
    """What's renamed (or noted) from here on, by this request or tool, is noted with what it did."""
    _noted.set({})
    return _renames.set([])


def noted(key: str, text: str):
    """Something a change did that the request's fields don't say ("schedule 1 switched off"), noted with its entry."""
    n = _noted.get()
    if n is not None and text:
        n[key] = f"{n[key]}; {text}" if n.get(key) else text


def renamed(old: str, new: str):
    """Something got another name (called by whatever changes it)."""
    r = _renames.get()
    if r is not None and old != new and (old, new) not in r:
        r.append((old, new))


def with_renames(f: dict) -> dict:
    """An entry's details with the old and the new name, in place of the fields that only say one of them."""
    f = {**f, **(_noted.get() or {})}
    r = _renames.get()
    if not r:
        return f
    f = {k: v for k, v in f.items() if k not in ("name", "new_name", "to")}
    if len(r) == 1:
        return {**f, "old_name": r[0][0], "new_name": r[0][1]}
    return {**f, "renamed": "; ".join(f"{a} → {b}" for a, b in r)}


LOOKING = ("Downloaded ", "Exported ", "Cloned ", "Ran ", "Called ", "Tried ", "Asked ")          # (nothing of the items changes: nobody becomes an author by it)


def _touched(pid: str, who: str, sub: str, ok: bool):
    """(a change in a workspace: its history is kept, localgit.py)"""
    if ok:
        from . import finder
        finder.changed()
    if pid and ok:
        from . import localgit
        localgit.touched(pid, who, sub)


def record(who: str, sub: str, via: str, action: str, pid: str = "", target: str = "", ok: bool = True, detail: dict | None = None,
           at: float | None = None):
    """Never raises: what people do must not depend on the log."""
    try:
        _touched(pid, who, sub, ok and not action.startswith(LOOKING))
        d = json.dumps({k: str(v)[:1000 if k == "error" else 200] for k, v in (detail or {}).items()}, ensure_ascii=False)
        now = at or time.time()
        with db.conn() as c:
            last = c.execute("select id from audit where sub=? and who=? and action=? and via=? and project_id=? and target=? and ok=? and detail=? and at>? "
                             "order by id desc limit 1", (sub, who, action, via, pid, target, int(ok), d, now - COALESCE)).fetchone()
            if last:
                c.execute("update audit set n=n+1, at=? where id=?", (now, last[0]))
                rec = last[0]
            else:
                rec = c.execute("insert into audit (at, sub, who, via, action, project_id, target, ok, detail) values (?,?,?,?,?,?,?,?,?)",
                                (now, sub, who, via, action, pid, target[:300], int(ok), d)).lastrowid
        from . import observatory                         # (Status → Observatory: the platform's events, live)
        if not _TOOL_CALL.get():
            observatory.audited(who, sub, via, action, pid, target[:300], ok, detail, rec)
        if pid:                                           # (the workspace's eventstream, when it sends its events: wsevents.py; repeats too)
            from . import wsevents
            wsevents.audited(who, via, action, pid, target[:300], ok, detail or {})
    except Exception as e:                                # noqa: BLE001
        log.warning("audit: %s", e)


def name_of(method: str, route: str) -> str:
    short = f"{method} {route.removeprefix('/w/{pid}') or '/'}"
    return NAMES.get(f"{method} {route}") or NAMES.get(short) or short


_ADDRESS = re.compile(r"^(GET|POST|PUT|PATCH|DELETE) /")


def named(action: str) -> str:
    """An entry's action in words: older entries have the address of a route that had no name yet."""
    return NAMES.get(action, action) if _ADDRESS.match(action or "") else action


def fields(ctype: str, body: bytes) -> dict:
    try:
        if ctype.startswith("application/x-www-form-urlencoded"):
            d = {k: v[0] for k, v in urllib.parse.parse_qs(body.decode()).items()}
        elif ctype.startswith("application/json"):
            d = json.loads(body)
        else:
            return {}
    except (ValueError, UnicodeDecodeError):
        return {}
    return {k: d[k] for k in FIELDS if isinstance(d, dict) and isinstance(d.get(k), (str, int, float)) and d[k] != ""}


def seen(user):
    """The person this request was found to be from, by the check that let them in (a session, a verified token)."""
    n = _note.get()
    if n is not None:
        n["who"], n["sub"] = user.username, user.sub


class Middleware:
    MAX = 64 * 1024

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or (scope["method"] in ("GET", "HEAD", "OPTIONS") and "/download" not in scope["path"]
                                       and not scope["path"].endswith("/export")):
            return await self.app(scope, receive, send)
        headers = dict(scope["headers"])
        ctype = headers.get(b"content-type", b"").decode("latin-1").lower()
        keep = ctype.startswith(("application/x-www-form-urlencoded", "application/json")) and "/files/" not in scope["path"]
        body, status, note = bytearray(), [0], {}

        async def tee():
            m = await receive()
            if keep and m["type"] == "http.request" and len(body) <= self.MAX:
                body.extend(m.get("body", b""))
            return m

        async def seen(m):
            if m["type"] == "http.response.start":
                status[0] = m["status"]
            await send(m)
        tok, tok2 = _note.set(note), renaming()
        try:
            await self.app(scope, tee, seen)
        finally:
            _note.reset(tok)
            try:
                self.log(scope, status[0], ctype, bytes(body[:self.MAX + 1]), note)
            except Exception as e:                        # noqa: BLE001
                log.warning("audit: %s", e)
            _renames.reset(tok2)

    def log(self, scope, status, ctype, body, note):
        route = getattr(scope.get("route"), "path", "")
        # (an included router's routes may lack the prefix they're mounted under)
        if scope["path"].startswith("/api/v1/") and not route.startswith("/api/v1"):
            route = "/api/v1" + route
        key = f"{scope['method']} {route}"
        if not route or not note.get("sub") or status in (0, 401, 404, 405, 422) or SKIP.search(key) or (scope["method"] == "GET" and key not in READS):
            return
        p = dict(scope.get("path_params") or {})
        pid = str(p.pop("pid", "") or "")
        f = fields(ctype, body) if len(body) <= self.MAX else {}
        if scope["method"] == "GET":
            q = urllib.parse.parse_qs(scope.get("query_string", b"").decode("latin-1"))
            f = {k: q[k][0] for k in FIELDS if k in q}
        if note.get("error"):
            f["error"] = note["error"]
        target = " / ".join(str(v) for v in p.values())
        via = "api" if scope["path"].startswith("/api/") else "studio"
        record(note["who"], note["sub"], via, name_of(scope["method"], route), pid, target, status < 400 and not note.get("error"), with_renames(f) if status < 400 and not note.get("error") else f)


VIA: contextvars.ContextVar = contextvars.ContextVar("audit_via", default="mcp")      # rest.py: "api"


_TOOL_CALL = contextvars.ContextVar("audit_tool_call", default=False)

def tool(user, name: str, read_only: bool, args: dict, error: str = ""):
    """An MCP tool call that may change something."""
    if read_only or (name == "query_files" and not args.get("save_table")) or name in ("run_sql", "eventhouse_sql", "ask_data_agent"):
        return
    pid, ws, lh = "", str(args.get("workspace") or ""), str(args.get("lakehouse") or "")
    if re.fullmatch(r"[0-9a-f-]{36}", ws):
        pid = ws
    elif lh:
        r = db.q("select project_id from lakehouses where catalog=?", lh)
        pid = r[0]["project_id"] if r else ""
    pid = _resolved.get() or pid
    f = {k: args[k] for k in FIELDS if isinstance(args.get(k), (str, int, float)) and args[k] != ""}
    if error:
        f["error"] = error
    t = _TOOL_CALL.set(True)                      # (the Observatory has this call already, from the tool wrapper)
    try:
        record(user.username, user.sub, VIA.get(), name.replace("_", " ").capitalize(), pid, "", not error, f if error else with_renames(f))
    finally:
        _TOOL_CALL.reset(t)


_resolved: contextvars.ContextVar = contextvars.ContextVar("audit_workspace", default="")


def workspace(pid: str):
    """The workspace an MCP tool call turned out to be about."""
    _resolved.set(pid)


# ── refused sign-ins (Keycloak) ───────────────────────────────────────────
SIGNIN = {"LOGIN_ERROR": "Sign-in refused", "RESET_PASSWORD_ERROR": "Password reset refused", "UPDATE_CREDENTIAL": "Changed a password or second factor",
          "USER_DISABLED_BY_TEMPORARY_LOCKOUT": "Locked out for a while (too many tries)", "USER_DISABLED_BY_PERMANENT_LOCKOUT": "Locked out (too many tries)"}
WHY = {"invalid_user_credentials": "wrong password or code", "user_not_found": "no such person", "user_disabled": "disabled",
       "user_temporarily_disabled": "locked out for a while", "invalid_otp": "wrong code"}       # other errors: an expired page, a lost cookie …
MAX_EVENTS = 200


_credentials: set[str] = set()                        # who changed how they sign in, just now


def signins(events: list[dict], now: float | None = None) -> int:
    """Note Keycloak's events that weren't noted yet. The name is what was typed: only shown when it
    looks like one (people type passwords there by mistake)."""
    now, n = now or time.time(), 0
    for e in sorted(events, key=lambda e: e.get("time") or 0)[-MAX_EVENTS:]:
        at, kind, err, d = (e.get("time") or 0) / 1000, str(e.get("type") or ""), str(e.get("error") or ""), e.get("details") or {}
        if kind not in SIGNIN or (kind == "LOGIN_ERROR" and err not in WHY) or at < now - 8 * 86400:
            continue
        key = str(e.get("id") or f"{e.get('time')}:{kind}:{e.get('userId')}:{e.get('ipAddress')}:{d.get('username')}")
        if db.q("select 1 from audit_signins where key=?", key):
            continue
        db.x("insert into audit_signins values (?,?)", key, at)
        if kind == "UPDATE_CREDENTIAL" and e.get("userId"):
            _credentials.add(str(e["userId"]))
        typed = str(d.get("username") or "")
        who = typed if (e.get("userId") or re.fullmatch(r"[\w.+-]{1,64}@[\w.-]{1,190}", typed)) else "someone"
        record(who or "someone", str(e.get("userId") or ""), "keycloak", SIGNIN[kind], "", str(e.get("clientId") or ""), kind == "UPDATE_CREDENTIAL",
               {"from": e.get("ipAddress") or "", **({"error": WHY.get(err, err.replace("_", " "))} if err else {})}, at=at)
        n += 1
    db.x("delete from audit_signins where at < ?", now - 9 * 86400)
    return n


async def look_signins():
    from . import people
    r = await people._kc("GET", "/events", params={"max": MAX_EVENTS})
    if r.status_code == 200:
        signins(r.json())
        while _credentials:
            from . import people
            sub = _credentials.pop()
            try:
                await people.passkey_first(sub)
            except Exception as ex:                       # noqa: BLE001 — the next deploy does it
                log.info("passkey order: %s", ex)
    else:
        log.info("sign-in events: %s", r.status_code)     # (an installation whose poldrix-init is older)


# ── kinds of entries ──────────────────────────────────────────────────────
# What an action is, from its words, the first that fits: "" (a step on the way: nothing was read or changed), "access" (who may do or
# see what, and signing in), "read" (data or its text went to somebody), else "change", also what isn't known yet. MCP calls are
# called after their tool ("Share table"), so the words cover both.
KINDS = {"read": "Reads", "change": "Changes", "access": "Access and roles"}
_KIND_WORDS = tuple((k, re.compile(p, re.I)) for k, p in (
    ("", r"^(Formatted|Format) a? ?query|^Turned SQL into|^SQL to steps|^Switched between the visual|^Previewed a brand|^Previewed an event|^Transform events|^(Drafted|Draft|Suggest)\b(?!.*data product)|^Worked out|^Infer |^Counted storage"),
    ("read", r"^(Read|Reads|Downloaded|Download|Exported|Export|Queried|Query|Opened|Looked at|Previewed|Preview|Profiled|Profile|Cloned|Counted|Listed|Scanned|Peek|Explain|Ran a query)\b|^Asked a (model|data agent)|^Ask data agent|^Predict with|^Call(ed)? (a )?connection('s)? api|^Run saved query"),
    ("access", r"\b(members?|roles?|groups?|persons?|people|share[ds]?|sharing|unshare|tokens?|keys?|invit\w+|second factor|sign(ed)?.?(in|out)|signs?|passwords?|login|locked out|credentials|"
               r"row and column security|table security|private data policy|quota|gateway|private server|directory|sites|embed sites|join(ed)?|excel add-in|may use|who may)\b|"
               r"^(Let|Allow|Allowed|Disallow|Grant|Revoke)\b|^Stopped (functions|another workspace|an app|subscriptions)|^(Subscribe\w*|Asked for|Approved|Declined|Answer\w*) .*\bproduct( request)?$|\bproduct subscription$|^(Made a data product|Set product) (public|ask first)"),
))
SIGN_INS = r"^(Signed in|Signed out|Sign-in refused|Password reset refused|Locked out)"


@functools.lru_cache(maxsize=4096)
def kind_of(action: str) -> str:
    """"read", "change", "access" or "" of an entry's action."""
    return next((k for k, words in _KIND_WORDS if words.search(named(action))), "change")


def _kind_where(kind: str, sign_ins: bool) -> tuple[str, list]:
    """The entries of one kind, in SQL (so pages, counts and the CSV agree): by the actions the log knows, each asked kind_of."""
    if not kind and sign_ins:
        return "", []
    known = [r["action"] for r in db.q("with recursive a(x) as (select min(action) from audit union all select (select min(action) from audit where action > x) from a where x is not null) "
                                       "select x as action from a where x is not null")]
    out = [a for a in known if kind and kind_of(a) != kind or not sign_ins and re.match(SIGN_INS, a)]
    return " and action not in (select value from json_each(?))", [json.dumps(out)]


# ── reading ───────────────────────────────────────────────────────────────
PAGE = 200


def _where(pid, who, q, since, until, via, only_failed, people=(), items=(), kind="", sign_ins=True):
    """people: ids and sign-in names whose shown name holds `who` (shownames.like); items: apps whose name holds `q` (items_like);
    kind: one of KINDS; sign_ins: also who signed in and out."""
    w, a = ["1=1"], []
    if pid is not None:
        w.append("project_id=?"); a.append(pid)
    if who:
        w.append("(who like ? escape '\\' or lower(who) in (select value from json_each(?)) or sub in (select value from json_each(?)))")
        a += ["%" + _like(who) + "%", json.dumps(list(people)), json.dumps(list(people))]
    if q:
        old = [k for k, v in NAMES.items() if q.strip().lower() in v.lower()]                # (older entries: by address, see named())
        w.append("(action like ? escape '\\' or target like ? escape '\\' or detail like ? escape '\\' or action in (select value from json_each(?)) "
                 "or (action=? and project_id || '/' || target in (select value from json_each(?))))")
        a += ["%" + _like(q) + "%"] * 3 + [json.dumps(old + ([APP_READ] if q.strip().lower() in OPENED.lower() else [])), APP_READ, json.dumps(list(items))]
    if via:
        w.append("via=?"); a.append(via)
    if only_failed:
        w.append("ok=0")
    if since:
        w.append("at>=?"); a.append(since)
    if until:
        w.append("at<?"); a.append(until)
    more, b = _kind_where(kind if kind in KINDS else "", sign_ins)
    return " and ".join(w) + more, a + b


def _like(s: str) -> str:
    return s.strip().replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def day(s: str, end: bool = False) -> float | None:
    """A date, in the platform's time zone (PIPELINES_TIMEZONE), as a timestamp; `end`: the end of that day."""
    from zoneinfo import ZoneInfo
    from .schedules import TZ
    try:
        d = dt.date.fromisoformat(s)
    except (ValueError, TypeError):
        return None
    return dt.datetime.combine(d + dt.timedelta(days=1 if end else 0), dt.time(), ZoneInfo(TZ)).timestamp()


def entries(pid: str | None = None, who="", q="", since="", until="", via="", failed=False, page: int = 0, limit: int = PAGE, tests: bool = True,
            people=(), items=(), kind: str = "", sign_ins: bool = True) -> list[dict]:
    w, a = _where(pid, who, q, day(since), day(until, True), via, failed, people, items, kind, sign_ins)
    if not tests:
        w += _no_tests()
    return [{**r, "action": named(r["action"]), "detail": json.loads(r["detail"] or "{}")} for r in
            db.q(f"select * from audit where {w} order by at desc, id desc limit ? offset ?", *a, limit, page * PAGE)]


def signed(who="", since="", until="", tests: bool = True, people=()) -> int:
    """How many entries are only somebody signing in or out: what the platform's log leaves out until it's asked for."""
    w, a = _where(None, who, "", day(since), day(until, True), "", False, people)
    known = [r["action"] for r in db.q("select distinct action from audit where action like 'Sign%' or action like 'Password reset%' or action like 'Locked%'")]
    return db.q(f"select coalesce(sum(n), 0) as n from audit where {w}{'' if tests else _no_tests()} and action in (select value from json_each(?))",
                *a, json.dumps([x for x in known if re.match(SIGN_INS, x)]))[0]["n"]


def _no_tests() -> str:
    from . import testtraces
    return f" and {testtraces.NOT_PEOPLE} and project_id not in (select pid from test_workspaces)"


# ── the log as a story (the page only: the log and its CSV keep every entry) ──
APP_READ, OPENED = "Read data in an app", "Opened an app"
VISIT = 1800                            # seconds: the same person in the same app again within this is the same visit
SQL_KEPT = 300                          # (apps.py keeps this much of a query)
_OF = (("/apps/{aid}", "apps"), ("/pipelines/{pipeline_id}", "pipelines"), ("/copyjobs/{pipeline_id", "pipelines"), ("/sparkjobs/{pipeline_id", "pipelines"),
       ("/alerts/{pipeline_id", "pipelines"), ("/queries/{qid}", "queries"))
ITEM_OF = {name: table for route, name in NAMES.items() for part, table in _OF if part in route}     # what a number in an entry's target is
ITEM_OF |= {APP_READ: "apps", "Built an app with AI": "apps"}


@functools.lru_cache(maxsize=4096)
def tables_in(sql: str) -> tuple[str, ...]:
    """The tables a query names in full, as it's written; of one the log cut short, those in the part it has."""
    if len(sql) < SQL_KEPT:
        try:
            import sqlglot
            from sqlglot import exp
            tree = sqlglot.parse_one(sql, dialect="trino")
            return tuple(sorted({".".join(p for p in (t.catalog, t.db, t.name) if p) for t in tree.find_all(exp.Table) if t.db}))
        except Exception:                                 # noqa: BLE001 — (sqlglot can't read it: by its words)
            pass
    plain = re.sub(r"'(?:[^']|'')*'?|--[^\n]*|/\*.*?(?:\*/|\Z)|(?i:\bdistinct\s+from\b)", " ", sql, flags=re.S)
    return tuple(sorted({m.replace('"', "") for m in re.findall(r'(?i)\b(?:from|join)\s+((?:"?\w+"?\.){2}"?\w+"?)(?![\w."])', plain)}))


def story(rows: list[dict]) -> list[dict]:
    """The entries as the page shows them, newest first: what one person read in one app in one visit is one line, with its
    queries under it. Everything else stays a line of its own, refused and failed ones always."""
    out, last = [], {}
    names = _item_names(rows)
    for r in rows:
        table, first = ITEM_OF.get(r["action"]), (r["target"] or "").split(" / ")[0]
        r = {**r, "item": names.get((table, r["project_id"], first)) if table else None}
        if r["action"] != APP_READ or not r["ok"]:
            if r["item"]:
                r["number"], r["target"] = r["target"], " / ".join([r["item"], *r["target"].split(" / ")[1:]])
            out.append(r)
            continue
        sql = str(r["detail"].get("sql") or "")
        q = {"sql": sql, "rows": r["detail"].get("rows"), "at": r["at"], "id": r["id"], "n": r["n"], "cut": len(sql) >= SQL_KEPT}
        key = (r["sub"] or r["who"], r["project_id"], r["target"])
        v = last.get(key)
        if v is None or v["visit"][-1]["at"] - r["at"] > VISIT:
            v = last[key] = {**r, "visit": [], "queries": 0}
            out.append(v)
        v["visit"].append(q)
        v["queries"] += r["n"]
    for v in out:
        if "visit" in v:
            full = {t for q in v["visit"] for t in tables_in(q["sql"])}
            v["full"], v["tables"] = sorted(full), sorted({".".join(t.split(".")[-2:]) for t in full})
            v["cut"] = any(q["cut"] for q in v["visit"])
    return out


def cut_visits(rows: list[dict], pid, f: dict, also: dict, newer: bool, older: bool):
    """The visits that began on the older page or go on on the newer one (within the same filters) say so: their queries are there."""
    w, a = _where(pid, f["who"], f["q"], day(f["since"]), day(f["until"], True), f["via"], f["failed"], **also, kind=f.get("kind", ""), sign_ins=f.get("sign_ins", True))
    w += "" if f["tests"] else _no_tests()
    seen = set()
    for i, v in enumerate(rows + rows[::-1]):
        if "visit" not in v:
            continue
        end = "newer" if i < len(rows) else "older"
        key = (end, v["sub"] or v["who"], v["project_id"], v["target"])
        if key in seen or not (newer if end == "newer" else older):
            continue                                     # (only the first and the last of each on the page can be cut)
        seen.add(key)
        q = v["visit"][0 if end == "newer" else -1]
        cond, lo, hi = ("(at > ? or (at = ? and id > ?))", q["at"], q["at"] + VISIT) if end == "newer" else ("(at < ? or (at = ? and id < ?))", q["at"] - VISIT, q["at"])
        v[end] = bool(db.q(f"select 1 from audit where action=? and at between ? and ? and {cond} and ok=1 and sub=? and who=? and project_id=? and target=? and {w} limit 1",
                           APP_READ, lo, hi, q["at"], q["at"], q["id"], v["sub"], v["who"], v["project_id"], v["target"], *a))


def on(r: dict, lakehouses: set[str]) -> tuple[str, list[tuple[str, str]]]:
    """What an entry is about, in full (a table as lakehouse.schema.table, wherever its parts stand), and the rest of its details."""
    d = {k: v for k, v in r["detail"].items() if k != "error"}
    name = r["target"] or ""
    parts = name.split(" / ")
    if len(parts) > 1 and parts[0] in lakehouses:
        name = ".".join(parts)
    elif name in lakehouses and d.get("table"):
        name = ".".join([name, *([d.pop("schema")] if d.get("schema") else []), d.pop("table")])
    elif not name:
        for k in ("table", "name", "target"):
            if d.get(k):
                name = d.pop(k)
                break
        if name and d.get("lakehouse") in lakehouses and "." not in name:
            name = ".".join([d.pop("lakehouse"), *([d.pop("schema")] if d.get("schema") else []), name])
    if name.isdigit():
        name = f"#{name}"
    return name, [(k.replace("_", " "), v) for k, v in d.items()]


def _item_names(rows: list[dict]) -> dict[tuple, str]:
    """{(table, workspace, number): name} of the apps, pipelines and queries the entries give by number."""
    want: dict[str, set] = {}
    for r in rows:
        first = (r["target"] or "").split(" / ")[0]
        if first.isdigit() and r["action"] in ITEM_OF:
            want.setdefault(ITEM_OF[r["action"]], set()).add(int(first))
    out = {}
    for table, ids in want.items():
        try:
            for r in db.q(f"select id, project_id, name from {table} where id in (select value from json_each(?))", json.dumps(sorted(ids))):
                out[(table, r["project_id"], str(r["id"]))] = r["name"]
        except sqlite3.OperationalError:                  # (nothing of that kind was ever made here)
            pass
    return out


def items_like(q: str, pid: str | None = None) -> list[str]:
    """The apps whose name holds `q`, as "<workspace>/<number>": the log has only their number."""
    if not q.strip():
        return []
    try:
        rows = db.q("select id, project_id from apps where name like ? escape '\\'" + (" and project_id=?" if pid else ""), "%" + _like(q) + "%", *([pid] if pid else []))
    except sqlite3.OperationalError:
        return []
    return [f"{r['project_id']}/{r['id']}" for r in rows]


def to_csv(rows: list[dict], names: dict[str, str]) -> bytes:
    from .results import safe_cell
    f = io.StringIO()
    out = csv.writer(f)
    out.writerow(["time (UTC)", "person", "via", "action", "workspace", "workspace id", "target", "succeeded", "times", "details"])
    for r in rows:
        out.writerow([safe_cell(x) for x in (
            dt.datetime.fromtimestamp(r["at"], dt.timezone.utc).isoformat(timespec="seconds"), r["who"], r["via"], r["action"],
            names.get(r["project_id"], ""), r["project_id"], r["target"], "yes" if r["ok"] else "no", r["n"], json.dumps(r["detail"], ensure_ascii=False))])
    return f.getvalue().encode("utf-8-sig")


def prune(now: float | None = None):
    db.x("delete from audit where at < ?", (now or time.time()) - KEEP_DAYS * 86400)
    db.x("delete from audit where id <= (select max(id) from audit) - ?", MAX_ROWS)


async def loop():
    n = 0
    while True:
        try:
            if n % 180 == 0:
                prune()
            n += 1
            await look_signins()
        except Exception as e:                            # noqa: BLE001
            log.warning("audit: %s", e)
        await asyncio.sleep(120)
