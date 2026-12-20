#!/bin/sh
# VS Code in the browser, started by jupyter-server-proxy (poldrix_vscode.json): the platform's defaults, the
# workspaces' notebooks as files (poldrix_sync.py, in the background: kept in step with Studio's store both ways), then
# code-server on two folders: the person's own work folder and those copies (.workspaces).
# Machine settings: the platform's, every start. User settings: only when the person has none yet (then they're theirs:
# workspace trust is an application setting, which VS Code takes from user settings only).
ud=/home/jovyan/work/.code-server
mkdir -p "$ud/Machine" "$ud/User"
cat > "$ud/Machine/settings.json" <<'JSON'
{
  "python.defaultInterpreterPath": "/opt/conda/bin/python",
  "files.exclude": {"**/.code-server": true, "**/.ipynb_checkpoints": true},
  "extensions.autoCheckUpdates": false,
  "extensions.autoUpdate": false
}
JSON
[ -s "$ud/User/settings.json" ] || cat > "$ud/User/settings.json" <<'JSON'
{
  "security.workspace.trust.enabled": false,
  "chat.disableAIFeatures": true,
  "workbench.secondarySideBar.defaultVisibility": "hidden",
  "workbench.startupEditor": "none",
  "telemetry.telemetryLevel": "off"
}
JSON
cat > "$ud/poldrix.code-workspace" <<'JSON'
{
  "folders": [
    {"path": "/home/jovyan/work", "name": "My files"},
    {"path": "/home/jovyan/work/.workspaces", "name": "Workspaces (shared with their members)"}
  ],
  "settings": {
    "files.exclude": {"**/.code-server": true, "**/.ipynb_checkpoints": true, "**/.workspaces": true,
                      "**/.sync-state.json*": true, "**/.sync.lock": true, "**/.sync.log": true, "**/.*.sync-tmp": true}
  }
}
JSON
mkdir -p /home/jovyan/work/.workspaces
log=/home/jovyan/work/.workspaces/.sync.log
[ "$(stat -c %s "$log" 2>/dev/null || echo 0)" -lt 1000000 ] || mv "$log" "$log.1"
nohup /opt/conda/bin/python /opt/poldrix/poldrix_sync.py >> "$log" 2>&1 &     # (one at a time: it locks; VS Code again finds it)
exec /opt/code-server/bin/code-server --user-data-dir "$ud" "$@"
