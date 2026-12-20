"""`mlflow server`, in the place of the launcher: that one only waits for the server, with all of MLFlow loaded a second time (~190 MB)."""
import os
import sys

import mlflow.server as server
from mlflow.cli import cli


def instead(cmd, extra_env=None, **_):
    os.execvpe(cmd[0], cmd, {**os.environ, **(extra_env or {})})


server._exec_cmd = instead
cli(["server", *sys.argv[1:]])
