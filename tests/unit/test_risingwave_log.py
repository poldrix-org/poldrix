"""RisingWave's output goes through deploy/risingwave-run.sh, which blanks the values of secret settings: RisingWave 3.1
writes a failing sink's settings to its log with the secrets filled in."""
import os
import shutil
import subprocess

import pytest
from support import repo_path

RUN = repo_path("deploy/risingwave-run.sh")

pytestmark = pytest.mark.skipif(not shutil.which("bash") or not shutil.which("sed"), reason="needs bash and sed")

SINK_LINE = ('ERROR risingwave_meta::manager::sink_coordination::coordinator_worker: unable to build coordinator with '
             'param SinkParam { sink_id: 15619, properties: {"catalog.credential": "ws-1:Sup3rS3cret\\"q", '
             '"catalog.scope": "openid", "S3.Secret.Key": "AKIAXYZ", "properties.sasl.password": "hunter2", '
             '"table.name": "sensor_readings", "primary_key": "id"} }')


def run(tmp_path, lines, code=0):
    fake = tmp_path / "risingwave"
    body = "".join(f"printf '%s\\n' {_sh(l)}{' >&2' if err else ''}\n" for l, err in lines)
    fake.write_text(f"#!/bin/bash\n{body}echo \"args: $*\"\nexit {code}\n")
    fake.chmod(0o755)
    p = subprocess.run(["bash", str(RUN), "single_node", "--store-directory", "/data"], capture_output=True, text=True,
                       env={**os.environ, "RW_BIN": str(fake)}, timeout=30)
    return p.returncode, p.stdout + p.stderr


def _sh(s):
    return "'" + s.replace("'", "'\\''") + "'"


def test_a_sinks_secret_settings_are_blanked_and_the_rest_kept(tmp_path):
    code, out = run(tmp_path, [(SINK_LINE, False)])
    assert code == 0
    for secret in ("Sup3rS3cret", "AKIAXYZ", "hunter2", "ws-1:"):
        assert secret not in out
    assert '"catalog.credential": "[redacted]"' in out and '"S3.Secret.Key": "[redacted]"' in out
    for kept in ('"catalog.scope": "openid"', '"table.name": "sensor_readings"', '"primary_key": "id"', "sink_id: 15619",
                 "unable to build coordinator"):
        assert kept in out


def test_sql_options_and_bearer_tokens_on_stderr_too_and_references_kept(tmp_path):
    code, out = run(tmp_path, [("WITH (properties.sasl.password = 'hunter2', catalog.credential = secret workspace_identity,"
                                " topic = 'orders')", True), ("Authorization: Bearer eyJhbGciOi.payload.sig rest", True)])
    assert "hunter2" not in out and "eyJhbGciOi" not in out
    assert "properties.sasl.password = '[redacted]'" in out
    assert "catalog.credential = secret workspace_identity" in out and "topic = 'orders'" in out
    assert "Bearer [redacted] rest" in out


def test_its_arguments_and_exit_code_go_through(tmp_path):
    code, out = run(tmp_path, [], code=7)
    assert code == 7 and "args: single_node --store-directory /data" in out


def test_compose_starts_risingwave_through_it():
    compose = repo_path("compose.yaml").read_text()
    block = compose.split("\n  risingwave:\n", 1)[1].split("\n  # ", 1)[0]
    assert 'entrypoint: ["/bin/bash", "/poldrix/run.sh"]' in block
    assert "source: risingwave_run" in block and "target: /poldrix/run.sh" in block
    assert "file: deploy/risingwave-run.sh" in compose
