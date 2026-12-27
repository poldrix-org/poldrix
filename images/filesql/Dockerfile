# SPDX-License-Identifier: AGPL-3.0-only
# filesql: SQL over lakehouse Files (runner.py, DuckDB). No network (compose: network_mode none): relay.py, in a
# container of its own, gives it the S3 gateway's port; Studio reaches it through a Unix socket on a volume.
FROM python:3.15-slim@sha256:0f67aa500f18586fe4e9bb124c4431661e28e5254fddab76027fc8b8fc751b8a
# every package pinned, dependencies too (constraints.txt: scripts/freeze-constraints.sh); a build-time ARG, so the
# running image's own pip is free
COPY constraints.txt /tmp/constraints.txt
ARG PIP_CONSTRAINT=/tmp/constraints.txt
RUN pip install --no-cache-dir "duckdb==2.0.1" "pyarrow==23.0.1"
# the extensions are part of the image: at run time nothing can be installed
RUN python -c "import duckdb; c = duckdb.connect(config={'extension_directory': '/opt/sql/ext'}); [c.execute('install ' + e) for e in ('httpfs', 'icu', 'excel')]"
COPY runner.py child.py relay.py /opt/sql/
RUN python -m compileall -q /opt/sql /usr/local/lib/python3.13/site-packages || true; chmod -R a+rX,go-w /opt/sql
HEALTHCHECK --interval=15s --retries=5 CMD ["python", "/opt/sql/runner.py", "check"]
CMD ["python", "/opt/sql/runner.py"]
