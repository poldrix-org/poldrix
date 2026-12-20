# SPDX-License-Identifier: AGPL-3.0-only
# filesql: SQL over lakehouse Files (runner.py, DuckDB). No network (compose: network_mode none): relay.py, in a
# container of its own, gives it the S3 gateway's port; Studio reaches it through a Unix socket on a volume.
FROM python:3.13-slim@sha256:e48f59cdba69a3cbd9ed2cf0f348d90d45a8d350d98134cf1070bc106ee9ed90
# every package pinned, dependencies too (constraints.txt: scripts/freeze-constraints.sh); a build-time ARG, so the
# running image's own pip is free
COPY constraints.txt /tmp/constraints.txt
ARG PIP_CONSTRAINT=/tmp/constraints.txt
RUN pip install --no-cache-dir "duckdb==2.0.1" "pyarrow==22.0.0"
# the extensions are part of the image: at run time nothing can be installed
RUN python -c "import duckdb; c = duckdb.connect(config={'extension_directory': '/opt/sql/ext'}); [c.execute('install ' + e) for e in ('httpfs', 'icu', 'excel')]"
COPY runner.py child.py relay.py /opt/sql/
RUN python -m compileall -q /opt/sql /usr/local/lib/python3.13/site-packages || true; chmod -R a+rX,go-w /opt/sql
HEALTHCHECK --interval=15s --retries=5 CMD ["python", "/opt/sql/runner.py", "check"]
CMD ["python", "/opt/sql/runner.py"]
