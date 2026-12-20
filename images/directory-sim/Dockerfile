# SPDX-License-Identifier: AGPL-3.0-only
# directory-sim: the test directory (docs/directory.md; sim.py). Test installations only: it refuses to start
# without POLDRIX_TEST_SITE=1.
FROM python:3.13-slim@sha256:e48f59cdba69a3cbd9ed2cf0f348d90d45a8d350d98134cf1070bc106ee9ed90
# every package pinned, dependencies too (constraints.txt); a build-time ARG, so the running image's own pip is free
COPY constraints.txt /tmp/constraints.txt
ARG PIP_CONSTRAINT=/tmp/constraints.txt
RUN pip install --no-cache-dir fastapi uvicorn httpx PyJWT cryptography python-multipart
COPY sim.py /opt/directory-sim/sim.py
RUN useradd --system --uid 10001 --home-dir /data directory && mkdir -p /data && chown directory /data
USER directory
EXPOSE 8000
HEALTHCHECK --interval=15s --retries=5 CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/healthz')"
CMD ["python", "/opt/directory-sim/sim.py"]
