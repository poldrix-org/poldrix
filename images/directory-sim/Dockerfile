# SPDX-License-Identifier: AGPL-3.0-only
# directory-sim: the test directory (docs/directory.md; sim.py). Test installations only: it refuses to start
# without POLDRIX_TEST_SITE=1.
FROM python:3.15-slim@sha256:0f67aa500f18586fe4e9bb124c4431661e28e5254fddab76027fc8b8fc751b8a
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
