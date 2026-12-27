# SPDX-License-Identifier: AGPL-3.0-only
# sysmon: read-only host and container numbers for Studio's admin Status page (see sysmon.py).
FROM python:3.15-slim@sha256:0f67aa500f18586fe4e9bb124c4431661e28e5254fddab76027fc8b8fc751b8a
# every package pinned, dependencies too (constraints.txt: scripts/freeze-constraints.sh); a build-time ARG, so the
# running image's own pip is free
COPY constraints.txt /tmp/constraints.txt
ARG PIP_CONSTRAINT=/tmp/constraints.txt
RUN pip install --no-cache-dir "aiohttp==3.14.5"
COPY sysmon.py /opt/sysmon/sysmon.py
HEALTHCHECK --interval=15s --retries=5 CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:9100/healthz')"
CMD ["python", "/opt/sysmon/sysmon.py"]
