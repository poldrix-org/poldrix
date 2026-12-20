# SPDX-License-Identifier: AGPL-3.0-only
# sysmon: read-only host and container numbers for Studio's admin Status page (see sysmon.py).
FROM python:3.13-slim@sha256:e48f59cdba69a3cbd9ed2cf0f348d90d45a8d350d98134cf1070bc106ee9ed90
# every package pinned, dependencies too (constraints.txt: scripts/freeze-constraints.sh); a build-time ARG, so the
# running image's own pip is free
COPY constraints.txt /tmp/constraints.txt
ARG PIP_CONSTRAINT=/tmp/constraints.txt
RUN pip install --no-cache-dir "aiohttp==3.12.15"
COPY sysmon.py /opt/sysmon/sysmon.py
HEALTHCHECK --interval=15s --retries=5 CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:9100/healthz')"
CMD ["python", "/opt/sysmon/sysmon.py"]
