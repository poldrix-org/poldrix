# SPDX-License-Identifier: AGPL-3.0-only
# Periodic metadata ingestion into OpenMetadata (no Airflow): lakehouses (via Trino),
# reports (Superset), event streams (Kafka).
FROM python:3.15-slim@sha256:0f67aa500f18586fe4e9bb124c4431661e28e5254fddab76027fc8b8fc751b8a
# every package pinned, dependencies too (constraints.txt: scripts/freeze-constraints.sh); a build-time ARG, so the
# running image's own pip is free
COPY constraints.txt /tmp/constraints.txt
ARG PIP_CONSTRAINT=/tmp/constraints.txt
RUN pip install --no-cache-dir "openmetadata-ingestion[trino,kafka,postgres]==2.0.9.0" "requests==2.34.2"
COPY sync.py /opt/poldrix/sync.py
WORKDIR /opt/poldrix
CMD ["python", "-u", "/opt/poldrix/sync.py"]
