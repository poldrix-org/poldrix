# SPDX-License-Identifier: AGPL-3.0-only
# MLflow tracking server + model registry (Fabric: ML experiments and ML models).
# Reached only through Studio (/mlflow), which signs people in; artifacts are proxied to S3.
FROM python:3.13-slim@sha256:e48f59cdba69a3cbd9ed2cf0f348d90d45a8d350d98134cf1070bc106ee9ed90
ARG MLFLOW_VERSION=3.18.0
# every package pinned, dependencies too (constraints.txt: scripts/freeze-constraints.sh); a build-time ARG, so the
# running image's own pip is free
COPY constraints.txt /tmp/constraints.txt
ARG PIP_CONSTRAINT=/tmp/constraints.txt
RUN pip install --no-cache-dir "mlflow==${MLFLOW_VERSION}" "psycopg2-binary==2.9.13" "boto3==1.44.9" \
 && useradd -u 1000 -m mlflow
COPY poldrix_gc.py poldrix_server.py /home/mlflow/
USER mlflow
WORKDIR /home/mlflow
EXPOSE 5000
HEALTHCHECK --interval=15s --retries=20 CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:5000/mlflow/health')"
