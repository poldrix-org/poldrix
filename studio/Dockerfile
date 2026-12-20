# SeaweedFS's CLI: Files shortcuts to S3 buckets are SeaweedFS remote mounts (weed shell)
FROM chrislusf/seaweedfs:4.54@sha256:4b42c212543a0acd4c0e675215ecdcaf62a186ef98def76c7e12701871222d15 AS seaweed

FROM python:3.13-slim@sha256:e48f59cdba69a3cbd9ed2cf0f348d90d45a8d350d98134cf1070bc106ee9ed90
COPY --from=seaweed /usr/bin/weed /usr/local/bin/weed
# git: workspaces' histories and external repositories (gitcmd.py)
RUN apt-get update && apt-get install -y --no-install-recommends git ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /srv/studio
COPY requirements.txt .
# every package pinned, dependencies too (constraints.txt: scripts/freeze-constraints.sh); a build-time ARG, so the
# running image's own pip is free
COPY constraints.txt /tmp/constraints.txt
ARG PIP_CONSTRAINT=/tmp/constraints.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY app ./app
RUN mkdir -p /data
EXPOSE 8000
# --timeout-graceful-shutdown: on a stop, streams still open (live views) are closed after 8 s, before Docker's 10 s
# kill, so the app's own shutdown runs (its background loops cancelled, writes finished) instead of being cut off
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--proxy-headers", "--forwarded-allow-ips", "*", "--timeout-graceful-shutdown", "8"]
