# SeaweedFS's CLI: Files shortcuts to S3 buckets are SeaweedFS remote mounts (weed shell)
FROM chrislusf/seaweedfs:4.58@sha256:f26673b1a6c7545d8b68f70513ebe07b71d2c5d1173357039e5b679bcb5ea168 AS seaweed

FROM python:3.15-slim@sha256:614f36057c9e5cc2d5e0f537d9e6986170e27bc010d05aefe969ab3e11da9f5f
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
