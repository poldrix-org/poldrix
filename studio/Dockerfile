# SeaweedFS's CLI: Files shortcuts to S3 buckets are SeaweedFS remote mounts (weed shell)
FROM chrislusf/seaweedfs:4.59@sha256:99e4fa17c0e5e449e75faa67957a6216b4c342f9c5ab868474c25d5f028c3aef AS seaweed

FROM python:3.15-slim@sha256:0f67aa500f18586fe4e9bb124c4431661e28e5254fddab76027fc8b8fc751b8a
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
