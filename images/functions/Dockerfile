# SPDX-License-Identifier: AGPL-3.0-only
# functions: runs user data functions (runner.py). No network (compose: network_mode none): Studio
# reaches it through a Unix socket on a volume only root can enter.
FROM python:3.13-slim@sha256:e48f59cdba69a3cbd9ed2cf0f348d90d45a8d350d98134cf1070bc106ee9ed90
# every package pinned, dependencies too (constraints.txt: scripts/freeze-constraints.sh); a build-time ARG, so the
# running image's own pip is free
COPY constraints.txt /tmp/constraints.txt
ARG PIP_CONSTRAINT=/tmp/constraints.txt
RUN pip install --no-cache-dir "pandas==2.3.3" "numpy==2.3.5" "python-dateutil==2.9.0.post0" "pydantic==2.12.5" \
 && python -m compileall -q /usr/local/lib/python3.13/site-packages || true
COPY runner.py child.py /opt/fn/
COPY lib /opt/fn/lib
RUN python -m compileall -q /opt/fn && chmod -R a+rX,go-w /opt/fn
HEALTHCHECK --interval=15s --retries=5 CMD ["python", "/opt/fn/runner.py", "check"]
CMD ["python", "/opt/fn/runner.py"]
