# SPDX-License-Identifier: AGPL-3.0-only
# apps: workspace Streamlit apps (studio/app/apps.py). No network (compose: network_mode none): Studio reaches each app
# through a Unix socket on a volume (the runner relays it to the app's port on loopback), and an app reaches Studio only
# through Studio's apps socket there, with its viewer's session capability (read-only SQL as that viewer).
FROM python:3.13-slim@sha256:e48f59cdba69a3cbd9ed2cf0f348d90d45a8d350d98134cf1070bc106ee9ed90
# every package pinned, dependencies too (constraints.txt: scripts/freeze-constraints.sh); a build-time ARG, so the
# running image's own pip is free
COPY constraints.txt /tmp/constraints.txt
ARG PIP_CONSTRAINT=/tmp/constraints.txt
# Streamlit stays at 1.56: later versions can't listen on a Unix socket, which is how an app is kept to itself (runner.py).
# It asks for Pillow <13, whose image decoders have critical vulnerabilities: 13 goes in after it, without that check.
RUN grep -v '^pillow==' /tmp/constraints.txt > /tmp/constraints-first.txt \
 && PIP_CONSTRAINT=/tmp/constraints-first.txt pip install --no-cache-dir "streamlit==1.56.0" "plotly==5.24.1" "pyarrow==26.0.1" \
 && pip install --no-cache-dir --no-deps "pillow==13.0.0" \
 && python -c "import streamlit, plotly, pandas, altair"
COPY runner.py sandbox.py compat.py theme.py /opt/apps/
COPY geo /opt/apps/geo
COPY poldrix_app.py /usr/local/lib/python3.13/site-packages/poldrix_app.py
RUN python /opt/apps/theme.py
RUN python -m compileall -q /opt/apps /usr/local/lib/python3.13/site-packages/poldrix_app.py && chmod -R a+rX,go-w /opt/apps
HEALTHCHECK --interval=15s --retries=5 CMD ["python", "/opt/apps/runner.py", "check"]
CMD ["python", "/opt/apps/runner.py"]
