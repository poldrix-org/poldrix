# SPDX-License-Identifier: AGPL-3.0-only
FROM apache/superset:6.1.0@sha256:16b50bbef6648912a79e3293d418fefa743ce555d36c5af6b85d859119ed7f88

USER root
# every package pinned, dependencies too (constraints.txt: scripts/freeze-constraints.sh); a build-time ARG, so the
# running image's own pip is free
COPY constraints.txt /tmp/constraints.txt
ARG UV_CONSTRAINT=/tmp/constraints.txt
RUN . /app/.venv/bin/activate \
 && uv pip install --no-cache "trino[sqlalchemy]==0.340.0" "psycopg2-binary==2.9.13" "authlib==1.9.10"
COPY superset_config.py poldrix_bootstrap.py /app/pythonpath/
COPY start.sh /app/poldrix-start.sh
# Poldrix's mark: the logo in the top left and the favicon (superset_config.py)
COPY poldrix.svg /app/superset/static/assets/images/poldrix.svg
RUN chmod +x /app/poldrix-start.sh
USER superset

CMD ["/app/poldrix-start.sh"]
