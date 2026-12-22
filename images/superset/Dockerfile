# SPDX-License-Identifier: AGPL-3.0-only
FROM apache/superset:6.1.0@sha256:16b50bbef6648912a79e3293d418fefa743ce555d36c5af6b85d859119ed7f88

USER root
# every package pinned, dependencies too (constraints.txt: scripts/freeze-constraints.sh); a build-time ARG, so the
# running image's own pip is free
COPY constraints.txt /tmp/constraints.txt
ARG UV_CONSTRAINT=/tmp/constraints.txt
RUN . /app/.venv/bin/activate \
 && uv pip install --no-cache "trino[sqlalchemy]==0.340.0" "psycopg2-binary==2.9.13" "authlib==1.9.10"
# Superset's own image has older versions of these with known vulnerabilities: raised as far as Superset's limits allow
# (cryptography <47, pyarrow <19, msgpack <1.1: docs/security.md, "Known vulnerabilities"). A newer Superset image: drop what it has.
RUN . /app/.venv/bin/activate \
 && uv pip install --no-cache "apache_superset==6.1.0" \
      "brotli==1.2.1" "certifi==2026.11.20" "cryptography==46.0.7" "dnspython==2.8.0" \
      "geopy==2.5.0" "idna==3.22" "mako==1.4.3" "markdown==3.10.3" "paramiko==5.1.0" "pillow==12.3.0" \
      "pyarrow==18.1.0" "pyasn1==0.6.5" "pygments==2.21.0" "pyjwt==2.15.1" "pyopenssl==26.2.0" \
      "python-dotenv==1.2.4" "requests==2.34.2" "setuptools==84.2.1" "urllib3==2.8.1" "werkzeug==3.1.9" \
 && uv pip uninstall filelock   # (nothing in Superset uses it, and Python 3.10 has no fixed version)
COPY superset_config.py poldrix_bootstrap.py /app/pythonpath/
COPY start.sh /app/poldrix-start.sh
# Poldrix's mark: the logo in the top left and the favicon (superset_config.py)
COPY poldrix.svg /app/superset/static/assets/images/poldrix.svg
RUN chmod +x /app/poldrix-start.sh
USER superset

CMD ["/app/poldrix-start.sh"]
