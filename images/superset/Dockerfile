# SPDX-License-Identifier: AGPL-3.0-only
FROM apache/superset:6.1.0-py311@sha256:95b060f3450f3314019700642c20d2149dc0e0b41d65c0ef8a1bd8018fbf385c

USER root
# every package pinned, dependencies too (constraints.txt: scripts/freeze-constraints.sh); a build-time ARG, so the
# running image's own pip is free
COPY constraints.txt /tmp/constraints.txt
ARG UV_CONSTRAINT=/tmp/constraints.txt
RUN . /app/.venv/bin/activate \
 && grep -Ev '^(pillow|cryptography|pyopenssl|msgpack|pyarrow)==' /tmp/constraints.txt > /tmp/constraints-first.txt \
 && UV_CONSTRAINT="${UV_CONSTRAINT:+/tmp/constraints-first.txt}" uv pip install --no-cache "trino[sqlalchemy]==0.340.0" "psycopg2-binary==2.9.13" "authlib==1.9.10"
# Superset's own image has older versions of these with known vulnerabilities: raised cleanly, and for packages where
# Superset 6.1.0 declares overly tight upper caps (Pillow <13, cryptography <47, msgpack <1.1, pyarrow <19) the fixed
# releases go in right after without that metadata check (same pattern as images/apps/Dockerfile).
RUN . /app/.venv/bin/activate \
 && UV_CONSTRAINT="${UV_CONSTRAINT:+/tmp/constraints-first.txt}" uv pip install --no-cache "apache_superset==6.1.0" \
      "brotli==1.2.1" "certifi==2026.11.20" "dnspython==2.9.2" \
      "geopy==2.5.0" "idna==3.22" "mako==1.4.3" "markdown==3.10.3" "paramiko==5.1.0" \
      "pyasn1==0.6.5" "pygments==2.21.0" "pyjwt==2.15.1" \
      "python-dotenv==1.2.4" "requests==2.34.2" "setuptools==84.2.1" "urllib3==2.8.1" "werkzeug==3.1.9" \
 && uv pip install --no-cache --no-deps \
      "pillow==13.0.0" "cryptography==50.0.2" "pyopenssl==26.5.1" "msgpack==1.2.4" "pyarrow==23.0.1" \
 && uv pip uninstall filelock \
 && rm -f /tmp/constraints-first.txt \
 && python -c "import sys, PIL, dns, cryptography, OpenSSL, msgpack, pyarrow, trino, authlib; \
      assert sys.version_info >= (3, 11); \
      assert PIL.__version__ == '13.0.0' and dns.__version__ == '2.9.2'; \
      assert cryptography.__version__ == '50.0.2' and OpenSSL.__version__ == '26.5.1'; \
      assert msgpack.__version__ == '1.2.4' and pyarrow.__version__ == '23.0.1'"
COPY superset_config.py poldrix_bootstrap.py /app/pythonpath/
COPY start.sh /app/poldrix-start.sh
# Poldrix's mark: the logo in the top left and the favicon (superset_config.py)
COPY poldrix.svg /app/superset/static/assets/images/poldrix.svg
# a report on a phone: its charts under each other (phone.js, in every page's head through Superset's own hook)
COPY phone.js head_custom_extra.html /app/superset/templates/
RUN chmod +x /app/poldrix-start.sh
USER superset

CMD ["/app/poldrix-start.sh"]
