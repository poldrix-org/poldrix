# SPDX-License-Identifier: AGPL-3.0-only
# Minimal unprivileged DNS-intercepting proxy (CORE-02, zero third-party Python dependencies).
FROM python:3.13-slim@sha256:e48f59cdba69a3cbd9ed2cf0f348d90d45a8d350d98134cf1070bc106ee9ed90
RUN useradd -r -M -u 10001 -s /usr/sbin/nologin poldrixdns
COPY dns_proxy.py /srv/dns_proxy.py
USER 10001
ENTRYPOINT ["python3", "/srv/dns_proxy.py"]
