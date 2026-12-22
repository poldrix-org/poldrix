# SPDX-License-Identifier: AGPL-3.0-only
FROM quay.io/jupyterhub/jupyterhub:6.3.0@sha256:c69819e439a77d718ae9dab0e736953996fad1664d979602fa318e62b0d1197d

# every package pinned, dependencies too (constraints.txt: scripts/freeze-constraints.sh); a build-time ARG, so the
# running image's own pip is free
COPY constraints.txt /tmp/constraints.txt
ARG PIP_CONSTRAINT=/tmp/constraints.txt
RUN pip install --no-cache-dir \
      "oauthenticator==17.5.0" \
      "dockerspawner==14.0.0" \
      "jupyterhub-idle-culler==2.0.0"

COPY jupyterhub_config.py /srv/jupyterhub/jupyterhub_config.py
COPY poldrix.svg /srv/jupyterhub/poldrix.svg
WORKDIR /srv/jupyterhub
CMD ["jupyterhub", "-f", "/srv/jupyterhub/jupyterhub_config.py"]
