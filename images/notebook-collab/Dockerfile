# SPDX-License-Identifier: AGPL-3.0-only
# A workspace's co-editing server: the notebook image with real-time collaboration (jupyter-collaboration) and the
# rule that only the workspace's writers change things (poldrix_authorizer.py). JupyterHub starts it for poldrix-ws- users only;
# people's own servers keep the plain notebook image.
# BASE: the notebook image to build on, by an exact name (CI passes this commit's or a digest); no default, so a build
# never picks up whatever :latest is then
ARG BASE
FROM ${BASE}
COPY constraints.txt /tmp/constraints.txt
ARG PIP_CONSTRAINT=/tmp/constraints.txt
USER root
RUN pip install --no-cache-dir "jupyter-collaboration==5.0.4" \
 && find /opt/conda \( ! -user root -o ! -group root \) -exec chown -h root:root {} + \
 && find /opt/conda ! -type l -perm /022 -exec chmod go-w {} +
COPY poldrix_authorizer.py /opt/poldrix/poldrix_authorizer.py
COPY collab_config.py /tmp/collab_config.py
RUN cat /tmp/collab_config.py >> /etc/jupyter/jupyter_server_config.py && rm /tmp/collab_config.py \
 && chown -R root:root /opt/poldrix /etc/jupyter && chmod -R go-w /opt/poldrix /etc/jupyter && chmod -R a+rX /opt/poldrix
USER ${NB_UID}
