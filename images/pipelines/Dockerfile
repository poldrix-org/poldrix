# SPDX-License-Identifier: AGPL-3.0-only
# A pipeline run (one container per run, started by Studio: studio/app/launcher.py): the notebook image (Spark,
# PyIceberg, Trino, poldrix helpers) plus papermill and the sources' clients.
# BASE: the notebook image to build on, by an exact name (CI passes this commit's or a digest); no default, so a build
# never picks up whatever :latest is then
ARG BASE
FROM ${BASE}
# the notebook image's Python install belongs to root (nothing user code can change): install as root
USER root
# every package pinned, dependencies too (constraints.txt: scripts/freeze-constraints.sh); a build-time ARG, so the
# running image's own pip is free
COPY constraints.txt /tmp/constraints.txt
ARG PIP_CONSTRAINT=/tmp/constraints.txt
RUN pip install --no-cache-dir \
      "papermill==2.7.0" \
      "psycopg[binary]==3.3.9" "pymysql==1.2.4" "pymssql==2.4.6" "mysql-replication==1.0.17" \
      "confluent-kafka==2.6.1" "paho-mqtt==2.1.0" "pika==1.3.2" "boto3==1.43.117" "paramiko==5.1.0"
# the headless browser of report subscriptions (only started by a `report` step, as `runner`)
ENV PLAYWRIGHT_BROWSERS_PATH=/opt/playwright
RUN pip install --no-cache-dir "playwright==1.65.0" \
 && playwright install --with-deps --only-shell chromium && chmod -R a+rX /opt/playwright \
 && rm -rf /var/lib/apt/lists/*
# The run process (cwd /opt/poldrix-run, which user code running as `runner` can't write) needs no PYTHONSAFEPATH: off
# for it. User code (kernels, scripts) gets it back through the sandbox environment (poldrix_pipelines._sandbox).
ENV PYTHONSAFEPATH=
RUN mkdir -p /opt/poldrix-run && chown -R ${NB_UID}:${NB_GID} /opt/poldrix-run
# User code (notebook kernels, script steps) runs as `runner`, a separate user: the run
# process's environment and memory (its connection key) are then out of its reach. The run
# user may start only /opt/poldrix/sandbox-run as runner, nothing else.
COPY sandbox/sandbox-run sandbox/sandbox-kernel /opt/poldrix/
COPY sandbox/kernel.json /usr/local/share/jupyter/kernels/poldrix-sandbox/kernel.json
# runner is NOT in group `users`: the base image leaves /opt/conda and /home/jovyan writable by
# that group, and a .pth file planted there would run in the next Python process of the run
# user. Work directories are shared through group poldrix-sbx (jovyan + runner) instead.
RUN groupadd --gid 1501 poldrix-sbx \
 && useradd --uid 1500 --gid poldrix-sbx --create-home --shell /usr/sbin/nologin runner \
 && usermod -aG poldrix-sbx ${NB_USER} \
 && chmod 755 /opt/poldrix/sandbox-run /opt/poldrix/sandbox-kernel \
 && printf 'Defaults:%s !requiretty\n%s ALL=(runner) NOPASSWD: /opt/poldrix/sandbox-run\n' "${NB_USER}" "${NB_USER}" \
      > /etc/sudoers.d/poldrix-sandbox \
 && chmod 440 /etc/sudoers.d/poldrix-sandbox && visudo -cf /etc/sudoers.d/poldrix-sandbox \
 && chmod u+s /usr/bin/sudo
# (the notebook image strips setuid bits; sudo is the one way into the sandbox. Runs drop every
# capability except SETUID/SETGID/AUDIT_WRITE, which sudo needs: studio/app/launcher.py.)
USER ${NB_UID}
COPY --chown=${NB_UID}:${NB_GID} poldrix_pipelines /opt/poldrix/poldrix_pipelines
# the template sandbox, the same file Studio checks templates with: one source, studio/app/pipeline_templates.py
# (build with --build-context studio-app=studio/app)
COPY --from=studio-app --chown=${NB_UID}:${NB_GID} pipeline_templates.py /opt/poldrix/poldrix_pipelines/templates.py
WORKDIR /opt/poldrix-run
# (the notebook image's JupyterLab health check doesn't apply here)
HEALTHCHECK NONE
# The image's start hooks aren't needed for a run.
ENTRYPOINT []
CMD ["python", "-m", "poldrix_pipelines.run"]
