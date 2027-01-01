# SPDX-License-Identifier: AGPL-3.0-only
# Single-user notebook server spawned by JupyterHub (DockerSpawner).
# Spark 4.1 is the newest line Iceberg ships a runtime for.
FROM quay.io/jupyter/pyspark-notebook:spark-4.1.2@sha256:edec05f88e1ef33b2b13fb7a28b31a9aa6c0029ac07097f62fd95a726fd04c59

ARG ICEBERG_VERSION=1.12.0
ARG JUPYTERHUB_VERSION=6.3.0
# must match the Hadoop client jars shipped with Spark (hadoop-client-api-*.jar)
ARG HADOOP_VERSION=3.4.2
# hadoop-aws uses the AWS SDK v2 classes inside iceberg-aws-bundle, plus the transfer manager (same version)
ARG AWS_SDK_VERSION=2.54.17
# OpenLineage: Spark reports what each write read (studio/app/openlineage.py)
ARG OPENLINEAGE_VERSION=1.55.0
# Spark's Kafka source (streaming Spark job definitions read eventstreams: poldrix.read_eventstream), with the kafka-clients /
# commons-pool2 versions that Spark release was built with. 4.1.3 on the image's Spark 4.1.2 (tried: SCRAM, restarts from
# checkpoints into Iceberg): 4.1.2's source fails a query's first batch after a restart (KafkaMicroBatchStream.metrics,
# Some(null)), fixed in 4.1.3
ARG SPARK_KAFKA_VERSION=4.1.3
ARG KAFKA_CLIENTS_VERSION=3.9.1
ARG COMMONS_POOL2_VERSION=2.12.1

USER root
# the jars' sha256 (jars.sha256; checked against Maven Central's sha1 when pinned): a bumped
# version needs its line there too, or the build stops
COPY jars.sha256 /tmp/jars.sha256
RUN cd "${SPARK_HOME}/jars" \
 && base=https://repo1.maven.org/maven2/org/apache/iceberg \
 && curl -fsSLO "$base/iceberg-spark-runtime-4.1_2.13/${ICEBERG_VERSION}/iceberg-spark-runtime-4.1_2.13-${ICEBERG_VERSION}.jar" \
 && curl -fsSLO "$base/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar" \
 && curl -fsSLO "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar" \
 && curl -fsSLO "https://repo1.maven.org/maven2/software/amazon/awssdk/s3-transfer-manager/${AWS_SDK_VERSION}/s3-transfer-manager-${AWS_SDK_VERSION}.jar" \
 && curl -fsSLO "https://repo1.maven.org/maven2/software/amazon/awssdk/apache-client/${AWS_SDK_VERSION}/apache-client-${AWS_SDK_VERSION}.jar" \
 && curl -fsSLO "https://repo1.maven.org/maven2/io/openlineage/openlineage-spark_2.13/${OPENLINEAGE_VERSION}/openlineage-spark_2.13-${OPENLINEAGE_VERSION}.jar" \
 && curl -fsSLO "https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.13/${SPARK_KAFKA_VERSION}/spark-sql-kafka-0-10_2.13-${SPARK_KAFKA_VERSION}.jar" \
 && curl -fsSLO "https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.13/${SPARK_KAFKA_VERSION}/spark-token-provider-kafka-0-10_2.13-${SPARK_KAFKA_VERSION}.jar" \
 && curl -fsSLO "https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar" \
 && curl -fsSLO "https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/${COMMONS_POOL2_VERSION}/commons-pool2-${COMMONS_POOL2_VERSION}.jar" \
 && sha256sum -c /tmp/jars.sha256 && rm /tmp/jars.sha256
USER ${NB_UID}

# every package pinned, dependencies too (constraints.txt: scripts/freeze-constraints.sh); a build-time ARG, so the
# running image's own pip is free
COPY constraints.txt /tmp/constraints.txt
ARG PIP_CONSTRAINT=/tmp/constraints.txt
RUN pip install --no-cache-dir \
      "jupyterhub==${JUPYTERHUB_VERSION}" \
      "pyiceberg[pyarrow,s3fs]==0.12.0" \
      "trino==0.340.0" \
      "duckdb==2.0.1" \
      "polars==2.1.0" \
      "httpx==0.28.1" \
      "mlflow-skinny==3.18.0" \
      "skops==0.16.0" \
      "flaml==2.7.0" \
      "lightgbm==4.6.0" \
      "xgboost-cpu==3.4.0" \
      "psycopg[binary]==3.3.9" \
      "jupyter-server-proxy==4.6.1" \
      "setuptools==84.2.1"
# psycopg: the workspace's SQL databases (sqldb.py) and other Postgres from notebooks.
# skops: MLflow 3's default format for scikit-learn-API models (LightGBM's LGBMClassifier too);
# without it autologged models are logged empty. flaml + lightgbm: AutoML (a table's Train a model, automl.py);
# flaml imports xgboost whatever the estimators: its CPU-only build (5 MB, not the GPU one's hundreds)

# The Python install belongs to root (why: below). Here, before the files that change often: changing the owner of everything
# writes it all again as a layer of 2.7 GB, at every rebuild if it came after them.
USER root
RUN chown -R root:root /opt/conda && chmod -R go-w /opt/conda
USER ${NB_UID}

COPY --chown=${NB_UID}:${NB_GID} poldrix.py poldrix_contents.py poldrix_session.py poldrix_progress.py poldrix_sparkwatch.py poldrix_wrangler.py poldrix_display.py poldrix_ai.py poldrix_envs.py poldrix_runrecord.py poldrix_sparkjob.py poldrix_advisor.py poldrix_sync.py poldrix_tables.py poldrix_shared_spark.py poldrix_viewsec.py /opt/poldrix/
COPY --chown=${NB_UID}:${NB_GID} synapse /opt/poldrix/synapse
# Fabric's notebookutils / mssparkutils (fs, notebook.run/exit, credentials, lakehouse, runtime)
COPY --chown=${NB_UID}:${NB_GID} notebookutils /opt/poldrix/notebookutils
COPY --chown=${NB_UID}:${NB_GID} mssparkutils /opt/poldrix/mssparkutils
# Same paths the image's start hook adds, set statically so `docker exec` and services see them too.
ENV PYTHONPATH=/opt/poldrix:/usr/local/spark/python:/usr/local/spark/python/lib/py4j-0.10.9.9-src.zip \
    PYSPARK_PYTHONPATH_SET=1
# The shared Spark session (poldrix_shared_spark): Spark Connect's server ships with Spark 4.1 and its Python client's
# packages (grpcio, grpcio-status, googleapis-common-protos, zstandard) with the base image; stop the build if a newer base
# lost either
RUN ls "${SPARK_HOME}"/jars/spark-connect_*.jar >/dev/null \
 && python -c "from pyspark.sql.connect.utils import check_dependencies; check_dependencies('pyspark.sql.connect')"
# JupyterLab defaults for everyone (lab-overrides.json): no "get notified about Jupyter news?"
# prompt, no update check, a Run button in each cell's toolbar. poldrix-tips.js shows hover labels
# below buttons instead of at the mouse pointer; poldrix-embed.js keeps an embedded JupyterLab out of
# the browser history (Back leaves Studio's notebook page). Both inlined into JupyterLab's page.
# VS Code in the browser: code-server, started on demand by jupyter-server-proxy behind the server's own sign-in
# (poldrix_vscode.json: JupyterLab's launcher and <server>/vscode/), on the same files and Python. Its extensions are a
# curated set baked in here, pinned and checksummed (code-server.sha256), read-only; the marketplace is off inside.
ARG CODE_SERVER_VERSION=4.145.2
USER root
COPY code-server.sha256 /tmp/cs/code-server.sha256
RUN cd /tmp/cs \
 && curl -fsSLO "https://github.com/coder/code-server/releases/download/v${CODE_SERVER_VERSION}/code-server-${CODE_SERVER_VERSION}-linux-amd64.tar.gz" \
 && curl -fsSL -o ms-python.python-2026.4.0.vsix https://open-vsx.org/api/ms-python/python/2026.4.0/file/ms-python.python-2026.4.0.vsix \
 && curl -fsSL -o "ms-python.debugpy-2026.4.0@linux-x64.vsix" "https://open-vsx.org/api/ms-python/debugpy/linux-x64/2026.4.0/file/ms-python.debugpy-2026.4.0@linux-x64.vsix" \
 && curl -fsSL -o ms-toolsai.jupyter-2025.9.1.vsix https://open-vsx.org/api/ms-toolsai/jupyter/2025.9.1/file/ms-toolsai.jupyter-2025.9.1.vsix \
 && sha256sum -c code-server.sha256 \
 && mkdir -p /opt/code-server/extensions \
 && tar -xzf "code-server-${CODE_SERVER_VERSION}-linux-amd64.tar.gz" -C /opt/code-server --strip-components=1 \
 && for x in *.vsix; do /opt/code-server/bin/code-server --user-data-dir /tmp/cs/data --extensions-dir /opt/code-server/extensions --install-extension "/tmp/cs/$x"; done \
 && { cp "$(find /opt/code-server -name favicon.svg -path "*media*" | head -1)" /opt/code-server/vscode.svg || true; } \
 && chown -R root:root /opt/code-server && chmod -R go-w /opt/code-server \
 && cd / && rm -rf /tmp/cs
# (a server's settings come from jupyter_server_config.py: its config.d only switches extensions on)
COPY poldrix_vscode.json /etc/jupyter/poldrix_vscode.json
COPY --chmod=755 poldrix-code-server.sh /opt/code-server/poldrix-code-server.sh
RUN printf '\n# poldrix: VS Code in the browser, started by jupyter-server-proxy\nimport json as _j\nc.ServerProxy.servers = _j.load(open("/etc/jupyter/poldrix_vscode.json"))["ServerProxy"]["servers"]  # noqa: F821\n' \
      >> /etc/jupyter/jupyter_server_config.py
COPY lab-overrides.json /opt/conda/share/jupyter/lab/settings/overrides.json
# poldrix_session: GET <server>/poldrix/session (memory, kernels, Spark) for Studio's session chip
COPY jupyter_server_config.d/poldrix_session.json /etc/jupyter/jupyter_server_config.d/poldrix_session.json
COPY poldrix-tips.js poldrix-embed.js inline_lab_scripts.py /tmp/poldrix-lab/
RUN python3 /tmp/poldrix-lab/inline_lab_scripts.py /opt/conda/share/jupyter/lab/static/index.html /tmp/poldrix-lab/poldrix-embed.js /tmp/poldrix-lab/poldrix-tips.js \
 && rm -rf /tmp/poldrix-lab
USER ${NB_UID}

# Nothing code in a notebook can change for later kernels:
# * PYTHONSAFEPATH: Python doesn't put the current folder first on sys.path. Kernels start in
#   /home/jovyan/work (the persistent volume), so a module planted there (pandas.py, poldrix.py)
#   would otherwise run in every later kernel, across restarts and image updates. The kernel
#   adds a private notebook's own sub-folder back, at the END of sys.path (kernel_path.py):
#   neighbouring helper .py files still import, but can't shadow an installed module.
# * The platform's code and the Python install are root's: /opt/conda (incl. site-packages),
#   /opt/poldrix, /etc/jupyter, /etc/ipython (the image left them writable by group users).
#   `%pip install` falls back to ~/.local (per server, gone at restart, as before).
# * No setuid binaries (sudo, su, mount, ...): with no-new-privileges and no capabilities in the
#   container (DockerSpawner, via docker-guard) they're dead weight and a root path otherwise.
ENV PYTHONSAFEPATH=1
USER root
COPY kernel_path.py /etc/ipython/poldrix_kernel_path.py
COPY kernel_defaults.py /etc/ipython/poldrix_kernel_defaults.py
# Kernels (poldrix.kernel_mode): PySpark (python3, the default), Python without Spark, Spark SQL
COPY kernels/ /tmp/poldrix-kernels/
RUN python3 /tmp/poldrix-kernels/install.py && rm -rf /tmp/poldrix-kernels
RUN printf '\n# poldrix: a private notebook'"'"'s own sub-folder at the end of sys.path; lh / spark / %%%%sql ready (see Dockerfile)\nc.InteractiveShellApp.exec_files = ["/etc/ipython/poldrix_kernel_path.py", "/etc/ipython/poldrix_kernel_defaults.py"]  # noqa: F821\n' \
      >> /etc/ipython/ipython_kernel_config.py \
 && chown -R root:root /opt/poldrix /etc/jupyter /etc/ipython \
 && chmod -R go-w /opt/poldrix /etc/jupyter /etc/ipython \
 && find /opt/conda \( ! -user root -o ! -group root \) -exec chown -h root:root {} + \
 && find /opt/conda ! -type l -perm /022 -exec chmod go-w {} + \
 && [ -z "$(find /opt/conda /opt/poldrix /etc/jupyter /etc/ipython \( ! -user root -o ! -group root -o \( ! -type l -perm /022 \) \) -print -quit)" ] \
 && chmod -R a+rX /opt/poldrix \
 && find / -xdev -type f -perm /6000 -exec chmod a-s {} + \
 && mkdir -p "/home/${NB_USER}/.local/lib/python3.13/site-packages" \
 && chown -R "${NB_UID}:${NB_GID}" "/home/${NB_USER}/.local"
USER ${NB_UID}
