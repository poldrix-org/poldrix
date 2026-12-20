# SPDX-License-Identifier: AGPL-3.0-only
# models: real-time endpoints of registered ML models (studio/app/endpoints.py). Built FROM the notebook image (BASE) so the
# libraries that unpickle a model are the ones that trained it. No network (compose: network_mode none): Studio reaches it
# through a Unix socket on a volume, and hands it each model's files there.
# BASE: the notebook image to build on, by an exact name (CI passes this commit's or a digest); no default, so a build
# never picks up whatever :latest is then
ARG BASE
FROM ${BASE}
USER root
COPY runner.py child.py /opt/models/
RUN python -m compileall -q /opt/models && chmod -R a+rX,go-w /opt/models
HEALTHCHECK --interval=15s --retries=5 CMD ["python", "/opt/models/runner.py", "check"]
ENTRYPOINT []
CMD ["python", "/opt/models/runner.py"]
