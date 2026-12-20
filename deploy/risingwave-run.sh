#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# RisingWave's log, with the values of secret settings blanked. RisingWave 3.1 writes a failing sink's settings to its log
# with its secrets already filled in ("unable to build coordinator with param SinkParam { … properties:
# {"catalog.credential": "<client id>:<secret>" …"; thousands of times a day while a sink can't reach its
# catalog), and there's no setting that stops it. So its output goes through sed: a "name": "value" or name = 'value'
# whose name says it's a secret (credential, password, secret, token, private, api key) keeps its name, the value
# becomes [redacted]; so does what follows "Bearer ". RisingWave stays process 1 (exec), so docker stop reaches it.
exec "${RW_BIN:-/risingwave/bin/risingwave}" "$@" > >(exec sed -u -E \
  -e 's/("[A-Za-z0-9_.-]*(credential|password|passwd|secret|token|private|api[._-]?key)[A-Za-z0-9_.-]*"[[:space:]]*:[[:space:]]*")([^"\\]|\\.)*"/\1[redacted]"/gI' \
  -e "s/(\\b[A-Za-z0-9_.-]*(credential|password|passwd|secret|token|private|api[._-]?key)[A-Za-z0-9_.-]*[[:space:]]*=[[:space:]]*)'[^']*'/\\1'[redacted]'/gI" \
  -e 's/(bearer[[:space:]]+)[A-Za-z0-9._~+\/=-]{8,}/\1[redacted]/gI') 2>&1
