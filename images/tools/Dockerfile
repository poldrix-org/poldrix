# SPDX-License-Identifier: AGPL-3.0-only
# The stack's one-off setup jobs (poldrix-init: deploy/init.sh; openmetadata-keys): Alpine with the few tools they use, in
# the image, so starting the stack downloads nothing (an `apk add` at every start would need the internet, which a restore
# may not have).
FROM alpine:3.25@sha256:deacde40308b959536d03736c06b3d40e090189155a25fe244ec5c606cf9dc2e
RUN apk add --no-cache curl jq postgresql-client openssl
