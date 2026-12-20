# SPDX-License-Identifier: AGPL-3.0-only
# The stack's one-off setup jobs (poldrix-init: deploy/init.sh; openmetadata-keys): Alpine with the few tools they use, in
# the image, so starting the stack downloads nothing (an `apk add` at every start would need the internet, which a restore
# may not have).
FROM alpine:3.22@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f
RUN apk add --no-cache curl jq postgresql-client openssl
