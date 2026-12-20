# 0003 · Security hardening

## Context

People's code (notebooks, pipeline runs) runs on the platform next to services that hold every lakehouse's keys. A
token, a cookie or an internal service within reach of that code would give it more than its person may have. Five
measures close the main paths.

## Decision

1. **Notebook code gets short-lived access tokens only.** The offline refresh token stays in the hub; notebooks ask a
   small hub service for a current access token. (Not chosen: also capping offline sessions, which would expire
   personal access tokens and idle sign-ins.)
2. **One address per person for notebook servers is possible** (`<user>.<NOTEBOOKS_HOST>`), so the admin single sign-on
   cookie never reaches a notebook server.
3. **Keycloak's master realm and admin console are reachable from chosen addresses only** (`ADMIN_SOURCES`, blocked at
   Traefik for everyone else), with brute-force protection on. Everyday sign-in (realm `poldrix`) is unaffected.
4. **Scoped storage keys**: MLflow only its `_mlflow/` folder, Trino and Studio without admin rights.
5. **Network segmentation**: services that have no sign-in of their own sit on internal networks that only their
   callers join.

Private S3 servers are refused for Files shortcuts unless a platform admin allows the host and port under
Configuration › Gateway (and sets `SEAWEED_REMOTE_ALLOW_PRIVATE=true` for the storage servers' own check).

## Consequences

1. The hub serves `/hub/api/poldrix/token` (scope `custom:poldrix:token`); notebook servers and users don't hold
   `admin:auth_state`. The end-to-end tests check that notebook code can't read the refresh token.
2. Per-person addresses are a setting, off by default: `NOTEBOOKS_USER_SUBDOMAINS=true` with a `NOTEBOOKS_HOST` outside
   `<domain>`, which needs DNS and a wildcard certificate for that host. Co-editing notebooks needs it.
3. Traefik guards `auth.<domain>`'s `/admin` and `/realms/master` by source address; the master realm locks out repeated
   failed sign-ins.
4. MLflow (`_mlflow/*` only), Trino and Studio (the bucket, no admin rights) have storage identities of their own.
5. The networks and their members are listed in [architecture.md](../architecture.md#networks-and-the-gateway) and
   [security.md](../security.md#the-network). Among them: `poldrix_storage` (SeaweedFS master, volume and filer, with
   the S3 gateway, the backup, Studio and Traefik), `poldrix_opa` (OPA, with Trino, Lakekeeper, Studio and Traefik),
   `poldrix_search` (OpenSearch, with OpenMetadata), `poldrix_query` (Trino, without a route out) and `poldrix_docker`
   (docker-guard, with Studio and JupyterHub).

**Accepted residual risk:** OPA and the SeaweedFS filer have no authentication of their own, and are protected by
network membership only. Trino's OPA plugin can't send a token, and signing the filer's requests would put its key in
every filer client and in the admin interface behind single sign-on.
