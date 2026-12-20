# 0004 · External tables and federated catalogs

## Context

Microsoft Fabric, among other platforms, lets a lakehouse show tables whose files live elsewhere (a Delta or Iceberg
table in outside storage), and lets a whole outside catalog appear as one (Unity Catalog, Glue, an Iceberg REST
catalog). In both, the SQL engine reads the outside storage or catalog itself.

In Poldrix, Trino is on `poldrix_query`, an internal network with no route to the internet: the engine that holds
every lakehouse's keys can't send data anywhere ([decision 0003](0003-security-hardening.md)). Doing either of the
above the same way means giving Trino a way out.

## Options considered

**A. Tables that live in Files (no change to Trino's network).**
- Delta tables in a lakehouse's Files, including Files shortcuts to S3 buckets (which SeaweedFS mounts into the
  platform's own storage), registered in place with Trino's Delta Lake connector. Delta's log uses relative paths, so a
  mounted copy reads fine.
- Iceberg tables registered with Lakekeeper's `register_table`, but only when their metadata points inside the
  platform's storage: outside Iceberg tables carry absolute `s3://their-bucket/…` paths, which a mount doesn't change.
- Effort: medium. It covers "my Delta tables are in a bucket" well.

**B. Federated catalogs and outside storage through the gateway.**
- Trino reaches allow-listed hosts only, through a forward proxy that platform admins control (as Configuration ›
  Gateway does for pipelines and notebooks).
- An "External catalog" item becomes a Trino catalog (Iceberg REST, Glue, Unity Catalog's Iceberg endpoint) with OPA
  rules so only the workspace's people read it.
- Effort: large. It reopens the door decision 0003 closed: the proxy, the allow-list and the credentials in Trino's
  catalog store all become things to protect.

**C. Copy, don't federate.**
- A notebook or pipeline reads the outside Delta or Iceberg table (deltalake, PyIceberg) and writes a lakehouse table
  on a schedule; copy jobs and mirrors for databases.
- Effort: small, a recipe and a template. No new attack surface.

## Decision

**C only.** Trino keeps no route out. Outside Delta and Iceberg tables come in as copies: a notebook's Snippets →
*Copy in from outside* has the two recipes (a Delta table from a bucket with the `deltalake` package, a table from an
Iceberg REST catalog with PyIceberg), and a pipeline schedules the notebook to keep the copy current. Databases come in
with copy jobs and mirrors. A and B are set aside.

## Consequences

- An outside table is a copy, as fresh as its schedule, not a live view of the source.
- Nothing about Trino's network changes; the copy runs in a pipeline run, under the same egress rules as any other.
