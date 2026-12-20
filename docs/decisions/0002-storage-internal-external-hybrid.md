# 0002 · Storage: internal, external, or per lakehouse

## Context

Poldrix keeps everything in its own SeaweedFS, behind an S3 API. Some organizations will want their data in their own
object storage (AWS S3, MinIO, …), for all of it or for some lakehouses. Iceberg tables (Lakekeeper, Trino, Spark,
PyIceberg) and MLflow already speak plain S3, so they can move to any S3 with STS, or to one without it through
Lakekeeper's remote signing. Three things stay tied to SeaweedFS: Files shortcuts to outside buckets (SeaweedFS remote
mounts), the notebooks' Files credentials on S3 servers without STS session policies, and backups (`seaweed-backup`).

## Decision

Three storage models, the first the default:

1. **Internal**: SeaweedFS holds everything.
2. **External**: the organization's S3 holds everything, with no SeaweedFS. It needs an S3 with STS, or Lakekeeper's
   remote signing for tables; Files shortcuts to buckets and backups need their own approach there.
3. **Hybrid, per lakehouse**: most lakehouses internal, some placed in an external bucket through an S3 connection
   (Lakekeeper has a storage profile per warehouse). Platform data (workspace notebooks, run outputs) stays internal.

Set aside: SeaweedFS as a write-back cache in front of an external bucket. Writes would reach the bucket
asynchronously, so an Iceberg commit could point at files the bucket doesn't have yet, and losing the cache would
corrupt tables. (For read-only data this is fine, and it's what Files shortcuts to buckets are.)

## Consequences

- **Built: internal only.** Every lakehouse lives in SeaweedFS.
- Studio's own file handling (Files, workspace notebooks, run outputs, deletions) goes through the S3 API
  (`studio/app/objstore.py`), not SeaweedFS's filer; notebooks and run outputs live under `_studio/` in the lakehouse
  bucket, and the S3 endpoint Studio and Trino's catalogs use is configuration (`STUDIO_S3_ENDPOINT`). That is the
  groundwork for the other two models.
- **Not built:** choosing internal or an S3 connection when a lakehouse is created (checked for STS or remote signing
  before it's accepted), and a fully external installation with its own answers for bucket shortcuts and backups.
