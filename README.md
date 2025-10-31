# MinIO → Azure Blob Storage Migration

This repository contains a small Node.js script, `transfer-minio-to-azure.js`, that streams objects from MinIO buckets into Azure Blob Storage containers (container names match bucket names). It's useful for one-time migrations or backups when moving data from a self-hosted S3-compatible MinIO deployment into Azure Blob Storage.

## Why this script exists

- MinIO exposes an S3-compatible API which isn't directly compatible with Azure Blob Storage. This script performs a streaming copy of objects from MinIO to Azure while preserving object names and avoiding downloading entire objects to disk.
- It supports batching and parallel uploads to maximize throughput while keeping memory usage low.
- Simple logging is provided (logs written to `./logs/`) so you can audit which objects were uploaded, skipped, or errored.

## Features

- Streams objects directly from MinIO to Azure (no temporary full-file storage).
- Skips objects that already exist in the Azure container.
- Batch processing and configurable parallelism.
- JSON-formatted log file per run in `./logs/`.

## Prerequisites

- Node.js 12+ (preferably recent LTS)
- MinIO server accessible from the machine running the script
- An Azure Storage account connection string with permission to create containers and upload blobs

## Installation

1. Install dependencies:

```bash
npm install
# or explicitly if package.json is not present:
npm i minio @azure/storage-blob dotenv
```

2. Create a `.env` file in the same directory as the script with the required environment variables (example below).

## Environment variables

The script reads configuration from environment variables (it uses `dotenv`):

- `MINIO_ENDPOINT` (required) — hostname or IP of MinIO server
- `MINIO_PORT` — port of MinIO server (optional)
- `MINIO_USE_SSL` — `true` or `false` (optional, defaults to false)
- `MINIO_ACCESS_KEY` (required)
- `MINIO_SECRET_KEY` (required)
- `AZURE_CONNECTION_STRING` (required) — Azure Storage connection string
- `BUCKETS_TO_TRANSFER` — comma-separated bucket names to transfer (optional). If omitted, all MinIO buckets are transferred.
- `BATCH_SIZE` — number of objects per batch (optional, default: 50)
- `PARALLEL_UPLOADS` — concurrent uploads per batch (optional, default: 10)

### Example `.env`

```
MINIO_ENDPOINT=minio.example.local
MINIO_PORT=9000
MINIO_USE_SSL=false
MINIO_ACCESS_KEY=yourminioaccesskey
MINIO_SECRET_KEY=yourminiosecretkey

AZURE_CONNECTION_STRING=DefaultEndpointsProtocol=https;AccountName=...;AccountKey=...;EndpointSuffix=core.windows.net

# Optional: limit to specific buckets
BUCKETS_TO_TRANSFER=bucket1,bucket2

# Optional tuning
BATCH_SIZE=50
PARALLEL_UPLOADS=10
```

## Usage

Run the script with Node.js from the repository root:

```bash
node transfer-minio-to-azure.js
```

The script will log progress to the console and write a JSON log file to `./logs/` named like `migration-YYYY-MM-DDTHH-MM-SS-msZ.log`.

Exit codes:
- `0` — all buckets transferred with no errors
- `1` — one or more buckets or objects failed during migration

## Notes and recommendations

- Test with a small bucket first and validate objects in Azure before a full migration.
- Consider network bandwidth and Azure ingress/egress costs.
- For very large objects (multi-GB), you may need to tune Azure upload concurrency and MinIO read buffering.
- The script currently preserves object names but does not copy metadata or ACLs. If you need metadata preserved, the script needs to be extended.

## Troubleshooting

- Check `./logs/` for the JSON-formatted run log.
- Ensure the Azure connection string is valid and has permissions to create containers and upload blobs.
- If objects appear skipped unexpectedly, confirm whether the blob already exists in Azure.

## Next steps / improvements

- Add retries for transient upload errors.
- Preserve object metadata (content-type, metadata) during copy.
- Add a dry-run mode that lists actions without uploading.