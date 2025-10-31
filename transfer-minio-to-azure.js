/**
 * transfer-minio-to-azure.js
 *
 * Streams all objects from MinIO buckets into Azure Blob Storage containers
 * with the same container name.
 *
 * Uses environment variables from a .env file for credentials.
 *
 * Dependencies:
 *   npm i minio @azure/storage-blob dotenv
 */

require('dotenv').config();
const { Minio } = require('minio'); // minio package provides Minio class
const { BlobServiceClient } = require('@azure/storage-blob');
const { pipeline } = require('stream');
const { promisify } = require('util');

const pipelineAsync = promisify(pipeline);

const {
  MINIO_ENDPOINT,
  MINIO_PORT,
  MINIO_USE_SSL,
  MINIO_ACCESS_KEY,
  MINIO_SECRET_KEY,
  AZURE_CONNECTION_STRING,
  BUCKETS_TO_TRANSFER,
} = process.env;

if (!MINIO_ENDPOINT || !MINIO_ACCESS_KEY || !MINIO_SECRET_KEY || !AZURE_CONNECTION_STRING) {
  console.error('Missing one of required env vars: MINIO_ENDPOINT, MINIO_ACCESS_KEY, MINIO_SECRET_KEY, AZURE_CONNECTION_STRING');
  process.exit(1);
}

// Create MinIO client
const minioClient = new Minio({
  endPoint: MINIO_ENDPOINT,
  port: MINIO_PORT ? parseInt(MINIO_PORT, 10) : undefined,
  useSSL: String(MINIO_USE_SSL).toLowerCase() === 'true',
  accessKey: MINIO_ACCESS_KEY,
  secretKey: MINIO_SECRET_KEY,
});

// Create Azure client
const blobServiceClient = BlobServiceClient.fromConnectionString(AZURE_CONNECTION_STRING);

// Helper: promisify listBuckets
function listBucketsAsync() {
  return new Promise((resolve, reject) => {
    minioClient.listBuckets((err, buckets) => {
      if (err) return reject(err);
      resolve(buckets || []);
    });
  });
}

// Helper: list objects in bucket using listObjectsV2 (returns array)
function listObjectsInBucket(bucketName) {
  return new Promise((resolve, reject) => {
    const objects = [];
    const objectsStream = minioClient.listObjectsV2(bucketName, '', true);

    objectsStream.on('data', obj => {
      // obj: { name, size, ... }
      objects.push(obj);
    });
    objectsStream.on('error', err => reject(err));
    objectsStream.on('end', () => resolve(objects));
  });
}

// Helper: ensure container exists in Azure (creates if not)
async function ensureAzureContainer(containerName) {
  const containerClient = blobServiceClient.getContainerClient(containerName);
  const exists = await containerClient.exists();
  if (!exists) {
    await containerClient.create();
    console.log(`Created Azure container: ${containerName}`);
  }
  return containerClient;
}

// Copy single object: stream from MinIO -> uploadStream to Azure
async function transferObject(bucketName, objectName, containerClient) {
  return new Promise((resolve, reject) => {
    const blockBlobClient = containerClient.getBlockBlobClient(objectName);

    (async () => {
      try {
        // Step 1: Check if blob already exists
        const exists = await blockBlobClient.exists();
        if (exists) {
          console.log(`(skip) ${objectName} already exists in Azure`);
          return resolve('skipped');
        }

        // Step 2: Stream object from MinIO
        minioClient.getObject(bucketName, objectName, async (err, readStream) => {
          if (err) return reject(err);

          const FOUR_MEGABYTES = 4 * 1024 * 1024;
          const MAX_CONCURRENCY = 5;

          // Step 3: Upload stream to Azure
          await blockBlobClient.uploadStream(readStream, FOUR_MEGABYTES, MAX_CONCURRENCY);
          console.log(`(uploaded) ${objectName}`);
          resolve('uploaded');
        });
      } catch (err) {
        reject(err);
      }
    })();
  });
}

// High-level transfer for a single bucket
async function transferBucket(bucketName) {
  console.log(`\nStarting transfer for bucket/container: ${bucketName}`);

  // Ensure container exists
  const containerClient = await ensureAzureContainer(bucketName);

  // List objects in MinIO bucket
  const objects = await listObjectsInBucket(bucketName);
  console.log(`Found ${objects.length} objects in MinIO bucket '${bucketName}'`);

  // Transfer sequentially or with limited concurrency
  const CONCURRENCY = 3; // change if you want more concurrency (adjust for memory/network)
  let active = 0;
  let index = 0;
  let errors = 0;

  return new Promise((resolveAll) => {
    async function runNext() {
      if (index >= objects.length && active === 0) {
        // done
        console.log(`Completed bucket: ${bucketName} with ${errors} errors`);
        return resolveAll({ total: objects.length, errors });
      }
      while (active < CONCURRENCY && index < objects.length) {
        const obj = objects[index++];
        active++;
        (async () => {
          try {
            process.stdout.write(`Transferring ${obj.name} ... `);
            await transferObject(bucketName, obj.name, containerClient);
            console.log('done');
          } catch (err) {
            errors++;
            console.error(`\nError transferring ${obj.name}:`, err.message || err);
          } finally {
            active--;
            runNext();
          }
        })();
      }
    }
    runNext();
  });
}

// Main
(async function main() {
  try {
    // Decide buckets to transfer
    let bucketsToProcess = [];
    if (BUCKETS_TO_TRANSFER && BUCKETS_TO_TRANSFER.trim()) {
      bucketsToProcess = BUCKETS_TO_TRANSFER.split(',').map(s => s.trim()).filter(Boolean);
    } else {
      // list all buckets from minio
      const minioBuckets = await listBucketsAsync();
      bucketsToProcess = minioBuckets.map(b => b.name);
    }

    console.log('Buckets to transfer:', bucketsToProcess);

    for (const bucketName of bucketsToProcess) {
      try {
        const res = await transferBucket(bucketName);
        console.log(`Bucket ${bucketName}: transferred ${res.total} objects, errors: ${res.errors}`);
      } catch (bucketErr) {
        console.error(`Failed to transfer bucket ${bucketName}:`, bucketErr.message || bucketErr);
      }
    }

    console.log('\nAll done.');
    process.exit(0);
  } catch (err) {
    console.error('Fatal error:', err.message || err);
    process.exit(1);
  }
})();
