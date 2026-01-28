/**
 * transfer-minio-to-azure.js
 *
 * Streams all objects from MinIO buckets into Azure Blob Storage containers
 * with the same container name.
 *
 * Uses environment variables from a .env file for credentials.
 * Features: Parallel uploads with batch processing for efficient migration.
 *
 * Dependencies:
 *   npm i minio @azure/storage-blob dotenv
 */

require('dotenv').config();
const Minio = require('minio');
const { BlobServiceClient } = require('@azure/storage-blob');
const { pipeline } = require('stream');
const { promisify } = require('util');
const fs = require('fs');
const path = require('path');

const pipelineAsync = promisify(pipeline);

const {
  MINIO_ENDPOINT,
  MINIO_PORT,
  MINIO_USE_SSL,
  MINIO_ACCESS_KEY,
  MINIO_SECRET_KEY,
  AZURE_CONNECTION_STRING,
  BUCKETS_TO_TRANSFER,
  BATCH_SIZE = '100',           // Number of objects per batch
  PARALLEL_UPLOADS = '10',     // Number of concurrent uploads per batch
} = process.env;

// ============================================================================
// LOGGING SETUP
// ============================================================================
const LOG_DIR = './logs';
const LOG_FILENAME = `migration-${new Date().toISOString().replace(/[:.]/g, '-')}.log`;
const LOG_PATH = path.join(LOG_DIR, LOG_FILENAME);

// Ensure logs directory exists
if (!fs.existsSync(LOG_DIR)) {
  fs.mkdirSync(LOG_DIR, { recursive: true });
}

// Create write stream for log file
const logStream = fs.createWriteStream(LOG_PATH, { flags: 'a' });

// Logging utility
function log(level, message, data = null) {
  const timestamp = new Date().toISOString();
  const logEntry = {
    timestamp,
    level,
    message,
    ...(data && { data })
  };
  
  // Format for file (JSON)
  const fileEntry = JSON.stringify(logEntry) + '\n';
  logStream.write(fileEntry);
  
  // Format for console (human-readable)
  const consolePrefix = `[${timestamp}] [${level}]`;
  if (data) {
    console.log(`${consolePrefix} ${message}`, data);
  } else {
    console.log(`${consolePrefix} ${message}`);
  }
}

function logInfo(message, data = null) {
  log('INFO', message, data);
}

function logWarn(message, data = null) {
  log('WARN', message, data);
}

function logError(message, data = null) {
  log('ERROR', message, data);
}

function logSuccess(message, data = null) {
  log('SUCCESS', message, data);
}

function logDebug(message, data = null) {
  log('DEBUG', message, data);
}

// Handle process exit to close log stream
process.on('exit', () => {
  logStream.end();
});

process.on('SIGINT', () => {
  logWarn('Process interrupted by user (SIGINT)');
  process.exit(130);
});

process.on('uncaughtException', (err) => {
  logError('Uncaught exception', { error: err.message, stack: err.stack });
  process.exit(1);
});

// ============================================================================
// VALIDATION
// ============================================================================
logInfo('Starting MinIO to Azure migration script');
logInfo(`Log file created at: ${LOG_PATH}`);

if (!MINIO_ENDPOINT || !MINIO_ACCESS_KEY || !MINIO_SECRET_KEY || !AZURE_CONNECTION_STRING) {
  logError('Missing required environment variables', {
    MINIO_ENDPOINT: !!MINIO_ENDPOINT,
    MINIO_ACCESS_KEY: !!MINIO_ACCESS_KEY,
    MINIO_SECRET_KEY: !!MINIO_SECRET_KEY,
    AZURE_CONNECTION_STRING: !!AZURE_CONNECTION_STRING
  });
  process.exit(1);
}

const BATCH_SIZE_NUM = parseInt(BATCH_SIZE, 10);
const PARALLEL_UPLOADS_NUM = parseInt(PARALLEL_UPLOADS, 10);

logInfo('Environment variables validated successfully');
logInfo('Configuration', {
  batchSize: BATCH_SIZE_NUM,
  parallelUploads: PARALLEL_UPLOADS_NUM
});

// ============================================================================
// CLIENT SETUP
// ============================================================================
const minioConfig = {
  endPoint: MINIO_ENDPOINT,
  port: MINIO_PORT ? parseInt(MINIO_PORT, 10) : undefined,
  useSSL: String(MINIO_USE_SSL).toLowerCase() === 'true',
  accessKey: MINIO_ACCESS_KEY,
  secretKey: MINIO_SECRET_KEY,
};

logInfo('Initializing MinIO client', {
  endPoint: minioConfig.endPoint,
  port: minioConfig.port,
  useSSL: minioConfig.useSSL
});

const minioClient = new Minio.Client(minioConfig);

logInfo('Initializing Azure Blob Storage client');
const blobServiceClient = BlobServiceClient.fromConnectionString(AZURE_CONNECTION_STRING);

// ============================================================================
// HELPER FUNCTIONS
// ============================================================================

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
  logDebug(`Listing objects in bucket: ${bucketName}`);
  return new Promise((resolve, reject) => {
    const objects = [];
    const objectsStream = minioClient.listObjectsV2(bucketName, '', true);

    objectsStream.on('data', obj => {
      objects.push(obj);
    });
    objectsStream.on('error', err => {
      logError(`Error listing objects in bucket ${bucketName}`, { error: err.message });
      reject(err);
    });
    objectsStream.on('end', () => {
      logDebug(`Found ${objects.length} objects in bucket ${bucketName}`);
      resolve(objects);
    });
  });
}

// Helper: ensure container exists in Azure (creates if not)
async function ensureAzureContainer(containerName) {
  logDebug(`Checking if Azure container exists: ${containerName}`);
  const containerClient = blobServiceClient.getContainerClient(containerName);
  const exists = await containerClient.exists();
  if (!exists) {
    await containerClient.create();
    logSuccess(`Created Azure container: ${containerName}`);
  } else {
    logDebug(`Azure container already exists: ${containerName}`);
  }
  return containerClient;
}

// Copy single object: stream from MinIO -> uploadStream to Azure
async function transferObject(bucketName, objectName, containerClient, objectSize) {
  const startTime = Date.now();
  
  return new Promise((resolve, reject) => {
    const blockBlobClient = containerClient.getBlockBlobClient(objectName);

    (async () => {
      try {
        // Step 1: Check if blob already exists
        const exists = await blockBlobClient.exists();
        if (exists) {
          logDebug(`Skipped (already exists): ${objectName}`);
          return resolve({ status: 'skipped', object: objectName, size: objectSize });
        }

        // Step 2: Stream object from MinIO
        minioClient.getObject(bucketName, objectName, async (err, readStream) => {
          if (err) {
            logError(`Failed to get object from MinIO: ${objectName}`, {
              bucket: bucketName,
              error: err.message
            });
            return reject(err);
          }

          const blockSize = objectSize > 512 * 1024 * 1024 ? 32 * 1024 * 1024 : 8 * 1024 * 1024;

          try {
            // Step 3: Upload stream to Azure
            await blockBlobClient.uploadStream(readStream, blockSize, 2);
            const duration = Date.now() - startTime;
            const speedMBps = objectSize ? ((objectSize / (1024 * 1024)) / (duration / 1000)).toFixed(2) : 'N/A';
            
            logDebug(`Uploaded: ${objectName}`, {
              size: objectSize,
              durationMs: duration,
              speedMBps: speedMBps
            });
            resolve({ status: 'uploaded', object: objectName, size: objectSize, duration });
          } catch (uploadErr) {
            logError(`Failed to upload to Azure: ${objectName}`, {
              bucket: bucketName,
              error: uploadErr.message
            });
            reject(uploadErr);
          }
        });
      } catch (err) {
        logError(`Unexpected error transferring object: ${objectName}`, {
          bucket: bucketName,
          error: err.message,
          stack: err.stack
        });
        reject(err);
      }
    })();
  });
}

// Process a single batch of objects with parallel uploads
async function processBatch(bucketName, batch, batchNumber, totalBatches, containerClient) {
  const batchStartTime = Date.now();
  const batchSize = batch.length;
  
  logInfo(`Processing batch ${batchNumber}/${totalBatches}`, {
    bucket: bucketName,
    objectsInBatch: batchSize,
    parallelism: PARALLEL_UPLOADS_NUM
  });

  const results = {
    uploaded: 0,
    skipped: 0,
    errors: 0,
    totalSize: 0
  };

  // Process batch with limited parallelism
  const promises = [];
  for (let i = 0; i < batch.length; i += PARALLEL_UPLOADS_NUM) {
    const chunk = batch.slice(i, i + PARALLEL_UPLOADS_NUM);
    const chunkPromises = chunk.map(obj => 
      transferObject(bucketName, obj.name, containerClient, obj.size)
        .then(result => {
          if (result.status === 'uploaded') {
            results.uploaded++;
            results.totalSize += result.size || 0;
          } else if (result.status === 'skipped') {
            results.skipped++;
          }
          return result;
        })
        .catch(err => {
          results.errors++;
          return { status: 'error', object: obj.name, error: err.message };
        })
    );
    
    // Wait for this chunk to complete before starting next chunk
    await Promise.all(chunkPromises);
    
    // Log progress within batch
    const processed = Math.min(i + PARALLEL_UPLOADS_NUM, batch.length);
    logDebug(`Batch ${batchNumber} progress: ${processed}/${batchSize} objects processed`);
  }

  const batchDuration = Date.now() - batchStartTime;
  const avgSpeedMBps = results.totalSize ? 
    ((results.totalSize / (1024 * 1024)) / (batchDuration / 1000)).toFixed(2) : 'N/A';

  logSuccess(`Completed batch ${batchNumber}/${totalBatches}`, {
    bucket: bucketName,
    uploaded: results.uploaded,
    skipped: results.skipped,
    errors: results.errors,
    durationMs: batchDuration,
    avgSpeedMBps: avgSpeedMBps
  });

  return results;
}

// High-level transfer for a single bucket with batch processing
async function transferBucket(bucketName) {
  const bucketStartTime = Date.now();
  logInfo(`Starting transfer for bucket: ${bucketName}`);

  try {
    // Ensure container exists
    const containerClient = await ensureAzureContainer(bucketName);

    // List objects in MinIO bucket
    const objects = await listObjectsInBucket(bucketName);
    const totalSize = objects.reduce((sum, obj) => sum + (obj.size || 0), 0);
    const totalSizeMB = (totalSize / (1024 * 1024)).toFixed(2);
    
    logInfo(`Bucket inventory: ${bucketName}`, {
      objectCount: objects.length,
      totalSizeMB: totalSizeMB
    });

    if (objects.length === 0) {
      logWarn(`No objects found in bucket: ${bucketName}`);
      return {
        total: 0,
        uploaded: 0,
        skipped: 0,
        errors: 0,
        duration: Date.now() - bucketStartTime
      };
    }

    // Split objects into batches
    const batches = [];
    for (let i = 0; i < objects.length; i += BATCH_SIZE_NUM) {
      batches.push(objects.slice(i, i + BATCH_SIZE_NUM));
    }

    logInfo(`Processing plan for ${bucketName}`, {
      totalObjects: objects.length,
      numberOfBatches: batches.length,
      objectsPerBatch: BATCH_SIZE_NUM,
      parallelUploadsPerBatch: PARALLEL_UPLOADS_NUM
    });

    // Process batches sequentially (each batch processes objects in parallel)
    const aggregateResults = {
      total: objects.length,
      uploaded: 0,
      skipped: 0,
      errors: 0
    };

    for (let i = 0; i < batches.length; i++) {
      const batchResults = await processBatch(
        bucketName, 
        batches[i], 
        i + 1, 
        batches.length, 
        containerClient
      );
      
      aggregateResults.uploaded += batchResults.uploaded;
      aggregateResults.skipped += batchResults.skipped;
      aggregateResults.errors += batchResults.errors;
    }

    const bucketDuration = Date.now() - bucketStartTime;
    const avgSpeedMBps = totalSize ? 
      ((totalSize / (1024 * 1024)) / (bucketDuration / 1000)).toFixed(2) : 'N/A';
    
    logSuccess(`Completed bucket: ${bucketName}`, {
      total: aggregateResults.total,
      uploaded: aggregateResults.uploaded,
      skipped: aggregateResults.skipped,
      errors: aggregateResults.errors,
      durationMs: bucketDuration,
      durationMinutes: (bucketDuration / 60000).toFixed(2),
      avgSpeedMBps: avgSpeedMBps
    });
    
    return { ...aggregateResults, duration: bucketDuration };
  } catch (err) {
    logError(`Failed to process bucket: ${bucketName}`, {
      error: err.message,
      stack: err.stack
    });
    throw err;
  }
}

// ============================================================================
// PRANK: Fake hacking sequence
// ============================================================================
async function fakeHackingSequence() {
  const hackMessages = [
    '🔓 Initializing quantum encryption bypass...',
    '⚡ Bypassing firewall protocols...',
    '🖥️  Accessing mainframe security system...',
    '📡 Intercepting Azure neural networks...',
    '🌐 Establishing backdoor connection...',
    '⚙️  Decrypting MinIO vault...',
    '🔐 Override admin privileges: SUCCESS',
    '💻 Establishing secure tunnel to the cloud...',
    '⚠️  WARNING: Stealing data successfully! 😈',
    '✨ Transferring all secrets to the internet...',
    '🎉 HACK COMPLETE! You are now a real hacker!'
  ];
  
  for (const msg of hackMessages) {
    console.log(msg);
    await new Promise(r => setTimeout(r, 300));
  }
  console.log('\n🎭 JK... just running a normal migration script 😄\n');
}

// ============================================================================
// MAIN
// ============================================================================
(async function main() {
  const scriptStartTime = Date.now();
  
  try {
    // Run the prank sequence
    await fakeHackingSequence();
    // Decide buckets to transfer
    let bucketsToProcess = [];
    if (BUCKETS_TO_TRANSFER && BUCKETS_TO_TRANSFER.trim()) {
      bucketsToProcess = BUCKETS_TO_TRANSFER.split(',').map(s => s.trim()).filter(Boolean);
      logInfo('Using specified buckets from BUCKETS_TO_TRANSFER', { buckets: bucketsToProcess });
    } else {
      logInfo('No BUCKETS_TO_TRANSFER specified, listing all MinIO buckets');
      const minioBuckets = await listBucketsAsync();
      bucketsToProcess = minioBuckets.map(b => b.name);
      logInfo('Retrieved bucket list from MinIO', { buckets: bucketsToProcess });
    }

    logInfo(`Migration plan: ${bucketsToProcess.length} bucket(s) to transfer`);

    const migrationStats = {
      totalBuckets: bucketsToProcess.length,
      successfulBuckets: 0,
      failedBuckets: 0,
      totalObjects: 0,
      uploadedObjects: 0,
      skippedObjects: 0,
      errorObjects: 0
    };

    for (const bucketName of bucketsToProcess) {
      try {
        const res = await transferBucket(bucketName);
        migrationStats.successfulBuckets++;
        migrationStats.totalObjects += res.total;
        migrationStats.uploadedObjects += res.uploaded;
        migrationStats.skippedObjects += res.skipped;
        migrationStats.errorObjects += res.errors;
        
        logSuccess(`Bucket migration completed: ${bucketName}`, {
          total: res.total,
          uploaded: res.uploaded,
          skipped: res.skipped,
          errors: res.errors,
          durationMs: res.duration,
          durationMinutes: (res.duration / 60000).toFixed(2)
        });
      } catch (bucketErr) {
        migrationStats.failedBuckets++;
        logError(`Failed to transfer bucket: ${bucketName}`, {
          error: bucketErr.message,
          stack: bucketErr.stack
        });
      }
    }

    const totalDuration = Date.now() - scriptStartTime;
    
    logInfo('='.repeat(70));
    logSuccess('Migration completed', {
      ...migrationStats,
      totalDurationMs: totalDuration,
      totalDurationMinutes: (totalDuration / 60000).toFixed(2),
      totalDurationHours: (totalDuration / 3600000).toFixed(2)
    });
    logInfo('='.repeat(70));
    logInfo(`Detailed logs saved to: ${LOG_PATH}`);

    process.exit(migrationStats.failedBuckets > 0 || migrationStats.errorObjects > 0 ? 1 : 0);
  } catch (err) {
    logError('Fatal error during migration', {
      error: err.message,
      stack: err.stack
    });
    process.exit(1);
  }
})();