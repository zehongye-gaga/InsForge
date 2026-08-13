import crypto from 'crypto';
import { createReadStream, createWriteStream } from 'fs';
import fs from 'fs/promises';
import path from 'path';
import { Readable, Transform } from 'stream';
import { pipeline } from 'stream/promises';
import {
  StorageProvider,
  ObjectMetadata,
  GetObjectResult,
  DeleteObjectsResult,
  InvalidObjectRangeError,
  ObjectNotFoundError,
} from './base.provider.js';
import { getApiBaseUrl } from '@/utils/environment.js';
import { AppError } from '@/utils/errors.js';
import {
  ERROR_CODES,
  DownloadStrategyResponse,
  UploadStrategyResponse,
} from '@insforge/shared-schemas';
import logger from '@/utils/logger.js';

const DELETE_OBJECTS_CONCURRENCY = 25;

/**
 * Local filesystem storage implementation
 */
export class LocalStorageProvider implements StorageProvider {
  constructor(private baseDir: string) {}

  async initialize(): Promise<void> {
    await fs.mkdir(this.baseDir, { recursive: true });
  }

  private getValidatedPath(bucket: string, ...parts: string[]): string {
    if (!bucket || bucket.trim() === '') {
      throw new Error('Invalid bucket name');
    }

    if (!/^[a-zA-Z0-9-_]+$/.test(bucket)) {
      throw new Error('Bucket name contains invalid characters');
    }

    const resolvedBaseDir = path.resolve(this.baseDir);
    const resolvedPath = path.resolve(this.baseDir, bucket, ...parts);
    const relativePath = path.relative(resolvedBaseDir, resolvedPath);

    if (relativePath.startsWith('..') || path.isAbsolute(relativePath)) {
      throw new Error('Access denied: Path is outside the base directory');
    }

    return resolvedPath;
  }

  private getFilePath(bucket: string, key: string): string {
    return this.getValidatedPath(bucket, key);
  }

  async putObject(
    bucket: string,
    key: string,
    file: Express.Multer.File
  ): Promise<{ etag: string }> {
    const source = file.path
      ? createReadStream(file.path)
      : file.buffer
        ? Readable.from([file.buffer])
        : null;
    if (!source) {
      throw new Error('Upload has neither a temporary file nor an in-memory buffer');
    }
    const result = await this.writeObjectStream(bucket, key, source);
    return { etag: result.etag };
  }

  async getObject(bucket: string, key: string): Promise<Buffer | null> {
    try {
      const filePath = this.getFilePath(bucket, key);
      return await fs.readFile(filePath);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
        return null;
      }
      throw error;
    }
  }

  async deleteObject(bucket: string, key: string): Promise<void> {
    try {
      const filePath = this.getFilePath(bucket, key);
      await fs.unlink(filePath);
    } catch (error) {
      // Re-throw if it's not a "file not found" error (e.g., validation or permission error)
      if ((error as NodeJS.ErrnoException).code !== 'ENOENT') {
        throw error;
      }
    }
  }

  async deleteObjects(bucket: string, keys: string[]): Promise<DeleteObjectsResult> {
    const deleted: string[] = [];
    const failed: Array<{ key: string; message: string }> = [];

    for (let index = 0; index < keys.length; index += DELETE_OBJECTS_CONCURRENCY) {
      const batchKeys = keys.slice(index, index + DELETE_OBJECTS_CONCURRENCY);
      const results = await Promise.allSettled(
        batchKeys.map(async (key) => {
          await this.deleteObject(bucket, key);
          return key;
        })
      );

      results.forEach((result, resultIndex) => {
        const key = batchKeys[resultIndex];
        if (result.status === 'fulfilled') {
          deleted.push(key);
        } else {
          const reason = result.reason;
          logger.warn('Local storage object delete failed', {
            bucket,
            key,
            error: reason instanceof Error ? reason.message : String(reason),
          });
          failed.push({
            key,
            message: 'Failed to delete object',
          });
        }
      });
    }

    return { deleted, failed };
  }

  async createBucket(bucket: string): Promise<void> {
    const bucketPath = this.getValidatedPath(bucket);
    await fs.mkdir(bucketPath, { recursive: true });
  }

  async deleteBucket(bucket: string): Promise<void> {
    try {
      const bucketPath = this.getValidatedPath(bucket);
      await fs.rm(bucketPath, { recursive: true, force: true });
    } catch (error) {
      // Re-throw if it's not a "not found" error
      if ((error as NodeJS.ErrnoException).code !== 'ENOENT') {
        throw error;
      }
    }
  }

  // Local storage doesn't support presigned URLs
  supportsPresignedUrls(): boolean {
    return false;
  }

  getUploadStrategy(
    bucket: string,
    key: string,
    _metadata: { contentType?: string; size?: number },
    _maxFileSizeBytes: number,
    _contentType?: string
  ): Promise<UploadStrategyResponse> {
    // For local storage, return direct upload strategy with absolute URL
    const baseUrl = getApiBaseUrl();
    return Promise.resolve({
      method: 'direct',
      uploadUrl: `${baseUrl}/api/storage/buckets/${bucket}/objects/${encodeURIComponent(key)}`,
      key,
      confirmRequired: false,
    });
  }

  getDownloadStrategy(
    bucket: string,
    key: string,
    _expiresIn?: number,
    _isPublic?: boolean,
    version?: string | null
  ): Promise<DownloadStrategyResponse> {
    // Direct URL points at our own API — safe to append the cache-bust stamp.
    const baseUrl = getApiBaseUrl();
    const base = `${baseUrl}/api/storage/buckets/${bucket}/objects/${encodeURIComponent(key)}`;
    const url = version ? `${base}?v=${encodeURIComponent(version)}` : base;
    return Promise.resolve({
      method: 'direct',
      url,
    });
  }

  async verifyObjectExists(
    bucket: string,
    key: string
  ): Promise<{ exists: boolean; size?: number; etag?: string }> {
    // For local storage, check if file exists on disk and get its size.
    // We also compute the MD5 etag here so confirmUpload (called by the
    // presigned-style flow on local backends) can persist it the same way
    // the direct PUT path does — keeping the URL cache-bust contract
    // consistent across upload paths.
    try {
      const filePath = this.getFilePath(bucket, key);
      const stat = await fs.stat(filePath);
      const etag = await this.hashFile(filePath);
      return { exists: true, size: stat.size, etag };
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
        return { exists: false };
      }
      throw error;
    }
  }

  // ==========================================================================
  // Provider-neutral streaming operations.
  // ==========================================================================

  async putObjectStream(
    bucket: string,
    key: string,
    body: Readable,
    _opts: { contentType?: string; contentLength?: number }
  ): Promise<{ etag: string; size: number }> {
    return this.writeObjectStream(bucket, key, body);
  }

  async headObject(bucket: string, key: string): Promise<ObjectMetadata | null> {
    try {
      const stat = await fs.stat(this.getFilePath(bucket, key));
      if (!stat.isFile()) {
        return null;
      }
      return {
        size: stat.size,
        etag: this.statEtag(stat.size, stat.mtimeMs),
        lastModified: stat.mtime,
      };
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
        return null;
      }
      throw error;
    }
  }

  async getObjectStream(
    bucket: string,
    key: string,
    opts?: { range?: string }
  ): Promise<GetObjectResult> {
    const filePath = this.getFilePath(bucket, key);
    let stat;
    try {
      stat = await fs.stat(filePath);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
        throw new ObjectNotFoundError();
      }
      throw error;
    }
    if (!stat.isFile()) {
      throw new ObjectNotFoundError();
    }

    const range = this.parseRange(opts?.range, stat.size);
    const body =
      stat.size === 0
        ? Readable.from([])
        : createReadStream(filePath, range ? { start: range.start, end: range.end } : undefined);
    return {
      body,
      size: range ? range.end - range.start + 1 : stat.size,
      etag: this.statEtag(stat.size, stat.mtimeMs),
      lastModified: stat.mtime,
      contentRange: range ? `bytes ${range.start}-${range.end}/${stat.size}` : undefined,
    };
  }

  private async writeObjectStream(
    bucket: string,
    key: string,
    body: Readable
  ): Promise<{ etag: string; size: number }> {
    const filePath = this.getFilePath(bucket, key);
    await fs.mkdir(path.dirname(filePath), { recursive: true });
    const temporaryPath = `${filePath}.upload-${crypto.randomUUID()}`;
    const hash = crypto.createHash('md5');
    let size = 0;
    const meter = new Transform({
      transform(chunk: Buffer, _encoding, callback) {
        hash.update(chunk);
        size += chunk.length;
        callback(null, chunk);
      },
    });

    try {
      await pipeline(body, meter, createWriteStream(temporaryPath, { flags: 'wx' }));
      await fs.rename(temporaryPath, filePath);
      return { etag: hash.digest('hex'), size };
    } catch (error) {
      await fs.rm(temporaryPath, { force: true }).catch(() => undefined);
      throw error;
    }
  }

  private async hashFile(filePath: string): Promise<string> {
    const hash = crypto.createHash('md5');
    for await (const chunk of createReadStream(filePath)) {
      hash.update(chunk as Buffer);
    }
    return hash.digest('hex');
  }

  private statEtag(size: number, mtimeMs: number): string {
    return crypto.createHash('sha256').update(`${size}:${mtimeMs}`).digest('hex');
  }

  private parseRange(
    value: string | undefined,
    totalSize: number
  ): { start: number; end: number } | null {
    if (!value) {
      return null;
    }
    const match = /^bytes=(\d*)-(\d*)$/.exec(value.trim());
    if (!match || totalSize === 0 || (!match[1] && !match[2])) {
      throw new InvalidObjectRangeError();
    }

    let start: number;
    let end: number;
    if (!match[1]) {
      const suffixLength = Number(match[2]);
      if (!Number.isSafeInteger(suffixLength) || suffixLength <= 0) {
        throw new InvalidObjectRangeError();
      }
      start = Math.max(0, totalSize - suffixLength);
      end = totalSize - 1;
    } else {
      start = Number(match[1]);
      end = match[2] ? Number(match[2]) : totalSize - 1;
      if (
        !Number.isSafeInteger(start) ||
        !Number.isSafeInteger(end) ||
        start < 0 ||
        start >= totalSize ||
        end < start
      ) {
        throw new InvalidObjectRangeError();
      }
      end = Math.min(end, totalSize - 1);
    }
    return { start, end };
  }

  // ==========================================================================
  // Multipart/copy S3 protocol operations remain unavailable locally.
  // ==========================================================================

  private notImplemented(op: string): never {
    throw new AppError(
      `S3 protocol operation '${op}' requires an S3 storage backend. ` +
        `Set S3_BUCKET (and optionally S3_ENDPOINT_URL for MinIO).`,
      501,
      ERROR_CODES.S3_PROTOCOL_UNAVAILABLE
    );
  }

  // These stubs throw synchronously; declaring them as non-async Promise
  // returns keeps the interface shape without tripping require-await, and the
  // thrown AppError surfaces to the caller the same way as any async reject.
  copyObject(): Promise<{ etag: string; lastModified: Date }> {
    this.notImplemented('CopyObject');
  }
  createMultipartUpload(): Promise<{ uploadId: string }> {
    this.notImplemented('CreateMultipartUpload');
  }
  uploadPart(): Promise<{ etag: string }> {
    this.notImplemented('UploadPart');
  }
  completeMultipartUpload(): Promise<{ etag: string; size: number }> {
    this.notImplemented('CompleteMultipartUpload');
  }
  abortMultipartUpload(): Promise<void> {
    this.notImplemented('AbortMultipartUpload');
  }
  listParts(): Promise<{
    parts: Array<{ partNumber: number; etag: string; size: number; lastModified: Date }>;
    isTruncated: boolean;
    nextPartNumberMarker?: number;
  }> {
    this.notImplemented('ListParts');
  }
}
