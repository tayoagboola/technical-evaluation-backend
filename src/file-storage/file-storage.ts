import { ReadStream } from 'node:fs';
import type { ReadableStream } from 'node:stream/web';
import { inject, injectable } from 'tsyringe';

import { StorageBackend } from './storage-backend/storage-backend';
import { StorageBackendToken } from '../ioc-tokens';
import { computeChecksum } from './helpers';

interface FileMetadata {
    checksum: string;
    chunkCount: number;
    size: number;
}

function isWebReadableStream(
    stream: ReadableStream<Uint8Array> | ReadStream
): stream is ReadableStream<Uint8Array> {
    return 'getReader' in stream;
}

async function streamToBuffer(stream: ReadableStream<Uint8Array> | ReadStream): Promise<Buffer> {
    if (isWebReadableStream(stream)) {
        const reader = stream.getReader();
        const chunks: Uint8Array[] = [];
        while (true) {
            const { done, value } = await reader.read();
            if (done) break;
            chunks.push(value);
        }
        return Buffer.concat(chunks);
    }

    return new Promise((resolve, reject) => {
        const chunks: Buffer[] = [];
        stream.on('data', (chunk) => chunks.push(Buffer.from(chunk)));
        stream.on('end', () => resolve(Buffer.concat(chunks)));
        stream.on('error', reject);
    });
}

export interface FileStorage {
    /**
     * Upload file should handle a web standards ReadableStream and put the file into the storage backend.
     *
     * Chunk size is a parameter that should be used to determine the size of "chunks" of the file to store in
     * the storagebackend.
     *
     * Note: parallel is a "bonus" feature that should control the number of parallel requests made to the
     * storage backend
     */
    uploadFile(
        fileStream: ReadableStream<Uint8Array> | ReadStream,
        fileName: string,
        chunkSize: number,
        _parallel?: number
    ): Promise<void>;

    /**
     * Download file should return the full file that was uploaded by the given `fileName` as a Buffer.
     *
     * Note: parallel is a "bonus" feature that should control the number of parallel requests made to the
     * storage backend
     */
    downloadFile(fileName: string, _parallel?: number): Promise<Buffer>;

    /**
     * List uploaded files is primarily used in unit tests and would be a method for debugging. Therefore, it
     * does not need to be highly performant (for example might use `SCAN` or `KEYS` with a redis implementation).
     */
    listUploadedFiles(): Promise<string[]>;
}

@injectable()
export class AppFileStorage implements FileStorage {
    constructor(@inject(StorageBackendToken) private backend: StorageBackend) {}

    public async uploadFile(
        fileStream: ReadableStream<Uint8Array> | ReadStream,
        fileName: string,
        chunkSize: number,
        _parallel: number
    ): Promise<void> {
        const buffer = await streamToBuffer(fileStream);
        const checksum = computeChecksum(buffer);
        const size = buffer.byteLength;
        const chunkCount = Math.ceil(size / chunkSize);

        for (let n = 0; n < chunkCount; n++) {
            const start = n * chunkSize;
            const end = start + chunkSize;
            const chunk = buffer.subarray(start, end);
            await this.backend.set(`${fileName}:chunk:${n}`, chunk);
        }

        const metadata: FileMetadata = { checksum, chunkCount, size };
        await this.backend.set(`${fileName}:meta`, JSON.stringify(metadata));
    }

    public async downloadFile(fileName: string, _parallel: number): Promise<Buffer> {
        const metaRaw = await this.backend.get(`${fileName}:meta`);

        if (!metaRaw) {
            throw new Error(`File ${fileName} not found`);
        }

        const metadata: FileMetadata = JSON.parse(metaRaw);
        const chunks: Buffer[] = [];

        for (let n = 0; n < metadata.chunkCount; n++) {
            const chunk = await this.backend.getBuffer(`${fileName}:chunk:${n}`);
            if (!chunk) {
                throw new Error(`File ${fileName} is corrupted`);
            }
            chunks.push(chunk);
        }

        const file = Buffer.concat(chunks);
        const checksum = computeChecksum(file);

        if (checksum !== metadata.checksum) {
            throw new Error(`File ${fileName} is corrupted`);
        }

        return file;
    }

    public async listUploadedFiles(): Promise<string[]> {
        const keys = await this.backend.keys('*:meta');
        return keys.map((key) => key.replace(':meta', ''));
    }
}
