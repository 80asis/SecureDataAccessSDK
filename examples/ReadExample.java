package com.nutanix.securedata.sdk.examples;

import com.nutanix.securedata.sdk.SecureDataAccess;

/**
 * Minimal read example for the Secure Data Java SDK.
 *
 * <p>The read path is streaming: each server chunk is delivered to
 * {@link SecureDataAccess.TransferCallback#onReadChunk(long, long, byte[], boolean, long, long)}
 * as soon as it arrives. Real applications should process or persist the chunk
 * in that callback instead of accumulating the whole read in memory.
 */
public final class ReadExample {
    private ReadExample() {
    }

    /**
     * Runs a read using system properties for connection and tuning values.
     *
     * <p>Common properties:
     * {@code -Dvdisk.host}, {@code -Dvdisk.port}, {@code -Dvdisk.token},
     * {@code -Dvdisk.offset}, and {@code -Dvdisk.length}.
     */
    public static void main(String[] args) {
        // Read range requested from the vdisk.
        long offset = Long.getLong("vdisk.offset", 0L);
        long length = Long.getLong("vdisk.length", 1L << 20);

        // Connection settings default to the local SSH tunnel used during development.
        String host = System.getProperty("vdisk.host", "127.0.0.1");
        int port = Integer.getInteger("vdisk.port", 14231);
        boolean useTls = Boolean.parseBoolean(System.getProperty("vdisk.tls", "true"));
        String token = System.getProperty("vdisk.token", "NO_TOKEN");
        long timeoutSeconds = Long.getLong("vdisk.timeoutSeconds", 120L);
        int ringCapacity = Integer.getInteger("vdisk.buffer.capacity", 16);
        int chunkSizeBytes = Integer.getInteger("vdisk.buffer.chunkBytes", 1 << 20);
        SecureDataAccess.BufferTuning tuning = new SecureDataAccess.BufferTuning(ringCapacity, chunkSizeBytes);

        // TransferCallback is where callers observe progress and handle streamed read data.
        SecureDataAccess.TransferCallback callback = new SecureDataAccess.TransferCallback() {
            @Override
            public void onTransferStart(SecureDataAccess.Operation operation, long totalBytes) {
                System.out.println(operation + " started, requested bytes=" + totalBytes);
            }

            @Override
            public void onChunkProcessed(
                    SecureDataAccess.Operation operation,
                    long chunkOffset,
                    int chunkBytes,
                    long processedBytes,
                    long totalBytes
            ) {
                System.out.println(
                        operation + " chunk offset=" + chunkOffset
                                + " bytes=" + chunkBytes
                                + " progress=" + processedBytes + "/" + totalBytes
                );
            }

            @Override
            public void onReadChunk(
                    long chunkOffset,
                    long chunkLength,
                    byte[] data,
                    boolean zeroData,
                    long processedBytes,
                    long totalBytes
            ) {
                // App code owns this chunk now: write it to a file, checksum it, or process it inline.
                // For zeroData=true ranges, data is empty and chunkLength tells how many zeros to materialize.
                System.out.println(
                        "READ data offset=" + chunkOffset
                                + " length=" + chunkLength
                                + " zeroData=" + zeroData
                                + " preview=" + preview(data, 16)
                );
            }

            @Override
            public void onTransferComplete(
                    SecureDataAccess.Operation operation,
                    long totalBytes,
                    long elapsedMillis
            ) {
                System.out.println(operation + " complete bytes=" + totalBytes + " elapsedMs=" + elapsedMillis);
            }
        };

        try (SecureDataAccess.Client client =
                     new SecureDataAccess.Client(
                             host,
                             port,
                             useTls,
                             null,
                             null,
                             token,
                             null,
                             null,
                             timeoutSeconds
                     )) {
            long totalBytes = client.read(offset, length, tuning, callback);
            System.out.println("Total bytes read: " + totalBytes);
        } catch (RuntimeException e) {
            System.err.println("Read failed: " + e.getMessage());
            System.err.println("Hint: verify -Dvdisk.host, -Dvdisk.port, and -Dvdisk.token values.");
            throw e;
        }
    }

    /**
     * Returns a short hexadecimal preview so the example proves data is available
     * without printing an entire vdisk chunk to stdout.
     */
    private static String preview(byte[] data, int maxBytes) {
        if (data.length == 0) {
            return "<empty>";
        }
        StringBuilder builder = new StringBuilder();
        int bytesToShow = Math.min(data.length, maxBytes);
        for (int i = 0; i < bytesToShow; i++) {
            if (i > 0) {
                builder.append(' ');
            }
            builder.append(String.format("%02x", data[i] & 0xff));
        }
        if (data.length > bytesToShow) {
            builder.append(" ...");
        }
        return builder.toString();
    }
}
