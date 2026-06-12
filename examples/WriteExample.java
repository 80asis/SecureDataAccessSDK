package com.nutanix.securedata.sdk.examples;

import com.nutanix.securedata.sdk.SecureDataAccess;
import java.nio.charset.StandardCharsets;

/**
 * Minimal write example for the Secure Data Java SDK.
 *
 * <p>The facade splits the payload into write slices according to
 * {@link SecureDataAccess.BufferTuning}, sends those slices through the SDK, and
 * reports progress through {@link SecureDataAccess.TransferCallback}.
 */
public final class WriteExample {
    private WriteExample() {
    }

    /**
     * Runs a write using system properties for connection, disk, offset, and tuning values.
     *
     * <p>Common properties:
     * {@code -Dvdisk.host}, {@code -Dvdisk.port}, {@code -Dvdisk.caCert},
     * {@code -Dvdisk.serverName}, {@code -Dvdisk.diskExtId},
     * {@code -Dvdisk.offset}, and {@code -Dvdisk.buffer.chunkBytes}.
     */
    public static void main(String[] args) {
        // Example payload; production callers should pass the bytes they want restored.
        byte[] payload = "hello from java sdk".getBytes(StandardCharsets.UTF_8);

        // Use a safe, non-zero offset; offset 0 holds the partition table.
        long offset = Long.getLong("vdisk.offset", 1L << 30);

        // Connection settings default to the local SSH tunnel used during development.
        String host = System.getProperty("vdisk.host", "127.0.0.1");
        int port = Integer.getInteger("vdisk.port", 14231);
        String caCert = System.getProperty("vdisk.caCert", SecureDataAccess.defaultCaCertPath());
        String serverName = System.getProperty(
                "vdisk.serverName",
                "000652f1-bae0-5646-5fbf-ac1f6b3f914f.tcpproxy.envoy.remote");
        String token = System.getProperty("vdisk.token", "NO_TOKEN");
        String diskExtId = System.getProperty("vdisk.diskExtId");
        String diskRecoveryPointUuid = System.getProperty("vdisk.diskRecoveryPointUuid");
        long timeoutSeconds = Long.getLong("vdisk.timeoutSeconds", 120L);
        int ringCapacity = Integer.getInteger("vdisk.buffer.capacity", 16);
        int chunkSizeBytes = Integer.getInteger("vdisk.buffer.chunkBytes", 1 << 20);
        SecureDataAccess.BufferTuning tuning = new SecureDataAccess.BufferTuning(ringCapacity, chunkSizeBytes);

        // TransferCallback is optional, but useful for progress logs and telemetry.
        SecureDataAccess.TransferCallback callback = new SecureDataAccess.TransferCallback() {
            @Override
            public void onTransferStart(SecureDataAccess.Operation operation, long totalBytes) {
                System.out.println(operation + " started, payload bytes=" + totalBytes);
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
                             true,
                             caCert,
                             serverName,
                             token,
                             diskExtId,
                             diskRecoveryPointUuid,
                             timeoutSeconds
                     )) {
            boolean success = client.write(offset, payload, tuning, callback);
            System.out.println("Write success: " + success);
        } catch (RuntimeException e) {
            System.err.println("Write failed: " + e.getMessage());
            System.err.println("Hint: use the SSH tunnel endpoint (127.0.0.1:14231), "
                    + "set -Dvdisk.serverName to cert SAN, and verify -Dvdisk.caCert path.");
            throw e;
        }
    }
}
