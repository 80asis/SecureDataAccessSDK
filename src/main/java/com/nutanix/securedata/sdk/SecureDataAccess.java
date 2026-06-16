package com.nutanix.securedata.sdk;

import com.nutanix.securedata.sdk.api.DiskIdentifier;
import com.nutanix.securedata.sdk.api.ReadRequest;
import com.nutanix.securedata.sdk.api.VDiskClient;
import com.nutanix.securedata.sdk.api.VDiskClientConfig;
import com.nutanix.securedata.sdk.api.VDiskClients;
import com.nutanix.securedata.sdk.api.WriteRequest;
import com.nutanix.securedata.sdk.api.WriteResult;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Thin facade intended for SDK consumers who should not need to know that
 * transport is implemented via gRPC under the hood.
 */
public final class SecureDataAccess {
    private static final WriteSlice WRITE_POISON_SLICE = new WriteSlice(-1L, new byte[0], true);
    private static final int WRITE_EXECUTOR_THREADS = 4;
    private static final int WRITE_EXECUTOR_QUEUE_CAPACITY = 128;

    private SecureDataAccess() {
    }

    public enum Operation {
        READ,
        WRITE
    }

    public interface TransferCallback {
        default void onTransferStart(Operation operation, long totalBytes) {
        }

        default void onChunkProcessed(
                Operation operation,
                long offset,
                int chunkBytes,
                long processedBytes,
                long totalBytes
        ) {
        }

        default void onReadChunk(
                long offset,
                long length,
                byte[] data,
                boolean zeroData,
                long processedBytes,
                long totalBytes
        ) {
        }

        default void onTransferComplete(Operation operation, long totalBytes, long elapsedMillis) {
        }

        default void onTransferError(Operation operation, Throwable error) {
        }
    }

    public static final class BufferTuning {
        private final int ringBufferCapacity;
        private final int chunkSizeBytes;

        public BufferTuning(int ringBufferCapacity, int chunkSizeBytes) {
            if (ringBufferCapacity <= 0) {
                throw new IllegalArgumentException("ringBufferCapacity must be > 0");
            }
            if (chunkSizeBytes <= 0) {
                throw new IllegalArgumentException("chunkSizeBytes must be > 0");
            }
            this.ringBufferCapacity = ringBufferCapacity;
            this.chunkSizeBytes = chunkSizeBytes;
        }

        public int ringBufferCapacity() {
            return ringBufferCapacity;
        }

        public int chunkSizeBytes() {
            return chunkSizeBytes;
        }

        public static BufferTuning defaults() {
            return new BufferTuning(8, 1 << 20);
        }

        public static BufferTuning throughput() {
            return new BufferTuning(32, 4 << 20);
        }
    }

    public static final class Client implements AutoCloseable {
        private final VDiskClient delegate;
        private final DiskIdentifier diskIdentifier;
        private final ExecutorService writeExecutor;

        public Client(
                String host,
                int port,
                boolean useTls,
                String caCertPath,
                String serverName,
                String token,
                long timeoutSeconds
        ) {
            this(host, port, useTls, false, caCertPath, serverName, token, null, null, timeoutSeconds);
        }

        public Client(
                String host,
                int port,
                boolean useTls,
                boolean skipVerifyTls,
                String caCertPath,
                String serverName,
                String token,
                long timeoutSeconds
        ) {
            this(host, port, useTls, skipVerifyTls, caCertPath, serverName, token, null, null, timeoutSeconds);
        }

        public Client(
                String host,
                int port,
                boolean useTls,
                String caCertPath,
                String serverName,
                String token,
                String diskExtId,
                String diskRecoveryPointUuid,
                long timeoutSeconds
        ) {
            this(host, port, useTls, false, caCertPath, serverName, token, diskExtId, diskRecoveryPointUuid, timeoutSeconds);
        }

        public Client(
                String host,
                int port,
                boolean useTls,
                boolean skipVerifyTls,
                String caCertPath,
                String serverName,
                String token,
                String diskExtId,
                String diskRecoveryPointUuid,
                long timeoutSeconds
        ) {
            VDiskClientConfig config = VDiskClientConfig.builder()
                    .host(host)
                    .port(port)
                    .useTls(useTls)
                    .skipVerifyTls(skipVerifyTls)
                    .caCertPath(caCertPath)
                    .serverNameOverride(serverName)
                    .authToken(token)
                    .requestTimeout(Duration.ofSeconds(timeoutSeconds))
                    .build();
            this.delegate = VDiskClients.create(config);
            this.diskIdentifier = buildDiskIdentifier(diskExtId, diskRecoveryPointUuid);
            this.writeExecutor = createWriteExecutor();
        }

        public long read(long offset, long length, BufferTuning tuning, TransferCallback callback) {
            // Keep tuning parameter for API compatibility and future read-path tuning.
            BufferTuning effectiveTuning = tuning == null ? BufferTuning.defaults() : tuning;
            effectiveTuning.ringBufferCapacity();
            TransferCallback effectiveCallback = callback == null ? new TransferCallback() {
            } : callback;

            try {
                long startedAtNanos = System.nanoTime();
                effectiveCallback.onTransferStart(Operation.READ, length);

                AtomicLong processedBytes = new AtomicLong(0L);
                delegate.read(new ReadRequest(offset, length, diskIdentifier), chunk -> {
                    int chunkBytes = toCallbackChunkBytes(chunk.length());
                    long total = processedBytes.addAndGet(chunkBytes);
                    effectiveCallback.onReadChunk(
                            chunk.offset(),
                            chunk.length(),
                            chunk.data(),
                            chunk.zeroData(),
                            total,
                            length
                    );
                    effectiveCallback.onChunkProcessed(
                            Operation.READ,
                            chunk.offset(),
                            chunkBytes,
                            total,
                            length
                    );
                });

                long elapsedMillis = Duration.ofNanos(System.nanoTime() - startedAtNanos).toMillis();
                long totalBytes = processedBytes.get();
                effectiveCallback.onTransferComplete(Operation.READ, totalBytes, elapsedMillis);
                return totalBytes;
            } catch (Throwable t) {
                effectiveCallback.onTransferError(Operation.READ, t);
                if (t instanceof RuntimeException runtimeException) {
                    throw runtimeException;
                }
                throw new RuntimeException("transfer failed", t);
            }
        }

        public boolean write(long offset, byte[] data, BufferTuning tuning, TransferCallback callback) {
            if (data == null) {
                throw new IllegalArgumentException("data must be provided");
            }
            BufferTuning effectiveTuning = tuning == null ? BufferTuning.defaults() : tuning;
            TransferCallback effectiveCallback = callback == null ? new TransferCallback() {
            } : callback;

            try {
                long startedAtNanos = System.nanoTime();
                long totalBytes = data.length;
                effectiveCallback.onTransferStart(Operation.WRITE, totalBytes);

                BlockingQueue<WriteSlice> ringBuffer = new ArrayBlockingQueue<>(effectiveTuning.ringBufferCapacity());
                AtomicLong processedBytes = new AtomicLong(0L);

                Future<?> producerFuture = writeExecutor.submit(() -> {
                    try {
                        long currentOffset = offset;
                        int cursor = 0;
                        while (cursor < data.length) {
                            int nextCursor = Math.min(cursor + effectiveTuning.chunkSizeBytes(), data.length);
                            byte[] chunk = Arrays.copyOfRange(data, cursor, nextCursor);
                            ringBuffer.put(new WriteSlice(currentOffset, chunk, false));
                            currentOffset += chunk.length;
                            cursor = nextCursor;
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException("write producer interrupted", e);
                    } finally {
                        try {
                            ringBuffer.put(WRITE_POISON_SLICE);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new RuntimeException("write producer shutdown interrupted", e);
                        }
                    }
                });

                Future<?> consumerFuture = writeExecutor.submit(() -> {
                    try {
                        while (true) {
                            WriteSlice slice = ringBuffer.take();
                            if (slice.poison) {
                                return;
                            }
                            WriteResult result = delegate.write(new WriteRequest(slice.offset, slice.data, diskIdentifier));
                            if (!result.success()) {
                                throw new RuntimeException("write failed: " + result.message());
                            }
                            long total = processedBytes.addAndGet(slice.data.length);
                            effectiveCallback.onChunkProcessed(
                                    Operation.WRITE,
                                    slice.offset,
                                    slice.data.length,
                                    total,
                                    totalBytes
                            );
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException("write consumer interrupted", e);
                    }
                });

                waitForFuture(producerFuture);
                waitForFuture(consumerFuture);

                long elapsedMillis = Duration.ofNanos(System.nanoTime() - startedAtNanos).toMillis();
                effectiveCallback.onTransferComplete(Operation.WRITE, totalBytes, elapsedMillis);
                return true;
            } catch (Throwable t) {
                effectiveCallback.onTransferError(Operation.WRITE, t);
                if (t instanceof RuntimeException runtimeException) {
                    throw runtimeException;
                }
                throw new RuntimeException("transfer failed", t);
            }
        }

        @Override
        public void close() {
            delegate.close();
            writeExecutor.shutdownNow();
            try {
                writeExecutor.awaitTermination(2, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        private static void waitForFuture(Future<?> future) {
            try {
                future.get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("transfer interrupted", e);
            } catch (ExecutionException e) {
                Throwable cause = e.getCause();
                if (cause instanceof RuntimeException runtimeException) {
                    throw runtimeException;
                }
                throw new RuntimeException("transfer failed", cause);
            }
        }

        private static int toCallbackChunkBytes(long chunkLength) {
            if (chunkLength < 0 || chunkLength > Integer.MAX_VALUE) {
                throw new IllegalStateException("Invalid callback chunk length: " + chunkLength);
            }
            return (int) chunkLength;
        }

        private static DiskIdentifier buildDiskIdentifier(String diskExtId, String diskRecoveryPointUuid) {
            boolean hasDiskExtId = diskExtId != null && !diskExtId.isBlank();
            boolean hasRecoveryPointUuid =
                    diskRecoveryPointUuid != null && !diskRecoveryPointUuid.isBlank();
            if (!hasDiskExtId && !hasRecoveryPointUuid) {
                return null;
            }
            if (hasDiskExtId) {
                return DiskIdentifier.forDiskExtId(diskExtId);
            }
            return DiskIdentifier.forRecoveryPointUuid(diskRecoveryPointUuid);
        }

        private static ExecutorService createWriteExecutor() {
            return new ThreadPoolExecutor(
                    WRITE_EXECUTOR_THREADS,
                    WRITE_EXECUTOR_THREADS,
                    0L,
                    TimeUnit.MILLISECONDS,
                    new ArrayBlockingQueue<>(WRITE_EXECUTOR_QUEUE_CAPACITY),
                    new WriteWorkerThreadFactory(),
                    new ThreadPoolExecutor.CallerRunsPolicy()
            );
        }
    }

    public static String defaultCaCertPath() {
        return Files.exists(Path.of("ca.pem")) ? "ca.pem" : "../ca.pem";
    }

    private static final class WriteSlice {
        private final long offset;
        private final byte[] data;
        private final boolean poison;

        private WriteSlice(long offset, byte[] data, boolean poison) {
            this.offset = offset;
            this.data = data;
            this.poison = poison;
        }
    }

    private static final class WriteWorkerThreadFactory implements ThreadFactory {
        private final AtomicLong counter = new AtomicLong(1L);

        @Override
        public Thread newThread(Runnable r) {
            Thread thread = new Thread(r, "secure-data-write-worker-" + counter.getAndIncrement());
            // Daemon workers must not keep short-lived CLI examples alive after work completes.
            thread.setDaemon(true);
            return thread;
        }
    }
}
