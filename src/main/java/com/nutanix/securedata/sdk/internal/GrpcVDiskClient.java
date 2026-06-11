package com.nutanix.securedata.sdk.internal;

import com.google.protobuf.ByteString;
import com.nutanix.api.dataprotection.streaming.v1.DiskDataRange;
import com.nutanix.api.dataprotection.streaming.v1.DiskRecoveryPoint;
import com.nutanix.api.dataprotection.streaming.v1.VDiskDataSvcGrpc;
import com.nutanix.api.dataprotection.streaming.v1.VDiskErrorCode;
import com.nutanix.api.dataprotection.streaming.v1.VDiskReadArg;
import com.nutanix.api.dataprotection.streaming.v1.VDiskReadRet;
import com.nutanix.api.dataprotection.streaming.v1.VDiskWriteArg;
import com.nutanix.api.dataprotection.streaming.v1.VDiskWriteRet;
import com.nutanix.securedata.sdk.api.ReadChunk;
import com.nutanix.securedata.sdk.api.ReadRequest;
import com.nutanix.securedata.sdk.api.VDiskClient;
import com.nutanix.securedata.sdk.api.VDiskClientConfig;
import com.nutanix.securedata.sdk.api.WriteRequest;
import com.nutanix.securedata.sdk.api.WriteResult;
import io.grpc.CallCredentials;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContext;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContextBuilder;
import io.grpc.stub.StreamObserver;

import java.io.File;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

public final class GrpcVDiskClient implements VDiskClient {
    private static final Metadata.Key<String> AUTHORIZATION_KEY =
            Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);

    private final ManagedChannel channel;
    private final VDiskDataSvcGrpc.VDiskDataSvcStub asyncStub;
    private final long requestTimeoutMillis;
    private final AtomicLong sequenceCounter = new AtomicLong(1L);

    /**
     * Builds a transport-backed client from high-level SDK config.
     *
     * <p>This method creates the gRPC channel, applies optional bearer-token credentials,
     * and stores timeout settings that are used per request.
     */
    public GrpcVDiskClient(VDiskClientConfig config) {
        this.channel = buildChannel(config);
        VDiskDataSvcGrpc.VDiskDataSvcStub stub = VDiskDataSvcGrpc.newStub(channel);
        if (config.authToken() != null && !config.authToken().isEmpty()) {
            stub = stub.withCallCredentials(bearerToken(config.authToken()));
        }
        this.asyncStub = stub;
        this.requestTimeoutMillis = config.requestTimeout().toMillis();
    }

    /**
     * Creates a gRPC channel with plaintext or TLS based on config.
     *
     * <p>When TLS is enabled, this method configures trust material, optional client cert/key
     * for mTLS, and authority override for hostname verification through tunnels.
     */
    private static ManagedChannel buildChannel(VDiskClientConfig config) {
        if (!config.useTls()) {
            ManagedChannelBuilder<?> builder =
                    ManagedChannelBuilder.forAddress(config.host(), config.port()).usePlaintext();
            return builder.build();
        }

        try {
            SslContextBuilder sslBuilder = GrpcSslContexts.forClient();
            if (config.caCertPath() != null) {
                sslBuilder.trustManager(new File(config.caCertPath()));
            }
            if (config.clientCertPath() != null) {
                sslBuilder.keyManager(
                        new File(config.clientCertPath()),
                        new File(config.clientKeyPath()));
            }
            SslContext sslContext = sslBuilder.build();

            NettyChannelBuilder builder = NettyChannelBuilder
                    .forAddress(config.host(), config.port())
                    .sslContext(sslContext)
                    // Allow large vdisk read chunks (server max is 100 MiB).
                    .maxInboundMessageSize(128 * 1024 * 1024);
            if (config.serverNameOverride() != null) {
                builder.overrideAuthority(config.serverNameOverride());
            }
            return builder.build();
        } catch (Exception e) {
            throw new IllegalStateException("Failed to build TLS channel", e);
        }
    }

    /**
     * Builds call credentials that inject a bearer token on each RPC.
     *
     * <p>The token is attached as {@code authorization: Bearer <token>} metadata.
     */
    private static CallCredentials bearerToken(String token) {
        return new CallCredentials() {
            @Override
            public void applyRequestMetadata(RequestInfo requestInfo, Executor appExecutor,
                                             MetadataApplier applier) {
                appExecutor.execute(() -> {
                    Metadata headers = new Metadata();
                    headers.put(AUTHORIZATION_KEY, "Bearer " + token);
                    applier.apply(headers);
                });
            }
        };
    }

    /**
     * Synchronous SDK read entrypoint.
     *
     * <p>Internally the transport is async; this method blocks by joining the async future
     * and unwraps completion exceptions for simpler caller error handling.
     */
    @Override
    public List<ReadChunk> read(ReadRequest request) {
        try {
            return readAsync(request).join();
        } catch (CompletionException e) {
            throw unwrapCompletionException("read", e);
        }
    }

    /**
     * Starts an asynchronous one-request read stream and aggregates all returned chunks.
     *
     * <p>The server may send chunks unordered; chunks are sorted by offset before completion.
     * The returned future completes when the stream closes or fails.
     */
    private CompletableFuture<List<ReadChunk>> readAsync(ReadRequest request) {
        CompletableFuture<List<ReadChunk>> future = new CompletableFuture<>();
        List<ReadChunk> chunks = new ArrayList<>();

        StreamObserver<VDiskReadRet> responseObserver = new StreamObserver<>() {
            @Override
            public void onNext(VDiskReadRet value) {
                if (value.getErrorCode() != VDiskErrorCode.kNoError) {
                    future.completeExceptionally(new RuntimeException("Read chunk failed: " + value.getErrorMessage()));
                    return;
                }

                for (DiskDataRange range : value.getRangeVecList()) {
                    byte[] data = range.getZeroData() ? new byte[0] : value.getData().toByteArray();
                    chunks.add(new ReadChunk(range.getOffset(), data, range.getZeroData()));
                }
            }

            @Override
            public void onError(Throwable t) {
                future.completeExceptionally(t);
            }

            @Override
            public void onCompleted() {
                chunks.sort(Comparator.comparingLong(ReadChunk::offset));
                future.complete(chunks);
            }
        };

        StreamObserver<VDiskReadArg> requestObserver = asyncStub
                .withDeadlineAfter(requestTimeoutMillis, TimeUnit.MILLISECONDS)
                .vDiskStreamRead(responseObserver);
        VDiskReadArg.Builder readArg = VDiskReadArg.newBuilder()
                .setOffset(request.offset())
                .setLength(request.length());
        if (request.diskId() != null) {
            readArg.setDiskId(toProtoDiskIdentifier(request.diskId()));
        }
        requestObserver.onNext(readArg.build());
        // The API contract requires the client to half-close after the single read request.
        requestObserver.onCompleted();

        return future;
    }

    /**
     * Synchronous SDK write entrypoint.
     *
     * <p>Internally uses async stream write and blocks by joining the resulting future.
     */
    @Override
    public WriteResult write(WriteRequest request) {
        try {
            return writeAsync(request).join();
        } catch (CompletionException e) {
            throw unwrapCompletionException("write", e);
        }
    }

    /**
     * Starts an asynchronous write stream, sends one write request, and completes on matching ack.
     *
     * <p>Server write responses can be unordered. The client correlates the response by
     * sequence number and ignores unrelated responses.
     */
    private CompletableFuture<WriteResult> writeAsync(WriteRequest request) {
        CompletableFuture<WriteResult> future = new CompletableFuture<>();
        long sequenceNumber = sequenceCounter.getAndIncrement();

        StreamObserver<VDiskWriteRet> responseObserver = new StreamObserver<>() {
            @Override
            public void onNext(VDiskWriteRet value) {
                if (value.getSequenceNumber() != sequenceNumber) {
                    return;
                }

                boolean success = value.getErrorCode() == VDiskErrorCode.kNoError;
                String message = success ? "Write completed" : value.getErrorMessage();
                future.complete(new WriteResult(sequenceNumber, success, message));
            }

            @Override
            public void onError(Throwable t) {
                future.completeExceptionally(t);
            }

            @Override
            public void onCompleted() {
                if (!future.isDone()) {
                    future.completeExceptionally(new RuntimeException("Write stream completed without response"));
                }
            }
        };

        StreamObserver<VDiskWriteArg> requestObserver = asyncStub
                .withDeadlineAfter(requestTimeoutMillis, TimeUnit.MILLISECONDS)
                .vDiskStreamWrite(responseObserver);

        VDiskWriteArg.Builder writeArg = VDiskWriteArg.newBuilder()
                .addRangeVec(
                        DiskDataRange.newBuilder()
                                .setOffset(request.offset())
                                .setLength(request.data().length)
                                .setZeroData(false)
                                .build()
                )
                .setData(ByteString.copyFrom(request.data()))
                .setSequenceNumber(sequenceNumber);
        if (request.diskId() != null) {
            writeArg.setDiskId(toProtoDiskIdentifier(request.diskId()));
        }
        requestObserver.onNext(writeArg.build());
        requestObserver.onCompleted();

        return future;
    }

    /**
     * Converts {@link CompletionException} into stable runtime exceptions for SDK callers.
     */
    private static RuntimeException unwrapCompletionException(String operation, CompletionException e) {
        Throwable cause = e.getCause();
        if (cause instanceof RuntimeException runtimeException) {
            return runtimeException;
        }
        return new RuntimeException("VDisk " + operation + " failed", cause);
    }

    /**
     * Maps SDK-level disk identifier to proto-level oneof representation.
     *
     * <p>Either disk external ID or recovery-point UUID is set, depending on caller input.
     */
    private static com.nutanix.api.dataprotection.streaming.v1.DiskIdentifier toProtoDiskIdentifier(
            com.nutanix.securedata.sdk.api.DiskIdentifier diskId
    ) {
        com.nutanix.api.dataprotection.streaming.v1.DiskIdentifier.Builder builder =
                com.nutanix.api.dataprotection.streaming.v1.DiskIdentifier.newBuilder();
        if (diskId.diskExtId() != null && !diskId.diskExtId().isBlank()) {
            builder.setDiskExtId(diskId.diskExtId());
        } else {
            builder.setDiskRecoveryPoint(
                    DiskRecoveryPoint.newBuilder()
                            .setDiskRecoveryPointUuid(diskId.diskRecoveryPointUuid())
                            .build()
            );
        }
        return builder.build();
    }

    /**
     * Gracefully closes the channel and force-closes on timeout/interruption.
     */
    @Override
    public void close() {
        channel.shutdown();
        try {
            if (!channel.awaitTermination(5, TimeUnit.SECONDS)) {
                channel.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            channel.shutdownNow();
        }
    }
}
