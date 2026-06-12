package com.nutanix.securedata.sdk.api;

public interface VDiskClient extends AutoCloseable {
    void read(ReadRequest request, ReadChunkHandler handler);

    WriteResult write(WriteRequest request);

    @Override
    void close();
}
