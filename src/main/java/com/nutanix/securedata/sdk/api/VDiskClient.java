package com.nutanix.securedata.sdk.api;

import java.util.List;

public interface VDiskClient extends AutoCloseable {
    List<ReadChunk> read(ReadRequest request);

    WriteResult write(WriteRequest request);

    @Override
    void close();
}
