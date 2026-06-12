package com.nutanix.securedata.sdk.api;

@FunctionalInterface
public interface ReadChunkHandler {
    void onReadChunk(ReadChunk chunk);
}
