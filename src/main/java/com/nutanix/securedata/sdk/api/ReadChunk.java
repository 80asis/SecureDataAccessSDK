package com.nutanix.securedata.sdk.api;

public record ReadChunk(long offset, long length, byte[] data, boolean zeroData) {
}
