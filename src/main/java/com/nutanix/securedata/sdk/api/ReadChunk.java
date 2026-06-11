package com.nutanix.securedata.sdk.api;

public record ReadChunk(long offset, byte[] data, boolean zeroData) {
}
