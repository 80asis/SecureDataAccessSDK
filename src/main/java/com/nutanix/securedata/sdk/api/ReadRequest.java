package com.nutanix.securedata.sdk.api;

public record ReadRequest(long offset, long length, DiskIdentifier diskId) {
    public ReadRequest {
        if (offset < 0) {
            throw new IllegalArgumentException("offset must be >= 0");
        }
        if (length < 0) {
            throw new IllegalArgumentException("length must be >= 0");
        }
    }

    public ReadRequest(long offset, long length) {
        this(offset, length, null);
    }
}
