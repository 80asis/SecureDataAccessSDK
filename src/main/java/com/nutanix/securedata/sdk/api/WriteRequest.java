package com.nutanix.securedata.sdk.api;

import java.util.Objects;

public record WriteRequest(long offset, byte[] data, DiskIdentifier diskId) {
    public WriteRequest {
        if (offset < 0) {
            throw new IllegalArgumentException("offset must be >= 0");
        }
        Objects.requireNonNull(data, "data is required");
    }

    public WriteRequest(long offset, byte[] data) {
        this(offset, data, null);
    }
}
