package com.nutanix.securedata.sdk.api;

import com.nutanix.securedata.sdk.internal.GrpcVDiskClient;

public final class VDiskClients {
    private VDiskClients() {
    }

    public static VDiskClient create(VDiskClientConfig config) {
        return new GrpcVDiskClient(config);
    }
}
