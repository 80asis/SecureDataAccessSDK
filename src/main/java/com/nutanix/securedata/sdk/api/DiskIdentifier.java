package com.nutanix.securedata.sdk.api;

public record DiskIdentifier(String diskExtId, String diskRecoveryPointUuid) {
    public DiskIdentifier {
        boolean hasDiskExtId = diskExtId != null && !diskExtId.isBlank();
        boolean hasRecoveryPointUuid = diskRecoveryPointUuid != null && !diskRecoveryPointUuid.isBlank();
        if (hasDiskExtId == hasRecoveryPointUuid) {
            throw new IllegalArgumentException(
                    "Exactly one of diskExtId or diskRecoveryPointUuid must be provided");
        }
    }

    public static DiskIdentifier forDiskExtId(String diskExtId) {
        return new DiskIdentifier(diskExtId, null);
    }

    public static DiskIdentifier forRecoveryPointUuid(String diskRecoveryPointUuid) {
        return new DiskIdentifier(null, diskRecoveryPointUuid);
    }
}
