package com.nutanix.securedata.sdk.api;

public record WriteResult(long sequenceNumber, boolean success, String message) {
}
