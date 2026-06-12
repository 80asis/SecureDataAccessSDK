# Secure Data Java SDK - Client Usage Guide

This guide is for application developers who want to use the SDK without
needing to know internal transport details.

## What you use from the SDK

Import one class:

```java
import com.nutanix.securedata.sdk.SecureDataAccess;
```

Core entrypoint:

- `SecureDataAccess.Client`

Supported styles:

- Callback-capable calls:
  - `read(offset, length, tuning, callback)`
  - `write(offset, data, tuning, callback)`

## 1) Create the client

```java
String host = "10.96.84.198"; // CVM IP or DNS reachable from your client
int port = 14231;
boolean useTls = true;
String caCert = SecureDataAccess.defaultCaCertPath();
String serverName = "000652f1-bae0-5646-5fbf-ac1f6b3f914f.tcpproxy.envoy.remote";
String token = "NO_TOKEN";
long timeoutSeconds = 120L;

try (SecureDataAccess.Client client = new SecureDataAccess.Client(
        host, port, useTls, caCert, serverName, token, timeoutSeconds
)) {
    // use client here
}
```

## 2) Normal Read / Write (simplest path)

Use this when you want the least code and do not need chunk-level progress.

```java
long bytes = client.read(0L, 1L << 20, tuning, callback); // offset, length
System.out.println("Read bytes: " + bytes);
```

```java
byte[] payload = "hello from sdk".getBytes(java.nio.charset.StandardCharsets.UTF_8);
boolean ok = client.write(1L << 30, payload, tuning, callback); // offset, payload
System.out.println("Write success: " + ok);
```

## 3) Callbacks (progress and telemetry)

Define a callback by implementing `SecureDataAccess.TransferCallback`.
All methods are optional.

```java
SecureDataAccess.TransferCallback callback = new SecureDataAccess.TransferCallback() {
    @Override
    public void onTransferStart(SecureDataAccess.Operation operation, long totalBytes) {
        System.out.println(operation + " started totalBytes=" + totalBytes);
    }

    @Override
    public void onChunkProcessed(
            SecureDataAccess.Operation operation,
            long offset,
            int chunkBytes,
            long processedBytes,
            long totalBytes
    ) {
        System.out.println(operation + " offset=" + offset
                + " chunk=" + chunkBytes
                + " progress=" + processedBytes + "/" + totalBytes);
    }

    @Override
    public void onReadChunk(
            long offset,
            long length,
            byte[] data,
            boolean zeroData,
            long processedBytes,
            long totalBytes
    ) {
        // This is where app code handles read data. If zeroData is true,
        // treat this range as zeros using length; data is intentionally empty.
    }

    @Override
    public void onTransferComplete(SecureDataAccess.Operation operation, long totalBytes, long elapsedMillis) {
        System.out.println(operation + " complete bytes=" + totalBytes + " elapsedMs=" + elapsedMillis);
    }

    @Override
    public void onTransferError(SecureDataAccess.Operation operation, Throwable error) {
        System.err.println(operation + " failed: " + error.getMessage());
    }
};
```

## 4) Buffered transfers

Buffered mode supports callback-driven chunk progress for both read and write.

- `read` streams chunks from the gRPC response into the callback as they arrive.
- `write` uses producer/consumer processing with an internal ring buffer.

For read chunks, application code handles the payload in `onReadChunk(...)`.
The SDK does not persist or aggregate read data after the callback returns.

Use buffered mode when you want:

- smoother throughput
- callback-driven progress reporting
- control over queue depth and chunk size

```java
SecureDataAccess.BufferTuning tuning = new SecureDataAccess.BufferTuning(
        16,        // ring buffer capacity
        1 << 20    // chunk size bytes (1 MiB)
);

long readBytes = client.read(0L, 16L << 20, tuning, callback);
System.out.println("Buffered read bytes: " + readBytes);
```

```java
byte[] payload = new byte[8 << 20];
boolean writeOk = client.write(1L << 30, payload, tuning, callback);
System.out.println("Buffered write success: " + writeOk);
```

## 5) Tuning options

`SecureDataAccess.BufferTuning` exposes:

- `ringBufferCapacity`: number of queued chunks/slices
- `chunkSizeBytes`: write slice size

Important behavior note:

- In current implementation, these knobs primarily affect `write`.
- `read` accepts tuning for API consistency, but streams read chunks in a
  single-threaded callback loop without collecting the full response in memory.

You can use presets:

```java
SecureDataAccess.BufferTuning defaults = SecureDataAccess.BufferTuning.defaults();
SecureDataAccess.BufferTuning throughput = SecureDataAccess.BufferTuning.throughput();
```

General guidelines:

- Increase `ringBufferCapacity` if producer/consumer rates are bursty.
- Increase `chunkSizeBytes` for higher throughput on large payloads.
- Reduce `chunkSizeBytes` for lower memory usage and finer-grained progress.

## 6) Recommended starting profiles

- Small payloads (< 8 MiB): `capacity=8`, `chunkSize=512 KiB`
- Medium payloads (8-256 MiB): `capacity=16`, `chunkSize=1 MiB`
- Large payloads (> 256 MiB): `capacity=32`, `chunkSize=4 MiB`

Tune based on runtime behavior and available memory.

## 7) Direct-connect preflight (before running examples)

Direct connection is supported; SSH tunneling is optional and only needed when
your workstation cannot route to the CVM/service network.

Before running read/write examples, verify:

- Service is listening on server: `ss -lntp | grep 14231`
- TCP reachability from client: `nc -zv -w 3 <cvm-ip> 14231`
- Firewall allows your actual source IP (often VPN IP, not local Wi-Fi IP)

Find your route/source context on macOS:

```bash
route -n get <cvm-ip>
ifconfig | grep -A3 utun
```

Example temporary allow rule on CVM (replace with your routed source IP):

```bash
sudo iptables -I INPUT 1 -s <client-or-vpn-ip>/32 -p tcp --dport 14231 -j ACCEPT
```

Use your platform-approved persistent firewall flow (for example,
`modify_firewall`) after validation.

## 8) Running examples from CLI

Read:

```bash
mvn exec:java -Dexec.mainClass=com.nutanix.securedata.sdk.examples.ReadExample \
  -Dvdisk.host=10.96.84.198 -Dvdisk.port=14231 \
  -Dvdisk.caCert=../ca.pem \
  -Dvdisk.serverName=000652f1-bae0-5646-5fbf-ac1f6b3f914f.tcpproxy.envoy.remote \
  -Dvdisk.diskExtId=137630 \
  -Dvdisk.offset=0 -Dvdisk.length=1048576 \
  -Dvdisk.buffer.capacity=16 -Dvdisk.buffer.chunkBytes=1048576
```

Write:

```bash
mvn exec:java -Dexec.mainClass=com.nutanix.securedata.sdk.examples.WriteExample \
  -Dvdisk.host=10.96.84.198 -Dvdisk.port=14231 \
  -Dvdisk.caCert=../ca.pem \
  -Dvdisk.serverName=000652f1-bae0-5646-5fbf-ac1f6b3f914f.tcpproxy.envoy.remote \
  -Dvdisk.diskExtId=137630 \
  -Dvdisk.offset=1073741824 \
  -Dvdisk.buffer.capacity=16 -Dvdisk.buffer.chunkBytes=1048576
```

Use exactly one disk identifier flag:

- `-Dvdisk.diskExtId=<disk-ext-id>` or
- `-Dvdisk.diskRecoveryPointUuid=<drp-uuid>`
