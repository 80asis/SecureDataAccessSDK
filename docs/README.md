# VDisk Java SDK (Developer Guide)

This guide explains the current SDK architecture and runtime behavior for you as
an SDK developer/maintainer.

## Goals of the current design

- Expose a simple facade API to app teams through `SecureDataAccess`.
- Hide gRPC/proto details behind internal classes.
- Support both simple synchronous calls and buffered transfer mode.
- Allow optional callback-based observability and progress reporting.

## Build

```bash
mvn clean compile
```

## API layers

- Facade: `com.nutanix.securedata.sdk.SecureDataAccess`
- Public low-level API (still transport-agnostic in naming):
  - `VDiskClient`
  - `VDiskClientConfig`
  - `ReadRequest`, `ReadChunk`, `ReadChunkHandler`
  - `WriteRequest`, `WriteResult`
- Internal transport implementation:
  - `GrpcVDiskClient`

## Auth and disk scope

- `vdisk.token` is the authentication token.
- The token also encodes/defines which disk the caller is authorized to read/write.
- Disk selection is derived server-side from token/auth context.

## End-to-end read workflow

```mermaid
flowchart TD
    A[App Code] -->|"1. call read(...)"| B[SecureDataAccess.Client.read]
    B -->|"2. delegate read"| C[VDiskClient.read]
    C -->|"3. transport read"| D[GrpcVDiskClient.read]
    D -->|"4. send RPC"| E[gRPC channel + stubs]
    E -->|"5. read request"| F[Stargate GRPC Server]
    F -->|"6. streamed read chunks"| E
    E -->|"7. map proto chunk"| D
    D -->|"8. invoke ReadChunkHandler"| C
    C -->|"9. callback progress"| B
    B -->|"10. return total bytes"| A
```

## End-to-end write workflow

```mermaid
flowchart TD
    A[App Code] -->|"1. call write(...)"| B[SecureDataAccess.Client.write]
    B -->|"2. delegate write"| C[VDiskClient.write]
    C -->|"3. transport write"| D[GrpcVDiskClient.write]
    D -->|"4. send RPC"| E[gRPC channel + stubs]
    E -->|"5. write request"| F[Stargate GRPC Server]
    F -->|"6. write response"| E
    E -->|"7. map proto ack"| D
    D -->|"8. return WriteResult"| C
    C -->|"9. callback + status"| B
    B -->|"10. return success"| A
```

## Read and Write behavior

### Simple path

- `Client.read(offset, length, tuning, callback)`
  - delegates to `VDiskClient.read(ReadRequest, ReadChunkHandler)`
  - receives each `ReadChunk` through the handler as it arrives
  - returns aggregated byte count
- `Client.write(offset, data, tuning, callback)`
  - delegates to `VDiskClient.write(WriteRequest)`
  - returns `boolean` success

`read(...)` processes chunks in a single-threaded callback loop while the gRPC
stream is active; it does not collect the full response in memory. Application
code handles each read payload in `TransferCallback.onReadChunk(...)`.
`write(...)` uses a producer/consumer ring-buffer stage for chunk slicing and
paced writes.

## Buffering model

The SDK uses `ArrayBlockingQueue` as the ring-buffer primitive for write path.

- Producer worker:
  - generates write slices
  - pushes slices into queue
- Consumer worker:
  - pulls write slices
  - performs write + callback notification
- Poison sentinel:
  - marks end-of-stream
  - allows graceful shutdown of write consumer worker

Read path currently does not use a facade-side ring buffer; it streams chunks in
a single thread and invokes callbacks inline. Memory usage is bounded to the gRPC
inbound message plus the current chunk being passed to application code. For
`zeroData=true` chunks, the callback receives an empty payload and must use the
chunk length to reconstruct the zero range.

```mermaid
flowchart LR
    P[WriteProducerWorker] -->|put writeSlice| Q[(ArrayBlockingQueue)]
    Q -->|take writeSlice| C[WriteConsumerWorker]
    C --> CB[TransferCallback.onChunkProcessed]
    P -->|put poison| Q
    Q -->|poison| C
```

## Read control flow details

```mermaid
sequenceDiagram
    participant App
    participant Facade as SecureDataAccess.Client
    participant Core as VDiskClient/GrpcVDiskClient
    participant Server

    App->>Facade: read(offset, length, tuning, cb)
    Facade->>Core: read(ReadRequest, ReadChunkHandler)
    Core->>Server: gRPC read stream
    loop for each streamed chunk
        Server-->>Core: VDiskReadRet
        Core->>Core: map to ReadChunk
        Core->>Facade: ReadChunkHandler.onReadChunk(...)
        Facade->>Facade: update processed bytes
        Facade->>App: callback onChunkProcessed(...)
    end
    Facade->>App: callback onTransferComplete(...)
    Facade-->>App: totalBytes
```

## Write control flow details

```mermaid
sequenceDiagram
    participant App
    participant Facade as SecureDataAccess.Client
    participant ProducerWorker
    participant Queue as RingBuffer
    participant ConsumerWorker
    participant Core as VDiskClient/GrpcVDiskClient
    participant Server

    App->>Facade: write(offset, data, tuning, cb)
    Facade->>ProducerWorker: split payload into slices
    ProducerWorker->>Queue: put(WriteSlice...)
    Facade->>ConsumerWorker: start
    ConsumerWorker->>Queue: take()
    ConsumerWorker->>Core: write(WriteRequest)
    Core->>Server: gRPC write stream
    Server-->>Core: write response
    Core-->>ConsumerWorker: WriteResult
    ConsumerWorker->>Facade: update processed bytes
    Facade->>App: callback onChunkProcessed(...)
    ProducerWorker->>Queue: put(POISON)
    ConsumerWorker->>Facade: exit on POISON
    Facade->>App: callback onTransferComplete(...)
    Facade-->>App: true
```

## Buffer tuning knobs

`SecureDataAccess.BufferTuning` currently exposes:

- `ringBufferCapacity`: queue depth (number of units buffered)
- `chunkSizeBytes`: unit size for write slicing

Note: in current implementation, read is streamed and single-threaded at facade
layer; these knobs primarily affect write path.

Presets:

- `BufferTuning.defaults()` -> balanced
- `BufferTuning.throughput()` -> larger queue/chunk profile

Guideline:

- Higher `ringBufferCapacity` improves burst absorption but uses more memory.
- Higher `chunkSizeBytes` reduces per-call overhead but increases latency per
  unit and memory pressure.

## Callback mechanism and intended use

Use `SecureDataAccess.TransferCallback` for:

- progress bars and telemetry
- transfer diagnostics
- logging per chunk and final stats
- error hooks for failure visibility

Available callback events:

- `onTransferStart`
- `onReadChunk`
- `onChunkProcessed`
- `onTransferComplete`
- `onTransferError`

## TLS and connectivity notes

The service expects TLS with a cluster-issued cert. Prefer direct connectivity
to CVM/service IP when routing + firewall policy allows it.

Direct-connect checklist:

- Service listening on server: `ss -lntp | grep 14231`
- Reachability from client: `nc -zv -w 3 <cvm-ip> 14231`
- Firewall allow for client routed source IP (often VPN IP, not local LAN IP)

Use for direct mode:

- host: `<cvm-ip-or-dns>`
- port: `14231`
- CA: `ca.pem` (or `../ca.pem` from `JavaSDK/`)
- server name override: cert SAN (for hostname verification)
- optional debug only: `-Dvdisk.skipVerify=true` to bypass cert validation

If direct access is unavailable in your environment, use SSH tunnel:

```bash
ssh -L 14231:127.0.0.1:14231 nutanix@<cvm-ip>
```

## Running examples with tuning

Read example:

```bash
mvn exec:java -Dexec.mainClass=com.nutanix.securedata.sdk.examples.ReadExample \
  -Dvdisk.host=127.0.0.1 -Dvdisk.port=14231 \
  -Dvdisk.token=NO_TOKEN \
  -Dvdisk.skipVerify=false \
  -Dvdisk.caCert=../ca.pem \
  -Dvdisk.serverName=000652f1-bae0-5646-5fbf-ac1f6b3f914f.tcpproxy.envoy.remote \
  -Dvdisk.offset=0 -Dvdisk.length=1048576 \
  -Dvdisk.buffer.capacity=16 -Dvdisk.buffer.chunkBytes=1048576
```

Write example:

```bash
mvn exec:java -Dexec.mainClass=com.nutanix.securedata.sdk.examples.WriteExample \
  -Dvdisk.host=127.0.0.1 -Dvdisk.port=14231 \
  -Dvdisk.token=NO_TOKEN \
  -Dvdisk.skipVerify=false \
  -Dvdisk.caCert=../ca.pem \
  -Dvdisk.serverName=000652f1-bae0-5646-5fbf-ac1f6b3f914f.tcpproxy.envoy.remote \
  -Dvdisk.offset=1073741824 \
  -Dvdisk.buffer.capacity=16 -Dvdisk.buffer.chunkBytes=1048576
```
