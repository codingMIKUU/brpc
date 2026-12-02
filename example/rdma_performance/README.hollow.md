# Hollow RC transport

This experimental transport uses the custom Hollow verbs ABI (version 2), not
an unmodified system libibverbs. Ordinary RC remains the default. The kernel
must already support the corresponding Hollow ABI and listen on each machine's
own data-interface address.

## Design and constraints

* `--rdma_hollow_rc=true` creates a logical RC send QP with the custom
  `sender_side=1` attribute. Each connection owns an XRC SRQ and receive CQ
  association, preserving brpc's receive-buffer FIFO and existing ACK windows.
* A process-wide anchor SRQ binds the shared PD/XRCD **before MR registration**.
  This binding remains alive across connection churn. SRQs are destroyed before
  their CQs; connected Hollow resources are not returned to the RESET QP cache.
* Hollow automatically selects handshake v3. The hello carries an explicit
  transport bit, SRQN and ABI version. SEND_WITH_IMM keeps its original ACK
  immediate; the destination SRQN is carried separately in the XRC send segment.
  Transport mismatch, malformed metadata and bring-up failure fail the RPC;
  Hollow never silently falls back to TCP.
* Polling is required for this initial implementation. Event-driven Hollow CQ
  notification is not implemented. Ordinary RC retains both existing modes.
* The matching provider must implement `MLX5_HOLLOW_RC_ORDERED=1`. brpc sets it
  before creating QPs. It pins each logical byte stream to its small KQP: size
  classification across independent KQPs cannot preserve byte-stream order.
  It also enables the existing **per-logical-QP** SQ lock, because brpc's data
  writer and receive-side ACK producer can post concurrently. Other logical
  QPs still reserve the shared physical SQ atomically. MPI/default provider
  behavior is unchanged unless this opt-in environment variable is set.
* Hollow uses registered buffers, no inline WQEs, and at most two data SGEs so
  the ctrl/XRC/data segments fit the existing 64-byte shared-SQ slot. Both data
  and zero-payload ACK sends retry an unaccepted single WR on ENOMEM/EAGAIN,
  without consuming its buffer or ACK a second time. The retry deadline is
  `--rdma_hollow_send_timeout_ms` (default 2000).

The provider changes are in rdma-core, on the separate `brpc-hollow` branch.
No scheduler algorithm, kernel setting or existing MPI runtime is changed.

## Build

Install development dependencies, or point `BRPC_DEPS_PREFIX` at a private
prefix containing protobuf/protoc, gflags, OpenSSL, leveldb and zlib. Optional
unit tests also require googletest sources and gperftools.

From this directory:

```bash
JOBS=8 bash build_hollow.sh
# Optional: build and run the RDMA unit tests as well.
HOLLOW_BUILD_TESTS=1 JOBS=8 bash build_hollow.sh
```

The script builds rdma-core into `rdma-core/build-brpc-hollow`, brpc into the
sibling `brpc-build-hollow`, and installs brpc into `brpc-hollow-install`.
It does not install system libraries, reload kernel modules, or replace the
existing MVAPICH bundled libraries. Build the matching provider on both hosts.

## Run the same RPC workload with RC and Hollow

Set the active HCA on each machine. `run_hollow.sh` accepts `server|client` and
`rc|hollow`; all common transport, memory-pool and polling settings are the same.
Use the same `CPU_LIST`/CPU budget for the two modes and keep scheduler CPUs out
of the benchmark worker affinity.

Server:

```bash
RDMA_DEVICE=mlx5_1 bash run_hollow.sh server hollow --port=8002
```

Client (substitute the server address):

```bash
RDMA_DEVICE=mlx5_1 SERVER=192.168.1.5:8002 bash run_hollow.sh client hollow \
  --thread_num=4 --independent_connections=true --queue_depth=4 \
  --attachment_size=262144 --echo_attachment=true --test_seconds=30
```

Restart both sides with `rc` instead of `hollow` for the ordinary RC control.
The wrapper passes `--rdma_enable_inline=false` on both server and client,
so ordinary RC and Hollow both send non-inline payloads by default. This
only changes the send flag; QP creation and queue sizes remain unchanged.
For an RC inline A/B test, append `--rdma_enable_inline=true` on both ends.
Hollow always disables inline, even when this flag is true. Direct binary
invocations retain the library default (true); pass false explicitly when
not using the wrapper. Rebuild and restart both endpoints after this update.

For correctness tests add `--verify_payload=true`: it compares every echoed
attachment, costs CPU, and should be disabled for throughput measurements.
The client exits nonzero on RPC errors or payload mismatch and drains outstanding
callbacks before deleting a test's channel. `independent_connections=true`
assigns a distinct connection group per test object; otherwise normal brpc
connection reuse remains in effect. The number of bthreads is not the number of
OS workers (`BTHREAD_CONCURRENCY`, default 8).

Connection initialization uses `--connect_timeout_ms=2000` by default. The
benchmark sets this explicitly because the Channel default (200 ms) can expire
inside a slow local `socket()` call before TCP connect is attempted. The initial
RPC is also bounded by `--rpc_timeout_ms` (default 2000), so increase both values
when a longer initialization deadline is required. Initialization progress is
printed every 1024 test objects and on completion; these counts do not certify
RDMA transport, so check that ordinary RC has not logged a TCP fallback.

For large ordinary-RC connection counts, also budget OS resources on both hosts:
`vm.max_map_count` limits virtual-memory mappings, independently of available RAM
and the RDMA buffer-pool size. QP/CQ mappings can exhaust the usual 65530 limit
near 16K connections. A single destination also needs enough client ephemeral
ports, and both launch shells need sufficient `ulimit -n`. The wrapper does not
change system-wide limits automatically.

Other wrapper variables:

* `GID_INDEX` (default 3), `NUMA_NODE` (default the HCA's NUMA node), `CPU_LIST`.
* `RDMA_CORE_LIBDIR`, `BRPC_PERF_BIN`, `BRPC_DEPS_PREFIX`, `WORKSPACE`.
* `HOLLOW_XRCD_PATH`: the same shared XRCD file for every Hollow process using
  that device on one host. The default is `/dev/shm/brpc-hollow-UID-DEVICE`.
  An already initialized kernel KQP group may retain the XRCD selected by a
  previous application. Reuse that application's path (for example the existing
  MVAPICH Hollow XRCD file) or reload the modules before choosing a new domain.
  Do not run applications with different XRCD files on the same Hollow device.

Both successful RPCs and `HOLLOW_RC_ESTABLISHED` logs must be present. A printed
`RDMA: yes` option alone is not proof of the selected transport. If the kernel
reports shared-SQ corruption, stop the workload and reload the modules after
repairing the producer; restarting clients cannot repair already published WQEs.
