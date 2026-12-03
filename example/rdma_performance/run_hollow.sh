#!/usr/bin/env bash
set -euo pipefail
role=${1:-}; mode=${2:-}
[[ "$role" == server || "$role" == client ]] && [[ "$mode" == rc || "$mode" == hollow ]] || {
  echo 'Usage: RDMA_DEVICE=mlx5_N [SERVER=ip:port] run_hollow.sh server|client rc|hollow [flags...]' >&2; exit 2;
}
shift 2
nofile_limit=${NOFILE_LIMIT:-524288}
if [[ ! "$nofile_limit" =~ ^[0-9]+$ ]] || (( nofile_limit <= 262144 )); then
  echo "NOFILE_LIMIT must be an integer greater than 262144 (got: $nofile_limit)." >&2
  exit 2
fi
if ! ulimit -Sn "$nofile_limit"; then
  echo "Cannot set open-file limit to $nofile_limit (soft=$(ulimit -Sn), hard=$(ulimit -Hn)). Raise the hard limit before running this wrapper." >&2
  exit 1
fi
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
workspace=${WORKSPACE:-$(cd -- "$script_dir/../../.." && pwd)}
bin_dir=${BRPC_PERF_BIN:-$workspace/brpc-build-hollow/performance}
rdma_lib=${RDMA_CORE_LIBDIR:-$workspace/rdma-core/build-brpc-hollow/lib}
deps=${BRPC_DEPS_PREFIX:-$workspace/brpc-hollow-deps/usr}
: "${RDMA_DEVICE:?Set RDMA_DEVICE to the active HCA}"
[[ -x "$bin_dir/$role" && -r "$rdma_lib/libmlx5.so" ]] || { echo 'Build brpc and its isolated provider first.' >&2; exit 1; }
hollow=false
if [[ "$mode" == hollow ]]; then
  hollow=true
  grep -a -q MLX5_HOLLOW_RC_ORDERED "$rdma_lib/libmlx5.so" || {
    echo 'The selected provider lacks Hollow stream ordering support.' >&2; exit 1;
  }
fi
export LD_LIBRARY_PATH="$rdma_lib:$deps/lib/x86_64-linux-gnu${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export IBV_DRIVERS_PATH="$rdma_lib" IBV_DRIVERS=mlx5
node=${NUMA_NODE:-$(cat "/sys/class/infiniband/$RDMA_DEVICE/device/numa_node")}
[[ "$node" =~ ^[0-9]+$ ]] || { echo 'Set NUMA_NODE for this HCA.' >&2; exit 1; }
bind=(numactl --cpunodebind="$node" --membind="$node")
if [[ -n "${CPU_LIST:-}" ]]; then bind=(numactl --physcpubind="$CPU_LIST" --membind="$node"); fi
args=(--use_rdma=true --rdma_hollow_rc="$hollow" --rdma_use_polling=true
      --rdma_device="$RDMA_DEVICE" --rdma_gid_index="${GID_INDEX:-3}"
      --rdma_prepared_qp_cnt=0 --rdma_max_sge=2 --rdma_client_handshake_version=3
      --rdma_enable_inline=false
      --rdma_memory_pool_initial_size_mb=64 --rdma_memory_pool_increase_size_mb=64
      --bthread_concurrency="${BTHREAD_CONCURRENCY:-8}" --rdma_poller_num=1)
if [[ -n "${HOLLOW_XRCD_PATH:-}" ]]; then args+=(--rdma_hollow_xrcd_path="$HOLLOW_XRCD_PATH"); fi
if [[ "$role" == client ]]; then
  : "${SERVER:?Set SERVER to the remote server IP:port}"
  args+=(--servers="$SERVER" --thread_num=1 --attachment_size=8192 --test_seconds=10 --dummy_port=0)
fi
printf 'BRPC_TRANSPORT=%s provider=%s numa=%s\n' "$mode" "$rdma_lib" "$node"
exec "${bind[@]}" "$bin_dir/$role" "${args[@]}" "$@"
