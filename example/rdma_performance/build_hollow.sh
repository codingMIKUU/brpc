#!/usr/bin/env bash
set -euo pipefail
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
brpc_root=$(cd -- "$script_dir/../.." && pwd)
workspace=$(dirname -- "$brpc_root")
rdma_root=${RDMA_CORE_ROOT:-$workspace/rdma-core}
rdma_build=${RDMA_CORE_BUILD:-$rdma_root/build-brpc-hollow}
build=${BRPC_BUILD:-$workspace/brpc-build-hollow}
prefix=${BRPC_PREFIX:-$workspace/brpc-hollow-install}
deps=${BRPC_DEPS_PREFIX:-$workspace/brpc-hollow-deps/usr}
jobs=${JOBS:-8}
if [[ -d "$deps" ]]; then
  export PATH="$deps/bin:$PATH"
  export CPATH="$deps/include/x86_64-linux-gnu${CPATH:+:$CPATH}"
  export LD_LIBRARY_PATH="$deps/lib/x86_64-linux-gnu${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
fi
cmake -S "$rdma_root" -B "$rdma_build" -DIN_PLACE=1 -DNO_MAN_PAGES=1 -DCMAKE_BUILD_TYPE=Release
cmake --build "$rdma_build" --target mlx5 rdmacm -j "$jobs"
export LD_LIBRARY_PATH="$rdma_build/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
test_args=(-DBUILD_UNIT_TESTS=OFF)
if [[ "${HOLLOW_BUILD_TESTS:-0}" == 1 ]]; then
  test_args=(-DBUILD_UNIT_TESTS=ON -DDOWNLOAD_GTEST=OFF -DINSTALL_GTEST=OFF
             -DBRPC_SYSTEM_GTEST_SOURCE_DIR="${GTEST_SOURCE_DIR:-$deps/src/googletest}"
             -DGperftools_ROOT_DIR="$deps")
fi
cmake -S "$brpc_root" -B "$build" -DWITH_RDMA=ON -DWITH_DEBUG_SYMBOLS=OFF \
  -DBUILD_BRPC_TOOLS=OFF -DCMAKE_BUILD_TYPE=Release -DCMAKE_PREFIX_PATH="$deps" \
  -DRDMA_INCLUDE_PATH="$rdma_build/include" -DRDMA_LIB="$rdma_build/lib/libibverbs.so" "${test_args[@]}"
cmake --build "$build" --target brpc-static -j "$jobs"
cmake --install "$build" --prefix "$prefix"
cmake -S "$script_dir" -B "$build/performance" -DCMAKE_PREFIX_PATH="$prefix;$deps" \
  -DRDMA_INCLUDE_PATH="$rdma_build/include" -DRDMA_LIB="$rdma_build/lib/libibverbs.so"
cmake --build "$build/performance" -j "$jobs"
if [[ "${HOLLOW_BUILD_TESTS:-0}" == 1 ]]; then
  cmake --build "$build" --target brpc_rdma_unittest -j "$jobs"
  "$build/test/brpc_rdma_unittest"
fi
