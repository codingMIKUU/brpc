// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#ifndef RDMA_PERFORMANCE_SCHEDULER_QUEUE_H
#define RDMA_PERFORMANCE_SCHEDULER_QUEUE_H

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <new>
#include <type_traits>
#include <utility>
#include <vector>
#include <linux/futex.h>
#include <sys/syscall.h>
#include <unistd.h>

namespace rdma_performance {

// One actual pthread calls Enqueue; one scheduler calls Dequeue and Empty.
// Producers must not call Empty: the consumer cursor is intentionally private.
// The queue grows in blocks, and retains a small reverse-SPSC free-block cache.
// Construction/destruction require both sides to be quiescent.
template <typename T>
class SpscQueue {
public:
    SpscQueue() = default;
    SpscQueue(const SpscQueue&) = delete;
    SpscQueue& operator=(const SpscQueue&) = delete;

    ~SpscQueue() {
        Block* block = _head ? _head : _first.load(std::memory_order_relaxed);
        size_t index = _head ? _read_index : 0;
        while (block) {
            const size_t count = block->published.load(std::memory_order_relaxed);
            for (; index < count; ++index) {
                block->Value(index)->~T();
            }
            Block* next = block->next.load(std::memory_order_relaxed);
            delete block;
            block = next;
            index = 0;
        }
        const uint64_t end = _recycle_write.load(std::memory_order_relaxed);
        for (uint64_t i = _recycle_read.load(std::memory_order_relaxed); i != end; ++i) {
            delete _recycled[i % kRecycledBlocks];
        }
    }

    void Enqueue(const T& value) {
        if (_tail == nullptr) {
            _tail = AcquireBlock();
            new (&_tail->items[0]) T(value);
            _write_index = 1;
            _tail->published.store(1, std::memory_order_release);
            _first.store(_tail, std::memory_order_release);
            return;
        }
        if (_write_index == kBlockEntries) {
            Block* old_tail = _tail;
            _tail = AcquireBlock();
            _write_index = 0;
            // Last access to old_tail by the producer. The consumer may recycle
            // it immediately after acquiring this link and consuming all items.
            old_tail->next.store(_tail, std::memory_order_release);
        }
        new (&_tail->items[_write_index]) T(value);
        ++_write_index;
        _tail->published.store(_write_index, std::memory_order_release);
    }

    bool Dequeue(T& value) {
        if (_head == nullptr) {
            _head = _first.load(std::memory_order_acquire);
            if (_head == nullptr) {
                return false;
            }
        }
        if (_read_index == kBlockEntries) {
            Block* next = _head->next.load(std::memory_order_acquire);
            if (next == nullptr) {
                return false;
            }
            Block* retired = _head;
            _head = next;
            _read_index = 0;
            RecycleBlock(retired);
        }
        if (_read_index == _head->published.load(std::memory_order_acquire)) {
            return false;
        }
        T* item = _head->Value(_read_index);
        value = std::move(*item);
        item->~T();
        ++_read_index;
        return true;
    }

    bool Empty() const {
        Block* block = _head ? _head : _first.load(std::memory_order_acquire);
        if (block == nullptr) {
            return true;
        }
        if (_read_index == kBlockEntries) {
            block = block->next.load(std::memory_order_acquire);
            return block == nullptr ||
                   block->published.load(std::memory_order_acquire) == 0;
        }
        return _read_index == block->published.load(std::memory_order_acquire);
    }

private:
    static constexpr size_t kBlockEntries = 256;
    static constexpr size_t kRecycledBlocks = 16;

    struct Block {
        std::atomic<Block*> next{nullptr};
        std::atomic<size_t> published{0};
        typename std::aligned_storage<sizeof(T), alignof(T)>::type items[kBlockEntries];

        T* Value(size_t index) { return reinterpret_cast<T*>(&items[index]); }
    };

    Block* AcquireBlock() {
        const uint64_t read = _recycle_read.load(std::memory_order_relaxed);
        if (read == _recycle_write.load(std::memory_order_acquire)) {
            return new Block;
        }
        Block* block = _recycled[read % kRecycledBlocks];
        _recycle_read.store(read + 1, std::memory_order_release);
        block->next.store(nullptr, std::memory_order_relaxed);
        block->published.store(0, std::memory_order_relaxed);
        return block;
    }

    void RecycleBlock(Block* block) {
        const uint64_t write = _recycle_write.load(std::memory_order_relaxed);
        if (write - _recycle_read.load(std::memory_order_acquire) == kRecycledBlocks) {
            delete block;
            return;
        }
        _recycled[write % kRecycledBlocks] = block;
        _recycle_write.store(write + 1, std::memory_order_release);
    }

    // Padding separates writes by the two owners without requiring over-aligned
    // allocation support (this benchmark is also built as C++14).
    Block* _tail{nullptr};
    size_t _write_index{0};
    std::atomic<uint64_t> _recycle_read{0};
    char _producer_padding[64];
    Block* _head{nullptr};
    size_t _read_index{0};
    std::atomic<uint64_t> _recycle_write{0};
    char _consumer_padding[64];
    std::atomic<Block*> _first{nullptr};
    Block* _recycled[kRecycledBlocks];
};

// Single waiter, multiple notifiers. The consumer MUST arm before inspecting
// queues/credits, then CancelWait after finding work or Wait after finding none.
// An epoch increment is performed even while busy, but no mutex or futex syscall
// is needed then. SC ordering closes both publication/scan and arm/wake races.
class SchedulerWakeup {
public:
    uint32_t PrepareWait() {
        _armed.store(true, std::memory_order_seq_cst);
        return _epoch.load(std::memory_order_seq_cst);
    }

    void CancelWait() { _armed.store(false, std::memory_order_seq_cst); }

    void Notify() {
        _epoch.fetch_add(1, std::memory_order_seq_cst);
        if (_armed.load(std::memory_order_seq_cst)) {
            syscall(SYS_futex, EpochAddress(), FUTEX_WAKE_PRIVATE, 1,
                    nullptr, nullptr, 0);
        }
    }

    void Wait(uint32_t epoch) {
        // If work was published after PrepareWait, the expected-value check
        // prevents sleeping. EINTR/spurious wakeups simply cause another scan.
        syscall(SYS_futex, EpochAddress(), FUTEX_WAIT_PRIVATE, epoch,
                nullptr, nullptr, 0);
        CancelWait();
    }

private:
    uint32_t* EpochAddress() {
        static_assert(sizeof(std::atomic<uint32_t>) == sizeof(uint32_t),
                      "futex needs a four-byte atomic word");
        static_assert(ATOMIC_INT_LOCK_FREE == 2, "futex word must be lock-free");
        return reinterpret_cast<uint32_t*>(&_epoch);
    }
    std::atomic<uint32_t> _epoch{0};
    std::atomic<bool> _armed{false};
};

// Pointers stay alive until the consumer thread has joined. Registration is
// rare; the consumer refreshes its private list only when registration changes.
template <typename T>
class SocketRegistry {
public:
    void Register(T* socket) {
        std::lock_guard<std::mutex> lock(_mutex);
        _sockets.push_back(socket);
        _generation.fetch_add(1, std::memory_order_release);
    }

    bool Refresh(std::vector<T*>* snapshot, uint64_t* generation) {
        if (_generation.load(std::memory_order_acquire) == *generation) {
            return false;
        }
        std::lock_guard<std::mutex> lock(_mutex);
        *snapshot = _sockets;
        *generation = _generation.load(std::memory_order_relaxed);
        return true;
    }

private:
    std::mutex _mutex;
    std::vector<T*> _sockets;
    std::atomic<uint64_t> _generation{0};
};

// Pointer identity alone is insufficient for a TLS cache: a later benchmark
// instance can reuse the same address. A monotonically increasing token avoids
// dereferencing stale Socket pointers across repeated benchmark runs.
inline uint64_t NextSchedulerInstanceId() {
    static std::atomic<uint64_t> next{1};
    return next.fetch_add(1, std::memory_order_relaxed);
}

}  // namespace rdma_performance

#endif  // RDMA_PERFORMANCE_SCHEDULER_QUEUE_H
