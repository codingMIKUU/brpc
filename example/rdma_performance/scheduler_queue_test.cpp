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

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <thread>
#include "scheduler_queue.h"

namespace {
void Require(bool ok, const char* what) {
    if (!ok) {
        std::cerr << "FAIL: " << what << '\n';
        std::abort();
    }
}

struct Item {
    uint64_t sequence{0};
    uint64_t checksum{0};
};

void TestFifoAndBlockReuse() {
    rdma_performance::SpscQueue<Item> queue;
    Require(queue.Empty(), "new queue is empty");
    constexpr uint64_t count = 300000;
    std::thread producer([&] {
        for (uint64_t i = 1; i <= count; ++i) {
            queue.Enqueue(Item{i, i ^ 0xf00dcafef00dcafeULL});
            if ((i & 2047) == 0) {
                std::this_thread::yield();
            }
        }
    });
    for (uint64_t expected = 1; expected <= count; ++expected) {
        Item item;
        while (!queue.Dequeue(item)) {
            std::this_thread::yield();
        }
        Require(item.sequence == expected, "SPSC FIFO sequence");
        Require(item.checksum == (expected ^ 0xf00dcafef00dcafeULL), "SPSC publication visibility");
    }
    producer.join();
    Require(queue.Empty(), "drained queue is empty");
    Item item;
    Require(!queue.Dequeue(item), "drained queue pop fails");
    // Exceed the recycle cache in a burst, then repeatedly reuse recycled blocks.
    for (int round = 0; round < 20; ++round) {
        for (uint64_t i = 0; i < 8193; ++i) {
            queue.Enqueue(Item{i, 0});
        }
        for (uint64_t i = 0; i < 8193; ++i) {
            Require(queue.Dequeue(item) && item.sequence == i, "burst FIFO/recycle wrap");
        }
        Require(queue.Empty(), "burst drained");
    }
}

void TestDestruction() {
    auto token = std::make_shared<int>(1);
    {
        rdma_performance::SpscQueue<std::shared_ptr<int>> queue;
        for (int i = 0; i < 1234; ++i) {
            queue.Enqueue(token);
        }
        Require(token.use_count() == 1235, "queued objects own their values");
        std::shared_ptr<int> value;
        for (int i = 0; i < 300; ++i) {
            Require(queue.Dequeue(value), "dequeue nontrivial values");
        }
        value.reset();
        Require(token.use_count() == 935, "consumed values destroyed immediately");
    }
    Require(token.use_count() == 1, "pending values destroyed on teardown");
    // Destruction is also safe when no consumer has initialized its cursor.
    {
        rdma_performance::SpscQueue<std::shared_ptr<int>> queue;
        for (int i = 0; i < 513; ++i) {
            queue.Enqueue(token);
        }
    }
    Require(token.use_count() == 1, "never-read queue tears down");
}

void TestWakeRaces() {
    rdma_performance::SchedulerWakeup wake;
    rdma_performance::SpscQueue<uint64_t> queue;
    std::atomic<uint64_t> consumed{0};
    constexpr uint64_t count = 10000;
    std::thread producer([&] {
        for (uint64_t i = 1; i <= count; ++i) {
            queue.Enqueue(i);
            wake.Notify();
            while (consumed.load(std::memory_order_acquire) != i) {
                std::this_thread::yield();
            }
        }
    });
    uint64_t value = 0;
    uint64_t expected = 1;
    while (expected <= count) {
        const uint32_t epoch = wake.PrepareWait();
        if (queue.Dequeue(value)) {
            wake.CancelWait();
            Require(value == expected++, "wake-race FIFO");
            consumed.store(value, std::memory_order_release);
        } else {
            wake.Wait(epoch);
        }
    }
    producer.join();

    // Notification after inspection but before the syscall must prevent sleep.
    const uint32_t epoch = wake.PrepareWait();
    Require(queue.Empty(), "empty before notify-before-wait test");
    queue.Enqueue(42);
    wake.Notify();
    wake.Wait(epoch);
    Require(queue.Dequeue(value) && value == 42, "notify-before-wait survives");

    // Stop also uses the same event; a real sleeping consumer must wake up.
    std::atomic<bool> armed{false};
    std::atomic<bool> stop{false};
    std::thread consumer([&] {
        while (!stop.load(std::memory_order_acquire)) {
            const uint32_t token = wake.PrepareWait();
            armed.store(true, std::memory_order_release);
            if (stop.load(std::memory_order_acquire)) {
                wake.CancelWait();
                break;
            }
            wake.Wait(token);
        }
    });
    while (!armed.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    stop.store(true, std::memory_order_release);
    wake.Notify();
    consumer.join();
}

void TestManyNotifiers() {
    rdma_performance::SchedulerWakeup wake;
    std::atomic<unsigned> ready{0};
    std::vector<std::thread> producers;
    for (int worker = 0; worker < 4; ++worker) {
        producers.emplace_back([&] {
            for (int i = 0; i < 10000; ++i) {
                ready.fetch_add(1, std::memory_order_release);
                wake.Notify();
                if ((i & 63) == 0) {
                    std::this_thread::yield();
                }
            }
        });
    }
    unsigned processed = 0;
    while (processed < 40000) {
        const uint32_t epoch = wake.PrepareWait();
        const unsigned n = ready.exchange(0, std::memory_order_acquire);
        if (n) {
            wake.CancelWait();
            processed += n;
        } else {
            wake.Wait(epoch);
        }
    }
    for (auto& producer : producers) {
        producer.join();
    }
    Require(processed == 40000, "all notifier publications observed");
}

void TestConcurrentRegistration() {
    rdma_performance::SocketRegistry<int> registry;
    std::vector<int> values(4000);
    std::vector<std::thread> registrars;
    std::atomic<int> finished{0};
    for (int thread = 0; thread < 4; ++thread) {
        registrars.emplace_back([&, thread] {
            for (int i = 1000 * thread; i < 1000 * (thread + 1); ++i) {
                values[i] = i;
                registry.Register(&values[i]);
            }
            finished.fetch_add(1, std::memory_order_release);
        });
    }
    uint64_t generation = 0;
    std::vector<int*> snapshot;
    while (finished.load(std::memory_order_acquire) != 4) {
        registry.Refresh(&snapshot, &generation);
        Require(snapshot.size() == generation, "registry generation/snapshot coherence");
    }
    for (auto& thread : registrars) {
        thread.join();
    }
    registry.Refresh(&snapshot, &generation);
    Require(snapshot.size() == values.size(), "registry preserves all registrations");
    std::vector<bool> seen(values.size(), false);
    for (int* value : snapshot) {
        Require(*value >= 0 && static_cast<size_t>(*value) < seen.size(), "registered pointer published");
        Require(!seen[*value], "registered pointer unique");
        seen[*value] = true;
    }
    Require(!registry.Refresh(&snapshot, &generation), "unchanged registry skips snapshot copy");
    const uint64_t first = rdma_performance::NextSchedulerInstanceId();
    Require(rdma_performance::NextSchedulerInstanceId() > first, "instance ID changes across lifetimes");
}
}  // namespace

int main() {
    // A lost wakeup should fail the test instead of hanging the test runner.
    std::atomic<bool> done{false};
    std::thread watchdog([&] {
        for (int i = 0; i < 300 && !done.load(std::memory_order_acquire); ++i) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        Require(done.load(std::memory_order_acquire), "test deadline (possible lost wakeup)");
    });
    TestFifoAndBlockReuse();
    TestDestruction();
    TestWakeRaces();
    TestManyNotifiers();
    TestConcurrentRegistration();
    done.store(true, std::memory_order_release);
    watchdog.join();
    std::cout << "Scheduler queue, wakeup, registry, lifetime tests passed\n";
    return 0;
}
