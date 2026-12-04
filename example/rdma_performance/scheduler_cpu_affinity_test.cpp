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

// Standalone Linux tests; run with at least two allowed physical cores.
#include <thread>
#include "scheduler_cpu_affinity.h"

int main() {
    using namespace rdma_performance;
    std::vector<unsigned> cpus;
    CHECK(ParseCpuList("0-2,5,2", &cpus));
    CHECK(FormatCpuList(cpus) == "0-2,5");
    for (const char* bad : {"", "-1", "+1", "3-1", "1,", "1,,2", "1-2-3", "999999"}) {
        CHECK(!ParseCpuList(bad, &cpus)) << bad;
    }

    // An unspecified tag must not remain unbound: future workers could be
    // created from a scheduler with a one-CPU mask.
    FLAGS_task_group_ntags = 2;
    FLAGS_cpu_set = "1:1-3";
    CHECK(FilterBthreadCpuSet({0, 2}));
    CHECK_EQ(FLAGS_cpu_set, "0:0,2;1:2");
    FLAGS_cpu_set = "1:1";
    CHECK(!FilterBthreadCpuSet({0, 2}));
    FLAGS_cpu_set = "0-3";
    CHECK(FilterBthreadCpuSet({0, 2}));
    CHECK_EQ(FLAGS_cpu_set, "0,2");

    std::vector<unsigned> allowed;
    CHECK(GetAllowedCpus(&allowed));
    std::set<unsigned> cores;
    for (unsigned cpu : allowed) {
        std::vector<unsigned> siblings;
        CHECK(GetThreadSiblings(cpu, &siblings));
        cores.insert(siblings.front());
    }
    CHECK_GE(cores.size(), 2u) << "Test requires two allowed physical cores";
    FLAGS_task_group_ntags = 1;
    FLAGS_cpu_set.clear();
    std::vector<unsigned> reserved;
    CHECK(ConfigureSchedulerCpuSet("auto", 1, &reserved));
    CHECK_EQ(reserved.size(), 1u);
    std::vector<unsigned> siblings;
    CHECK(GetThreadSiblings(reserved[0], &siblings));
    auto check_worker = [&] {
        std::vector<unsigned> mask;
        CHECK(GetAllowedCpus(&mask));
        for (unsigned sibling : siblings) {
            CHECK(!std::binary_search(mask.begin(), mask.end(), sibling));
        }
    };
    check_worker();
    // New application threads inherit the worker mask, while the scheduler
    // explicitly widens its mask to its own reserved CPU.
    std::thread worker(check_worker);
    worker.join();
    std::thread scheduler([&] {
        check_worker();
        CHECK(BindCurrentThreadToSchedulerCpu(0, reserved));
        std::vector<unsigned> mask;
        CHECK(GetAllowedCpus(&mask));
        CHECK(mask == reserved);
    });
    scheduler.join();
    check_worker();
    LOG(INFO) << "Scheduler CPU affinity tests passed";
    return 0;
}
