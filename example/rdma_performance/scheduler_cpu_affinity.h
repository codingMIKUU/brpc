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

#ifndef RDMA_PERFORMANCE_SCHEDULER_CPU_AFFINITY_H
#define RDMA_PERFORMANCE_SCHEDULER_CPU_AFFINITY_H

#include <algorithm>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <dirent.h>
#include <fstream>
#include <pthread.h>
#include <sched.h>
#include <set>
#include <sstream>
#include <string>
#include <sys/syscall.h>
#include <unistd.h>
#include <vector>
#include <gflags/gflags.h>
#include "butil/logging.h"

DECLARE_int32(task_group_ntags);
DECLARE_string(cpu_set);

namespace rdma_performance {

inline bool ParseCpuNumber(const std::string& text, unsigned* value) {
    if (text.empty()) {
        return false;
    }
    if (text.find_first_not_of("0123456789") != std::string::npos) {
        return false;
    }
    char* end = nullptr;
    errno = 0;
    const unsigned long parsed = std::strtoul(text.c_str(), &end, 10);
    if (errno != 0 || end == text.c_str() || *end != '\0' ||
        parsed >= CPU_SETSIZE) {
        return false;
    }
    *value = static_cast<unsigned>(parsed);
    return true;
}

inline bool ParseCpuList(const std::string& text,
                         std::vector<unsigned>* cpus) {
    std::set<unsigned> parsed;
    size_t begin = 0;
    while (begin < text.size()) {
        const size_t end = text.find(',', begin);
        const std::string item = text.substr(
            begin, end == std::string::npos ? std::string::npos : end - begin);
        const size_t dash = item.find('-');
        unsigned first = 0;
        unsigned last = 0;
        if (dash == std::string::npos) {
            if (!ParseCpuNumber(item, &first)) {
                return false;
            }
            last = first;
        } else if (item.find('-', dash + 1) != std::string::npos ||
                   !ParseCpuNumber(item.substr(0, dash), &first) ||
                   !ParseCpuNumber(item.substr(dash + 1), &last) ||
                   first > last) {
            return false;
        }
        for (unsigned cpu = first; cpu <= last; ++cpu) {
            parsed.insert(cpu);
        }
        if (end == std::string::npos) {
            break;
        }
        begin = end + 1;
        if (begin == text.size()) {
            return false;
        }
    }
    if (parsed.empty()) {
        return false;
    }
    cpus->assign(parsed.begin(), parsed.end());
    return true;
}

inline std::string FormatCpuList(const std::vector<unsigned>& cpus) {
    std::ostringstream out;
    for (size_t i = 0; i < cpus.size();) {
        if (i != 0) {
            out << ',';
        }
        size_t end = i;
        while (end + 1 < cpus.size() && cpus[end + 1] == cpus[end] + 1) {
            ++end;
        }
        out << cpus[i];
        if (end != i) {
            out << '-' << cpus[end];
        }
        i = end + 1;
    }
    return out.str();
}

inline bool GetAllowedCpus(std::vector<unsigned>* cpus) {
#if defined(__linux__)
    cpu_set_t allowed;
    CPU_ZERO(&allowed);
    if (sched_getaffinity(0, sizeof(allowed), &allowed) != 0) {
        PLOG(ERROR) << "sched_getaffinity failed while reserving scheduler CPUs";
        return false;
    }
    for (unsigned cpu = 0; cpu < CPU_SETSIZE; ++cpu) {
        if (CPU_ISSET(cpu, &allowed)) {
            cpus->push_back(cpu);
        }
    }
    if (cpus->empty()) {
        LOG(ERROR) << "No CPUs are available for scheduler affinity";
        return false;
    }
    return true;
#else
    LOG(ERROR) << "Scheduler CPU reservation is only supported on Linux";
    return false;
#endif
}

inline bool GetThreadSiblings(unsigned cpu, std::vector<unsigned>* siblings) {
    const std::string path = "/sys/devices/system/cpu/cpu" +
        std::to_string(cpu) + "/topology/thread_siblings_list";
    std::ifstream input(path.c_str());
    std::string value;
    if (!input || !std::getline(input, value) ||
        !ParseCpuList(value, siblings) ||
        !std::binary_search(siblings->begin(), siblings->end(), cpu)) {
        LOG(ERROR) << "Unable to read CPU topology for cpu=" << cpu
                   << " from " << path;
        return false;
    }
    return true;
}

inline bool FilterBthreadCpuSet(const std::vector<unsigned>& worker_cpus) {
    const std::string old_value = FLAGS_cpu_set;
    std::set<unsigned> worker_set(worker_cpus.begin(), worker_cpus.end());
    const int tag_count = std::max(1, FLAGS_task_group_ntags);

    if (old_value.empty() ||
        (old_value.find(':') == std::string::npos &&
         old_value.find(';') == std::string::npos)) {
        std::set<unsigned> selected = worker_set;
        if (!old_value.empty()) {
            std::vector<unsigned> configured;
            if (!ParseCpuList(old_value, &configured)) {
                LOG(ERROR) << "Invalid --cpu_set: " << old_value;
                return false;
            }
            selected.clear();
            for (unsigned cpu : configured) {
                if (worker_set.count(cpu) != 0) {
                    selected.insert(cpu);
                }
            }
        }
        if (selected.empty()) {
            LOG(ERROR) << "--cpu_set has no CPUs left after reserving scheduler cores";
            return false;
        }
        std::vector<unsigned> selected_cpus(selected.begin(), selected.end());
        FLAGS_cpu_set = FormatCpuList(selected_cpus);
        return true;
    }

    // Cover unspecified tags as well: a worker may be created by a pinned
    // scheduler, and must not inherit that scheduler-only affinity.
    std::vector<std::set<unsigned> > per_tag(tag_count, worker_set);
    size_t begin = 0;
    while (begin < old_value.size()) {
        const size_t end = old_value.find(';', begin);
        const std::string segment = old_value.substr(
            begin, end == std::string::npos ? std::string::npos : end - begin);
        const size_t colon = segment.find(':');
        unsigned tag = 0;
        if (colon == std::string::npos ||
            !ParseCpuNumber(segment.substr(0, colon), &tag) ||
            tag >= per_tag.size()) {
            LOG(ERROR) << "Invalid per-tag --cpu_set segment: " << segment;
            return false;
        }
        std::vector<unsigned> configured;
        if (!ParseCpuList(segment.substr(colon + 1), &configured)) {
            LOG(ERROR) << "Invalid per-tag --cpu_set CPU list: " << segment;
            return false;
        }
        per_tag[tag].clear();
        for (unsigned cpu : configured) {
            if (worker_set.count(cpu) != 0) {
                per_tag[tag].insert(cpu);
            }
        }
        if (per_tag[tag].empty()) {
            LOG(ERROR) << "--cpu_set tag " << tag
                       << " has no CPUs left after reserving scheduler cores";
            return false;
        }
        if (end == std::string::npos) {
            break;
        }
        begin = end + 1;
        if (begin == old_value.size()) {
            LOG(ERROR) << "Invalid trailing separator in --cpu_set";
            return false;
        }
    }

    std::ostringstream filtered;
    bool first_tag = true;
    for (size_t tag = 0; tag < per_tag.size(); ++tag) {
        if (per_tag[tag].empty()) {
            continue;
        }
        if (!first_tag) {
            filtered << ';';
        }
        first_tag = false;
        std::vector<unsigned> cpus(per_tag[tag].begin(), per_tag[tag].end());
        filtered << tag << ':' << FormatCpuList(cpus);
    }
    FLAGS_cpu_set = filtered.str();
    return true;
}

inline bool BindCurrentThreadToCpuSet(const std::vector<unsigned>& cpus) {
#if defined(__linux__)
    cpu_set_t mask;
    CPU_ZERO(&mask);
    for (unsigned cpu : cpus) {
        CPU_SET(cpu, &mask);
    }
    const int rc = pthread_setaffinity_np(pthread_self(), sizeof(mask), &mask);
    if (rc != 0) {
        LOG(ERROR) << "Failed to restrict startup thread to worker CPUs: "
                   << strerror(rc);
        return false;
    }
    return true;
#else
    (void)cpus;
    return false;
#endif
}

inline bool BindExistingThreadsToCpuSet(
        const std::vector<unsigned>& cpus) {
#if defined(__linux__)
    DIR* tasks = opendir("/proc/self/task");
    if (tasks == nullptr) {
        PLOG(ERROR) << "Unable to enumerate process threads for CPU isolation";
        return false;
    }
    cpu_set_t mask;
    CPU_ZERO(&mask);
    for (unsigned cpu : cpus) {
        CPU_SET(cpu, &mask);
    }
    const pid_t self_tid = static_cast<pid_t>(syscall(SYS_gettid));
    bool success = true;
    struct dirent* entry = nullptr;
    while ((entry = readdir(tasks)) != nullptr) {
        char* end = nullptr;
        errno = 0;
        const long parsed = std::strtol(entry->d_name, &end, 10);
        if (errno != 0 || end == entry->d_name || *end != '\0' ||
            parsed <= 0 || parsed == self_tid) {
            continue;
        }
        if (sched_setaffinity(static_cast<pid_t>(parsed), sizeof(mask), &mask) != 0 &&
            errno != ESRCH) {
            PLOG(ERROR) << "Failed to restrict existing thread tid=" << parsed
                        << " to bthread worker CPUs";
            success = false;
        }
    }
    closedir(tasks);
    return success;
#else
    (void)cpus;
    return false;
#endif
}

inline bool ConfigureSchedulerCpuSet(const std::string& request,
                                     int scheduler_count,
                                     std::vector<unsigned>* scheduler_cpus) {
    if (request.empty()) {
        return true;
    }
    if (scheduler_count <= 0) {
        LOG(ERROR) << "Cannot reserve scheduler CPUs when scheduler count is "
                   << scheduler_count;
        return false;
    }

    std::vector<unsigned> allowed;
    if (!GetAllowedCpus(&allowed)) {
        return false;
    }
    const std::set<unsigned> allowed_set(allowed.begin(), allowed.end());
    std::set<unsigned> reserved;
    scheduler_cpus->clear();

    if (request == "auto") {
        std::set<unsigned> seen_cores;
        for (auto it = allowed.rbegin(); it != allowed.rend(); ++it) {
            const unsigned cpu = *it;
            std::vector<unsigned> siblings;
            if (!GetThreadSiblings(cpu, &siblings)) {
                return false;
            }
            const unsigned core = siblings.front();
            if (!seen_cores.insert(core).second) {
                continue;
            }
            scheduler_cpus->push_back(cpu);
            for (unsigned sibling : siblings) {
                if (allowed_set.count(sibling) != 0) {
                    reserved.insert(sibling);
                }
            }
            if (static_cast<int>(scheduler_cpus->size()) == scheduler_count) {
                break;
            }
        }
    } else {
        std::vector<unsigned> requested;
        if (!ParseCpuList(request, &requested)) {
            LOG(ERROR) << "Invalid --scheduler_cpu_set: " << request;
            return false;
        }
        std::set<unsigned> seen_cores;
        for (unsigned cpu : requested) {
            if (allowed_set.count(cpu) == 0) {
                LOG(ERROR) << "Scheduler CPU " << cpu
                           << " is outside the process CPU affinity";
                return false;
            }
            std::vector<unsigned> siblings;
            if (!GetThreadSiblings(cpu, &siblings)) {
                return false;
            }
            const unsigned core = siblings.front();
            if (seen_cores.insert(core).second) {
                scheduler_cpus->push_back(cpu);
            }
            for (unsigned sibling : siblings) {
                if (allowed_set.count(sibling) != 0) {
                    reserved.insert(sibling);
                }
            }
            if (static_cast<int>(scheduler_cpus->size()) == scheduler_count) {
                break;
            }
        }
    }

    if (static_cast<int>(scheduler_cpus->size()) < scheduler_count) {
        LOG(ERROR) << "Scheduler CPU set contains only " << scheduler_cpus->size()
                   << " distinct physical cores for " << scheduler_count
                   << " scheduler threads";
        return false;
    }

    std::vector<unsigned> worker_cpus;
    for (unsigned cpu : allowed) {
        if (reserved.count(cpu) == 0) {
            worker_cpus.push_back(cpu);
        }
    }
    if (worker_cpus.empty()) {
        LOG(ERROR) << "Scheduler CPU reservation leaves no CPUs for bthread workers";
        return false;
    }
    if (!FilterBthreadCpuSet(worker_cpus)) {
        return false;
    }
    // Restrict the creator first so subsequent helper threads inherit this mask.
    if (!BindCurrentThreadToCpuSet(worker_cpus)) {
        return false;
    }
    if (!BindExistingThreadsToCpuSet(worker_cpus)) {
        return false;
    }

    scheduler_cpus->resize(scheduler_count);
    LOG(INFO) << "Reserved scheduler CPUs=" << FormatCpuList(*scheduler_cpus)
              << ", bthread worker CPUs=" << FLAGS_cpu_set;
    return true;
}

inline bool BindCurrentThreadToSchedulerCpu(
        size_t scheduler_id, const std::vector<unsigned>& scheduler_cpus) {
#if defined(__linux__)
    if (scheduler_id >= scheduler_cpus.size()) {
        return false;
    }
    cpu_set_t cpus;
    CPU_ZERO(&cpus);
    CPU_SET(scheduler_cpus[scheduler_id], &cpus);
    const int rc = pthread_setaffinity_np(pthread_self(), sizeof(cpus), &cpus);
    if (rc != 0) {
        LOG(ERROR) << "Failed to pin scheduler=" << scheduler_id << " to cpu="
                   << scheduler_cpus[scheduler_id] << ": " << strerror(rc);
        return false;
    }
    const std::string name = "rpc_sched:" + std::to_string(scheduler_id);
    pthread_setname_np(pthread_self(), name.substr(0, 15).c_str());
    LOG(INFO) << "Pinned scheduler=" << scheduler_id
              << " to cpu=" << scheduler_cpus[scheduler_id];
    return true;
#else
    (void)scheduler_id;
    (void)scheduler_cpus;
    return false;
#endif
}

}  // namespace rdma_performance

#endif  // RDMA_PERFORMANCE_SCHEDULER_CPU_AFFINITY_H
