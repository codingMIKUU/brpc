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
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <future>
#include <memory>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <vector>
#include <gflags/gflags.h>
#include "butil/atomicops.h"
#include "butil/endpoint.h"
#include "butil/logging.h"
#include "butil/time.h"
#include "brpc/closure_guard.h"
#include "brpc/server.h"
#include "scheduler_cpu_affinity.h"
#include "bvar/variable.h"
#include "test.pb.h"

#ifdef BRPC_WITH_RDMA

DEFINE_int32(port, 8002, "TCP Port of this server");
DEFINE_bool(use_rdma, true, "Use RDMA or not");
DEFINE_int32(user_scheduler_num, 1, "Server response Socket-queue scheduler threads");
DEFINE_string(scheduler_cpu_set, "",
              "Reserve physical CPU cores for response schedulers (auto or a CPU list)");

butil::atomic<uint64_t> g_last_time(0);
std::vector<unsigned> g_scheduler_cpus;

namespace test {
class ServerResponseScheduler {
public:
    ServerResponseScheduler(int scheduler_num,
                            const std::vector<unsigned>& scheduler_cpus)
        : _scheduler_num(scheduler_num)
        , _scheduler_cpus(scheduler_cpus)
        , _stopping(false) {}

    ~ServerResponseScheduler() { Stop(); }

    bool Start() { return EnsureStarted(); }

    bool Enqueue(uint32_t node_id, uint32_t qp_id,
                 const butil::EndPoint& peer,
                 google::protobuf::Closure* done) {
        if (done == nullptr || !EnsureStarted() ||
            _stopping.load(std::memory_order_acquire)) {
            return false;
        }
        const SocketKey key = {butil::ip2int(peer.ip), peer.port, node_id, qp_id};
        const uint64_t route =
            static_cast<uint64_t>(key.peer_ip) * 2654435761ULL +
            static_cast<uint64_t>(key.peer_port) * 2246822519ULL +
            static_cast<uint64_t>(node_id) * 3266489917ULL + qp_id;
        LogicalSocket* socket = GetOrCreateSocket(
            key, static_cast<int>(route % static_cast<uint64_t>(_scheduler_num)));
        if (socket == nullptr) {
            return false;
        }
        {
            std::lock_guard<std::mutex> lock(socket->mutex);
            if (_stopping.load(std::memory_order_relaxed)) {
                return false;
            }
            socket->queue.push_back(done);
        }
        Scheduler* scheduler = _schedulers[socket->scheduler_id].get();
        {
            std::lock_guard<std::mutex> lock(scheduler->wake_mutex);
            ++scheduler->wake_epoch;
        }
        scheduler->wake.notify_one();
        return true;
    }

    void Stop() {
        std::vector<Scheduler*> schedulers;
        {
            std::lock_guard<std::mutex> lock(_state_mutex);
            if (_stopping.exchange(true, std::memory_order_acq_rel)) {
                return;
            }
            if (!_started.load(std::memory_order_acquire)) {
                return;
            }
            for (const auto& scheduler : _schedulers) {
                schedulers.push_back(scheduler.get());
            }
        }
        for (Scheduler* scheduler : schedulers) {
            {
                std::lock_guard<std::mutex> lock(scheduler->wake_mutex);
                ++scheduler->wake_epoch;
            }
            scheduler->wake.notify_one();
        }
        for (Scheduler* scheduler : schedulers) {
            if (scheduler->thread.joinable()) {
                scheduler->thread.join();
            }
        }
    }

private:
    struct SocketKey {
        uint32_t peer_ip;
        int peer_port;
        uint32_t node_id;
        uint32_t qp_id;

        bool operator==(const SocketKey& other) const {
            return peer_ip == other.peer_ip && peer_port == other.peer_port &&
                   node_id == other.node_id && qp_id == other.qp_id;
        }
    };

    struct SocketKeyHash {
        size_t operator()(const SocketKey& key) const {
            size_t value = key.peer_ip;
            value ^= static_cast<size_t>(key.peer_port) + 0x9e3779b9 +
                     (value << 6) + (value >> 2);
            value ^= static_cast<size_t>(key.node_id) + 0x9e3779b9 +
                     (value << 6) + (value >> 2);
            value ^= static_cast<size_t>(key.qp_id) + 0x9e3779b9 +
                     (value << 6) + (value >> 2);
            return value;
        }
    };

    struct LogicalSocket {
        explicit LogicalSocket(int owner) : scheduler_id(owner) {}
        int scheduler_id;
        std::mutex mutex;
        std::deque<google::protobuf::Closure*> queue;
    };

    struct Scheduler {
        std::vector<LogicalSocket*> sockets;
        std::mutex sockets_mutex;
        std::thread thread;
        std::mutex wake_mutex;
        std::condition_variable wake;
        std::promise<bool> affinity_startup;
        uint64_t wake_epoch{0};
        size_t cursor{0};
    };

    bool EnsureStarted() {
        if (_started.load(std::memory_order_acquire)) {
            return !_stopping.load(std::memory_order_acquire);
        }
        std::lock_guard<std::mutex> lock(_state_mutex);
        if (_started.load(std::memory_order_relaxed)) {
            return !_stopping.load(std::memory_order_acquire);
        }
        if (_stopping.load(std::memory_order_acquire) ||
            _scheduler_num <= 0) {
            LOG(ERROR) << "Invalid server response scheduler configuration: schedulers="
                       << _scheduler_num;
            return false;
        }
        _schedulers.resize(_scheduler_num);
        for (int i = 0; i < _scheduler_num; ++i) {
            _schedulers[i].reset(new Scheduler);
        }
        std::vector<std::future<bool> > startup;
        startup.reserve(_scheduler_num);
        for (int i = 0; i < _scheduler_num; ++i) {
            startup.push_back(_schedulers[i]->affinity_startup.get_future());
            _schedulers[i]->thread = std::thread(
                &ServerResponseScheduler::Run, this, i);
        }
        bool affinity_ok = true;
        for (size_t i = 0; i < startup.size(); ++i) {
            affinity_ok = startup[i].get() && affinity_ok;
        }
        if (!affinity_ok) {
            _stopping.store(true, std::memory_order_release);
            for (const auto& scheduler : _schedulers) {
                {
                    std::lock_guard<std::mutex> wake_lock(scheduler->wake_mutex);
                    ++scheduler->wake_epoch;
                }
                scheduler->wake.notify_one();
            }
            for (const auto& scheduler : _schedulers) {
                if (scheduler->thread.joinable()) {
                    scheduler->thread.join();
                }
            }
            LOG(ERROR) << "Failed to start server response schedulers with their reserved CPU affinity";
            return false;
        }
        _started.store(true, std::memory_order_release);
        LOG(INFO) << "Started server response Socket scheduler: schedulers="
                  << _scheduler_num;
        return true;
    }

    LogicalSocket* GetOrCreateSocket(const SocketKey& key, int owner) {
        std::lock_guard<std::mutex> lock(_sockets_mutex);
        auto it = _sockets.find(key);
        if (it != _sockets.end()) {
            return it->second.get();
        }
        std::unique_ptr<LogicalSocket> fresh(new LogicalSocket(owner));
        LogicalSocket* result = fresh.get();
        _sockets.emplace(key, std::move(fresh));
        Scheduler* scheduler = _schedulers[owner].get();
        {
            std::lock_guard<std::mutex> sockets_lock(scheduler->sockets_mutex);
            scheduler->sockets.push_back(result);
        }
        {
            std::lock_guard<std::mutex> wake_lock(scheduler->wake_mutex);
            ++scheduler->wake_epoch;
        }
        scheduler->wake.notify_one();
        return result;
    }

    void Run(int scheduler_id) {
        Scheduler* scheduler = _schedulers[scheduler_id].get();
        const bool affinity_ok = _scheduler_cpus.empty() ||
            rdma_performance::BindCurrentThreadToSchedulerCpu(
                static_cast<size_t>(scheduler_id), _scheduler_cpus);
        scheduler->affinity_startup.set_value(affinity_ok);
        if (!affinity_ok) {
            return;
        }
        for (;;) {
            uint64_t observed_epoch;
            {
                std::lock_guard<std::mutex> lock(scheduler->wake_mutex);
                observed_epoch = scheduler->wake_epoch;
            }
            std::vector<LogicalSocket*> sockets;
            {
                std::lock_guard<std::mutex> lock(scheduler->sockets_mutex);
                sockets = scheduler->sockets;
            }
            bool did_work = false;
            const size_t count = sockets.size();
            for (size_t n = 0; n < count; ++n) {
                const size_t pos = (scheduler->cursor + n) % count;
                LogicalSocket* socket = sockets[pos];
                google::protobuf::Closure* done = nullptr;
                {
                    std::lock_guard<std::mutex> lock(socket->mutex);
                    if (!socket->queue.empty()) {
                        done = socket->queue.front();
                        socket->queue.pop_front();
                    }
                }
                if (done == nullptr) {
                    continue;
                }
                scheduler->cursor = (pos + 1) % count;
                done->Run();
                did_work = true;
                break;
            }
            if (did_work) {
                continue;
            }
            if (_stopping.load(std::memory_order_acquire)) {
                break;
            }
            std::unique_lock<std::mutex> lock(scheduler->wake_mutex);
            scheduler->wake.wait(lock, [this, scheduler, observed_epoch] {
                return _stopping.load(std::memory_order_acquire) ||
                       scheduler->wake_epoch != observed_epoch;
            });
        }
    }

    const int _scheduler_num;
    const std::vector<unsigned> _scheduler_cpus;
    std::atomic<bool> _stopping;
    std::atomic<bool> _started{false};
    std::mutex _state_mutex;
    std::mutex _sockets_mutex;
    std::unordered_map<SocketKey, std::unique_ptr<LogicalSocket>,
                       SocketKeyHash> _sockets;
    std::vector<std::unique_ptr<Scheduler> > _schedulers;
};

class PerfTestServiceImpl : public PerfTestService {
public:
    explicit PerfTestServiceImpl(ServerResponseScheduler* response_scheduler)
        : _response_scheduler(response_scheduler) {}
    ~PerfTestServiceImpl() {}

    void Test(google::protobuf::RpcController* cntl_base,
              const PerfTestRequest* request,
              PerfTestResponse* response,
              google::protobuf::Closure* done) {
        brpc::ClosureGuard done_guard(done);
        uint64_t last = g_last_time.load(butil::memory_order_relaxed);
        uint64_t now = butil::monotonic_time_us();
        if (now > last && now - last > 100000) {
            if (g_last_time.exchange(now, butil::memory_order_relaxed) == last) {
                response->set_cpu_usage(bvar::Variable::describe_exposed("process_cpu_usage"));
            } else {
                response->set_cpu_usage("");
            }
        } else {
            response->set_cpu_usage("");
        }
        if (request->has_simulated_node_id()) {
            response->set_simulated_node_id(request->simulated_node_id());
        }
        if (request->has_simulated_qp_id()) {
            response->set_simulated_qp_id(request->simulated_qp_id());
        }
        if (request->echo_attachment()) {
            brpc::Controller* cntl =
                static_cast<brpc::Controller*>(cntl_base);
            cntl->response_attachment().append(cntl->request_attachment());
        }
        if (request->has_simulated_node_id() &&
            request->has_simulated_qp_id() && done != nullptr) {
            google::protobuf::Closure* response_done = done_guard.release();
            const butil::EndPoint peer =
                static_cast<brpc::Controller*>(cntl_base)->remote_side();
            if (!_response_scheduler->Enqueue(request->simulated_node_id(),
                                              request->simulated_qp_id(),
                                              peer, response_done)) {
                LOG(ERROR) << "Fail to enqueue server RPC response; completing directly";
                response_done->Run();
            }
        }
    }

private:
    ServerResponseScheduler* _response_scheduler;
};
}

int main(int argc, char* argv[]) {
    GFLAGS_NAMESPACE::ParseCommandLineFlags(&argc, &argv, true);

    if (!FLAGS_scheduler_cpu_set.empty() &&
        !rdma_performance::ConfigureSchedulerCpuSet(
            FLAGS_scheduler_cpu_set, FLAGS_user_scheduler_num,
            &g_scheduler_cpus)) {
        return 1;
    }

    brpc::Server server;
    test::ServerResponseScheduler response_scheduler(
        FLAGS_user_scheduler_num, g_scheduler_cpus);
    test::PerfTestServiceImpl perf_test_service_impl(&response_scheduler);

    if (!g_scheduler_cpus.empty() && !response_scheduler.Start()) {
        return 1;
    }

    if (server.AddService(&perf_test_service_impl, 
                          brpc::SERVER_DOESNT_OWN_SERVICE) != 0) {
        LOG(ERROR) << "Fail to add service";
        return -1;
    }
    g_last_time.store(0, butil::memory_order_relaxed);

    brpc::ServerOptions options;
    options.socket_mode = FLAGS_use_rdma? brpc::SOCKET_MODE_RDMA : brpc::SOCKET_MODE_TCP;
    if (server.Start(FLAGS_port, &options) != 0) {
        LOG(ERROR) << "Fail to start EchoServer";
        return -1;
    }

    server.RunUntilAskedToQuit();
    response_scheduler.Stop();
    return 0;
}

#else


int main(int argc, char* argv[]) {
    LOG(ERROR) << " brpc is not compiled with rdma. To enable it, please refer to https://github.com/apache/brpc/blob/master/docs/en/rdma.md";
    return 0;
}

#endif
