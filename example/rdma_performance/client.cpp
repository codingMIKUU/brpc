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
#include <deque>
#include <future>
#include <memory>
#include <mutex>
#include <pthread.h>
#include <stdlib.h>
#include <unistd.h>
#include <thread>
#include <vector>
#include <gflags/gflags.h>
#include "butil/atomicops.h"
#include "butil/fast_rand.h"
#include "butil/logging.h"
#include "brpc/rdma/rdma_helper.h"
#include "brpc/server.h"
#include "brpc/socket.h"
#include "scheduler_cpu_affinity.h"
#include "scheduler_queue.h"
#include "brpc/channel.h"
#include "bthread/bthread.h"
#include "bvar/latency_recorder.h"
#include "bvar/variable.h"
#include "test.pb.h"

#ifdef BRPC_WITH_RDMA

DEFINE_int32(thread_num, 0, "How many threads are used");
DEFINE_int32(queue_depth, 1, "How many requests can be pending in the queue");
DEFINE_int32(expected_qps, 0, "The expected QPS");
DEFINE_int32(max_thread_num, 16, "The max number of threads are used");
DEFINE_int32(attachment_size, -1, "Attachment size is used (in Bytes)");
DEFINE_bool(echo_attachment, false, "Select whether attachment should be echo");
DEFINE_bool(independent_connections, false, "Give each test object its own connection group");
DEFINE_bool(verify_payload, false, "Verify echoed attachments (correctness tests only)");
DEFINE_bool(socket_scheduler, false, "Queue RPCs on worker-owned logical sockets and dispatch with user schedulers");
DEFINE_int32(simulated_node_num, 1, "Number of simulated remote nodes (one physical RDMA QP per node and QP lane)");
DEFINE_int32(qp_per_node, 1, "Number of physical RDMA QPs per simulated node");
DEFINE_int32(user_scheduler_num, 1, "Number of user-space Socket-queue schedulers");
DEFINE_int32(socket_worker_num, 0, "Maximum producer pthreads owning Socket queues; 0 grows with observed pthreads");
DEFINE_int32(engine_request_depth, 32, "Maximum in-flight RPC requests per simulated QP endpoint");
DEFINE_string(scheduler_cpu_set, "",
              "Reserve physical CPU cores for user schedulers (auto or a CPU list)");
DEFINE_string(connection_type, "single", "Connection type of the channel");
DEFINE_string(protocol, "baidu_std", "Protocol type.");
DEFINE_string(servers, "0.0.0.0:8002+0.0.0.0:8002", "IP Address of servers");
DEFINE_bool(use_rdma, true, "Use RDMA or not");
DEFINE_int32(connect_timeout_ms, 2000, "Connection timeout in milliseconds (also bounded by rpc_timeout_ms)");
DEFINE_int32(rpc_timeout_ms, 2000, "RPC call timeout");
DEFINE_int32(test_seconds, 20, "Test running time");
DEFINE_int32(test_iterations, 0, "Test iterations");
DEFINE_int32(dummy_port, 8001, "Dummy server port number");

bvar::LatencyRecorder g_latency_recorder("client");
bvar::LatencyRecorder g_scheduler_queue_latency("scheduler_queue");
bvar::LatencyRecorder g_scheduler_end_to_end_latency("scheduler_end_to_end");
bvar::LatencyRecorder g_server_cpu_recorder("server_cpu");
bvar::LatencyRecorder g_client_cpu_recorder("client_cpu");
butil::atomic<uint64_t> g_last_time(0);
butil::atomic<uint64_t> g_total_bytes;
butil::atomic<uint64_t> g_total_cnt;
std::vector<std::string> g_servers;
int rr_index = 0;
butil::atomic<bool> g_stop(false);
butil::atomic<int> g_rpc_errors(0);

butil::atomic<int64_t> g_token(10000);
std::vector<unsigned> g_scheduler_cpus;

class UserSchedulerMode {
public:
    UserSchedulerMode(int node_num, int qp_per_node, int scheduler_num,
                      int worker_num, int request_depth,
                      const std::vector<unsigned>& scheduler_cpus)
        : _node_num(node_num)
        , _qp_per_node(qp_per_node)
        , _scheduler_num(scheduler_num)
        , _worker_limit(worker_num)
        , _request_depth(request_depth)
        , _scheduler_cpus(scheduler_cpus)
        , _instance_id(rdma_performance::NextSchedulerInstanceId())
        , _stopping(false) {}

    ~UserSchedulerMode() { Stop(); }

    int Init() {
        if (_node_num <= 0 || _qp_per_node <= 0 || _scheduler_num <= 0 ||
            _worker_limit < 0 || _request_depth <= 0 || g_servers.empty()) {
            LOG(ERROR) << "Invalid Socket scheduler dimensions: nodes=" << _node_num
                       << ", qp_per_node=" << _qp_per_node
                       << ", schedulers=" << _scheduler_num
                       << ", worker_limit=" << _worker_limit
                       << ", request_depth=" << _request_depth;
            return -1;
        }
        if (static_cast<size_t>(_scheduler_num) >
            static_cast<size_t>(_node_num) * _qp_per_node) {
            LOG(ERROR) << "user_scheduler_num must not exceed the QP endpoint count: schedulers="
                       << _scheduler_num << ", real_qps="
                       << static_cast<size_t>(_node_num) * _qp_per_node;
            return -1;
        }
        const size_t channel_count =
            static_cast<size_t>(_node_num) * _qp_per_node;
        _max_worker_sets = 1000000u / channel_count;
        if (_max_worker_sets == 0 ||
            (_worker_limit > 0 &&
             static_cast<size_t>(_worker_limit) > _max_worker_sets)) {
            LOG(ERROR) << "Socket owner limit exceeds the logical Socket safety cap: limit="
                       << _worker_limit << ", max_worker_sets=" << _max_worker_sets;
            return -1;
        }
        _channels.resize(channel_count);
        _engines.resize(channel_count);
        for (size_t i = 0; i < channel_count; ++i) {
            const int node_id = static_cast<int>(i / _qp_per_node);
            const int qp_id = static_cast<int>(i % _qp_per_node);
            brpc::ChannelOptions options;
            options.socket_mode = FLAGS_use_rdma ? brpc::SOCKET_MODE_RDMA :
                                                   brpc::SOCKET_MODE_TCP;
            options.protocol = FLAGS_protocol;
            options.rdma_scheduler_mode = true;
            // One Channel with one connection group owns each simulated QP.
            options.connection_type = "single";
            options.connection_group = "rdma-perf-node-" +
                std::to_string(node_id) + "-qp-" + std::to_string(qp_id);
            options.connect_timeout_ms = FLAGS_connect_timeout_ms;
            options.timeout_ms = FLAGS_rpc_timeout_ms;
            options.max_retry = 0;
            _channels[i].reset(new brpc::Channel);
            const std::string& server = g_servers[node_id % g_servers.size()];
            if (_channels[i]->Init(server.c_str(), &options) != 0) {
                LOG(ERROR) << "Fail to initialize simulated node " << node_id
                           << " QP " << qp_id << " channel to " << server;
                return -1;
            }
            _engines[i].reset(new Engine);
            _engines[i]->owner_scheduler = static_cast<int>(i % _scheduler_num);

            // Establish every node/QP path before the timed benchmark begins.
            test::PerfTestService_Stub stub(_channels[i].get());
            test::PerfTestRequest request;
            test::PerfTestResponse response;
            brpc::Controller cntl;
            request.set_echo_attachment(false);
            request.set_simulated_node_id(node_id);
            request.set_simulated_qp_id(qp_id);
            stub.Test(&cntl, &request, &response, nullptr);
            if (cntl.Failed() || !response.has_simulated_node_id() ||
                response.simulated_node_id() != static_cast<uint32_t>(node_id) ||
                !response.has_simulated_qp_id() ||
                response.simulated_qp_id() != static_cast<uint32_t>(qp_id)) {
                LOG(ERROR) << "Simulated node/QP warmup failed: node=" << node_id
                           << ", qp=" << qp_id << ", error=" << cntl.ErrorText();
                return -1;
            }
        }

        _schedulers.resize(_scheduler_num);
        for (int scheduler_id = 0; scheduler_id < _scheduler_num; ++scheduler_id) {
            _schedulers[scheduler_id].reset(new Scheduler);
        }

        std::vector<std::future<bool> > startup;
        startup.reserve(_scheduler_num);
        for (int i = 0; i < _scheduler_num; ++i) {
            startup.push_back(_schedulers[i]->affinity_startup.get_future());
            _schedulers[i]->thread = std::thread(&UserSchedulerMode::Run, this, i);
        }
        for (size_t i = 0; i < startup.size(); ++i) {
            if (!startup[i].get()) {
                LOG(ERROR) << "Failed to start scheduler thread " << i
                           << " with its reserved CPU affinity";
                Stop();
                return -1;
            }
        }
        return 0;
    }

    void Stop() {
        if (_stopping.exchange(true, std::memory_order_acq_rel)) {
            return;
        }
        for (size_t i = 0; i < _schedulers.size(); ++i) {
            Scheduler* scheduler = _schedulers[i].get();
            scheduler->wakeup.Notify();
        }
        for (size_t i = 0; i < _schedulers.size(); ++i) {
            if (_schedulers[i]->thread.joinable()) {
                _schedulers[i]->thread.join();
            }
        }
    }

    int worker_num() const { return observed_worker_num(); }
    std::string worker_capacity() const {
        return _worker_limit > 0 ? std::to_string(_worker_limit) : "dynamic";
    }
    int observed_worker_num() const {
        std::lock_guard<std::mutex> lock(_worker_map_mutex);
        return static_cast<int>(_workers.size());
    }
    int node_num() const { return _node_num; }
    int qp_per_node() const { return _qp_per_node; }
    int scheduler_num() const { return _scheduler_num; }
    size_t real_qp_num() const { return _channels.size(); }
    int request_depth() const { return _request_depth; }

    void NextRoute(uint32_t* node_id, uint32_t* qp_id) {
        if (_channels.size() == 1) {
            *node_id = 0;
            *qp_id = 0;
            return;
        }
        const uint64_t route = _route_cursor.fetch_add(1, std::memory_order_relaxed);
        const size_t channel_id = route % _channels.size();
        *node_id = static_cast<uint32_t>(channel_id / _qp_per_node);
        *qp_id = static_cast<uint32_t>(channel_id % _qp_per_node);
    }

    brpc::Channel* channel(int node_id, int qp_id) const {
        const size_t index = static_cast<size_t>(node_id) * _qp_per_node + qp_id;
        return _channels[index].get();
    }

    void Complete(size_t engine_id) {
        Engine* engine = _engines[engine_id].get();
        const int previous = engine->in_flight.fetch_sub(1, std::memory_order_acq_rel);
        CHECK_GT(previous, 0);
        // Only the full -> available transition can unblock the consumer.
        if (previous == _request_depth) {
            _schedulers[engine->owner_scheduler]->wakeup.Notify();
        }
    }

    bool Enqueue(int node_id, int qp_id,
                 void (*run)(void*), void* arg) {
        if (_stopping.load(std::memory_order_acquire)) {
            return false;
        }
        WorkerSocketSet* worker = CurrentWorkerSockets();
        if (worker == nullptr) {
            return false;
        }
        const size_t channel_id = static_cast<size_t>(node_id) * _qp_per_node + qp_id;
        LogicalSocket* socket = worker->sockets[channel_id].get();
        socket->queue.Enqueue(ScheduledWork{
            butil::monotonic_time_us(), channel_id, run, arg});
        _schedulers[socket->scheduler_id]->wakeup.Notify();
        return true;
    }

private:
    struct ScheduledWork {
        int64_t enqueue_time_us;
        size_t engine_id;
        void (*run)(void*);
        void* arg;
    };

    struct LogicalSocket {
        LogicalSocket(int owner, size_t qp) : scheduler_id(owner), engine_id(qp) {}
        int scheduler_id;
        size_t engine_id;
        rdma_performance::SpscQueue<ScheduledWork> queue;
    };

    struct WorkerSocketSet {
        explicit WorkerSocketSet(pthread_t thread_id) : thread(thread_id) {}
        pthread_t thread;
        std::vector<std::unique_ptr<LogicalSocket> > sockets;
    };

    struct Engine {
        std::atomic<int> in_flight{0};
        int owner_scheduler{0};
    };

    struct Scheduler {
        rdma_performance::SocketRegistry<LogicalSocket> registry;
        std::thread thread;
        rdma_performance::SchedulerWakeup wakeup;
        std::promise<bool> affinity_startup;
    };

    WorkerSocketSet* CurrentWorkerSockets() {
        struct ThreadCache {
            uint64_t instance_id{0};
            WorkerSocketSet* worker{nullptr};
        };
        static thread_local ThreadCache cache;
        if (cache.instance_id == _instance_id) {
            return cache.worker;
        }
        // Registration is cold; afterwards the actual producer pthread finds
        // its Socket set through TLS without taking the global map lock.
        const pthread_t self = pthread_self();
        std::lock_guard<std::mutex> lock(_worker_map_mutex);
        for (size_t i = 0; i < _workers.size(); ++i) {
            if (pthread_equal(_workers[i]->thread, self)) {
                cache.instance_id = _instance_id;
                cache.worker = _workers[i].get();
                return cache.worker;
            }
        }
        if ((_worker_limit > 0 &&
             _workers.size() >= static_cast<size_t>(_worker_limit)) ||
            _workers.size() >= _max_worker_sets) {
            LOG(ERROR) << "Observed more producer pthreads than Socket owner capacity: "
                       << "capacity=" << worker_capacity()
                       << ", pthread=" << self;
            return nullptr;
        }
        std::unique_ptr<WorkerSocketSet> worker(new WorkerSocketSet(self));
        worker->sockets.resize(_channels.size());
        for (size_t channel = 0; channel < _channels.size(); ++channel) {
            const int owner = static_cast<int>(channel % _scheduler_num);
            worker->sockets[channel].reset(new LogicalSocket(owner, channel));
            Scheduler* scheduler = _schedulers[owner].get();
            scheduler->registry.Register(worker->sockets[channel].get());
            scheduler->wakeup.Notify();
        }
        WorkerSocketSet* result = worker.get();
        const size_t worker_index = _workers.size();
        _workers.push_back(std::move(worker));
        cache.instance_id = _instance_id;
        cache.worker = result;
        LOG(INFO) << "Registered Socket owner pthread: worker=" << worker_index
                  << ", pthread=" << self
                  << ", capacity=" << worker_capacity();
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
        std::vector<LogicalSocket*> sockets;
        uint64_t registry_generation = 0;
        size_t cursor = 0;
        const size_t dispatch_budget = 64;
        for (;;) {
            scheduler->registry.Refresh(&sockets, &registry_generation);
            const size_t count = sockets.size();
            size_t dispatched = 0;
            size_t misses = 0;
            brpc::Socket::WriteBatch write_batch;
            while (count != 0 && dispatched < dispatch_budget && misses < count) {
                if (cursor >= count) {
                    cursor = 0;
                }
                LogicalSocket* socket = sockets[cursor++];
                Engine* engine = _engines[socket->engine_id].get();
                ScheduledWork work;
                if (engine->in_flight.load(std::memory_order_acquire) >=
                        _request_depth || !socket->queue.Dequeue(work)) {
                    ++misses;
                    continue;
                }
                misses = 0;
                ++dispatched;
                engine->in_flight.fetch_add(1, std::memory_order_acq_rel);
                const int64_t now = butil::monotonic_time_us();
                if (now >= work.enqueue_time_us) {
                    g_scheduler_queue_latency << (now - work.enqueue_time_us);
                }
                work.run(work.arg);
            }
            write_batch.Flush();
            if (dispatched != 0) {
                continue;
            }
            if (_stopping.load(std::memory_order_acquire)) {
                break;
            }
            // Arm only after an empty pass. Rescan both queues and admission
            // credits before sleeping to close the publish-vs-wait race.
            const uint32_t epoch = scheduler->wakeup.PrepareWait();
            scheduler->registry.Refresh(&sockets, &registry_generation);
            bool has_work = false;
            for (LogicalSocket* socket : sockets) {
                if (_engines[socket->engine_id]->in_flight.load(
                        std::memory_order_acquire) < _request_depth &&
                    !socket->queue.Empty()) {
                    has_work = true;
                    break;
                }
            }
            if (has_work || _stopping.load(std::memory_order_acquire)) {
                scheduler->wakeup.CancelWait();
                continue;
            }
            scheduler->wakeup.Wait(epoch);
        }
    }

    const int _node_num;
    const int _qp_per_node;
    const int _scheduler_num;
    const int _worker_limit;
    const int _request_depth;
    const std::vector<unsigned> _scheduler_cpus;
    const uint64_t _instance_id;
    size_t _max_worker_sets{0};
    std::atomic<uint64_t> _route_cursor{0};
    std::atomic<bool> _stopping;
    mutable std::mutex _worker_map_mutex;
    std::vector<std::unique_ptr<WorkerSocketSet> > _workers;
    std::vector<std::unique_ptr<brpc::Channel> > _channels;
    std::vector<std::unique_ptr<Engine> > _engines;
    std::vector<std::unique_ptr<Scheduler> > _schedulers;
};

UserSchedulerMode* g_user_scheduler_mode = nullptr;

static void* GenerateToken(void* arg) {
    int64_t start_time = butil::monotonic_time_ns();
    int64_t accumulative_token = g_token.load(butil::memory_order_relaxed);
    while (!g_stop.load(butil::memory_order_acquire)) {
        bthread_usleep(100000);
        int64_t now = butil::monotonic_time_ns();
        if (accumulative_token * 1000000000 / (now - start_time) < FLAGS_expected_qps) {
            int64_t delta = FLAGS_expected_qps * (now - start_time) / 1000000000 - accumulative_token;
            g_token.fetch_add(delta, butil::memory_order_relaxed);
            accumulative_token += delta;
        }
    }
    return nullptr;
}

class PerformanceTest {
public:
    PerformanceTest(int attachment_size, bool echo_attachment)
        : _addr(nullptr)
        , _channel(nullptr)
        , _start_time(0)
        , _iterations(0)
        , _stop(false)
        , _outstanding(0)
    {
        if (attachment_size > 0) {
            _addr = malloc(attachment_size);
            butil::fast_rand_bytes(_addr, attachment_size);
            _attachment.append(_addr, attachment_size);
        }
        _echo_attachment = echo_attachment;
    }

    ~PerformanceTest() {
        if (_addr) {
            free(_addr);
        }
        delete _channel;
    }

    inline bool IsStop() {
        return _stop.load(butil::memory_order_acquire) &&
               _outstanding.load(butil::memory_order_acquire) == 0;
    }

    int Init(int /*test_index*/) {
        if (g_user_scheduler_mode != nullptr) {
            return 0;
        }
        brpc::ChannelOptions options;
        options.socket_mode = FLAGS_use_rdma? brpc::SOCKET_MODE_RDMA : brpc::SOCKET_MODE_TCP;
        options.protocol = FLAGS_protocol;
        options.connection_type = FLAGS_connection_type;
        options.connect_timeout_ms = FLAGS_connect_timeout_ms;
        options.timeout_ms = FLAGS_rpc_timeout_ms;
        options.max_retry = 0;
        if (FLAGS_independent_connections) {
            options.connection_group = "rdma-perf-" + std::to_string(rr_index);
        }
        std::string server = g_servers[(rr_index++) % g_servers.size()];
        _channel = new brpc::Channel();
        if (_channel->Init(server.c_str(), &options) != 0) {
            LOG(ERROR) << "Fail to initialize channel";
            return -1;
        }
        brpc::Controller cntl;
        test::PerfTestResponse response;
        test::PerfTestRequest request;
        request.set_echo_attachment(_echo_attachment);
        test::PerfTestService_Stub stub(_channel);
        stub.Test(&cntl, &request, &response, nullptr);
        if (cntl.Failed()) {
            LOG(ERROR) << "RPC call failed: " << cntl.ErrorText();
            return -1;
        }
        return 0;
    }

    struct RespClosure {
        brpc::Controller* cntl;
        test::PerfTestResponse* resp;
        PerformanceTest* test;
        UserSchedulerMode* scheduler_mode{nullptr};
        test::PerfTestRequest request;
        uint32_t simulated_node_id{0};
        uint32_t simulated_qp_id{0};
        size_t engine_id{0};
        bool engine_slot_reserved{false};
        int64_t enqueue_time_us{0};
        ~RespClosure() {
            if (engine_slot_reserved) {
                scheduler_mode->Complete(engine_id);
            }
            test->_outstanding.fetch_sub(1, butil::memory_order_release);
        }
    };

    void SendRequest() {
        if (_stop.load(butil::memory_order_acquire)) {
            return;
        }
        if (FLAGS_expected_qps > 0) {
            while (g_token.load(butil::memory_order_relaxed) <= 0) {
                bthread_usleep(10);
            }
            g_token.fetch_sub(1, butil::memory_order_relaxed);
        }
        RespClosure* closure = new RespClosure;
        closure->resp = new test::PerfTestResponse();
        closure->cntl = new brpc::Controller();
        closure->request.set_echo_attachment(_echo_attachment);
        closure->cntl->request_attachment().append(_attachment);
        closure->test = this;
        _outstanding.fetch_add(1, butil::memory_order_relaxed);

        if (g_user_scheduler_mode != nullptr) {
            uint32_t node_id = 0;
            uint32_t qp_id = 0;
            g_user_scheduler_mode->NextRoute(&node_id, &qp_id);
            closure->simulated_node_id = node_id;
            closure->simulated_qp_id = qp_id;
            closure->engine_id = static_cast<size_t>(node_id) *
                                 g_user_scheduler_mode->qp_per_node() + qp_id;
            closure->scheduler_mode = g_user_scheduler_mode;
            closure->enqueue_time_us = butil::monotonic_time_us();
            closure->request.set_simulated_node_id(node_id);
            closure->request.set_simulated_qp_id(qp_id);
            if (!g_user_scheduler_mode->Enqueue(
                    node_id, qp_id,
                    &PerformanceTest::DispatchScheduled, closure)) {
                g_rpc_errors.fetch_add(1, butil::memory_order_relaxed);
                _stop.store(true, butil::memory_order_release);
                delete closure->cntl;
                delete closure->resp;
                delete closure;
            }
            return;
        }

        closure->enqueue_time_us = butil::monotonic_time_us();
        DispatchDirect(closure);
    }

    static void DispatchScheduled(void* arg) {
        RespClosure* closure = static_cast<RespClosure*>(arg);
        UserSchedulerMode* mode = closure->scheduler_mode;
        if (mode == nullptr) {
            delete closure->cntl;
            delete closure->resp;
            delete closure;
            return;
        }
        closure->engine_slot_reserved = true;
        Dispatch(closure, mode->channel(closure->simulated_node_id,
                                        closure->simulated_qp_id));
    }

    void DispatchDirect(RespClosure* closure) {
        Dispatch(closure, _channel);
    }

    static void Dispatch(RespClosure* closure, brpc::Channel* channel) {
        test::PerfTestService_Stub stub(channel);
        google::protobuf::Closure* done = brpc::NewCallback(&HandleResponse, closure);
        stub.Test(closure->cntl, &closure->request, closure->resp, done);
    }

    static void HandleResponse(RespClosure* closure) {
        std::unique_ptr<RespClosure> closure_guard(closure);
        std::unique_ptr<brpc::Controller> cntl_guard(closure->cntl);
        std::unique_ptr<test::PerfTestResponse> response_guard(closure->resp);
        if (closure->cntl->Failed()) {
            LOG(ERROR) << "RPC call failed: " << closure->cntl->ErrorText();
            g_rpc_errors.fetch_add(1, butil::memory_order_relaxed);
            closure->test->_stop.store(true, butil::memory_order_release);
            return;
        }

        if (closure->request.has_simulated_node_id() &&
            (!closure->resp->has_simulated_node_id() ||
             closure->resp->simulated_node_id() != closure->simulated_node_id ||
             !closure->resp->has_simulated_qp_id() ||
             closure->resp->simulated_qp_id() != closure->simulated_qp_id)) {
            LOG(ERROR) << "Response came from the wrong simulated node/QP: expected node="
                       << closure->simulated_node_id << ", qp="
                       << closure->simulated_qp_id << ", got node="
                       << (closure->resp->has_simulated_node_id() ?
                           closure->resp->simulated_node_id() : UINT32_MAX)
                       << ", qp="
                       << (closure->resp->has_simulated_qp_id() ?
                           closure->resp->simulated_qp_id() : UINT32_MAX);
            g_rpc_errors.fetch_add(1, butil::memory_order_relaxed);
            closure->test->_stop.store(true, butil::memory_order_release);
            return;
        }

        if (FLAGS_verify_payload && closure->test->_echo_attachment &&
            closure->cntl->response_attachment().to_string() !=
                closure->test->_attachment.to_string()) {
            LOG(ERROR) << "Echoed attachment differs from request";
            g_rpc_errors.fetch_add(1, butil::memory_order_relaxed);
            closure->test->_stop.store(true, butil::memory_order_release);
            return;
        }
        g_latency_recorder << closure->cntl->latency_us();
        if (closure->request.has_simulated_node_id()) {
            const int64_t now_us = butil::monotonic_time_us();
            if (now_us >= closure->enqueue_time_us) {
                g_scheduler_end_to_end_latency << (now_us - closure->enqueue_time_us);
            }
        }
        if (closure->resp->cpu_usage().size() > 0) {
            g_server_cpu_recorder << atof(closure->resp->cpu_usage().c_str()) * 100;
        }
        g_total_bytes.fetch_add(closure->cntl->request_attachment().size(), butil::memory_order_relaxed);
        g_total_cnt.fetch_add(1, butil::memory_order_relaxed);

        cntl_guard.reset(nullptr);
        response_guard.reset(nullptr);

        if (FLAGS_test_iterations > 0 &&
            closure->test->_iterations.fetch_sub(1, butil::memory_order_relaxed) <= 1) {
            closure->test->_stop.store(true, butil::memory_order_release);
            return;
        }
        uint64_t last = g_last_time.load(butil::memory_order_relaxed);
        uint64_t now = butil::cpuwide_time_us();
        if (now > last && now - last > 100000) {
            if (g_last_time.exchange(now, butil::memory_order_relaxed) == last) {
                g_client_cpu_recorder << 
                    atof(bvar::Variable::describe_exposed("process_cpu_usage").c_str()) * 100;
            }
        }
        if (now - closure->test->_start_time > FLAGS_test_seconds * 1000000u) {
            closure->test->_stop.store(true, butil::memory_order_release);
            return;
        }
        closure->test->SendRequest();
    }

    static void* RunTest(void* arg) {
        PerformanceTest* test = (PerformanceTest*)arg;
        test->_start_time = butil::cpuwide_time_us();
        test->_iterations = FLAGS_test_iterations;
        
        for (int i = 0; i < FLAGS_queue_depth; ++i) {
            test->SendRequest();
        }

        return nullptr;
    }

private:
    void* _addr;
    brpc::Channel* _channel;
    uint64_t _start_time;
    butil::atomic<int64_t> _iterations;
    butil::atomic<bool> _stop;
    butil::atomic<int> _outstanding;
    butil::IOBuf _attachment;
    bool _echo_attachment;
};


void Test(int thread_num, int attachment_size) {
    std::unique_ptr<UserSchedulerMode> scheduler_mode;
    if (FLAGS_socket_scheduler) {
        scheduler_mode.reset(new UserSchedulerMode(
            FLAGS_simulated_node_num, FLAGS_qp_per_node,
            FLAGS_user_scheduler_num, FLAGS_socket_worker_num,
            FLAGS_engine_request_depth, g_scheduler_cpus));
        if (scheduler_mode->Init() != 0) {
            exit(1);
        }
        g_user_scheduler_mode = scheduler_mode.get();
        std::cout << "[Socket scheduler: worker_capacity=" << scheduler_mode->worker_capacity()
                  << ", schedulers=" << scheduler_mode->scheduler_num()
                  << ", simulated_nodes=" << scheduler_mode->node_num()
                  << ", qp_per_node=" << scheduler_mode->qp_per_node()
                  << ", engine_request_depth=" << scheduler_mode->request_depth()
                  << (FLAGS_use_rdma ? ", qp_endpoints=" : ", transport_channels=")
                  << scheduler_mode->real_qp_num()
                  << ", sockets_per_worker=" << scheduler_mode->real_qp_num()
                  << "]"
                  << std::endl;
    }
    std::cout << "[Threads: " << thread_num
        << ", Depth: " << FLAGS_queue_depth
        << ", Attachment: " << attachment_size << "B"
        << ", RDMA: " << (FLAGS_use_rdma ? "yes" : "no")
        << ", Echo: " << (FLAGS_echo_attachment ? "yes" : "no")
        << ", Connection groups: "
        << (g_user_scheduler_mode != nullptr ? "per-node-QP]" :
            (FLAGS_independent_connections ? "independent]" : "shared]"))
        << std::endl;
    g_total_bytes.store(0, butil::memory_order_relaxed);
    g_total_cnt.store(0, butil::memory_order_relaxed);
    std::vector<PerformanceTest*> tests;
    for (int k = 0; k < thread_num; ++k) {
        PerformanceTest* t = new PerformanceTest(attachment_size, FLAGS_echo_attachment);
        if (t->Init(k) < 0) {
            LOG(ERROR) << "Initialization failed at test object " << (k + 1)
                       << "/" << thread_num
                       << "; connect_timeout_ms=" << FLAGS_connect_timeout_ms
                       << ", rpc_timeout_ms=" << FLAGS_rpc_timeout_ms;
            exit(1);
        }
        tests.push_back(t);
        if ((k + 1) % 1024 == 0 || k + 1 == thread_num) {
            std::cout << "Initialized test objects: " << (k + 1)
                      << "/" << thread_num
                      << ", independent_connections="
                      << (FLAGS_independent_connections ? "yes" : "no")
                      << std::endl;
        }
    }
    uint64_t start_time = butil::cpuwide_time_us();
    bthread_t tid[thread_num];
    bthread_t token_tid = 0;
    g_stop.store(false, butil::memory_order_release);
    g_token.store(10000, butil::memory_order_relaxed);
    if (FLAGS_expected_qps > 0) {
        bthread_start_background(&token_tid, &BTHREAD_ATTR_NORMAL, GenerateToken, nullptr);
    }
    for (int k = 0; k < thread_num; ++k) {
        bthread_start_background(&tid[k], &BTHREAD_ATTR_NORMAL,
                PerformanceTest::RunTest, tests[k]);
    }
    for (int k = 0; k < thread_num; ++k) {
        while (!tests[k]->IsStop()) {
            bthread_usleep(10000);
        }
    }
    uint64_t end_time = butil::cpuwide_time_us();
    double throughput = g_total_bytes / 1.048576 / (end_time - start_time);
    if (FLAGS_test_iterations == 0) {
        std::cout << "Avg-Latency: " << g_latency_recorder.latency(10)
            << ", 90th-Latency: " << g_latency_recorder.latency_percentile(0.9)
            << ", 99th-Latency: " << g_latency_recorder.latency_percentile(0.99)
            << ", 99.9th-Latency: " << g_latency_recorder.latency_percentile(0.999)
            << ", Throughput: " << throughput << "MB/s"
            << ", QPS: " << (g_total_cnt.load(butil::memory_order_relaxed) * 1000 / (end_time - start_time)) << "k"
            << ", Server CPU-utilization: " << g_server_cpu_recorder.latency(10) << "\%"
            << ", Client CPU-utilization: " << g_client_cpu_recorder.latency(10) << "\%";
        if (scheduler_mode) {
            std::cout << ", Scheduler-queue-latency: "
                      << g_scheduler_queue_latency.latency(10)
                      << ", Scheduled-end-to-end-latency: "
                      << g_scheduler_end_to_end_latency.latency(10);
        }
        std::cout << std::endl;
    } else {
        std::cout << " Throughput: " << throughput << "MB/s" << std::endl;
    }
    g_stop.store(true, butil::memory_order_release);
    if (FLAGS_expected_qps > 0) {
        bthread_join(token_tid, nullptr);
    }
    for (int k = 0; k < thread_num; ++k) {
        bthread_join(tid[k], nullptr);
        delete tests[k];  // All response callbacks have drained in IsStop().
    }
    if (scheduler_mode) {
        std::cout << "Socket owner pthreads: " << scheduler_mode->worker_num()
                  << ", logical_sockets: "
                  << static_cast<size_t>(scheduler_mode->worker_num()) *
                     scheduler_mode->real_qp_num() << std::endl;
        scheduler_mode->Stop();
        g_user_scheduler_mode = nullptr;
    }
}

int main(int argc, char* argv[]) {
    GFLAGS_NAMESPACE::ParseCommandLineFlags(&argc, &argv, true);

    if (FLAGS_socket_scheduler && !FLAGS_scheduler_cpu_set.empty() &&
        !rdma_performance::ConfigureSchedulerCpuSet(
            FLAGS_scheduler_cpu_set, FLAGS_user_scheduler_num,
            &g_scheduler_cpus)) {
        return 1;
    }

    // Initialize RDMA environment in advance.
    if (FLAGS_use_rdma) {
        brpc::rdma::GlobalRdmaInitializeOrDie();
    }

    brpc::StartDummyServerAt(FLAGS_dummy_port);

    std::string::size_type pos1 = 0;
    std::string::size_type pos2 = FLAGS_servers.find('+');
    while (pos2 != std::string::npos) {
        g_servers.push_back(FLAGS_servers.substr(pos1, pos2 - pos1));
        pos1 = pos2 + 1;
        pos2 = FLAGS_servers.find('+', pos1);
    }
    g_servers.push_back(FLAGS_servers.substr(pos1));

    if (FLAGS_thread_num > 0 && FLAGS_attachment_size >= 0) {
        Test(FLAGS_thread_num, FLAGS_attachment_size);
    } else if (FLAGS_thread_num <= 0 && FLAGS_attachment_size >= 0) {
        for (int i = 1; i <= FLAGS_max_thread_num; i *= 2) {
            Test(i, FLAGS_attachment_size);
        }
    } else if (FLAGS_thread_num > 0 && FLAGS_attachment_size < 0) {
        for (int i = 1; i <= 1024; i *= 4) {
            Test(FLAGS_thread_num, i);
        }
    } else {
        for (int j = 1; j <= 1024; j *= 4) {
            for (int i = 1; i <= FLAGS_max_thread_num; i *= 2) {
                Test(i, j);
            }
        }
    }

    return g_rpc_errors.load(butil::memory_order_relaxed) ? 1 : 0;
}

#else

int main(int argc, char* argv[]) {
    LOG(ERROR) << " brpc is not compiled with rdma. To enable it, please refer to https://github.com/apache/brpc/blob/master/docs/en/rdma.md";
    return 0;
}

#endif
