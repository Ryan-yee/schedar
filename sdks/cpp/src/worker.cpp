#include "schedar/worker.hpp"

#include <algorithm>
#include <chrono>
#include <fstream>
#include <future>
#include <random>
#include <sstream>
#include <thread>
#include <unistd.h>

#include <grpcpp/grpcpp.h>

#include "worker.grpc.pb.h"

namespace schedar {
namespace {

using schedar::worker::v1::DispatchAck;
using schedar::worker::v1::DispatchRejectReason;
using schedar::worker::v1::DispatchTask;
using schedar::worker::v1::ExecutorType;
using schedar::worker::v1::LogBatch;
using schedar::worker::v1::LogStream;
using schedar::worker::v1::SchedulerMessage;
using schedar::worker::v1::SpawnSubtasksAck;
using schedar::worker::v1::TaskTerminalStatus;
using schedar::worker::v1::WorkerMessage;
using schedar::worker::v1::WorkerService;

int64_t now_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

std::string make_message_id() {
    static std::atomic<uint64_t> counter{1};
    return "cpp-" + std::to_string(now_ms()) + "-" + std::to_string(counter.fetch_add(1));
}

std::string detect_hostname() {
    char buf[256];
    if (gethostname(buf, sizeof(buf)) == 0 && buf[0] != '\0') {
        return std::string(buf);
    }
    return "localhost";
}

std::string read_file(const std::string& path) {
    std::ifstream ifs(path);
    std::ostringstream oss;
    oss << ifs.rdbuf();
    return oss.str();
}

std::pair<std::string, bool> parse_server_addr(const WorkerConfig& cfg) {
    std::string addr = cfg.server_addr;
    bool use_tls = cfg.tls.has_value();
    const std::string https_prefix = "https://";
    const std::string http_prefix = "http://";
    if (addr.rfind(https_prefix, 0) == 0) {
        use_tls = true;
        addr = addr.substr(https_prefix.size());
    } else if (addr.rfind(http_prefix, 0) == 0) {
        addr = addr.substr(http_prefix.size());
    }
    while (!addr.empty() && addr.back() == '/') {
        addr.pop_back();
    }
    return {addr, use_tls};
}

std::shared_ptr<grpc::ChannelCredentials> make_credentials(const WorkerConfig& cfg, bool use_tls) {
    if (!use_tls) {
        return grpc::InsecureChannelCredentials();
    }
    grpc::SslCredentialsOptions opts;
    if (cfg.tls.has_value()) {
        if (!cfg.tls->ca_cert_path.empty()) {
            opts.pem_root_certs = read_file(cfg.tls->ca_cert_path);
        }
        if (!cfg.tls->client_cert_path.empty() && !cfg.tls->client_key_path.empty()) {
            opts.pem_cert_chain = read_file(cfg.tls->client_cert_path);
            opts.pem_private_key = read_file(cfg.tls->client_key_path);
        }
    }
    return grpc::SslCredentials(opts);
}

std::chrono::milliseconds jittered(std::chrono::milliseconds base) {
    static thread_local std::mt19937 rng{std::random_device{}()};
    std::uniform_real_distribution<double> dist(0.75, 1.25);
    auto ms = static_cast<int64_t>(static_cast<double>(base.count()) * dist(rng));
    return std::chrono::milliseconds(std::max<int64_t>(50, ms));
}

LogStream to_proto_stream(LogStreamKind kind) {
    switch (kind) {
        case LogStreamKind::Stdout: return LogStream::LOG_STREAM_STDOUT;
        case LogStreamKind::Stderr: return LogStream::LOG_STREAM_STDERR;
        case LogStreamKind::System: return LogStream::LOG_STREAM_SYSTEM;
    }
    return LogStream::LOG_STREAM_STDOUT;
}

}  // namespace

Worker::Worker(WorkerConfig config) : config_(std::move(config)), hostname_(detect_hostname()) {
    config_.validate();
}

Worker::~Worker() {
    drain();
}

void Worker::register_handler(const std::string& name, HandlerFn handler) {
    if (name.empty() || !handler) {
        return;
    }
    std::lock_guard<std::mutex> lock(mu_);
    handlers_[name] = std::move(handler);
}

void Worker::drain() {
    draining_.store(true);
}

std::vector<std::string> Worker::capabilities() const {
    std::lock_guard<std::mutex> lock(mu_);
    std::vector<std::string> names;
    names.reserve(handlers_.size());
    for (const auto& kv : handlers_) {
        names.push_back(kv.first);
    }
    std::sort(names.begin(), names.end());
    std::vector<std::string> caps;
    caps.reserve(names.size() + 1);
    caps.emplace_back("exec:sdk");
    for (const auto& n : names) {
        caps.emplace_back("handler:" + n);
    }
    return caps;
}

std::vector<std::string> Worker::active_attempt_ids() const {
    std::lock_guard<std::mutex> lock(mu_);
    std::vector<std::string> ids;
    ids.reserve(active_.size());
    for (const auto& kv : active_) {
        ids.push_back(kv.first);
    }
    return ids;
}

std::size_t Worker::active_count() const {
    std::lock_guard<std::mutex> lock(mu_);
    return active_.size();
}

void Worker::run() {
    {
        std::lock_guard<std::mutex> lock(mu_);
        if (handlers_.empty()) {
            throw std::runtime_error("at least one handler must be registered");
        }
    }

    auto backoff = std::chrono::milliseconds{200};
    const auto backoff_max = std::chrono::milliseconds{10000};

    while (true) {
        if (draining_.load() && active_count() == 0) {
            return;
        }

        auto [target, use_tls] = parse_server_addr(config_);
        grpc::ChannelArguments args;
        if (config_.tls.has_value() && !config_.tls->server_name.empty()) {
            args.SetSslTargetNameOverride(config_.tls->server_name);
        }
        auto channel = grpc::CreateCustomChannel(target, make_credentials(config_, use_tls), args);
        auto stub = WorkerService::NewStub(channel);

        grpc::ClientContext client_ctx;
        if (!config_.auth_token.empty()) {
            client_ctx.AddMetadata("authorization", "Bearer " + config_.auth_token);
        }
        auto stream = stub->Connect(&client_ctx);

        std::mutex write_mu;
        std::atomic<bool> stream_closed{false};
        auto send_msg = [&](WorkerMessage msg) -> bool {
            msg.set_message_id(make_message_id());
            msg.set_timestamp_ms(now_ms());
            std::lock_guard<std::mutex> lock(write_mu);
            if (stream_closed.load()) {
                return false;
            }
            return stream->Write(msg);
        };

        auto active_ids = active_attempt_ids();
        WorkerMessage reg_msg;
        auto* reg = reg_msg.mutable_register_();
        reg->set_protocol_version(kProtocolVersion);
        reg->set_worker_key(config_.worker_key);
        reg->set_worker_group(config_.worker_group);
        reg->set_hostname(hostname_);
        reg->set_version(kSdkVersion);
        for (const auto& t : config_.tags) reg->add_tags(t);
        reg->add_executors(ExecutorType::EXECUTOR_TYPE_SDK);
        for (const auto& c : capabilities()) reg->add_capabilities(c);
        reg->set_max_slots(static_cast<uint32_t>(config_.max_slots));
        reg->set_used_slots(static_cast<uint32_t>(active_ids.size()));
        for (const auto& id : active_ids) reg->add_active_attempt_ids(id);

        bool registered = false;
        std::chrono::milliseconds go_away_delay{0};

        if (send_msg(std::move(reg_msg))) {
            SchedulerMessage ack_msg;
            if (stream->Read(&ack_msg) && ack_msg.has_register_ack()) {
                const auto& reg_ack = ack_msg.register_ack();
                if (!reg_ack.accepted()) {
                    throw std::runtime_error("registration rejected: " + reg_ack.reject_reason());
                }
                registered = true;
                for (const auto& id : reg_ack.revoke_attempt_ids()) {
                    std::lock_guard<std::mutex> lock(mu_);
                    auto it = active_.find(id);
                    if (it != active_.end()) it->second->cancel();
                }

                const auto hb_ms = std::chrono::milliseconds(
                    reg_ack.heartbeat_interval_ms() > 0 ? reg_ack.heartbeat_interval_ms() : 10000);
                std::atomic<bool> hb_stop{false};
                std::atomic<bool> drain_sent{false};
                std::vector<std::thread> task_threads;
                std::mutex threads_mu;

                std::thread hb_thread([&] {
                    auto drain_deadline = std::chrono::steady_clock::time_point::max();
                    int tick = 0;
                    while (!hb_stop.load()) {
                        if (draining_.load()) {
                            if (!drain_sent.exchange(true)) {
                                WorkerMessage dmsg;
                                dmsg.mutable_drain()->set_reason("worker shutting down");
                                send_msg(std::move(dmsg));
                                drain_deadline = std::chrono::steady_clock::now() + config_.shutdown_grace_period;
                            }
                            if (active_count() == 0) {
                                std::lock_guard<std::mutex> lock(write_mu);
                                if (!stream_closed.exchange(true)) {
                                    stream->WritesDone();
                                }
                                return;
                            }
                            if (std::chrono::steady_clock::now() >= drain_deadline) {
                                {
                                    std::lock_guard<std::mutex> lock(mu_);
                                    for (auto& kv : active_) kv.second->cancel();
                                }
                                std::lock_guard<std::mutex> lock(write_mu);
                                if (!stream_closed.exchange(true)) {
                                    stream->WritesDone();
                                }
                                return;
                            }
                        }
                        std::this_thread::sleep_for(std::chrono::milliseconds(100));
                        if (++tick * 100 >= hb_ms.count()) {
                            tick = 0;
                            auto ids = active_attempt_ids();
                            WorkerMessage hb_msg;
                            auto* hb = hb_msg.mutable_heartbeat();
                            hb->set_used_slots(static_cast<uint32_t>(ids.size()));
                            hb->set_max_slots(static_cast<uint32_t>(config_.max_slots));
                            for (const auto& id : ids) hb->add_active_attempt_ids(id);
                            send_msg(std::move(hb_msg));
                        }
                    }
                });

                SchedulerMessage inbound;
                while (stream->Read(&inbound)) {
                    if (inbound.has_heartbeat_ack()) {
                        for (const auto& id : inbound.heartbeat_ack().revoke_attempt_ids()) {
                            std::lock_guard<std::mutex> lock(mu_);
                            auto it = active_.find(id);
                            if (it != active_.end()) it->second->cancel();
                        }
                    } else if (inbound.has_cancel_task()) {
                        std::lock_guard<std::mutex> lock(mu_);
                        auto it = active_.find(inbound.cancel_task().attempt_id());
                        if (it != active_.end()) it->second->cancel();
                    } else if (inbound.has_spawn_subtasks_ack()) {
                        const auto& ack = inbound.spawn_subtasks_ack();
                        std::shared_ptr<std::promise<SpawnAckResult>> prom;
                        {
                            std::lock_guard<std::mutex> lock(mu_);
                            auto it = pending_spawns_.find(ack.batch_id());
                            if (it != pending_spawns_.end()) {
                                prom = it->second;
                                pending_spawns_.erase(it);
                            }
                        }
                        if (prom) {
                            SpawnAckResult r;
                            r.accepted = ack.accepted();
                            r.error_message = ack.error_message();
                            for (const auto& cid : ack.created_task_instance_ids()) {
                                r.created_ids.push_back(cid);
                            }
                            prom->set_value(std::move(r));
                        }
                    } else if (inbound.has_go_away()) {
                        auto d = inbound.go_away().reconnect_delay_ms();
                        go_away_delay = std::chrono::milliseconds(d > 100 ? d : 250);
                        break;
                    } else if (inbound.has_dispatch_task()) {
                        DispatchTask task = inbound.dispatch_task();
                        if (draining_.load()) {
                            WorkerMessage rmsg;
                            auto* da = rmsg.mutable_dispatch_ack();
                            da->set_attempt_id(task.attempt_id());
                            da->set_task_instance_id(task.task_instance_id());
                            da->set_accepted(false);
                            da->set_reason(DispatchRejectReason::DISPATCH_REJECT_REASON_DRAINING);
                            da->set_detail("worker is draining");
                            send_msg(std::move(rmsg));
                            continue;
                        }
                        auto signal = std::make_shared<CancelSignal>();
                        {
                            std::lock_guard<std::mutex> lock(mu_);
                            if (static_cast<int>(active_.size()) >= config_.max_slots) {
                                WorkerMessage rmsg;
                                auto* da = rmsg.mutable_dispatch_ack();
                                da->set_attempt_id(task.attempt_id());
                                da->set_task_instance_id(task.task_instance_id());
                                da->set_accepted(false);
                                da->set_reason(DispatchRejectReason::DISPATCH_REJECT_REASON_NO_AVAILABLE_SLOTS);
                                da->set_detail("no available slots");
                                send_msg(std::move(rmsg));
                                continue;
                            }
                            active_[task.attempt_id()] = signal;
                        }
                        {
                            WorkerMessage amsg;
                            auto* da = amsg.mutable_dispatch_ack();
                            da->set_attempt_id(task.attempt_id());
                            da->set_task_instance_id(task.task_instance_id());
                            da->set_accepted(true);
                            send_msg(std::move(amsg));
                        }

                        std::lock_guard<std::mutex> tlock(threads_mu);
                        task_threads.emplace_back([this, task = std::move(task), signal, &send_msg] {
                            const auto start = std::chrono::steady_clock::now();
                            {
                                WorkerMessage smsg;
                                auto* st = smsg.mutable_task_started();
                                st->set_attempt_id(task.attempt_id());
                                st->set_task_instance_id(task.task_instance_id());
                                st->set_started_at_ms(now_ms());
                                send_msg(std::move(smsg));
                            }

                            TaskMetadata meta;
                            meta.task_instance_id = task.task_instance_id();
                            meta.execution_id = task.execution_id();
                            meta.attempt_id = task.attempt_id();
                            meta.attempt_no = task.attempt_no();
                            meta.namespace_name = task.namespace_();
                            meta.node_key = task.node_key();
                            meta.task_role = static_cast<int32_t>(task.task_role());
                            meta.shard_index = task.shard_index();
                            meta.shard_total = task.shard_total();
                            meta.idempotency_key = task.idempotency_key();
                            meta.params_json = task.params_json();
                            meta.executor_config_json = task.executor_config_json();
                            meta.timeout_ms = task.timeout_ms();
                            meta.traceparent = task.traceparent();
                            for (const auto& kv : task.resolved_secrets()) {
                                meta.resolved_secrets[kv.first] = kv.second;
                            }

                            SecretRedactor redactor(meta.resolved_secrets);
                            LogBuffer logs(
                                meta.attempt_id,
                                redactor,
                                config_.max_log_bytes_per_attempt,
                                [&](const std::string& aid, int64_t seq_start, const std::vector<LogChunkData>& chunks) {
                                    WorkerMessage lmsg;
                                    auto* lb = lmsg.mutable_log_batch();
                                    lb->set_attempt_id(aid);
                                    lb->set_seq_start(seq_start);
                                    for (const auto& ch : chunks) {
                                        auto* p = lb->add_chunks();
                                        p->set_seq(ch.seq);
                                        p->set_stream(to_proto_stream(ch.stream));
                                        p->set_timestamp_ms(ch.timestamp_ms);
                                        p->set_data(ch.data);
                                    }
                                    send_msg(std::move(lmsg));
                                });

                            TaskContext ctx(
                                meta,
                                logs,
                                *signal,
                                [&](uint32_t pct, const std::string& message) {
                                    WorkerMessage pmsg;
                                    auto* pr = pmsg.mutable_task_progress();
                                    pr->set_attempt_id(task.attempt_id());
                                    pr->set_task_instance_id(task.task_instance_id());
                                    pr->set_percent(pct);
                                    pr->set_message(redactor.redact(message));
                                    send_msg(std::move(pmsg));
                                },
                                [&](const std::string& batch_id, const std::vector<SubtaskSpec>& specs) {
                                    auto prom = std::make_shared<std::promise<SpawnAckResult>>();
                                    auto fut = prom->get_future();
                                    {
                                        std::lock_guard<std::mutex> lock(mu_);
                                        pending_spawns_[batch_id] = prom;
                                    }
                                    WorkerMessage spmsg;
                                    auto* sp = spmsg.mutable_spawn_subtasks();
                                    sp->set_parent_task_instance_id(task.task_instance_id());
                                    sp->set_parent_attempt_id(task.attempt_id());
                                    sp->set_batch_id(batch_id);
                                    for (const auto& s : specs) {
                                        auto* ps = sp->add_subtasks();
                                        ps->set_node_key(s.node_key);
                                        ps->set_params_json(s.params.dump());
                                        if (s.executor_config.has_value()) {
                                            ps->set_executor_config_json(s.executor_config->dump());
                                        }
                                        ps->set_priority(s.priority);
                                    }
                                    send_msg(std::move(spmsg));
                                    if (fut.wait_for(std::chrono::seconds(15)) != std::future_status::ready) {
                                        std::lock_guard<std::mutex> lock(mu_);
                                        pending_spawns_.erase(batch_id);
                                        throw HandlerError("SPAWN_TIMEOUT", "timed out waiting for SpawnSubtasksAck");
                                    }
                                    auto ack = fut.get();
                                    if (!ack.accepted) {
                                        throw HandlerError("SPAWN_REJECTED", ack.error_message);
                                    }
                                    return ack.created_ids;
                                });

                            TaskTerminalStatus term_status = TaskTerminalStatus::TASK_TERMINAL_STATUS_FAILED;
                            std::optional<int32_t> exit_code;
                            std::string err_code;
                            std::string err_msg;
                            std::string out_json;

                            try {
                                auto cfg_val = json::parse(meta.executor_config_json);
                                const auto* hval = cfg_val.get("handler");
                                const std::string hname = hval ? hval->as_string() : "";
                                HandlerFn fn;
                                {
                                    std::lock_guard<std::mutex> lock(mu_);
                                    auto it = handlers_.find(hname);
                                    if (it != handlers_.end()) fn = it->second;
                                }
                                if (hname.empty()) {
                                    err_code = "INVALID_CONFIG";
                                    err_msg = "sdk executor_config requires non-empty handler";
                                } else if (!fn) {
                                    err_code = "UNKNOWN_HANDLER";
                                    err_msg = "handler '" + hname + "' is not registered";
                                } else {
                                    auto result = fn(ctx);
                                    out_json = result.dump();
                                    term_status = TaskTerminalStatus::TASK_TERMINAL_STATUS_SUCCEEDED;
                                    exit_code = 0;
                                }
                            } catch (const HandlerError& e) {
                                err_code = e.code();
                                err_msg = e.message();
                                exit_code = e.exit_code();
                                term_status = (e.code() == "CANCELED" && signal->cancelled.load())
                                                  ? TaskTerminalStatus::TASK_TERMINAL_STATUS_CANCELED
                                                  : TaskTerminalStatus::TASK_TERMINAL_STATUS_FAILED;
                            } catch (const std::exception& e) {
                                if (signal->cancelled.load()) {
                                    term_status = TaskTerminalStatus::TASK_TERMINAL_STATUS_CANCELED;
                                    err_code = "CANCELED";
                                } else {
                                    term_status = TaskTerminalStatus::TASK_TERMINAL_STATUS_FAILED;
                                    err_code = "HANDLER_ERROR";
                                }
                                err_msg = e.what();
                            }

                            logs.flush();

                            WorkerMessage cmsg;
                            auto* tc = cmsg.mutable_task_completed();
                            tc->set_attempt_id(task.attempt_id());
                            tc->set_task_instance_id(task.task_instance_id());
                            tc->set_status(term_status);
                            if (exit_code.has_value()) {
                                tc->set_exit_code(*exit_code);
                            }
                            tc->set_error_code(err_code);
                            tc->set_error_message(redactor.redact(err_msg));
                            tc->set_output_json(out_json);
                            tc->set_finished_at_ms(now_ms());
                            auto* metrics = tc->mutable_metrics();
                            metrics->set_duration_ms(
                                std::chrono::duration_cast<std::chrono::milliseconds>(
                                    std::chrono::steady_clock::now() - start)
                                    .count());
                            metrics->set_stdout_bytes(logs.stdout_bytes());
                            metrics->set_stderr_bytes(logs.stderr_bytes());
                            metrics->set_dropped_log_chunks(logs.dropped_chunks());
                            send_msg(std::move(cmsg));

                            {
                                std::lock_guard<std::mutex> lock(mu_);
                                active_.erase(task.attempt_id());
                            }
                        });
                    }
                }

                hb_stop.store(true);
                if (hb_thread.joinable()) hb_thread.join();
                {
                    std::lock_guard<std::mutex> lock(write_mu);
                    if (!stream_closed.exchange(true)) {
                        stream->WritesDone();
                    }
                }
                for (auto& t : task_threads) {
                    if (t.joinable()) t.join();
                }
                stream->Finish();
            }
        }

        if (draining_.load() && active_count() == 0) {
            return;
        }
        if (go_away_delay.count() > 0) {
            backoff = std::chrono::milliseconds{200};
            std::this_thread::sleep_for(jittered(go_away_delay));
            continue;
        }
        if (registered) {
            backoff = std::chrono::milliseconds{200};
        }
        std::this_thread::sleep_for(jittered(backoff));
        if (!registered) {
            backoff = std::min(backoff * 2, backoff_max);
        }
    }
}

}  // namespace schedar
