#include "cdc_bus.hpp"
#include "../../lib/concurrentqueue/blockingconcurrentqueue.h"

#include <zmq.hpp>

#include <chrono>
#include <cstddef>
#include <future>
#include <iostream>
#include <span>

namespace l3kv {

namespace {

constexpr std::string_view op_name(CdcOp op) noexcept {
  switch (op) {
    case CdcOp::PUT: return "put";
    case CdcOp::PATCH_I64: return "patch_i64";
    case CdcOp::PATCH_STR: return "patch_str";
    case CdcOp::DEL: return "del";
  }
  return "put";
}

constexpr std::string_view op_topic_prefix(CdcOp op) noexcept {
  switch (op) {
    case CdcOp::PUT: return "kv.put.";
    case CdcOp::PATCH_I64:
    case CdcOp::PATCH_STR: return "kv.patch.";
    case CdcOp::DEL: return "kv.del.";
  }
  return "kv.put.";
}

} // namespace

struct CdcBus::QueueImpl {
  moodycamel::BlockingConcurrentQueue<CdcEvent> q;
  explicit QueueImpl(size_t cap) : q(cap) {}
};

CdcBus::CdcBus(size_t max_queue_size, int sndhwm)
    : max_queue_size_(max_queue_size),
      sndhwm_(sndhwm),
      queue_(std::make_unique<QueueImpl>(4096)) {}

CdcBus::~CdcBus() {
  stop();
}

std::string CdcBus::format_topic(const CdcEvent& ev) {
  std::string_view pfx = op_topic_prefix(ev.op);
  std::string topic;
  topic.reserve(pfx.size() + ev.key.size());
  topic.append(pfx);
  topic.append(ev.key);
  return topic;
}

void CdcBus::encode_envelope(const CdcEvent& ev, std::string_view topic, lite3cpp::Buffer& out) {
  using namespace lite3cpp::literals;
  out.init_object();
  out.set_i64(0, "v"_hk, 1);
  out.set_i64(0, "seq"_hk, static_cast<int64_t>(ev.seq));
  out.set_str(0, "op"_hk, op_name(ev.op));
  out.set_str(0, "topic"_hk, topic);
  out.set_str(0, "key"_hk, ev.key);
  out.set_i64(0, "hlc_wall"_hk, ev.hlc.wall_time);
  out.set_i64(0, "hlc_logical"_hk, static_cast<int64_t>(ev.hlc.logical));
  out.set_i64(0, "hlc_node"_hk, static_cast<int64_t>(ev.hlc.node_id));

  if (ev.op == CdcOp::PUT && !ev.payload.empty()) {
    out.set_bytes(0, "payload"_hk,
                  std::span<const std::byte>(
                      reinterpret_cast<const std::byte*>(ev.payload.data()),
                      ev.payload.size()));
  } else if (ev.op == CdcOp::PATCH_I64) {
    out.set_str(0, "field"_hk, ev.field);
    out.set_i64(0, "val_i64"_hk, ev.val_i64);
  } else if (ev.op == CdcOp::PATCH_STR) {
    out.set_str(0, "field"_hk, ev.field);
    out.set_str(0, "val_str"_hk, ev.payload);
  }
}

bool CdcBus::start(const std::string& endpoint) {
  if (running_.load(std::memory_order_acquire)) {
    return true;
  }
  stop_requested_.store(false, std::memory_order_release);

  std::promise<std::pair<bool, std::string>> bound_promise;
  auto bound_future = bound_promise.get_future();

  pub_thread_ = std::thread([this, endpoint, p = std::move(bound_promise)]() mutable {
    publisher_loop(endpoint, [&p](bool ok, std::string resolved) {
      p.set_value({ok, std::move(resolved)});
    });
  });

  auto [ok, resolved] = bound_future.get();
  if (!ok) {
    if (pub_thread_.joinable()) {
      pub_thread_.join();
    }
    return false;
  }
  {
    std::lock_guard<std::mutex> lk(endpoint_mu_);
    bound_endpoint_ = std::move(resolved);
  }
  return true;
}

void CdcBus::stop() {
  if (!pub_thread_.joinable()) {
    running_.store(false, std::memory_order_release);
    return;
  }
  stop_requested_.store(true, std::memory_order_release);
  // Push an empty sentinel to wake wait_dequeue_timed immediately if idle.
  queue_->q.enqueue(CdcEvent{});
  pub_thread_.join();
  running_.store(false, std::memory_order_release);
}

void CdcBus::publish(CdcEvent ev) {
  if (!running_.load(std::memory_order_relaxed)) {
    return;
  }
  const size_t cur = approx_queued_.load(std::memory_order_relaxed);
  if (cur >= max_queue_size_) [[unlikely]] {
    dropped_.fetch_add(1, std::memory_order_relaxed);
    return;
  }
  ev.seq = seq_.fetch_add(1, std::memory_order_relaxed) + 1;
  approx_queued_.fetch_add(1, std::memory_order_relaxed);
  queue_->q.enqueue(std::move(ev));
}

void CdcBus::add_local_listener(LocalListener listener) {
  std::lock_guard<std::mutex> lk(listeners_mu_);
  listeners_.push_back(std::move(listener));
}

std::string CdcBus::bound_endpoint() const {
  std::lock_guard<std::mutex> lk(endpoint_mu_);
  return bound_endpoint_;
}

void CdcBus::emit_one(void* zmq_pub_socket, const CdcEvent& ev, lite3cpp::Buffer& scratch) {
  if (ev.seq == 0) {
    return; // wake sentinel
  }
  const std::string topic = format_topic(ev);
  {
    std::lock_guard<std::mutex> lk(listeners_mu_);
    for (const auto& fn : listeners_) {
      if (fn) fn(topic, ev);
    }
  }

  encode_envelope(ev, topic, scratch);

  auto* sock = static_cast<zmq::socket_t*>(zmq_pub_socket);
  try {
    zmq::message_t topic_msg(topic.data(), topic.size());
    zmq::message_t body_msg(scratch.data(), scratch.size());
    auto r1 = sock->send(topic_msg, zmq::send_flags::sndmore | zmq::send_flags::dontwait);
    if (r1.has_value()) {
      auto r2 = sock->send(body_msg, zmq::send_flags::dontwait);
      if (r2.has_value()) {
        published_.fetch_add(1, std::memory_order_relaxed);
        return;
      }
    }
    dropped_.fetch_add(1, std::memory_order_relaxed);
  } catch (const std::exception&) {
    dropped_.fetch_add(1, std::memory_order_relaxed);
  }
}

void CdcBus::publisher_loop(const std::string& endpoint,
                            std::function<void(bool, std::string)> on_bound) {
  zmq::context_t ctx(1);
  zmq::socket_t pub(ctx, zmq::socket_type::pub);
  try {
    pub.set(zmq::sockopt::sndhwm, sndhwm_);
    pub.set(zmq::sockopt::linger, 0);
    pub.bind(endpoint);
    std::string resolved = pub.get(zmq::sockopt::last_endpoint);
    running_.store(true, std::memory_order_release);
    on_bound(true, std::move(resolved));
  } catch (const std::exception& e) {
    std::cerr << "[MorpheKV CdcBus] Failed to bind '" << endpoint << "': " << e.what() << "\n";
    on_bound(false, {});
    return;
  }

  lite3cpp::Buffer scratch(4096);
  std::vector<CdcEvent> batch(128);

  while (!stop_requested_.load(std::memory_order_acquire)) {
    size_t n = queue_->q.wait_dequeue_bulk_timed(
        batch.data(), batch.size(), std::chrono::milliseconds(20));
    if (n == 0) continue;
    for (size_t i = 0; i < n; ++i) {
      if (batch[i].seq != 0) {
        approx_queued_.fetch_sub(1, std::memory_order_relaxed);
        emit_one(&pub, batch[i], scratch);
      }
      batch[i] = CdcEvent{};
    }
  }

  // Final drain on shutdown
  for (;;) {
    size_t n = queue_->q.try_dequeue_bulk(batch.data(), batch.size());
    if (n == 0) break;
    for (size_t i = 0; i < n; ++i) {
      if (batch[i].seq != 0) {
        approx_queued_.fetch_sub(1, std::memory_order_relaxed);
        emit_one(&pub, batch[i], scratch);
      }
      batch[i] = CdcEvent{};
    }
  }
}

} // namespace l3kv
