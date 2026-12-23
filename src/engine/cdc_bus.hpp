#pragma once

#include "clock.hpp"
#include "buffer.hpp"

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace l3kv {

enum class CdcOp : uint8_t {
  PUT = 1,
  PATCH_I64 = 2,
  PATCH_STR = 3,
  DEL = 4,
};

struct CdcEvent {
  CdcOp op{CdcOp::PUT};
  uint64_t seq{0};
  Timestamp hlc{0, 0, 0};
  std::string key;
  std::string field;    // for PATCH_I64 / PATCH_STR
  int64_t val_i64{0};   // for PATCH_I64
  std::string payload;  // raw Morphe/value bytes for PUT, string value for PATCH_STR
};

/// Non-blocking, lock-free ZeroMQ PUB Change-Data-Capture (CDC) event bus for MorpheKV.
///
/// Wire format: 2-frame ZeroMQ multipart message `[topic, morphe_envelope]`:
///   - Frame 0 (topic, UTF-8):
///       `kv.put.<key>` | `kv.patch.<key>` | `kv.del.<key>`
///   - Frame 1 (morphe_envelope, binary Morphe Object):
///       `v` (i64=1), `seq` (i64), `op` (str), `topic` (str), `key` (str),
///       `hlc_wall` (i64), `hlc_logical` (i64), `hlc_node` (i64),
///       plus `payload` (bytes) for PUT, or `field` (str) + `val_i64`/`val_str` for PATCH.
class CdcBus {
public:
  using LocalListener = std::function<void(std::string_view topic, const CdcEvent& ev)>;

  explicit CdcBus(size_t max_queue_size = 65536, int sndhwm = 10000);
  ~CdcBus();

  CdcBus(const CdcBus&) = delete;
  CdcBus& operator=(const CdcBus&) = delete;

  /// Binds a ZMQ_PUB socket on `endpoint` (e.g. "tcp://127.0.0.1:5557" or "tcp://127.0.0.1:0")
  /// and starts the background publisher thread. Returns true on success.
  bool start(const std::string& endpoint);

  /// Gracefully drains remaining queued events (up to a short deadline) and stops the publisher thread.
  void stop();

  /// Enqueues an event without blocking database writers.
  /// Assigns a strictly monotonic sequence number before dispatch.
  void publish(CdcEvent ev);

  /// Registers an optional in-process listener invoked on the publisher thread.
  void add_local_listener(LocalListener listener);

  /// Formats the ZeroMQ topic frame for `ev`.
  static std::string format_topic(const CdcEvent& ev);

  /// Encodes `ev` into a Morphe binary Object envelope (reuses `out` capacity).
  static void encode_envelope(const CdcEvent& ev, std::string_view topic, lite3cpp::Buffer& out);

  [[nodiscard]] bool is_running() const noexcept { return running_.load(std::memory_order_acquire); }
  [[nodiscard]] std::string bound_endpoint() const;
  [[nodiscard]] uint64_t published_count() const noexcept { return published_.load(std::memory_order_relaxed); }
  [[nodiscard]] uint64_t dropped_count() const noexcept { return dropped_.load(std::memory_order_relaxed); }
  [[nodiscard]] uint64_t last_seq() const noexcept { return seq_.load(std::memory_order_relaxed); }

private:
  void publisher_loop(const std::string& endpoint, std::function<void(bool, std::string)> on_bound);
  void emit_one(void* zmq_pub_socket, const CdcEvent& ev, lite3cpp::Buffer& scratch);

  size_t max_queue_size_;
  int sndhwm_;
  std::atomic<bool> running_{false};
  std::atomic<bool> stop_requested_{false};
  std::atomic<uint64_t> seq_{0};
  std::atomic<uint64_t> published_{0};
  std::atomic<uint64_t> dropped_{0};
  std::atomic<size_t> approx_queued_{0};

  mutable std::mutex endpoint_mu_;
  std::string bound_endpoint_;

  mutable std::mutex listeners_mu_;
  std::vector<LocalListener> listeners_;

  struct QueueImpl;
  std::unique_ptr<QueueImpl> queue_;
  std::thread pub_thread_;
};

} // namespace l3kv
