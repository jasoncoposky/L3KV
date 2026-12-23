#include "engine/store.hpp"
#include <zmq.hpp>
#include <zmq_addon.hpp>

#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#define CHECK(cond)                                                              \
  do {                                                                           \
    if (!(cond)) {                                                               \
      std::cerr << "[test_cdc_bus] FAIL at line " << __LINE__ << ": " #cond "\n"; \
      std::exit(1);                                                              \
    }                                                                            \
  } while (0)

using namespace l3kv;
using namespace lite3cpp::literals;

namespace {

struct RecvEvent {
  std::string topic;
  lite3cpp::Buffer env;
};

bool recv_with_timeout(zmq::socket_t& sub, RecvEvent& out, int timeout_ms = 2000) {
  sub.set(zmq::sockopt::rcvtimeo, timeout_ms);
  std::vector<zmq::message_t> frames;
  auto res = zmq::recv_multipart(sub, std::back_inserter(frames));
  if (!res || frames.size() != 2) {
    return false;
  }
  out.topic.assign(static_cast<const char*>(frames[0].data()), frames[0].size());
  out.env = lite3cpp::Buffer(static_cast<const uint8_t*>(frames[1].data()), frames[1].size());
  return true;
}

} // namespace

int main() {
  const std::string wal_path = "/tmp/test_l3kv_cdc_bus.wal";
  std::error_code ec;
  std::filesystem::remove(wal_path, ec);

  Engine db(wal_path, 42);
  CHECK(!db.is_cdc_enabled());

  // Writes before enabling CDC must work with zero overhead
  db.put("pre:key", R"({"hello":"world"})");

  CHECK(db.enable_cdc("tcp://127.0.0.1:0"));
  CHECK(db.is_cdc_enabled());
  const std::string ep = db.cdc_bus()->bound_endpoint();
  CHECK(!ep.empty());
  std::cout << "[test_cdc_bus] MorpheKV CDC bound at " << ep << "\n";

  // Connect two ZMQ_SUB clients: one subscribed to all ("kv."), one filtered to "kv.del."
  zmq::context_t ctx(1);
  zmq::socket_t sub_all(ctx, zmq::socket_type::sub);
  sub_all.connect(ep);
  sub_all.set(zmq::sockopt::subscribe, "kv.");

  zmq::socket_t sub_del(ctx, zmq::socket_type::sub);
  sub_del.connect(ep);
  sub_del.set(zmq::sockopt::subscribe, "kv.del.");

  // Allow ZeroMQ subscription propagation (standard slow-joiner handshake)
  std::this_thread::sleep_for(std::chrono::milliseconds(150));

  // 1. PUT
  db.put("ws:mod:math", R"({"kind":"module","name":"math"})");
  // 2. CAS PUT
  auto v0 = db.get_view("ws:mod:math");
  CHECK(v0 != nullptr);
  auto cas_ok = db.cas_put("ws:mod:math", R"({"kind":"module","name":"math","ver":2})", v0->content_hash());
  CHECK(cas_ok.ok);
  // 3. PATCH_I64
  db.patch_int("ws:mod:math", "ver", 3);
  // 4. PATCH_STR
  db.patch_str("ws:mod:math", "status", "verified");
  // 5. BATCH_PUT (2 keys)
  lite3cpp::Buffer batch;
  batch.init_object();
  batch.set_str(0, "ws:sym:add"_hk, R"({"fn":"add"})");
  batch.set_str(0, "ws:sym:sub"_hk, R"({"fn":"sub"})");
  db.batch_put(batch);
  // 6. DEL
  CHECK(db.del("ws:sym:sub"));

  std::vector<RecvEvent> all_events;
  for (int i = 0; i < 7; ++i) {
    RecvEvent ev;
    CHECK(recv_with_timeout(sub_all, ev));
    all_events.push_back(std::move(ev));
  }

  // Verify strictly monotonic sequence numbers, HLC node_id=42, and expected topics/ops
  int64_t prev_seq = 0;
  for (const auto& ev : all_events) {
    auto v = ev.env.try_get_i64(0, "v"_hk);
    auto seq = ev.env.try_get_i64(0, "seq"_hk);
    auto hlc_wall = ev.env.try_get_i64(0, "hlc_wall"_hk);
    auto hlc_node = ev.env.try_get_i64(0, "hlc_node"_hk);
    CHECK(v && *v == 1);
    CHECK(seq && *seq > prev_seq);
    CHECK(hlc_wall && *hlc_wall > 0);
    CHECK(hlc_node && *hlc_node == 42);
    prev_seq = *seq;
  }

  CHECK(all_events[0].topic == "kv.put.ws:mod:math");
  CHECK(all_events[0].env.try_get_str(0, "op"_hk) == "put");
  CHECK(all_events[1].topic == "kv.put.ws:mod:math");
  CHECK(all_events[2].topic == "kv.patch.ws:mod:math");
  CHECK(all_events[2].env.try_get_str(0, "op"_hk) == "patch_i64");
  CHECK(all_events[2].env.try_get_str(0, "field"_hk) == "ver");
  CHECK(all_events[2].env.try_get_i64(0, "val_i64"_hk) == 3);
  CHECK(all_events[3].topic == "kv.patch.ws:mod:math");
  CHECK(all_events[3].env.try_get_str(0, "op"_hk) == "patch_str");
  CHECK(all_events[3].env.try_get_str(0, "field"_hk) == "status");
  CHECK(all_events[3].env.try_get_str(0, "val_str"_hk) == "verified");
  CHECK(all_events[6].topic == "kv.del.ws:sym:sub");
  CHECK(all_events[6].env.try_get_str(0, "op"_hk) == "del");

  // Verify prefix-filtered subscriber received ONLY the DEL event
  RecvEvent del_ev;
  CHECK(recv_with_timeout(sub_del, del_ev));
  CHECK(del_ev.topic == "kv.del.ws:sym:sub");
  CHECK(del_ev.env.try_get_str(0, "key"_hk) == "ws:sym:sub");

  CHECK(db.cdc_bus()->published_count() >= 7);
  CHECK(db.cdc_bus()->dropped_count() == 0);

  db.disable_cdc();
  CHECK(!db.is_cdc_enabled());
  std::filesystem::remove(wal_path, ec);

  std::cout << "[test_cdc_bus] PASS (7/7 MorpheKV ZMQ_PUB CDC events verified!)\n";
  return 0;
}
