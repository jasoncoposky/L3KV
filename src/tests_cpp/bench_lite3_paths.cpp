#include "engine/store.hpp"
#include <algorithm>
#include <chrono>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <string>
#include <vector>

using namespace l3kv;

template <typename Fn>
static double median_us(int trials, int iters, Fn &&fn) {
  fn(); // warmup
  std::vector<double> samples;
  samples.reserve(trials);
  for (int t = 0; t < trials; ++t) {
    auto t0 = std::chrono::steady_clock::now();
    for (int i = 0; i < iters; ++i) {
      fn();
    }
    auto t1 = std::chrono::steady_clock::now();
    double us =
        std::chrono::duration<double, std::micro>(t1 - t0).count() / iters;
    samples.push_back(us);
  }
  std::sort(samples.begin(), samples.end());
  return samples[samples.size() / 2];
}

int main() {
  const std::string wal_path = "/tmp/l3kv_bench_lite3_paths.wal";
  std::filesystem::remove(wal_path);

  Engine db(wal_path, 1);

  // Build a 100-key batch_put Lite3 Buffer
  constexpr int BATCH_N = 100;
  lite3cpp::Buffer batch;
  batch.init_object();
  std::vector<std::string> keys;
  keys.reserve(BATCH_N);
  for (int i = 0; i < BATCH_N; ++i) {
    keys.push_back("bk:" + std::to_string(i));
    batch.set_str(0, keys.back(), "payload_value_for_key_" + std::to_string(i));
  }

  // Build a :meta blob for is_expired_meta_tombstone
  lite3cpp::Buffer meta_buf;
  meta_buf.init_object();
  {
    using namespace lite3cpp::literals;
    meta_buf.set_i64(0, "ts"_hk, 1000000000LL);
    meta_buf.set_i64(0, "l"_hk, 1);
    meta_buf.set_i64(0, "n"_hk, 1);
    meta_buf.set_bool(0, "tombstone"_hk, true);
  }
  std::string_view meta_sv(reinterpret_cast<const char *>(meta_buf.data()),
                           meta_buf.size());

  // 1. batch_put (100 keys)
  double batch_put_us = median_us(7, 200, [&]() {
    db.batch_put(batch);
  });

  // 2. batch_get (100 keys)
  volatile size_t sink = 0;
  double batch_get_us = median_us(7, 500, [&]() {
    auto res = db.batch_get(keys);
    sink += res.size();
  });

  // 3. apply_put(":meta") hot path (Buffer::from_view -> BufferView)
  db.put("k1", "v1");
  db.wait_all_shards();
  double meta_apply_ns =
      median_us(7, 5000, [&]() {
        db.apply_put("k1:meta", meta_sv);
      }) *
      1000.0;

  // 4. Blob::overwrite with JSON payload
  const std::string json_payload =
      R"({"age":25,"name":"John Doe","active":true,"score":98.5,"role":"admin"})";
  Blob blob(json_payload, nullptr, nullptr, true);
  double json_overwrite_us = median_us(7, 5000, [&]() {
    blob.overwrite(json_payload, nullptr);
    sink += blob.buf_.size();
  });

  std::cout << std::fixed << std::setprecision(2);
  std::cout << "batch_put (100 keys):          " << batch_put_us << " us\n";
  std::cout << "batch_get (100 keys):          " << batch_get_us << " us\n";
  std::cout << "apply_put (:meta):             " << meta_apply_ns << " ns\n";
  std::cout << "Blob::overwrite (JSON):        " << json_overwrite_us << " us\n";
  (void)sink;

  std::filesystem::remove(wal_path);
  return 0;
}
