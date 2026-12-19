#include <exec_conduit/channels/mpsc_lockfree.hpp>
#include <exec_conduit/stream/async_stream.hpp>

#include <catch2/catch_test_macros.hpp>

#include <atomic>
#include <chrono>
#include <iterator>
#include <memory>
#include <numeric>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace ec = exec_conduit;
namespace ex = exec_conduit::exec;

namespace {

struct StopEnv {
    ex::inplace_stop_token tok;
    auto query(ex::get_stop_token_t) const noexcept { return tok; }
};

struct CaptureReceiver {
    using receiver_concept = ex::receiver_tag;
    ex::inplace_stop_token tok;
    bool *stopped;
    bool *valued;
    auto get_env() const noexcept { return StopEnv{tok}; }
    template <typename... Ts> void set_value(Ts &&...) noexcept { *valued = true; }
    void set_error(std::exception_ptr) noexcept {}
    void set_stopped() noexcept { *stopped = true; }
};

} // namespace

TEST_CASE("lockfree_unbounded basic send, batch drain, and stream collect", "[mpsc][lockfree]") {
    auto [tx, rx] = ec::mpsc::lockfree_unbounded<int>();
    auto ptok = tx.make_producer_token();
    REQUIRE(tx.send(ptok, 1));
    REQUIRE(tx.send(2));
    REQUIRE(tx.send(ptok, 3));
    tx.close();

    std::vector<int> out;
    std::size_t n = rx.try_recv_batch(std::back_inserter(out), 16);
    REQUIRE(n == 3u);
    REQUIRE(out.size() == 3u);
    REQUIRE(std::accumulate(out.begin(), out.end(), 0) == 6);

    auto [tx2, rx2] = ec::mpsc::lockfree_unbounded<int>();
    tx2.send(10);
    tx2.send(20);
    tx2.close();
    auto collected = ex::sync_wait(ec::collect(std::move(rx2)));
    REQUIRE(collected.has_value());
    REQUIRE(std::get<0>(*collected).size() == 2u);
}

TEST_CASE("lockfree_unbounded supports move-only payloads and multi-producer stress", "[mpsc][lockfree]") {
    auto [tx, rx] = ec::mpsc::lockfree_unbounded<std::unique_ptr<int>>();
    constexpr int kProducers = 4;
    constexpr int kPerProducer = 500;

    std::vector<std::thread> threads;
    for (int p = 0; p < kProducers; ++p) {
        threads.emplace_back([tx] {
            auto ptok = tx.make_producer_token();
            for (int i = 0; i < kPerProducer; ++i) {
                REQUIRE(tx.send(ptok, std::make_unique<int>(1)));
            }
        });
    }

    int sum = 0;
    int got = 0;
    auto consumer = ex::sync_wait(ec::async_for_each(std::move(rx), [&](std::unique_ptr<int> v) {
        sum += *v;
        ++got;
        if (got == kProducers * kPerProducer) {
            tx.close();
        }
    }));
    for (auto &t : threads) {
        t.join();
    }
    REQUIRE(consumer.has_value());
    REQUIRE(got == kProducers * kPerProducer);
    REQUIRE(sum == kProducers * kPerProducer);
}

TEST_CASE("lockfree_unbounded stop token cancels parked receiver", "[mpsc][lockfree]") {
    auto [tx, rx] = ec::mpsc::lockfree_unbounded<std::string>();
    ex::inplace_stop_source stop;
    bool stopped = false, valued = false;
    auto op = ex::connect(rx.next(), CaptureReceiver{stop.get_token(), &stopped, &valued});
    ex::start(op);
    stop.request_stop();
    REQUIRE(stopped);
    REQUIRE_FALSE(valued);
}
