#include <exec_conduit/channels/broadcast.hpp>
#include <exec_conduit/channels/mpsc.hpp>
#include <exec_conduit/channels/oneshot.hpp>
#include <exec_conduit/channels/watch.hpp>
#include <exec_conduit/stream/async_stream.hpp>

#include <catch2/catch_test_macros.hpp>

#include <atomic>
#include <chrono>
#include <exception>
#include <iterator>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace ec = exec_conduit;
namespace ex = exec_conduit::exec;

namespace {

template <ex::sender S> auto run_task(S &&s) {
    auto res = ex::sync_wait(std::forward<S>(s));
    using Value = std::decay_t<decltype(std::get<0>(*res))>;
    if (!res) {
        return std::optional<Value>{};
    }
    return std::optional<Value>{std::get<0>(std::move(*res))};
}

template <typename T> struct StopEnv {
    ex::inplace_stop_token token;
    auto query(ex::get_stop_token_t) const noexcept { return token; }
};

struct StopCaptureReceiver {
    using receiver_concept = ex::receiver_tag;
    ex::inplace_stop_token token;
    bool *stopped;
    bool *valued;
    bool *errored;

    auto get_env() const noexcept { return StopEnv<int>{token}; }

    template <typename... Ts> void set_value(Ts &&...) noexcept { *valued = true; }
    void set_error(std::exception_ptr) noexcept { *errored = true; }
    void set_stopped() noexcept { *stopped = true; }
};

} // namespace

// ---------------------------------------------------------------------------
// oneshot (ported from quickjs-runtime/tests/channel_test.cpp + extended)
// ---------------------------------------------------------------------------

TEST_CASE("oneshot send delivers value", "[oneshot]") {
    auto [tx, rx] = ec::oneshot::channel<int>();
    REQUIRE(tx.send(42));
    auto res = ex::sync_wait(std::move(rx));
    REQUIRE(res.has_value());
    REQUIRE(std::get<0>(*res).value() == 42);
}

TEST_CASE("oneshot close delivers nullopt", "[oneshot]") {
    auto [tx, rx] = ec::oneshot::channel<int>();
    tx.close();
    auto res = ex::sync_wait(std::move(rx));
    REQUIRE(res.has_value());
    REQUIRE_FALSE(std::get<0>(*res).has_value());
}

TEST_CASE("oneshot send_error propagates exception", "[oneshot]") {
    auto [tx, rx] = ec::oneshot::channel<int>();
    REQUIRE(tx.send_error(std::make_exception_ptr(std::runtime_error("boom"))));
    REQUIRE_THROWS_AS(ex::sync_wait(std::move(rx)), std::runtime_error);
}

TEST_CASE("oneshot supports move-only payloads and failure preserves value", "[oneshot]") {
    auto [tx, rx] = ec::oneshot::channel<std::unique_ptr<int>>();
    auto first = std::optional<std::unique_ptr<int>>(std::make_unique<int>(7));
    REQUIRE(tx.send(first));
    // Moving out of std::optional<unique_ptr<int>> leaves the optional engaged with nullptr.
    REQUIRE(first.has_value());
    REQUIRE(*first == nullptr);

    auto second = std::optional<std::unique_ptr<int>>(std::make_unique<int>(9));
    REQUIRE_FALSE(tx.send(second));
    REQUIRE(second.has_value());
    REQUIRE(*(*second) == 9);

    auto res = ex::sync_wait(std::move(rx));
    REQUIRE(res.has_value());
    REQUIRE(*std::get<0>(*res).value() == 7);
}

TEST_CASE("oneshot stop token cancels parked receiver", "[oneshot]") {
    auto [tx, rx] = ec::oneshot::channel<int>();
    ex::inplace_stop_source stop_src;
    bool stopped = false, valued = false, errored = false;
    auto op = ex::connect(std::move(rx),
                          StopCaptureReceiver{stop_src.get_token(), &stopped, &valued, &errored});
    ex::start(op);
    stop_src.request_stop();
    REQUIRE(stopped);
    REQUIRE_FALSE(valued);
    REQUIRE_FALSE(errored);
    REQUIRE(tx.receiver_detached());
    REQUIRE_FALSE(tx.send(1));
}

// ---------------------------------------------------------------------------
// mpsc unbounded (ported from quickjs-runtime/tests/channel_test.cpp)
// ---------------------------------------------------------------------------

TEST_CASE("mpsc unbounded basic FIFO", "[mpsc]") {
    auto [tx, rx] = ec::mpsc::unbounded<int>();
    REQUIRE(tx.send(1));
    REQUIRE(tx.send(2));
    REQUIRE(tx.send(3));
    tx.close();

    auto res = run_task(ec::collect(std::move(rx) | ec::async_take(3)));
    REQUIRE(res.has_value());
    REQUIRE(*res == std::vector<int>{1, 2, 3});
}

TEST_CASE("mpsc unbounded multi-thread producers", "[mpsc]") {
    auto [tx, rx] = ec::mpsc::unbounded<int>();
    constexpr int kThreads = 4;
    constexpr int kPerThread = 200;

    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([tx, t] {
            for (int i = 0; i < kPerThread; ++i) {
                REQUIRE(tx.send(t * kPerThread + i));
            }
        });
    }
    for (auto &th : threads) {
        th.join();
    }
    tx.close();

    auto res = run_task(ec::collect(std::move(rx)));
    REQUIRE(res.has_value());
    REQUIRE(res->size() == static_cast<std::size_t>(kThreads * kPerThread));
}

TEST_CASE("mpsc unbounded close stops further sends", "[mpsc]") {
    auto [tx, rx] = ec::mpsc::unbounded<int>();
    REQUIRE(tx.send(1));
    tx.close();
    REQUIRE_FALSE(tx.send(2));

    auto res = run_task(ec::collect(std::move(rx)));
    REQUIRE(res.has_value());
    REQUIRE(*res == std::vector<int>{1});
}

// ---------------------------------------------------------------------------
// mpsc bounded & rendezvous (ported from quickjs-runtime/tests/channel_test.cpp)
// ---------------------------------------------------------------------------

TEST_CASE("mpsc bounded FIFO", "[mpsc]") {
    auto [tx, rx] = ec::mpsc::bounded<int>(4);
    auto send_res = run_task([](ec::mpsc::BoundedSender<int> s) -> ex::task<bool> {
        bool a = co_await s.send(1);
        bool b = co_await s.send(2);
        bool c = co_await s.send(3);
        co_return a && b && c;
    }(tx));
    REQUIRE(send_res.has_value());
    REQUIRE(*send_res);
    REQUIRE(tx.capacity() == 4);
    REQUIRE(tx.remaining_capacity() == 1);

    tx.close();
    auto recv_res = run_task(ec::collect(std::move(rx) | ec::async_take(3)));
    REQUIRE(recv_res.has_value());
    REQUIRE(*recv_res == std::vector<int>{1, 2, 3});
}

TEST_CASE("mpsc bounded backpressure suspends sender until recv", "[mpsc]") {
    auto [tx, rx] = ec::mpsc::bounded<int>(1);
    std::atomic<bool> second_sent{false};
    auto s1 = tx.send(10);
    auto r1 = ex::sync_wait(std::move(s1));
    REQUIRE(r1.has_value());
    REQUIRE(std::get<0>(*r1));

    std::thread consumer([&rx, &second_sent] {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        REQUIRE_FALSE(second_sent.load());
        auto first = rx.try_recv();
        REQUIRE(first.has_value());
        REQUIRE(*first == 10);
    });

    auto r2 = ex::sync_wait(tx.send(20));
    second_sent.store(true);
    consumer.join();

    REQUIRE(r2.has_value());
    REQUIRE(std::get<0>(*r2));
    REQUIRE(rx.try_recv().value() == 20);
}

TEST_CASE("mpsc bounded rendezvous direct handoff", "[mpsc]") {
    auto [tx, rx] = ec::mpsc::bounded<int>(0);
    std::optional<int> received;
    std::thread consumer([&rx, &received] {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        auto res = ex::sync_wait(rx.recv());
        REQUIRE(res.has_value());
        received = std::get<0>(*res);
    });

    auto send_res = ex::sync_wait(tx.send(99));
    consumer.join();

    REQUIRE(send_res.has_value());
    REQUIRE(std::get<0>(*send_res));
    REQUIRE(received.value() == 99);
}

TEST_CASE("mpsc try_recv_batch drains items and wakes parked bounded senders", "[mpsc]") {
    auto [tx, rx] = ec::mpsc::bounded<int>(2);
    REQUIRE(std::get<0>(*ex::sync_wait(tx.send(1))));
    REQUIRE(std::get<0>(*ex::sync_wait(tx.send(2))));

    std::atomic<bool> third_done{false};
    std::thread producer([&] {
        auto r = ex::sync_wait(tx.send(3));
        REQUIRE(r.has_value());
        REQUIRE(std::get<0>(*r));
        third_done.store(true);
    });

    // Wait briefly so producer parks on the full ring buffer.
    std::this_thread::sleep_for(std::chrono::milliseconds(15));
    std::vector<int> batch;
    std::size_t n = rx.try_recv_batch(std::back_inserter(batch), 8);
    producer.join();

    REQUIRE(third_done.load());
    REQUIRE(n == 3u);
    REQUIRE(batch == std::vector<int>{1, 2, 3});
}

TEST_CASE("watch supports non-trivial types without atomic fast path", "[watch]") {
    auto [tx, rx] = ec::watch::channel<std::string>("alpha");
    REQUIRE(rx.borrow().value() == "alpha");
    REQUIRE(tx.send("beta"));
    REQUIRE(rx.borrow().value() == "beta");
    auto res = ex::sync_wait(rx.next());
    REQUIRE(res.has_value());
    REQUIRE(std::get<0>(*res).value() == "beta");
}

// ---------------------------------------------------------------------------
// broadcast
// ---------------------------------------------------------------------------

TEST_CASE("broadcast fanout and tail subscribe", "[broadcast]") {
    auto [tx, rx1] = ec::broadcast::channel<int>(4);
    REQUIRE(tx.send(1));
    auto rx2 = tx.subscribe();
    REQUIRE(tx.send(2));
    tx.close();

    auto r1 = run_task(ec::collect(std::move(rx1)));
    auto r2 = run_task(ec::collect(std::move(rx2)));
    REQUIRE(r1.has_value());
    REQUIRE(r2.has_value());
    REQUIRE(*r1 == std::vector<int>{1, 2});
    REQUIRE(*r2 == std::vector<int>{2});
}

TEST_CASE("broadcast reports lagged receiver and resumes cleanly", "[broadcast]") {
    auto [tx, rx] = ec::broadcast::channel<int>(2);
    REQUIRE(tx.send(1));
    REQUIRE(tx.send(2));
    REQUIRE(tx.send(3)); // evicts 1

    REQUIRE_THROWS_AS(ex::sync_wait(rx.next()), ec::broadcast::broadcast_lagged);
    auto v2 = ex::sync_wait(rx.next());
    REQUIRE(v2.has_value());
    REQUIRE(std::get<0>(*v2).value() == 2);
    auto v3 = ex::sync_wait(rx.next());
    REQUIRE(v3.has_value());
    REQUIRE(std::get<0>(*v3).value() == 3);
}

// ---------------------------------------------------------------------------
// watch
// ---------------------------------------------------------------------------

TEST_CASE("watch delivers updates and supports mark_changed", "[watch]") {
    auto [tx, rx] = ec::watch::channel<int>(10);
    REQUIRE(rx.borrow().value() == 10);
    REQUIRE_FALSE(rx.has_changed());

    rx.mark_changed();
    REQUIRE(rx.has_changed());
    auto initial = ex::sync_wait(rx.next());
    REQUIRE(initial.has_value());
    REQUIRE(std::get<0>(*initial).value() == 10);

    std::thread producer([&tx] {
        std::this_thread::sleep_for(std::chrono::milliseconds(15));
        REQUIRE(tx.send(25));
    });
    auto updated = ex::sync_wait(rx.next());
    producer.join();

    REQUIRE(updated.has_value());
    REQUIRE(std::get<0>(*updated).value() == 25);

    tx.close();
    auto ended = ex::sync_wait(rx.next());
    REQUIRE(ended.has_value());
    REQUIRE_FALSE(std::get<0>(*ended).has_value());
}
