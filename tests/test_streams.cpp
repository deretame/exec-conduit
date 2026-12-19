#include <exec_conduit/stream/async_stream.hpp>

#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <chrono>
#include <functional>
#include <optional>
#include <stdexcept>
#include <string>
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

} // namespace

// ---------------------------------------------------------------------------
// Ported from quickjs-runtime/tests/stream_test.cpp + extended operators
// ---------------------------------------------------------------------------

TEST_CASE("stream from_vector collect", "[stream]") {
    auto res = run_task(ec::collect(ec::from_vector(std::vector<int>{1, 2, 3})));
    REQUIRE(res.has_value());
    REQUIRE(*res == std::vector<int>{1, 2, 3});
}

TEST_CASE("stream once and empty", "[stream]") {
    auto once_res = run_task(ec::collect(ec::once(7)));
    REQUIRE(once_res.has_value());
    REQUIRE(*once_res == std::vector<int>{7});

    auto empty_res = run_task(ec::collect(ec::empty<int>()));
    REQUIRE(empty_res.has_value());
    REQUIRE(empty_res->empty());
}

TEST_CASE("stream map filter take pipeline", "[stream]") {
    auto res = run_task(ec::collect(
        ec::from_vector(std::vector<int>{1, 2, 3, 4, 5, 6})
        | ec::async_map([](int x) { return x * 2; })
        | ec::async_filter([](int x) { return x > 4; })
        | ec::async_take(3)));
    REQUIRE(res.has_value());
    REQUIRE(*res == std::vector<int>{6, 8, 10});
}

TEST_CASE("stream take beyond end finishes cleanly", "[stream]") {
    auto res = run_task(ec::collect(
        ec::from_vector(std::vector<int>{1, 2}) | ec::async_take(5)));
    REQUIRE(res.has_value());
    REQUIRE(*res == std::vector<int>{1, 2});
}

TEST_CASE("stream skip, skip_while, and take_while", "[stream]") {
    auto res = run_task(ec::collect(
        ec::from_vector(std::vector<int>{1, 2, 3, 4, 5})
        | ec::async_skip(2)
        | ec::async_take_while([](int x) { return x < 5; })));
    REQUIRE(res.has_value());
    REQUIRE(*res == std::vector<int>{3, 4});

    auto res2 = run_task(ec::collect(
        ec::from_vector(std::vector<int>{1, 2, 3, 4, 5})
        | ec::async_skip_while([](int x) { return x < 3; })));
    REQUIRE(res2.has_value());
    REQUIRE(*res2 == std::vector<int>{3, 4, 5});
}

TEST_CASE("stream scan, fold, count, and first", "[stream]") {
    auto scanned = run_task(ec::collect(
        ec::from_vector(std::vector<int>{1, 2, 3, 4})
        | ec::async_scan(0, [](int acc, int v) { return acc + v; })));
    REQUIRE(scanned.has_value());
    REQUIRE(*scanned == std::vector<int>{1, 3, 6, 10});

    auto folded = run_task(
        ec::async_fold(ec::from_vector(std::vector<int>{1, 2, 3, 4}), 0, std::plus<>{}));
    REQUIRE(folded.has_value());
    REQUIRE(*folded == 10);

    auto counted = run_task(ec::count(ec::from_vector(std::vector<int>{1, 2, 3, 4, 5})));
    REQUIRE(counted.has_value());
    REQUIRE(*counted == 5u);

    auto fst = run_task(ec::first(ec::from_vector(std::vector<int>{42, 43})));
    REQUIRE(fst.has_value());
    REQUIRE(fst->value() == 42);
}

TEST_CASE("stream flat_map", "[stream]") {
    auto res = run_task(ec::collect(
        ec::from_vector(std::vector<int>{1, 2, 3})
        | ec::async_flat_map([](int x) {
              return ec::from_vector(std::vector<int>{x, x * 10});
          })));
    REQUIRE(res.has_value());
    REQUIRE(*res == std::vector<int>{1, 10, 2, 20, 3, 30});
}

TEST_CASE("stream zip", "[stream]") {
    auto a = ec::from_vector(std::vector<int>{1, 2, 3});
    auto b = ec::from_vector(std::vector<char>{'a', 'b', 'c'});
    auto res = run_task(ec::collect(ec::async_zip(std::move(a), std::move(b))));
    REQUIRE(res.has_value());
    REQUIRE(res->size() == 3u);
    REQUIRE((*res)[0] == std::pair<int, char>{1, 'a'});
    REQUIRE((*res)[1] == std::pair<int, char>{2, 'b'});
    REQUIRE((*res)[2] == std::pair<int, char>{3, 'c'});
}

TEST_CASE("stream merge round-robin", "[stream]") {
    auto a = ec::from_vector(std::vector<int>{1, 2});
    auto b = ec::from_vector(std::vector<int>{10, 20});
    auto res = run_task(ec::collect(ec::merge(std::move(a), std::move(b))));
    REQUIRE(res.has_value());
    REQUIRE(res->size() == 4u);
    auto sorted = *res;
    std::sort(sorted.begin(), sorted.end());
    REQUIRE(sorted == std::vector<int>{1, 2, 10, 20});
}

TEST_CASE("stream async_merge concurrent", "[stream]") {
    auto [tx1, rx1] = ec::mpsc::unbounded<int>();
    auto [tx2, rx2] = ec::mpsc::unbounded<int>();
    tx1.send(1);
    tx1.send(2);
    tx1.close();
    tx2.send(10);
    tx2.send(20);
    tx2.close();

    std::vector<ec::mpsc::Receiver<int>> sources;
    sources.push_back(std::move(rx1));
    sources.push_back(std::move(rx2));

    auto res = run_task(ec::collect(ec::async_merge(std::move(sources))));
    REQUIRE(res.has_value());
    auto sorted = *res;
    std::sort(sorted.begin(), sorted.end());
    REQUIRE(sorted == std::vector<int>{1, 2, 10, 20});
}

TEST_CASE("stream subscribe push consumer", "[stream]") {
    std::vector<int> seen;
    bool done = false;
    auto sub = ec::subscribe(
        ec::from_vector(std::vector<int>{3, 4, 5}),
        [&seen](int v) { seen.push_back(v); },
        [&done] { done = true; });
    ex::sync_wait(sub.on_empty());
    REQUIRE(done);
    REQUIRE(seen == std::vector<int>{3, 4, 5});
}

TEST_CASE("AnyAsyncStream uses custom AnySender", "[stream][any_sender]") {
    auto erased = ec::erase_stream(
        ec::from_vector(std::vector<int>{1, 2, 3})
        | ec::async_map([](int v) { return v + 10; }));
    auto res = run_task(ec::collect(std::move(erased)));
    REQUIRE(res.has_value());
    REQUIRE(*res == std::vector<int>{11, 12, 13});
}

TEST_CASE("StreamMap multiplexes named streams", "[stream][any_sender]") {
    ec::StreamMap<int> map;
    map.insert("a", ec::from_vector(std::vector<int>{1, 2}));
    map.insert("b", ec::from_vector(std::vector<int>{10}));

    auto res = run_task(ec::collect(std::move(map)));
    REQUIRE(res.has_value());
    REQUIRE(res->size() == 3u);

    std::vector<std::pair<std::string, int>> sorted = *res;
    std::sort(sorted.begin(), sorted.end());
    REQUIRE(sorted[0] == std::pair<std::string, int>{"a", 1});
    REQUIRE(sorted[1] == std::pair<std::string, int>{"a", 2});
    REQUIRE(sorted[2] == std::pair<std::string, int>{"b", 10});
}

TEST_CASE("stream pure-sender async_for_each and co_await interop", "[stream]") {
    int sum = 0;
    ex::sync_wait(
        ec::from_vector(std::vector<int>{1, 2, 3, 4})
        | ec::async_for_each([&sum](int v) { sum += v; }));
    REQUIRE(sum == 10);

    auto via_coro = ex::sync_wait([]() -> ex::task<std::size_t> {
        co_return co_await ec::count(ec::from_vector(std::vector<int>{5, 6, 7}));
    }());
    REQUIRE(via_coro.has_value());
    REQUIRE(std::get<0>(*via_coro) == 3u);
}
