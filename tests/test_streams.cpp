#include <exec_conduit/channels/broadcast.hpp>
#include <exec_conduit/channels/mpsc.hpp>
#include <exec_conduit/stream/async_stream.hpp>
#include <exec_conduit/utils/start_with_receiver.hpp>

#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <numeric>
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

struct TestStopEnv {
    ex::inplace_stop_token token;
    auto query(ex::get_stop_token_t) const noexcept { return token; }
};

template <typename T> struct CaptureReceiver {
    using receiver_concept = ex::receiver_tag;
    ex::inplace_stop_token token{};
    std::optional<T> *value_out{nullptr};
    bool *stopped_out{nullptr};
    std::exception_ptr *error_out{nullptr};
    std::atomic<bool> *done_flag{nullptr};

    auto get_env() const noexcept { return TestStopEnv{token}; }

    void set_value(T v) noexcept {
        if (value_out) {
            value_out->emplace(std::move(v));
        }
        if (done_flag) {
            done_flag->store(true, std::memory_order_release);
        }
    }
    void set_error(std::exception_ptr e) noexcept {
        if (error_out) {
            *error_out = std::move(e);
        }
        if (done_flag) {
            done_flag->store(true, std::memory_order_release);
        }
    }
    void set_stopped() noexcept {
        if (stopped_out) {
            *stopped_out = true;
        }
        if (done_flag) {
            done_flag->store(true, std::memory_order_release);
        }
    }
};

struct VoidCaptureReceiver {
    using receiver_concept = ex::receiver_tag;
    ex::inplace_stop_token token{};
    bool *valued_out{nullptr};
    bool *stopped_out{nullptr};
    std::exception_ptr *error_out{nullptr};

    auto get_env() const noexcept { return TestStopEnv{token}; }

    void set_value() noexcept {
        if (valued_out) {
            *valued_out = true;
        }
    }
    void set_error(std::exception_ptr e) noexcept {
        if (error_out) {
            *error_out = std::move(e);
        }
    }
    void set_stopped() noexcept {
        if (stopped_out) {
            *stopped_out = true;
        }
    }
};

// Stream whose `next()` throws on demand — verifies OpStates convert exceptions
// in `start()` into `set_error` instead of calling `std::terminate`.
struct ThrowingNextStream {
    using value_type = int;
    bool fail{true};

    struct DummySender {
        using sender_concept = ex::sender_tag;
        using completion_signatures =
            ex::completion_signatures<ex::set_value_t(std::optional<int>),
                                      ex::set_error_t(std::exception_ptr), ex::set_stopped_t()>;
        auto get_env() const noexcept { return ex::env<>{}; }
        template <ex::receiver R> struct Op {
            using operation_state_concept = ex::operation_state_tag;
            R r;
            void start() & noexcept { ex::set_value(std::move(r), std::optional<int>()); }
        };
        template <ex::receiver R> Op<R> connect(R r) && { return Op<R>{std::move(r)}; }
    };

    DummySender next() {
        if (fail) {
            throw std::runtime_error("next() threw");
        }
        return DummySender{};
    }
};

// Stream that counts how many times `next()` is invoked and forbids polling
// after end-of-stream.
struct StrictOnceVectorStream {
    using value_type = int;
    std::vector<int> items;
    std::size_t idx{0};
    bool eos_delivered{false};
    int *pulls{nullptr};
    bool *polled_after_eos{nullptr};

    struct NextSender {
        using sender_concept = ex::sender_tag;
        using completion_signatures =
            ex::completion_signatures<ex::set_value_t(std::optional<int>), ex::set_stopped_t()>;
        StrictOnceVectorStream *self;
        auto get_env() const noexcept { return ex::env<>{}; }
        template <ex::receiver R> struct Op {
            using operation_state_concept = ex::operation_state_tag;
            StrictOnceVectorStream *self;
            R r;
            void start() & noexcept {
                if (ex::get_stop_token(ex::get_env(r)).stop_requested()) {
                    ex::set_stopped(std::move(r));
                    return;
                }
                if (self->pulls) {
                    ++(*self->pulls);
                }
                if (self->eos_delivered) {
                    if (self->polled_after_eos) {
                        *self->polled_after_eos = true;
                    }
                    ex::set_value(std::move(r), std::optional<int>());
                    return;
                }
                if (self->idx < self->items.size()) {
                    ex::set_value(std::move(r), std::optional<int>(self->items[self->idx++]));
                } else {
                    self->eos_delivered = true;
                    ex::set_value(std::move(r), std::optional<int>());
                }
            }
        };
        template <ex::receiver R> Op<R> connect(R r) && { return Op<R>{self, std::move(r)}; }
    };

    NextSender next() { return NextSender{this}; }
};

// Strict P2300-contract async stream: parks until cancelled via stop_token,
// and records if its OpState was EVER destroyed while still in flight!
struct StrictCancellableParkedStream {
    using value_type = int;
    std::shared_ptr<std::atomic<int>> violated;
    std::shared_ptr<std::atomic<int>> cancelled;

    struct NextSender {
        using sender_concept = ex::sender_tag;
        using completion_signatures =
            ex::completion_signatures<ex::set_value_t(std::optional<int>),
                                      ex::set_error_t(std::exception_ptr), ex::set_stopped_t()>;
        std::shared_ptr<std::atomic<int>> violated;
        std::shared_ptr<std::atomic<int>> cancelled;

        auto get_env() const noexcept { return ex::env<>{}; }

        template <ex::receiver R> struct Op {
            using operation_state_concept = ex::operation_state_tag;
            struct StopFn {
                Op *self;
                void operator()() const noexcept {
                    if (self->in_flight.exchange(false, std::memory_order_acq_rel)) {
                        self->cancelled->fetch_add(1, std::memory_order_relaxed);
                        ex::set_stopped(std::move(self->r));
                    }
                }
            };
            using Tok = ex::stop_token_of_t<ex::env_of_t<R>>;
            using Cb = ex::stop_callback_for_t<Tok, StopFn>;

            std::shared_ptr<std::atomic<int>> violated;
            std::shared_ptr<std::atomic<int>> cancelled;
            R r;
            std::atomic<bool> in_flight{false};
            std::optional<Cb> cb;

            Op(std::shared_ptr<std::atomic<int>> v, std::shared_ptr<std::atomic<int>> c, R recv)
                : violated(std::move(v)), cancelled(std::move(c)), r(std::move(recv)) {}
            Op(const Op &) = delete;
            Op &operator=(const Op &) = delete;
            Op(Op &&) = delete;
            Op &operator=(Op &&) = delete;

            ~Op() {
                if (in_flight.load(std::memory_order_acquire)) {
                    violated->fetch_add(1, std::memory_order_relaxed);
                }
            }

            void start() & noexcept {
                auto tok = ex::get_stop_token(ex::get_env(r));
                if (tok.stop_requested()) {
                    cancelled->fetch_add(1, std::memory_order_relaxed);
                    ex::set_stopped(std::move(r));
                    return;
                }
                in_flight.store(true, std::memory_order_release);
                cb.emplace(tok, StopFn{this});
            }
        };

        template <ex::receiver R> Op<R> connect(R r) && {
            return Op<R>(std::move(violated), std::move(cancelled), std::move(r));
        }
    };

    NextSender next() { return NextSender{violated, cancelled}; }
};

struct alignas(64) OverAlignedSender {
    using sender_concept = ex::sender_tag;
    using completion_signatures = ex::completion_signatures<ex::set_value_t(int)>;
    int value{0};
    unsigned char pad[192]{};

    auto get_env() const noexcept { return ex::env<>{}; }

    template <ex::receiver R> struct alignas(64) Op {
        using operation_state_concept = ex::operation_state_tag;
        int value;
        R r;
        unsigned char op_pad[320]{};
        void start() & noexcept { ex::set_value(std::move(r), value); }
    };

    template <ex::receiver R> Op<R> connect(R r) && { return Op<R>{value, std::move(r)}; }
};

} // namespace

// ---------------------------------------------------------------------------
// Core stream tests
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

TEST_CASE("stream pipeable consumers and reusable lvalue adaptors", "[stream]") {
    auto doubler = ec::async_map([](int x) { return x * 2; });
    auto evens_gt_4 = ec::async_filter([](int x) { return x > 4; });

    auto total = run_task(
        ec::from_vector(std::vector<int>{1, 2, 3, 4}) | doubler | evens_gt_4
        | ec::async_fold(0, std::plus<>{}));
    REQUIRE(total.has_value());
    REQUIRE(*total == 14);

    auto vec = run_task(
        ec::from_vector(std::vector<int>{1, 2, 3}) | doubler | ec::collect());
    REQUIRE(vec.has_value());
    REQUIRE(*vec == std::vector<int>{2, 4, 6});

    auto cnt = run_task(
        ec::from_vector(std::vector<int>{1, 2, 3, 4}) | doubler | ec::count());
    REQUIRE(cnt.has_value());
    REQUIRE(*cnt == 4u);

    auto fst = run_task(
        ec::from_vector(std::vector<int>{5, 6}) | doubler | ec::first());
    REQUIRE(fst.has_value());
    REQUIRE(fst->value() == 10);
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

    // Unequal lengths: once shorter ends, further pulls must not pull the longer side again.
    int left_pulls = 0;
    auto zipped = ec::async_zip(
        StrictOnceVectorStream{{1, 2, 3, 4}, 0, false, &left_pulls, nullptr},
        ec::from_vector(std::vector<int>{10}));
    auto first_pair = run_task(zipped.next());
    REQUIRE(first_pair.has_value());
    REQUIRE(first_pair->value() == std::pair<int, int>{1, 10});
    auto eos1 = run_task(zipped.next());
    REQUIRE(eos1.has_value());
    REQUIRE_FALSE(eos1->has_value());
    int pulls_at_eos = left_pulls;
    auto eos2 = run_task(zipped.next());
    REQUIRE(eos2.has_value());
    REQUIRE_FALSE(eos2->has_value());
    REQUIRE(left_pulls == pulls_at_eos);
}

TEST_CASE("stream merge round-robin and never re-polls exhausted side", "[stream]") {
    bool polled_a_after_eos = false;
    bool polled_b_after_eos = false;
    StrictOnceVectorStream a{{1}, 0, false, nullptr, &polled_a_after_eos};
    StrictOnceVectorStream b{{10, 20, 30}, 0, false, nullptr, &polled_b_after_eos};
    auto res = run_task(ec::collect(ec::merge(std::move(a), std::move(b))));
    REQUIRE(res.has_value());
    auto sorted = *res;
    std::sort(sorted.begin(), sorted.end());
    REQUIRE(sorted == std::vector<int>{1, 10, 20, 30});
    REQUIRE_FALSE(polled_a_after_eos);
    REQUIRE_FALSE(polled_b_after_eos);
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

#if EXEC_CONDUIT_HAS_TASK
    auto via_coro = ex::sync_wait([]() -> ex::task<std::size_t> {
        co_return co_await ec::count(ec::from_vector(std::vector<int>{5, 6, 7}));
    }());
    REQUIRE(via_coro.has_value());
    REQUIRE(std::get<0>(*via_coro) == 3u);
#endif
}

// ---------------------------------------------------------------------------
// Regression tests: self-deleting receivers (no post-completion OpState UAF)
// ---------------------------------------------------------------------------

TEST_CASE("stream operators are safe with self-deleting receivers", "[stream]") {
    // Filter (RepeatSender)
    {
        auto s = ec::from_vector(std::vector<int>{1, 2, 3, 4})
                 | ec::async_filter([](int x) { return x % 2 == 0; });
        std::optional<std::optional<int>> out;
        ec::start_with_receiver(s.next(), CaptureReceiver<std::optional<int>>{{}, &out});
        REQUIRE(out.has_value());
        REQUIRE(out->value() == 2);
    }

    // FlatMap
    {
        auto s = ec::from_vector(std::vector<int>{0, 1})
                 | ec::async_flat_map([](int x) {
                       return x == 0 ? ec::from_vector(std::vector<int>{})
                                     : ec::from_vector(std::vector<int>{99});
                   });
        std::optional<std::optional<int>> out;
        ec::start_with_receiver(s.next(), CaptureReceiver<std::optional<int>>{{}, &out});
        REQUIRE(out.has_value());
        REQUIRE(out->value() == 99);
    }

    // Zip
    {
        auto s = ec::async_zip(ec::from_vector(std::vector<int>{7}),
                               ec::from_vector(std::vector<int>{8}));
        std::optional<std::optional<std::pair<int, int>>> out;
        ec::start_with_receiver(s.next(),
                                CaptureReceiver<std::optional<std::pair<int, int>>>{{}, &out});
        REQUIRE(out.has_value());
        REQUIRE(out->value() == std::pair<int, int>{7, 8});
    }

    // Merge
    {
        auto s = ec::merge(ec::empty<int>(), ec::once(42));
        std::optional<std::optional<int>> out;
        ec::start_with_receiver(s.next(), CaptureReceiver<std::optional<int>>{{}, &out});
        REQUIRE(out.has_value());
        REQUIRE(out->value() == 42);
    }

    // Fold / collect / async_for_each / first
    {
        std::optional<std::vector<int>> vec;
        ec::start_with_receiver(
            ec::collect(ec::from_vector(std::vector<int>{1, 2, 3})),
            CaptureReceiver<std::vector<int>>{{}, &vec});
        REQUIRE(vec.has_value());
        REQUIRE(*vec == std::vector<int>{1, 2, 3});

        int total = 0;
        bool done = false;
        ec::start_with_receiver(
            ec::from_vector(std::vector<int>{1, 2, 3})
                | ec::async_for_each([&total](int v) { total += v; }),
            VoidCaptureReceiver{{}, &done});
        REQUIRE(done);
        REQUIRE(total == 6);
    }

    // async_merge & StreamMap
    {
        std::vector<ec::FromVectorStream<int>> sources;
        sources.push_back(ec::from_vector(std::vector<int>{}));
        sources.push_back(ec::from_vector(std::vector<int>{55}));
        auto merged = ec::async_merge(std::move(sources));
        std::optional<std::optional<int>> out;
        ec::start_with_receiver(merged.next(), CaptureReceiver<std::optional<int>>{{}, &out});
        REQUIRE(out.has_value());
        REQUIRE(out->value() == 55);

        ec::StreamMap<int> map;
        map.insert("empty", ec::empty<int>());
        map.insert("val", ec::once(88));
        std::optional<std::optional<std::pair<std::string, int>>> mout;
        ec::start_with_receiver(
            map.next(), CaptureReceiver<std::optional<std::pair<std::string, int>>>{{}, &mout});
        REQUIRE(mout.has_value());
        REQUIRE(mout->value() == std::pair<std::string, int>{"val", 88});
    }
}

// ---------------------------------------------------------------------------
// Regression tests: stack safety on deep synchronous pipelines (O(1) stack)
// ---------------------------------------------------------------------------

TEST_CASE("stream trampolines run in O(1) stack on large synchronous inputs", "[stream]") {
    constexpr int kN = 100000;
    std::vector<int> data(kN);
    std::iota(data.begin(), data.end(), 1);

    auto sum = run_task(
        ec::from_vector(data)
        | ec::async_filter([](int x) { return x == kN; })
        | ec::async_fold(0, std::plus<>{}));
    REQUIRE(sum.has_value());
    REQUIRE(*sum == kN);

    auto flat_res = run_task(
        ec::from_vector(data)
        | ec::async_flat_map([](int x) {
              return x == kN ? ec::from_vector(std::vector<int>{x})
                             : ec::from_vector(std::vector<int>{});
          })
        | ec::collect());
    REQUIRE(flat_res.has_value());
    REQUIRE(*flat_res == std::vector<int>{kN});

    int sub_count = 0;
    bool sub_done = false;
    auto sub = ec::subscribe(
        ec::from_vector(std::move(data)),
        [&sub_count](int) { ++sub_count; },
        [&sub_done] { sub_done = true; });
    ex::sync_wait(sub.on_empty());
    REQUIRE(sub_done);
    REQUIRE(sub_count == kN);
}

// ---------------------------------------------------------------------------
// Regression tests: cancellation & lazy evaluation (no eager item loss)
// ---------------------------------------------------------------------------

TEST_CASE("stream sources and take are lazy and honor stop tokens", "[stream]") {
    ex::inplace_stop_source stop_src;
    stop_src.request_stop();

    // Cancelled pull on from_vector must NOT consume element 0.
    auto vec_s = ec::from_vector(std::vector<int>{10, 20});
    {
        bool stopped = false;
        std::optional<std::optional<int>> val;
        auto op = ex::connect(vec_s.next(),
                              CaptureReceiver<std::optional<int>>{stop_src.get_token(), &val,
                                                                  &stopped});
        ex::start(op);
        REQUIRE(stopped);
        REQUIRE_FALSE(val.has_value());
    }
    auto remaining = run_task(ec::collect(std::move(vec_s)));
    REQUIRE(remaining.has_value());
    REQUIRE(*remaining == std::vector<int>{10, 20});

    // Cancelled pull on take(1) must NOT decrement remaining_.
    auto take_s = ec::from_vector(std::vector<int>{77, 88}) | ec::async_take(1);
    {
        bool stopped = false;
        std::optional<std::optional<int>> val;
        auto op = ex::connect(take_s.next(),
                              CaptureReceiver<std::optional<int>>{stop_src.get_token(), &val,
                                                                  &stopped});
        ex::start(op);
        REQUIRE(stopped);
        REQUIRE_FALSE(val.has_value());
    }
    auto taken = run_task(ec::collect(std::move(take_s)));
    REQUIRE(taken.has_value());
    REQUIRE(*taken == std::vector<int>{77});

    // take(0) must never pull upstream.
    int pulls = 0;
    auto t0 = StrictOnceVectorStream{{1, 2}, 0, false, &pulls, nullptr} | ec::async_take(0);
    auto t0_res = run_task(ec::collect(std::move(t0)));
    REQUIRE(t0_res.has_value());
    REQUIRE(t0_res->empty());
    REQUIRE(pulls == 0);

    // Mid-loop cancellation inside RepeatSender (async_filter).
    ex::inplace_stop_source mid_stop;
    auto filter_s = ec::from_vector(std::vector<int>{1, 2, 3, 4, 5})
                    | ec::async_filter([&mid_stop](int x) {
                          if (x == 3) {
                              mid_stop.request_stop();
                          }
                          return false;
                      });
    {
        bool stopped = false;
        std::optional<std::optional<int>> val;
        auto op = ex::connect(filter_s.next(),
                              CaptureReceiver<std::optional<int>>{mid_stop.get_token(), &val,
                                                                  &stopped});
        ex::start(op);
        REQUIRE(stopped);
        REQUIRE_FALSE(val.has_value());
    }
}

// ---------------------------------------------------------------------------
// Regression tests: exception safety (throwing next() and predicates)
// ---------------------------------------------------------------------------

TEST_CASE("stream propagates exceptions from next() and callbacks cleanly", "[stream]") {
    REQUIRE_THROWS_AS(ex::sync_wait(ec::first(ThrowingNextStream{true})), std::runtime_error);
    REQUIRE_THROWS_AS(ex::sync_wait(ec::collect(ThrowingNextStream{true})), std::runtime_error);
    REQUIRE_THROWS_AS(
        ex::sync_wait(ec::collect(ThrowingNextStream{true} | ec::async_map([](int x) { return x; }))),
        std::runtime_error);
    REQUIRE_THROWS_AS(
        ex::sync_wait(ec::collect(ThrowingNextStream{true} | ec::async_filter([](int) { return true; }))),
        std::runtime_error);
    REQUIRE_THROWS_AS(
        ex::sync_wait(ec::collect(ec::from_vector(std::vector<int>{1, 2})
                                  | ec::async_map([](int) -> int { throw std::runtime_error("map fail"); }))),
        std::runtime_error);
    REQUIRE_THROWS_AS(
        ex::sync_wait(ec::collect(ec::from_vector(std::vector<int>{1, 2})
                                  | ec::async_flat_map([](int) -> ec::EmptyStream<int> {
                                        throw std::runtime_error("flat_map fail");
                                    }))),
        std::runtime_error);
}

// ---------------------------------------------------------------------------
// Regression tests: move-only payloads through all stream abstractions
// ---------------------------------------------------------------------------

TEST_CASE("stream operators, AnyAsyncStream, async_merge, StreamMap, subscribe support move-only",
          "[stream]") {
    std::vector<std::unique_ptr<int>> items;
    items.push_back(std::make_unique<int>(1));
    items.push_back(std::make_unique<int>(2));
    items.push_back(std::make_unique<int>(3));

    auto erased = ec::erase_stream(
        ec::from_vector(std::move(items))
        | ec::async_filter([](const std::unique_ptr<int> &p) { return *p >= 2; })
        | ec::async_map([](std::unique_ptr<int> p) {
              *p *= 10;
              return p;
          }));

    ec::StreamMap<std::unique_ptr<int>> map;
    map.insert("erased", std::move(erased));
    map.insert("single", ec::once(std::make_unique<int>(5)));

    int sum = 0;
    auto sub = ec::subscribe(std::move(map), [&sum](std::pair<std::string, std::unique_ptr<int>> kv) {
        sum += *kv.second;
    });
    ex::sync_wait(sub.on_empty());
    REQUIRE(sum == 55);
}

// ---------------------------------------------------------------------------
// Regression tests: P2300 opstate lifetime & zero lost items in StreamMap / async_merge
// ---------------------------------------------------------------------------

TEST_CASE("StreamMap never destroys in-flight opstates and cancels cleanly on remove/destroy",
          "[stream][any_sender]") {
    auto violated = std::make_shared<std::atomic<int>>(0);
    auto cancelled = std::make_shared<std::atomic<int>>(0);

    {
        auto [tx, rx] = ec::mpsc::unbounded<int>();
        ec::StreamMap<int> map;
        map.insert("parked1", StrictCancellableParkedStream{violated, cancelled});
        map.insert("parked2", StrictCancellableParkedStream{violated, cancelled});
        map.insert("active", std::move(rx));

        std::thread producer([tx = std::move(tx)]() mutable {
            std::this_thread::sleep_for(std::chrono::milliseconds(15));
            tx.send(123);
            tx.close();
        });

        auto got = run_task(map.next());
        producer.join();
        REQUIRE(got.has_value());
        REQUIRE(got->value() == std::pair<std::string, int>{"active", 123});
        REQUIRE(violated->load() == 0);

        // Removing a parked entry must cancel it via stop_token, not destroy in-flight!
        REQUIRE(map.remove("parked1"));
        REQUIRE(cancelled->load() == 1);
        REQUIRE(violated->load() == 0);
    }

    // Destroying StreamMap must cancel remaining parked entries cleanly.
    REQUIRE(cancelled->load() == 2);
    REQUIRE(violated->load() == 0);
}

TEST_CASE("StreamMap and async_merge lose zero items under concurrent multithreaded producers",
          "[stream]") {
    constexpr int kStreams = 4;
    constexpr int kPerStream = 500;

    // 1. StreamMap stress test
    {
        ec::StreamMap<int> map;
        std::vector<ec::mpsc::Sender<int>> txs;
        for (int s = 0; s < kStreams; ++s) {
            auto [tx, rx] = ec::mpsc::unbounded<int>();
            txs.push_back(std::move(tx));
            map.insert("s" + std::to_string(s), std::move(rx));
        }

        std::vector<std::thread> producers;
        for (int s = 0; s < kStreams; ++s) {
            producers.emplace_back([tx = std::move(txs[s]), s]() mutable {
                for (int i = 0; i < kPerStream; ++i) {
                    tx.send(s * kPerStream + i);
                }
                tx.close();
            });
        }

        auto collected = run_task(ec::collect(std::move(map)));
        for (auto &th : producers) {
            th.join();
        }

        REQUIRE(collected.has_value());
        REQUIRE(collected->size() == static_cast<std::size_t>(kStreams * kPerStream));
        std::vector<int> vals;
        vals.reserve(collected->size());
        for (const auto &[k, v] : *collected) {
            vals.push_back(v);
        }
        std::sort(vals.begin(), vals.end());
        for (int i = 0; i < kStreams * kPerStream; ++i) {
            REQUIRE(vals[static_cast<std::size_t>(i)] == i);
        }
    }

    // 2. async_merge stress test
    {
        std::vector<ec::mpsc::Sender<int>> txs;
        std::vector<ec::mpsc::Receiver<int>> rxs;
        for (int s = 0; s < kStreams; ++s) {
            auto [tx, rx] = ec::mpsc::unbounded<int>();
            txs.push_back(std::move(tx));
            rxs.push_back(std::move(rx));
        }

        std::vector<std::thread> producers;
        for (int s = 0; s < kStreams; ++s) {
            producers.emplace_back([tx = std::move(txs[s]), s]() mutable {
                for (int i = 0; i < kPerStream; ++i) {
                    tx.send(s * kPerStream + i);
                }
                tx.close();
            });
        }

        auto collected = run_task(ec::collect(ec::async_merge(std::move(rxs))));
        for (auto &th : producers) {
            th.join();
        }

        REQUIRE(collected.has_value());
        REQUIRE(collected->size() == static_cast<std::size_t>(kStreams * kPerStream));
        std::sort(collected->begin(), collected->end());
        for (int i = 0; i < kStreams * kPerStream; ++i) {
            REQUIRE((*collected)[static_cast<std::size_t>(i)] == i);
        }
    }
}

TEST_CASE("async_merge early take cleanly cancels remaining parked sources", "[stream]") {
    auto violated = std::make_shared<std::atomic<int>>(0);
    auto cancelled = std::make_shared<std::atomic<int>>(0);

    {
        std::vector<ec::AnyAsyncStream<int>> sources;
        sources.push_back(ec::erase_stream(StrictCancellableParkedStream{violated, cancelled}));
        sources.push_back(ec::erase_stream(ec::from_vector(std::vector<int>{1, 2, 3})));

        auto res = run_task(ec::async_merge(std::move(sources)) | ec::async_take(2) | ec::collect());
        REQUIRE(res.has_value());
        REQUIRE(*res == std::vector<int>{1, 2});
    }

    REQUIRE(violated->load() == 0);
}

TEST_CASE("StreamMap outer stop_token cancels pull without corrupting active slots", "[stream]") {
    auto [tx, rx] = ec::mpsc::unbounded<int>();
    ec::StreamMap<int> map;
    map.insert("ch", std::move(rx));

    ex::inplace_stop_source stop_src;
    bool stopped = false;
    std::optional<std::optional<std::pair<std::string, int>>> out;
    {
        auto op = ex::connect(
            map.next(),
            CaptureReceiver<std::optional<std::pair<std::string, int>>>{stop_src.get_token(), &out,
                                                                        &stopped});
        ex::start(op);
        stop_src.request_stop();
    }
    REQUIRE(stopped);
    REQUIRE_FALSE(out.has_value());

    // Subsequent pull must still receive values sent on "ch".
    tx.send(321);
    tx.close();
    auto next_res = run_task(map.next());
    REQUIRE(next_res.has_value());
    REQUIRE(next_res->value() == std::pair<std::string, int>{"ch", 321});
}

// ---------------------------------------------------------------------------
// Regression tests: pure-P2300 subscribe (async, unsubscribe, errors, on_empty)
// ---------------------------------------------------------------------------

TEST_CASE("subscribe async delivery, unsubscribe, re-entrant unsubscribe, and errors", "[stream]") {
    // 1. Async channel delivery + on_done
    {
        auto [tx, rx] = ec::mpsc::unbounded<int>();
        std::mutex m;
        std::vector<int> seen;
        std::atomic<bool> done{false};

        auto sub = ec::subscribe(
            std::move(rx),
            [&](int v) {
                std::lock_guard lk(m);
                seen.push_back(v);
            },
            [&] { done.store(true); });

        std::thread producer([tx = std::move(tx)]() mutable {
            for (int i = 1; i <= 5; ++i) {
                tx.send(i);
            }
            tx.close();
        });

        ex::sync_wait(sub.on_empty());
        producer.join();
        REQUIRE(done.load());
        REQUIRE(seen == std::vector<int>{1, 2, 3, 4, 5});
    }

    // 2. Unsubscribe while parked cancels cleanly without calling on_done
    {
        auto [tx, rx] = ec::mpsc::unbounded<int>();
        std::atomic<bool> done{false};
        auto sub = ec::subscribe(std::move(rx), [](int) {}, [&] { done.store(true); });
        sub.unsubscribe();
        ex::sync_wait(sub.on_empty());
        REQUIRE_FALSE(done.load());
        (void)tx;
    }

    // 3. Re-entrant unsubscribe from inside on_next
    {
        auto [tx, rx] = ec::mpsc::unbounded<int>();
        std::vector<int> seen;
        std::atomic<bool> done{false};
        std::function<void()> cancel_fn;
        auto sub = ec::subscribe(
            std::move(rx),
            [&](int v) {
                seen.push_back(v);
                if (v == 2) {
                    cancel_fn();
                }
            },
            [&] { done.store(true); });
        cancel_fn = [&sub] { sub.unsubscribe(); };

        tx.send(1);
        tx.send(2);
        tx.send(3);
        tx.close();
        ex::sync_wait(sub.on_empty());
        REQUIRE_FALSE(done.load());
        REQUIRE(seen == std::vector<int>{1, 2});
    }

    // 4. Default error policy rethrows at on_empty()
    {
        auto sub = ec::subscribe(
            ec::from_vector(std::vector<int>{1, 2}),
            [](int v) {
                if (v == 2) {
                    throw std::runtime_error("boom in on_next");
                }
            });
        REQUIRE_THROWS_AS(ex::sync_wait(sub.on_empty()), std::runtime_error);
    }

    // 5. Explicit on_error handler intercepts failure so on_empty() completes cleanly
    {
        bool got_error = false;
        bool done = false;
        auto sub = ec::subscribe(
            ec::from_vector(std::vector<int>{1, 2}),
            [](int) { throw std::runtime_error("handled"); },
            [&] { done = true; },
            [&](std::exception_ptr ep) {
                try {
                    std::rethrow_exception(ep);
                } catch (const std::runtime_error &) {
                    got_error = true;
                }
            });
        ex::sync_wait(sub.on_empty());
        REQUIRE(got_error);
        REQUIRE_FALSE(done);
    }

    // 6. Stop-token cancellation of on_empty()
    {
        auto [tx, rx] = ec::mpsc::unbounded<int>();
        auto sub = ec::subscribe(std::move(rx), [](int) {});
        ex::inplace_stop_source stop_src;
        bool stopped = false, valued = false;
        auto op = ex::connect(sub.on_empty(),
                              VoidCaptureReceiver{stop_src.get_token(), &valued, &stopped});
        ex::start(op);
        stop_src.request_stop();
        REQUIRE(stopped);
        REQUIRE_FALSE(valued);
        sub.unsubscribe();
        ex::sync_wait(sub.on_empty());
        (void)tx;
    }
}

TEST_CASE("AnySender handles over-aligned sender and opstate on heap cleanly", "[stream][any_sender]") {
    ec::AnySender<int> erased{OverAlignedSender{42}};
    auto res = ex::sync_wait(std::move(erased));
    REQUIRE(res.has_value());
    REQUIRE(std::get<0>(*res) == 42);
}
