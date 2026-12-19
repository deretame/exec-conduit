#include <exec_conduit/bridge/callback_sender.hpp>
#include <exec_conduit/utils/any_sender.hpp>
#include <exec_conduit/utils/held_operation.hpp>
#include <exec_conduit/utils/start_with_receiver.hpp>

#include <catch2/catch_test_macros.hpp>

#include <atomic>
#include <exception>
#include <memory>
#include <stdexcept>
#include <thread>
#include <utility>

namespace ec = exec_conduit;
namespace ex = exec_conduit::exec;

namespace {

struct StopEnv {
    ex::inplace_stop_token token;
    auto query(ex::get_stop_token_t) const noexcept { return token; }
};

struct RecordingReceiver {
    using receiver_concept = ex::receiver_tag;
    ex::inplace_stop_token token{};
    int *value_out = nullptr;
    bool *stopped_out = nullptr;
    bool *error_out = nullptr;

    auto get_env() const noexcept { return StopEnv{token}; }

    void set_value(int v) noexcept {
        if (value_out) {
            *value_out = v;
        }
    }
    void set_error(std::exception_ptr) noexcept {
        if (error_out) {
            *error_out = true;
        }
    }
    void set_stopped() noexcept {
        if (stopped_out) {
            *stopped_out = true;
        }
    }
};

} // namespace

TEST_CASE("AnySender inline SBO and move-only value", "[any_sender]") {
    ec::AnySender<std::unique_ptr<int>> s = ex::just(std::make_unique<int>(123));
    auto res = ex::sync_wait(std::move(s));
    REQUIRE(res.has_value());
    REQUIRE(*std::get<0>(*res) == 123);
}

TEST_CASE("AnySender propagates inplace_stop_token", "[any_sender]") {
    ex::inplace_stop_source stop_src;
    int value = -1;
    bool stopped = false, errored = false;

    auto raw = ec::bridge_sender<int>([](auto) {
        return ec::CallbackAbortFn{[] {}};
    });
    ec::AnySender<int> erased{std::move(raw)};
    auto op = ex::connect(std::move(erased),
                          RecordingReceiver{stop_src.get_token(), &value, &stopped, &errored});
    ex::start(op);
    stop_src.request_stop();

    REQUIRE(stopped);
    REQUIRE(value == -1);
    REQUIRE_FALSE(errored);
}

TEST_CASE("bridge_sender completes asynchronously and cancels on stop", "[bridge]") {
    std::thread worker;
    auto sender = ec::bridge_sender<int>([&worker](auto handler) {
        worker = std::thread([h = std::move(handler)]() mutable { h(55); });
        return ec::CallbackAbortFn{[] {}};
    });
    auto res = ex::sync_wait(std::move(sender));
    worker.join();
    REQUIRE(res.has_value());
    REQUIRE(std::get<0>(*res) == 55);

    auto aborted = std::make_shared<std::atomic<bool>>(false);
    auto cancellable = ec::bridge_sender<int>([aborted](auto) {
        return ec::CallbackAbortFn{[aborted] { aborted->store(true); }};
    });
    ex::inplace_stop_source stop_src;
    int value = -1;
    bool stopped = false, errored = false;
    auto op = ex::connect(std::move(cancellable),
                          RecordingReceiver{stop_src.get_token(), &value, &stopped, &errored});
    ex::start(op);
    stop_src.request_stop();
    REQUIRE(stopped);
    REQUIRE(aborted->load());
}

TEST_CASE("callback_sender handles inline completion and throwing initiate", "[bridge]") {
    auto inline_s = ec::bridge_sender<int>([](auto handler) {
        handler(7);
        handler(99); // duplicate must be ignored
        return ec::CallbackAbortFn{};
    });
    auto r1 = ex::sync_wait(std::move(inline_s));
    REQUIRE(r1.has_value());
    REQUIRE(std::get<0>(*r1) == 7);

    auto throwing_s = ec::bridge_sender<int>([](auto) -> ec::CallbackAbortFn {
        throw std::runtime_error("init failed");
    });
    REQUIRE_THROWS_AS(ex::sync_wait(std::move(throwing_s)), std::runtime_error);
}

TEST_CASE("held_operation and start_with_receiver", "[utils]") {
    int held_value = 0;
    auto held = ec::hold_operation(ex::just(19),
                                   RecordingReceiver{{}, &held_value, nullptr, nullptr});
    held->start();
    REQUIRE(held_value == 19);

    int started_value = 0;
    ec::start_with_receiver(ex::just(29),
                            RecordingReceiver{{}, &started_value, nullptr, nullptr});
    REQUIRE(started_value == 29);
}
