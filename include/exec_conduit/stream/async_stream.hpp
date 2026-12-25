#pragma once

#include <exec_conduit/channel_concepts.hpp>
#include <exec_conduit/exec_compat.hpp>
#include <exec_conduit/utils/any_sender.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <concepts>
#include <cstddef>
#include <deque>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

// Sender-native asynchronous streams (pure P2300 — zero coroutine tasks,
// zero async_scope dependency; works identically on stdexec and C++26
// std::execution).
//
// A stream is any movable object with a `value_type` member whose `next()`
// member returns a sender completing with one of:
//   set_value(std::optional<value_type>) - engaged item, or disengaged at EOS
//   set_error(std::exception_ptr)        - stream error
//   set_stopped()                        - pull cancelled
//
// Operators compose statically (no virtual dispatch, no per-stage heap
// allocation), propagate stop tokens end-to-end, and use lock-free atomic
// trampolines so arbitrarily long synchronous pipelines run in O(1) stack
// without multithreaded races or use-after-free on self-deleting receivers.
//
// Single-consumer contract: at most one `next()` operation may be in flight on
// a given stream at any time, and the stream must outlive an in-flight pull.
//
// Pipelines read left-to-right and compose via `operator|`:
//
//   auto total = exec::sync_wait(
//       from_vector<int>({1, 2, 3})
//       | async_map([](int v) { return v * 2; })
//       | async_filter([](int v) { return v > 2; })
//       | async_fold(0, std::plus<>{}));

namespace exec_conduit {

template <class S> using stream_value_t = typename std::remove_cvref_t<S>::value_type;

namespace detail {

struct NextFn {
    template <class S>
    constexpr auto operator()(S &stream) const noexcept(noexcept(stream.next()))
        -> decltype(stream.next()) {
        return stream.next();
    }
};

} // namespace detail

inline constexpr detail::NextFn next{};

template <class S>
concept async_stream = requires(std::remove_cvref_t<S> &stream) {
    typename std::remove_cvref_t<S>::value_type;
    requires channel_value<stream_value_t<S>>;
    requires std::movable<std::remove_cvref_t<S>>;
    { next(stream) } -> exec::sender;
};

template <class A>
concept stream_adaptor = requires { typename std::remove_cvref_t<A>::stream_adaptor_tag; };

template <async_stream S, stream_adaptor A> auto operator|(S &&stream, A &&adaptor) {
    return std::forward<A>(adaptor)(std::forward<S>(stream));
}

namespace detail {

// Stop-token-only environment snapshot. Taking the token by value avoids
// dangling references when an outer get_env() returns a prvalue, and avoids
// copying/moving non-movable erased environments.
template <class Rcvr> struct ForwardStopEnv {
    exec::stop_token_of_t<exec::env_of_t<Rcvr>> token;
    auto query(exec::get_stop_token_t) const noexcept { return token; }
};

// In-place slot for non-movable operation states via guaranteed copy elision
// into placement new.
template <class Op> struct OpSlot {
    OpSlot() = default;
    OpSlot(const OpSlot &) = delete;
    OpSlot &operator=(const OpSlot &) = delete;
    OpSlot(OpSlot &&) = delete;
    OpSlot &operator=(OpSlot &&) = delete;

    ~OpSlot() { reset(); }

    template <class Sender, class Receiver> void emplace(Sender &&sender, Receiver &&receiver) {
        reset();
        slot_ = ::new (static_cast<void *>(storage_))
            Op(exec::connect(std::forward<Sender>(sender), std::forward<Receiver>(receiver)));
    }

    void reset() noexcept {
        if (slot_ != nullptr) {
            slot_->~Op();
            slot_ = nullptr;
        }
    }

    Op &operator*() noexcept { return *slot_; }
    const Op &operator*() const noexcept { return *slot_; }
    explicit operator bool() const noexcept { return slot_ != nullptr; }

  private:
    alignas(Op) unsigned char storage_[sizeof(Op)];
    Op *slot_{nullptr};
};

// Lazy single-pull transformation over an upstream stream.
// `Step` must provide:
//   bool should_pull() noexcept;
//   std::optional<U> on_item(T &&item);       // may throw
//   void on_end() noexcept;
// Upstream `next()` is invoked lazily inside `start()`, so non-movable upstream
// senders are supported and cancelled/unstarted pulls never mutate upstream.
template <class Stream, class T, class U, class Step> struct TransformSender {
    using sender_concept = exec::sender_tag;
    using completion_signatures =
        exec::completion_signatures<exec::set_value_t(std::optional<U>),
                                    exec::set_error_t(std::exception_ptr),
                                    exec::set_stopped_t()>;

    Stream *stream_;
    Step step_;

    auto get_env() const noexcept { return exec::env<>{}; }

    template <exec::receiver Rcvr> struct OpState {
        using operation_state_concept = exec::operation_state_tag;
        using UpSender = decltype(next(std::declval<Stream &>()));

        struct Inner {
            using receiver_concept = exec::receiver_tag;
            OpState *self_;
            detail::ForwardStopEnv<Rcvr> get_env() const noexcept {
                return detail::ForwardStopEnv<Rcvr>{
                    exec::get_stop_token(exec::get_env(self_->receiver_))};
            }
            void set_value(std::optional<T> value) noexcept {
                OpState *self = self_;
                if (!value) {
                    self->step_.on_end();
                    exec::set_value(std::move(self->receiver_), std::optional<U>());
                    return;
                }
                std::optional<U> out;
                try {
                    out = self->step_.on_item(std::move(*value));
                } catch (...) {
                    exec::set_error(std::move(self->receiver_), std::current_exception());
                    return;
                }
                exec::set_value(std::move(self->receiver_), std::move(out));
            }
            void set_error(std::exception_ptr error) noexcept {
                OpState *self = self_;
                exec::set_error(std::move(self->receiver_), std::move(error));
            }
            void set_stopped() noexcept {
                OpState *self = self_;
                exec::set_stopped(std::move(self->receiver_));
            }
        };

        Stream *stream_;
        Step step_;
        Rcvr receiver_;
        OpSlot<exec::connect_result_t<UpSender, Inner>> inner_op_;

        OpState(Stream *stream, Step step, Rcvr receiver)
            : stream_(stream), step_(std::move(step)), receiver_(std::move(receiver)) {}

        OpState(const OpState &) = delete;
        OpState &operator=(const OpState &) = delete;
        OpState(OpState &&) = delete;
        OpState &operator=(OpState &&) = delete;

        void start() & noexcept {
            if (exec::get_stop_token(exec::get_env(receiver_)).stop_requested()) {
                exec::set_stopped(std::move(receiver_));
                return;
            }
            if (!step_.should_pull()) {
                exec::set_value(std::move(receiver_), std::optional<U>());
                return;
            }
            try {
                inner_op_.emplace(next(*stream_), Inner{this});
            } catch (...) {
                inner_op_.reset();
                exec::set_error(std::move(receiver_), std::current_exception());
                return;
            }
            exec::start(*inner_op_);
        }
    };

    template <exec::receiver Rcvr> OpState<Rcvr> connect(Rcvr receiver) && {
        return OpState<Rcvr>(stream_, std::move(step_), std::move(receiver));
    }
};

// Repeatedly pulls an upstream stream until `Step` produces a delivery
// (`std::optional<std::optional<U>>`: disengaged => pull again, engaged =>
// deliver value or EOS). Uses a lock-free atomic trampoline so synchronous
// loops run in O(1) stack, async completions race safely with start(), inner_op_
// is never destroyed while its own start() is on the stack, and `OpState` is
// never touched after completing the outer receiver.
template <class Stream, class T, class U, class Step> struct RepeatSender {
    using sender_concept = exec::sender_tag;
    using completion_signatures =
        exec::completion_signatures<exec::set_value_t(std::optional<U>),
                                    exec::set_error_t(std::exception_ptr),
                                    exec::set_stopped_t()>;

    Stream *stream_;
    Step step_;

    auto get_env() const noexcept { return exec::env<>{}; }

    template <exec::receiver Rcvr> struct OpState {
        using operation_state_concept = exec::operation_state_tag;
        using UpSender = decltype(next(std::declval<Stream &>()));
        using StopToken = exec::stop_token_of_t<exec::env_of_t<Rcvr>>;

        enum class Phase : unsigned char { kStarting, kStartDone, kRepeat, kComplete };
        enum class Outcome : unsigned char { kNone, kValue, kError, kStopped };

        struct Inner {
            using receiver_concept = exec::receiver_tag;
            OpState *self_;
            StopToken token_;

            ForwardStopEnv<Rcvr> get_env() const noexcept { return ForwardStopEnv<Rcvr>{token_}; }

            void set_value(std::optional<T> value) noexcept {
                OpState *self = self_;
                if (!value) {
                    self->result_.reset();
                    self->outcome_ = Outcome::kValue;
                    self->on_inner_done(Phase::kComplete);
                    return;
                }
                std::optional<std::optional<U>> next_out;
                try {
                    next_out = self->step_(std::move(*value));
                } catch (...) {
                    self->error_ = std::current_exception();
                    self->outcome_ = Outcome::kError;
                    self->on_inner_done(Phase::kComplete);
                    return;
                }
                if (next_out) {
                    self->result_ = std::move(*next_out);
                    self->outcome_ = Outcome::kValue;
                    self->on_inner_done(Phase::kComplete);
                } else {
                    self->on_inner_done(Phase::kRepeat);
                }
            }

            void set_error(std::exception_ptr error) noexcept {
                OpState *self = self_;
                self->error_ = std::move(error);
                self->outcome_ = Outcome::kError;
                self->on_inner_done(Phase::kComplete);
            }

            void set_stopped() noexcept {
                OpState *self = self_;
                self->outcome_ = Outcome::kStopped;
                self->on_inner_done(Phase::kComplete);
            }
        };

        Stream *stream_;
        Step step_;
        Rcvr receiver_;
        OpSlot<exec::connect_result_t<UpSender, Inner>> inner_op_;
        std::atomic<Phase> phase_{Phase::kStartDone};
        Outcome outcome_{Outcome::kNone};
        std::optional<U> result_;
        std::exception_ptr error_;

        OpState(Stream *stream, Step step, Rcvr receiver)
            : stream_(stream), step_(std::move(step)), receiver_(std::move(receiver)) {}

        OpState(const OpState &) = delete;
        OpState &operator=(const OpState &) = delete;
        OpState(OpState &&) = delete;
        OpState &operator=(OpState &&) = delete;

        void deliver() noexcept {
            Outcome out = outcome_;
            outcome_ = Outcome::kNone;
            switch (out) {
            case Outcome::kValue: {
                std::optional<U> val = std::move(result_);
                result_.reset();
                exec::set_value(std::move(receiver_), std::move(val));
                return;
            }
            case Outcome::kError: {
                std::exception_ptr err = std::move(error_);
                error_ = nullptr;
                exec::set_error(std::move(receiver_), std::move(err));
                return;
            }
            case Outcome::kStopped:
                exec::set_stopped(std::move(receiver_));
                return;
            case Outcome::kNone:
                return;
            }
        }

        void on_inner_done(Phase target) noexcept {
            Phase expected = Phase::kStarting;
            if (phase_.compare_exchange_strong(expected, target, std::memory_order_acq_rel,
                                               std::memory_order_acquire)) {
                return;
            }
            // pull() has exited start() and will not touch `this` again.
            inner_op_.reset();
            if (target == Phase::kRepeat) {
                pull();
            } else {
                deliver();
            }
        }

        void pull() noexcept {
            auto token = exec::get_stop_token(exec::get_env(receiver_));
            for (;;) {
                if (token.stop_requested()) {
                    exec::set_stopped(std::move(receiver_));
                    return;
                }
                try {
                    inner_op_.emplace(next(*stream_), Inner{this, token});
                } catch (...) {
                    inner_op_.reset();
                    exec::set_error(std::move(receiver_), std::current_exception());
                    return;
                }
                phase_.store(Phase::kStarting, std::memory_order_relaxed);
                exec::start(*inner_op_);
                Phase prev = phase_.exchange(Phase::kStartDone, std::memory_order_acq_rel);
                if (prev == Phase::kStarting) {
                    return;
                }
                inner_op_.reset();
                if (prev == Phase::kRepeat) {
                    continue;
                }
                deliver();
                return;
            }
        }

        void start() & noexcept { pull(); }
    };

    template <exec::receiver Rcvr> OpState<Rcvr> connect(Rcvr receiver) && {
        return OpState<Rcvr>(stream_, std::move(step_), std::move(receiver));
    }
};

} // namespace detail

// ---------------------------------------------------------------------------
// Factories (lazy, stop-token-aware sources)
// ---------------------------------------------------------------------------

template <channel_value T> class EmptyStream {
  public:
    using value_type = T;

    struct NextSender {
        using sender_concept = exec::sender_tag;
        using completion_signatures =
            exec::completion_signatures<exec::set_value_t(std::optional<T>),
                                        exec::set_stopped_t()>;

        auto get_env() const noexcept { return exec::env<>{}; }

        template <exec::receiver Rcvr> struct OpState {
            using operation_state_concept = exec::operation_state_tag;
            Rcvr receiver_;

            explicit OpState(Rcvr receiver) : receiver_(std::move(receiver)) {}
            OpState(const OpState &) = delete;
            OpState &operator=(const OpState &) = delete;
            OpState(OpState &&) = delete;
            OpState &operator=(OpState &&) = delete;

            void start() & noexcept {
                if (exec::get_stop_token(exec::get_env(receiver_)).stop_requested()) {
                    exec::set_stopped(std::move(receiver_));
                    return;
                }
                exec::set_value(std::move(receiver_), std::optional<T>());
            }
        };

        template <exec::receiver Rcvr> OpState<Rcvr> connect(Rcvr receiver) && {
            return OpState<Rcvr>(std::move(receiver));
        }
    };

    NextSender next() { return NextSender{}; }
};

template <channel_value T> EmptyStream<T> empty() { return {}; }

template <channel_value T> class OnceStream {
  public:
    using value_type = T;

    explicit OnceStream(T value) : payload_(std::move(value)) {}

    struct NextSender {
        using sender_concept = exec::sender_tag;
        using completion_signatures =
            exec::completion_signatures<exec::set_value_t(std::optional<T>),
                                        exec::set_stopped_t()>;

        OnceStream *self_;

        auto get_env() const noexcept { return exec::env<>{}; }

        template <exec::receiver Rcvr> struct OpState {
            using operation_state_concept = exec::operation_state_tag;
            OnceStream *self_;
            Rcvr receiver_;

            OpState(OnceStream *self, Rcvr receiver)
                : self_(self), receiver_(std::move(receiver)) {}
            OpState(const OpState &) = delete;
            OpState &operator=(const OpState &) = delete;
            OpState(OpState &&) = delete;
            OpState &operator=(OpState &&) = delete;

            void start() & noexcept {
                if (exec::get_stop_token(exec::get_env(receiver_)).stop_requested()) {
                    exec::set_stopped(std::move(receiver_));
                    return;
                }
                std::optional<T> out = std::move(self_->payload_);
                self_->payload_.reset();
                exec::set_value(std::move(receiver_), std::move(out));
            }
        };

        template <exec::receiver Rcvr> OpState<Rcvr> connect(Rcvr receiver) && {
            return OpState<Rcvr>(self_, std::move(receiver));
        }
    };

    NextSender next() { return NextSender{this}; }

  private:
    std::optional<T> payload_;
};

template <channel_value T> OnceStream<T> once(T value) { return OnceStream<T>(std::move(value)); }

template <channel_value T> class FromVectorStream {
  public:
    using value_type = T;

    explicit FromVectorStream(std::vector<T> values) : items_(std::move(values)) {}

    struct NextSender {
        using sender_concept = exec::sender_tag;
        using completion_signatures =
            exec::completion_signatures<exec::set_value_t(std::optional<T>),
                                        exec::set_stopped_t()>;

        FromVectorStream *self_;

        auto get_env() const noexcept { return exec::env<>{}; }

        template <exec::receiver Rcvr> struct OpState {
            using operation_state_concept = exec::operation_state_tag;
            FromVectorStream *self_;
            Rcvr receiver_;

            OpState(FromVectorStream *self, Rcvr receiver)
                : self_(self), receiver_(std::move(receiver)) {}
            OpState(const OpState &) = delete;
            OpState &operator=(const OpState &) = delete;
            OpState(OpState &&) = delete;
            OpState &operator=(OpState &&) = delete;

            void start() & noexcept {
                if (exec::get_stop_token(exec::get_env(receiver_)).stop_requested()) {
                    exec::set_stopped(std::move(receiver_));
                    return;
                }
                std::optional<T> out;
                if (self_->index_ < self_->items_.size()) {
                    out.emplace(std::move(self_->items_[self_->index_++]));
                }
                exec::set_value(std::move(receiver_), std::move(out));
            }
        };

        template <exec::receiver Rcvr> OpState<Rcvr> connect(Rcvr receiver) && {
            return OpState<Rcvr>(self_, std::move(receiver));
        }
    };

    NextSender next() { return NextSender{this}; }

  private:
    std::vector<T> items_;
    std::size_t index_{0};
};

template <channel_value T> FromVectorStream<T> from_vector(std::vector<T> values) {
    return FromVectorStream<T>(std::move(values));
}

// Emits 0, 1, 2, ... on any timed scheduler providing `schedule_after(duration)`.
// Each pull completes on the scheduler; cancelling the pull cancels the sleep.
template <channel_value T, class Sched> class IntervalStream {
    static_assert(std::is_integral_v<T>, "interval requires an integral value type");

  public:
    using value_type = T;
    IntervalStream(Sched scheduler, std::chrono::milliseconds period)
        : scheduler_(std::move(scheduler)), period_(period), counter_(std::make_shared<T>(0)) {}
    auto next() {
        return scheduler_.schedule_after(period_) | exec::then([counter = counter_]() {
                   std::optional<T> out((*counter)++);
                   return out;
               });
    }

  private:
    Sched scheduler_;
    std::chrono::milliseconds period_;
    std::shared_ptr<T> counter_;
};

template <channel_value T, class Sched>
IntervalStream<T, std::decay_t<Sched>> interval_on(Sched &&scheduler,
                                                   std::chrono::milliseconds period) {
    return IntervalStream<T, std::decay_t<Sched>>(std::forward<Sched>(scheduler), period);
}

// ---------------------------------------------------------------------------
// map
// ---------------------------------------------------------------------------

template <async_stream Up, class F> class MapStream {
  public:
    using UpValue = stream_value_t<Up>;
    using value_type = std::decay_t<std::invoke_result_t<F, UpValue>>;

    MapStream(Up upstream, F func) : upstream_(std::move(upstream)), func_(std::move(func)) {}

    auto next() {
        struct Step {
            F *func_;
            bool should_pull() const noexcept { return true; }
            std::optional<value_type> on_item(UpValue &&item) {
                return std::optional<value_type>(std::invoke(*func_, std::move(item)));
            }
            void on_end() const noexcept {}
        };
        return detail::TransformSender<Up, UpValue, value_type, Step>{&upstream_, Step{&func_}};
    }

  private:
    Up upstream_;
    F func_;
};

template <class F> struct MapAdaptor {
    using stream_adaptor_tag = void;
    F func_;
    template <async_stream S> auto operator()(S &&stream) && {
        return MapStream<std::remove_cvref_t<S>, F>(std::forward<S>(stream), std::move(func_));
    }
    template <async_stream S>
        requires std::copy_constructible<F>
    auto operator()(S &&stream) const & {
        return MapStream<std::remove_cvref_t<S>, F>(std::forward<S>(stream), func_);
    }
};

struct AsyncMapFn {
    template <class F> auto operator()(F &&func) const {
        return MapAdaptor<std::decay_t<F>>{std::forward<F>(func)};
    }
    template <async_stream S, class F> auto operator()(S &&stream, F &&func) const {
        return MapStream<std::remove_cvref_t<S>, std::decay_t<F>>(std::forward<S>(stream),
                                                                  std::forward<F>(func));
    }
};

inline constexpr AsyncMapFn async_map{};

// ---------------------------------------------------------------------------
// filter
// ---------------------------------------------------------------------------

template <async_stream Up, class F> class FilterStream {
  public:
    using value_type = stream_value_t<Up>;

    FilterStream(Up upstream, F func) : upstream_(std::move(upstream)), func_(std::move(func)) {}

    auto next() {
        struct Step {
            F *func_;
            std::optional<std::optional<value_type>> operator()(value_type &&item) {
                if (std::invoke(*func_, item)) {
                    return std::optional<std::optional<value_type>>(
                        std::optional<value_type>(std::move(item)));
                }
                return std::nullopt;
            }
        };
        return detail::RepeatSender<Up, value_type, value_type, Step>{&upstream_, Step{&func_}};
    }

  private:
    Up upstream_;
    F func_;
};

template <class F> struct FilterAdaptor {
    using stream_adaptor_tag = void;
    F func_;
    template <async_stream S> auto operator()(S &&stream) && {
        return FilterStream<std::remove_cvref_t<S>, F>(std::forward<S>(stream), std::move(func_));
    }
    template <async_stream S>
        requires std::copy_constructible<F>
    auto operator()(S &&stream) const & {
        return FilterStream<std::remove_cvref_t<S>, F>(std::forward<S>(stream), func_);
    }
};

struct AsyncFilterFn {
    template <class F> auto operator()(F &&func) const {
        return FilterAdaptor<std::decay_t<F>>{std::forward<F>(func)};
    }
    template <async_stream S, class F> auto operator()(S &&stream, F &&func) const {
        return FilterStream<std::remove_cvref_t<S>, std::decay_t<F>>(std::forward<S>(stream),
                                                                     std::forward<F>(func));
    }
};

inline constexpr AsyncFilterFn async_filter{};

// ---------------------------------------------------------------------------
// take
// ---------------------------------------------------------------------------

template <async_stream Up> class TakeStream {
  public:
    using value_type = stream_value_t<Up>;

    TakeStream(Up upstream, std::size_t n) : upstream_(std::move(upstream)), remaining_(n) {}

    auto next() {
        struct Step {
            std::size_t *remaining_;
            bool should_pull() const noexcept { return *remaining_ > 0; }
            std::optional<value_type> on_item(value_type &&item) noexcept(
                std::is_nothrow_move_constructible_v<value_type>) {
                --(*remaining_);
                return std::optional<value_type>(std::move(item));
            }
            void on_end() const noexcept { *remaining_ = 0; }
        };
        return detail::TransformSender<Up, value_type, value_type, Step>{&upstream_,
                                                                         Step{&remaining_}};
    }

  private:
    Up upstream_;
    std::size_t remaining_;
};

struct TakeAdaptor {
    using stream_adaptor_tag = void;
    std::size_t count_;
    template <async_stream S> auto operator()(S &&stream) const {
        return TakeStream<std::remove_cvref_t<S>>(std::forward<S>(stream), count_);
    }
};

struct AsyncTakeFn {
    auto operator()(std::size_t n) const { return TakeAdaptor{n}; }
    template <async_stream S> auto operator()(S &&stream, std::size_t n) const {
        return TakeStream<std::remove_cvref_t<S>>(std::forward<S>(stream), n);
    }
};

inline constexpr AsyncTakeFn async_take{};

// ---------------------------------------------------------------------------
// take_while
// ---------------------------------------------------------------------------

template <async_stream Up, class F> class TakeWhileStream {
  public:
    using value_type = stream_value_t<Up>;

    TakeWhileStream(Up upstream, F func) : upstream_(std::move(upstream)), func_(std::move(func)) {}

    auto next() {
        struct Step {
            F *func_;
            bool *done_;
            bool should_pull() const noexcept { return !(*done_); }
            std::optional<value_type> on_item(value_type &&item) {
                if (*done_) {
                    return std::nullopt;
                }
                if (!std::invoke(*func_, item)) {
                    *done_ = true;
                    return std::nullopt;
                }
                return std::optional<value_type>(std::move(item));
            }
            void on_end() const noexcept { *done_ = true; }
        };
        return detail::TransformSender<Up, value_type, value_type, Step>{&upstream_,
                                                                         Step{&func_, &done_}};
    }

  private:
    Up upstream_;
    F func_;
    bool done_{false};
};

template <class F> struct TakeWhileAdaptor {
    using stream_adaptor_tag = void;
    F func_;
    template <async_stream S> auto operator()(S &&stream) && {
        return TakeWhileStream<std::remove_cvref_t<S>, F>(std::forward<S>(stream),
                                                          std::move(func_));
    }
    template <async_stream S>
        requires std::copy_constructible<F>
    auto operator()(S &&stream) const & {
        return TakeWhileStream<std::remove_cvref_t<S>, F>(std::forward<S>(stream), func_);
    }
};

struct AsyncTakeWhileFn {
    template <class F> auto operator()(F &&func) const {
        return TakeWhileAdaptor<std::decay_t<F>>{std::forward<F>(func)};
    }
    template <async_stream S, class F> auto operator()(S &&stream, F &&func) const {
        return TakeWhileStream<std::remove_cvref_t<S>, std::decay_t<F>>(std::forward<S>(stream),
                                                                        std::forward<F>(func));
    }
};

inline constexpr AsyncTakeWhileFn async_take_while{};

// ---------------------------------------------------------------------------
// skip
// ---------------------------------------------------------------------------

template <async_stream Up> class SkipStream {
  public:
    using value_type = stream_value_t<Up>;

    SkipStream(Up upstream, std::size_t n) : upstream_(std::move(upstream)), remaining_(n) {}

    auto next() {
        struct Step {
            std::size_t *remaining_;
            std::optional<std::optional<value_type>> operator()(value_type &&item) {
                if (*remaining_ > 0) {
                    --(*remaining_);
                    return std::nullopt;
                }
                return std::optional<std::optional<value_type>>(
                    std::optional<value_type>(std::move(item)));
            }
        };
        return detail::RepeatSender<Up, value_type, value_type, Step>{&upstream_, {&remaining_}};
    }

  private:
    Up upstream_;
    std::size_t remaining_;
};

struct SkipAdaptor {
    using stream_adaptor_tag = void;
    std::size_t count_;
    template <async_stream S> auto operator()(S &&stream) const {
        return SkipStream<std::remove_cvref_t<S>>(std::forward<S>(stream), count_);
    }
};

struct AsyncSkipFn {
    auto operator()(std::size_t n) const { return SkipAdaptor{n}; }
    template <async_stream S> auto operator()(S &&stream, std::size_t n) const {
        return SkipStream<std::remove_cvref_t<S>>(std::forward<S>(stream), n);
    }
};

inline constexpr AsyncSkipFn async_skip{};

// ---------------------------------------------------------------------------
// skip_while
// ---------------------------------------------------------------------------

template <async_stream Up, class F> class SkipWhileStream {
  public:
    using value_type = stream_value_t<Up>;

    SkipWhileStream(Up upstream, F func) : upstream_(std::move(upstream)), func_(std::move(func)) {}

    auto next() {
        struct Step {
            F *func_;
            bool *skipping_;
            std::optional<std::optional<value_type>> operator()(value_type &&item) {
                if (*skipping_) {
                    if (std::invoke(*func_, item)) {
                        return std::nullopt;
                    }
                    *skipping_ = false;
                }
                return std::optional<std::optional<value_type>>(
                    std::optional<value_type>(std::move(item)));
            }
        };
        return detail::RepeatSender<Up, value_type, value_type, Step>{&upstream_,
                                                                      {&func_, &skipping_}};
    }

  private:
    Up upstream_;
    F func_;
    bool skipping_{true};
};

template <class F> struct SkipWhileAdaptor {
    using stream_adaptor_tag = void;
    F func_;
    template <async_stream S> auto operator()(S &&stream) && {
        return SkipWhileStream<std::remove_cvref_t<S>, F>(std::forward<S>(stream),
                                                          std::move(func_));
    }
    template <async_stream S>
        requires std::copy_constructible<F>
    auto operator()(S &&stream) const & {
        return SkipWhileStream<std::remove_cvref_t<S>, F>(std::forward<S>(stream), func_);
    }
};

struct AsyncSkipWhileFn {
    template <class F> auto operator()(F &&func) const {
        return SkipWhileAdaptor<std::decay_t<F>>{std::forward<F>(func)};
    }
    template <async_stream S, class F> auto operator()(S &&stream, F &&func) const {
        return SkipWhileStream<std::remove_cvref_t<S>, std::decay_t<F>>(std::forward<S>(stream),
                                                                        std::forward<F>(func));
    }
};

inline constexpr AsyncSkipWhileFn async_skip_while{};

// ---------------------------------------------------------------------------
// scan
// ---------------------------------------------------------------------------

template <async_stream Up, class Acc, class F> class ScanStream {
  public:
    using value_type = Acc;

    ScanStream(Up upstream, Acc init, F func)
        : upstream_(std::move(upstream)), acc_(std::move(init)), func_(std::move(func)) {}

    auto next() {
        using UpValue = stream_value_t<Up>;
        struct Step {
            Acc *acc_;
            F *func_;
            bool should_pull() const noexcept { return true; }
            std::optional<Acc> on_item(UpValue &&item) {
                *acc_ = std::invoke(*func_, std::move(*acc_), std::move(item));
                return std::optional<Acc>(*acc_);
            }
            void on_end() const noexcept {}
        };
        return detail::TransformSender<Up, UpValue, Acc, Step>{&upstream_, {&acc_, &func_}};
    }

  private:
    Up upstream_;
    Acc acc_;
    F func_;
};

template <class Acc, class F> struct ScanAdaptor {
    using stream_adaptor_tag = void;
    Acc init_;
    F func_;
    template <async_stream S> auto operator()(S &&stream) && {
        return ScanStream<std::remove_cvref_t<S>, Acc, F>(std::forward<S>(stream), std::move(init_),
                                                          std::move(func_));
    }
    template <async_stream S>
        requires std::copy_constructible<Acc> && std::copy_constructible<F>
    auto operator()(S &&stream) const & {
        return ScanStream<std::remove_cvref_t<S>, Acc, F>(std::forward<S>(stream), init_, func_);
    }
};

struct AsyncScanFn {
    template <class Acc, class F> auto operator()(Acc init, F &&func) const {
        return ScanAdaptor<Acc, std::decay_t<F>>{std::move(init), std::forward<F>(func)};
    }
    template <async_stream S, class Acc, class F>
    auto operator()(S &&stream, Acc init, F &&func) const {
        return ScanStream<std::remove_cvref_t<S>, Acc, std::decay_t<F>>(
            std::forward<S>(stream), std::move(init), std::forward<F>(func));
    }
};

inline constexpr AsyncScanFn async_scan{};

// ---------------------------------------------------------------------------
// flat_map
// ---------------------------------------------------------------------------

template <async_stream Up, class F> class FlatMapStream {
  public:
    using UpValue = stream_value_t<Up>;
    using InnerStream = std::invoke_result_t<F, UpValue>;
    using value_type = stream_value_t<InnerStream>;

    static_assert(async_stream<InnerStream>, "flat_map function must return an async_stream");

    FlatMapStream(Up upstream, F func) : upstream_(std::move(upstream)), func_(std::move(func)) {}

    auto next() { return FlatSender{this}; }

  private:
    struct FlatSender {
        using sender_concept = exec::sender_tag;
        using completion_signatures =
            exec::completion_signatures<exec::set_value_t(std::optional<value_type>),
                                        exec::set_error_t(std::exception_ptr),
                                        exec::set_stopped_t()>;

        FlatMapStream *self_;

        auto get_env() const noexcept { return exec::env<>{}; }

        template <exec::receiver Rcvr> struct OpState {
            using operation_state_concept = exec::operation_state_tag;
            using OuterSender = decltype(exec_conduit::next(std::declval<Up &>()));
            using InnerNextSender = decltype(exec_conduit::next(std::declval<InnerStream &>()));
            using StopToken = exec::stop_token_of_t<exec::env_of_t<Rcvr>>;

            enum class Phase : unsigned char { kStarting, kStartDone, kNextOuter, kNextInner, kComplete };
            enum class Outcome : unsigned char { kNone, kValue, kError, kStopped };

            struct OuterInner {
                using receiver_concept = exec::receiver_tag;
                OpState *self_;
                StopToken token_;
                detail::ForwardStopEnv<Rcvr> get_env() const noexcept {
                    return detail::ForwardStopEnv<Rcvr>{token_};
                }
                void set_value(std::optional<UpValue> value) noexcept {
                    OpState *self = self_;
                    self->on_outer(std::move(value));
                }
                void set_error(std::exception_ptr error) noexcept {
                    OpState *self = self_;
                    self->error_ = std::move(error);
                    self->outcome_ = Outcome::kError;
                    self->on_step_done(Phase::kComplete);
                }
                void set_stopped() noexcept {
                    OpState *self = self_;
                    self->outcome_ = Outcome::kStopped;
                    self->on_step_done(Phase::kComplete);
                }
            };

            struct InnerInner {
                using receiver_concept = exec::receiver_tag;
                OpState *self_;
                StopToken token_;
                detail::ForwardStopEnv<Rcvr> get_env() const noexcept {
                    return detail::ForwardStopEnv<Rcvr>{token_};
                }
                void set_value(std::optional<value_type> value) noexcept {
                    OpState *self = self_;
                    self->on_inner(std::move(value));
                }
                void set_error(std::exception_ptr error) noexcept {
                    OpState *self = self_;
                    self->error_ = std::move(error);
                    self->outcome_ = Outcome::kError;
                    self->on_step_done(Phase::kComplete);
                }
                void set_stopped() noexcept {
                    OpState *self = self_;
                    self->outcome_ = Outcome::kStopped;
                    self->on_step_done(Phase::kComplete);
                }
            };

            FlatMapStream *self_;
            Rcvr receiver_;
            detail::OpSlot<exec::connect_result_t<OuterSender, OuterInner>> outer_op_;
            detail::OpSlot<exec::connect_result_t<InnerNextSender, InnerInner>> inner_op_;
            std::atomic<Phase> phase_{Phase::kStartDone};
            Outcome outcome_{Outcome::kNone};
            std::optional<value_type> result_;
            std::exception_ptr error_;

            OpState(FlatMapStream *self, Rcvr receiver)
                : self_(self), receiver_(std::move(receiver)) {}

            OpState(const OpState &) = delete;
            OpState &operator=(const OpState &) = delete;
            OpState(OpState &&) = delete;
            OpState &operator=(OpState &&) = delete;

            void deliver() noexcept {
                Outcome out = outcome_;
                outcome_ = Outcome::kNone;
                switch (out) {
                case Outcome::kValue: {
                    std::optional<value_type> val = std::move(result_);
                    result_.reset();
                    exec::set_value(std::move(receiver_), std::move(val));
                    return;
                }
                case Outcome::kError: {
                    std::exception_ptr err = std::move(error_);
                    error_ = nullptr;
                    exec::set_error(std::move(receiver_), std::move(err));
                    return;
                }
                case Outcome::kStopped:
                    exec::set_stopped(std::move(receiver_));
                    return;
                case Outcome::kNone:
                    return;
                }
            }

            void on_step_done(Phase target) noexcept {
                Phase expected = Phase::kStarting;
                if (phase_.compare_exchange_strong(expected, target, std::memory_order_acq_rel,
                                                   std::memory_order_acquire)) {
                    return;
                }
                outer_op_.reset();
                inner_op_.reset();
                if (target == Phase::kComplete) {
                    deliver();
                } else {
                    run(target);
                }
            }

            void on_outer(std::optional<UpValue> value) noexcept {
                if (!value) {
                    self_->current_.reset();
                    result_.reset();
                    outcome_ = Outcome::kValue;
                    on_step_done(Phase::kComplete);
                    return;
                }
                try {
                    self_->current_.emplace(std::invoke(self_->func_, std::move(*value)));
                } catch (...) {
                    self_->current_.reset();
                    error_ = std::current_exception();
                    outcome_ = Outcome::kError;
                    on_step_done(Phase::kComplete);
                    return;
                }
                on_step_done(Phase::kNextInner);
            }

            void on_inner(std::optional<value_type> value) noexcept {
                if (value) {
                    result_ = std::move(value);
                    outcome_ = Outcome::kValue;
                    on_step_done(Phase::kComplete);
                } else {
                    self_->current_.reset();
                    on_step_done(Phase::kNextOuter);
                }
            }

            void run(Phase step) noexcept {
                auto token = exec::get_stop_token(exec::get_env(receiver_));
                for (;;) {
                    if (token.stop_requested()) {
                        exec::set_stopped(std::move(receiver_));
                        return;
                    }
                    try {
                        if (step == Phase::kNextOuter) {
                            outer_op_.emplace(exec_conduit::next(self_->upstream_),
                                              OuterInner{this, token});
                        } else {
                            inner_op_.emplace(exec_conduit::next(*self_->current_),
                                              InnerInner{this, token});
                        }
                    } catch (...) {
                        outer_op_.reset();
                        inner_op_.reset();
                        exec::set_error(std::move(receiver_), std::current_exception());
                        return;
                    }
                    phase_.store(Phase::kStarting, std::memory_order_relaxed);
                    if (step == Phase::kNextOuter) {
                        exec::start(*outer_op_);
                    } else {
                        exec::start(*inner_op_);
                    }
                    Phase prev = phase_.exchange(Phase::kStartDone, std::memory_order_acq_rel);
                    if (prev == Phase::kStarting) {
                        return;
                    }
                    outer_op_.reset();
                    inner_op_.reset();
                    if (prev == Phase::kComplete) {
                        deliver();
                        return;
                    }
                    step = prev;
                }
            }

            void start() & noexcept {
                run(self_->current_ ? Phase::kNextInner : Phase::kNextOuter);
            }
        };

        template <exec::receiver Rcvr> OpState<Rcvr> connect(Rcvr receiver) && {
            return OpState<Rcvr>(self_, std::move(receiver));
        }
    };

    Up upstream_;
    F func_;
    std::optional<InnerStream> current_;
};

template <class F> struct FlatMapAdaptor {
    using stream_adaptor_tag = void;
    F func_;
    template <async_stream S> auto operator()(S &&stream) && {
        return FlatMapStream<std::remove_cvref_t<S>, F>(std::forward<S>(stream), std::move(func_));
    }
    template <async_stream S>
        requires std::copy_constructible<F>
    auto operator()(S &&stream) const & {
        return FlatMapStream<std::remove_cvref_t<S>, F>(std::forward<S>(stream), func_);
    }
};

struct AsyncFlatMapFn {
    template <class F> auto operator()(F &&func) const {
        return FlatMapAdaptor<std::decay_t<F>>{std::forward<F>(func)};
    }
    template <async_stream S, class F> auto operator()(S &&stream, F &&func) const {
        return FlatMapStream<std::remove_cvref_t<S>, std::decay_t<F>>(std::forward<S>(stream),
                                                                      std::forward<F>(func));
    }
};

inline constexpr AsyncFlatMapFn async_flat_map{};

// ---------------------------------------------------------------------------
// zip
// ---------------------------------------------------------------------------

template <async_stream A, async_stream B> class ZipStream {
  public:
    using AValue = stream_value_t<A>;
    using BValue = stream_value_t<B>;
    using value_type = std::pair<AValue, BValue>;

    ZipStream(A lhs, B rhs) : first_(std::move(lhs)), second_(std::move(rhs)) {}

    auto next() { return ZipSender{this}; }

  private:
    struct ZipSender {
        using sender_concept = exec::sender_tag;
        using completion_signatures =
            exec::completion_signatures<exec::set_value_t(std::optional<value_type>),
                                        exec::set_error_t(std::exception_ptr),
                                        exec::set_stopped_t()>;

        ZipStream *self_;

        auto get_env() const noexcept { return exec::env<>{}; }

        template <exec::receiver Rcvr> struct OpState {
            using operation_state_concept = exec::operation_state_tag;
            using FirstSender = decltype(exec_conduit::next(std::declval<A &>()));
            using SecondSender = decltype(exec_conduit::next(std::declval<B &>()));
            using StopToken = exec::stop_token_of_t<exec::env_of_t<Rcvr>>;

            enum class Phase : unsigned char { kStarting, kStartDone, kStartSecond, kComplete };
            enum class Outcome : unsigned char { kNone, kValue, kError, kStopped };

            struct FirstInner {
                using receiver_concept = exec::receiver_tag;
                OpState *self_;
                StopToken token_;
                detail::ForwardStopEnv<Rcvr> get_env() const noexcept {
                    return detail::ForwardStopEnv<Rcvr>{token_};
                }
                void set_value(std::optional<AValue> value) noexcept {
                    OpState *self = self_;
                    if (!value) {
                        self->self_->done_ = true;
                        self->result_.reset();
                        self->outcome_ = Outcome::kValue;
                        self->on_stage_done(Phase::kComplete);
                        return;
                    }
                    self->held_.emplace(std::move(*value));
                    self->on_stage_done(Phase::kStartSecond);
                }
                void set_error(std::exception_ptr error) noexcept {
                    OpState *self = self_;
                    self->error_ = std::move(error);
                    self->outcome_ = Outcome::kError;
                    self->on_stage_done(Phase::kComplete);
                }
                void set_stopped() noexcept {
                    OpState *self = self_;
                    self->outcome_ = Outcome::kStopped;
                    self->on_stage_done(Phase::kComplete);
                }
            };

            struct SecondInner {
                using receiver_concept = exec::receiver_tag;
                OpState *self_;
                StopToken token_;
                detail::ForwardStopEnv<Rcvr> get_env() const noexcept {
                    return detail::ForwardStopEnv<Rcvr>{token_};
                }
                void set_value(std::optional<BValue> value) noexcept {
                    OpState *self = self_;
                    if (!value) {
                        self->self_->done_ = true;
                        self->held_.reset();
                        self->result_.reset();
                        self->outcome_ = Outcome::kValue;
                        self->on_stage_done(Phase::kComplete);
                        return;
                    }
                    self->result_.emplace(std::move(*self->held_), std::move(*value));
                    self->held_.reset();
                    self->outcome_ = Outcome::kValue;
                    self->on_stage_done(Phase::kComplete);
                }
                void set_error(std::exception_ptr error) noexcept {
                    OpState *self = self_;
                    self->held_.reset();
                    self->error_ = std::move(error);
                    self->outcome_ = Outcome::kError;
                    self->on_stage_done(Phase::kComplete);
                }
                void set_stopped() noexcept {
                    OpState *self = self_;
                    self->held_.reset();
                    self->outcome_ = Outcome::kStopped;
                    self->on_stage_done(Phase::kComplete);
                }
            };

            ZipStream *self_;
            Rcvr receiver_;
            std::optional<AValue> held_;
            detail::OpSlot<exec::connect_result_t<FirstSender, FirstInner>> first_op_;
            detail::OpSlot<exec::connect_result_t<SecondSender, SecondInner>> second_op_;
            std::atomic<Phase> phase_{Phase::kStartDone};
            Outcome outcome_{Outcome::kNone};
            std::optional<value_type> result_;
            std::exception_ptr error_;

            OpState(ZipStream *self, Rcvr receiver)
                : self_(self), receiver_(std::move(receiver)) {}

            OpState(const OpState &) = delete;
            OpState &operator=(const OpState &) = delete;
            OpState(OpState &&) = delete;
            OpState &operator=(OpState &&) = delete;

            void deliver() noexcept {
                Outcome out = outcome_;
                outcome_ = Outcome::kNone;
                switch (out) {
                case Outcome::kValue: {
                    std::optional<value_type> val = std::move(result_);
                    result_.reset();
                    exec::set_value(std::move(receiver_), std::move(val));
                    return;
                }
                case Outcome::kError: {
                    std::exception_ptr err = std::move(error_);
                    error_ = nullptr;
                    exec::set_error(std::move(receiver_), std::move(err));
                    return;
                }
                case Outcome::kStopped:
                    exec::set_stopped(std::move(receiver_));
                    return;
                case Outcome::kNone:
                    return;
                }
            }

            void on_stage_done(Phase target) noexcept {
                Phase expected = Phase::kStarting;
                if (phase_.compare_exchange_strong(expected, target, std::memory_order_acq_rel,
                                                   std::memory_order_acquire)) {
                    return;
                }
                first_op_.reset();
                second_op_.reset();
                if (target == Phase::kStartSecond) {
                    run(true);
                } else {
                    deliver();
                }
            }

            void run(bool second_stage) noexcept {
                auto token = exec::get_stop_token(exec::get_env(receiver_));
                for (;;) {
                    if (token.stop_requested()) {
                        held_.reset();
                        exec::set_stopped(std::move(receiver_));
                        return;
                    }
                    try {
                        if (!second_stage) {
                            first_op_.emplace(exec_conduit::next(self_->first_),
                                              FirstInner{this, token});
                        } else {
                            second_op_.emplace(exec_conduit::next(self_->second_),
                                               SecondInner{this, token});
                        }
                    } catch (...) {
                        first_op_.reset();
                        second_op_.reset();
                        held_.reset();
                        exec::set_error(std::move(receiver_), std::current_exception());
                        return;
                    }
                    phase_.store(Phase::kStarting, std::memory_order_relaxed);
                    if (!second_stage) {
                        exec::start(*first_op_);
                    } else {
                        exec::start(*second_op_);
                    }
                    Phase prev = phase_.exchange(Phase::kStartDone, std::memory_order_acq_rel);
                    if (prev == Phase::kStarting) {
                        return;
                    }
                    first_op_.reset();
                    second_op_.reset();
                    if (prev == Phase::kStartSecond) {
                        second_stage = true;
                        continue;
                    }
                    deliver();
                    return;
                }
            }

            void start() & noexcept {
                if (exec::get_stop_token(exec::get_env(receiver_)).stop_requested()) {
                    exec::set_stopped(std::move(receiver_));
                    return;
                }
                if (self_->done_) {
                    exec::set_value(std::move(receiver_), std::optional<value_type>());
                    return;
                }
                run(false);
            }
        };

        template <exec::receiver Rcvr> OpState<Rcvr> connect(Rcvr receiver) && {
            return OpState<Rcvr>(self_, std::move(receiver));
        }
    };

    A first_;
    B second_;
    bool done_{false};
};

struct AsyncZipFn {
    template <async_stream A, async_stream B> auto operator()(A &&lhs, B &&rhs) const {
        return ZipStream<std::remove_cvref_t<A>, std::remove_cvref_t<B>>(std::forward<A>(lhs),
                                                                         std::forward<B>(rhs));
    }
};

inline constexpr AsyncZipFn async_zip{};

// ---------------------------------------------------------------------------
// merge (sequential round-robin)
// ---------------------------------------------------------------------------

template <async_stream A, async_stream B>
    requires std::same_as<stream_value_t<A>, stream_value_t<B>>
class MergeStream {
  public:
    using value_type = stream_value_t<A>;

    MergeStream(A lhs, B rhs) : first_(std::move(lhs)), second_(std::move(rhs)) {}

    auto next() { return MergeSender{this}; }

  private:
    struct MergeSender {
        using sender_concept = exec::sender_tag;
        using completion_signatures =
            exec::completion_signatures<exec::set_value_t(std::optional<value_type>),
                                        exec::set_error_t(std::exception_ptr),
                                        exec::set_stopped_t()>;

        MergeStream *self_;

        auto get_env() const noexcept { return exec::env<>{}; }

        template <exec::receiver Rcvr> struct OpState {
            using operation_state_concept = exec::operation_state_tag;
            using FirstSender = decltype(exec_conduit::next(std::declval<A &>()));
            using SecondSender = decltype(exec_conduit::next(std::declval<B &>()));
            using StopToken = exec::stop_token_of_t<exec::env_of_t<Rcvr>>;

            enum class Phase : unsigned char { kStarting, kStartDone, kFallback, kComplete };
            enum class Outcome : unsigned char { kNone, kValue, kError, kStopped };

            struct Inner {
                using receiver_concept = exec::receiver_tag;
                OpState *self_;
                StopToken token_;
                bool is_first_;
                bool allow_fallback_;

                detail::ForwardStopEnv<Rcvr> get_env() const noexcept {
                    return detail::ForwardStopEnv<Rcvr>{token_};
                }
                void set_value(std::optional<value_type> value) noexcept {
                    OpState *self = self_;
                    bool is_first = is_first_;
                    bool allow_fallback = allow_fallback_;
                    if (value) {
                        self->result_ = std::move(value);
                        self->outcome_ = Outcome::kValue;
                        self->on_stage_done(Phase::kComplete);
                        return;
                    }
                    if (is_first) {
                        self->self_->first_done_ = true;
                    } else {
                        self->self_->second_done_ = true;
                    }
                    if (allow_fallback &&
                        !(is_first ? self->self_->second_done_ : self->self_->first_done_)) {
                        self->next_is_first_ = !is_first;
                        self->on_stage_done(Phase::kFallback);
                        return;
                    }
                    self->result_.reset();
                    self->outcome_ = Outcome::kValue;
                    self->on_stage_done(Phase::kComplete);
                }
                void set_error(std::exception_ptr error) noexcept {
                    OpState *self = self_;
                    self->error_ = std::move(error);
                    self->outcome_ = Outcome::kError;
                    self->on_stage_done(Phase::kComplete);
                }
                void set_stopped() noexcept {
                    OpState *self = self_;
                    self->outcome_ = Outcome::kStopped;
                    self->on_stage_done(Phase::kComplete);
                }
            };

            MergeStream *self_;
            Rcvr receiver_;
            detail::OpSlot<exec::connect_result_t<FirstSender, Inner>> first_op_;
            detail::OpSlot<exec::connect_result_t<SecondSender, Inner>> second_op_;
            std::atomic<Phase> phase_{Phase::kStartDone};
            Outcome outcome_{Outcome::kNone};
            bool next_is_first_{true};
            std::optional<value_type> result_;
            std::exception_ptr error_;

            OpState(MergeStream *self, Rcvr receiver)
                : self_(self), receiver_(std::move(receiver)) {}

            OpState(const OpState &) = delete;
            OpState &operator=(const OpState &) = delete;
            OpState(OpState &&) = delete;
            OpState &operator=(OpState &&) = delete;

            void deliver() noexcept {
                Outcome out = outcome_;
                outcome_ = Outcome::kNone;
                switch (out) {
                case Outcome::kValue: {
                    std::optional<value_type> val = std::move(result_);
                    result_.reset();
                    exec::set_value(std::move(receiver_), std::move(val));
                    return;
                }
                case Outcome::kError: {
                    std::exception_ptr err = std::move(error_);
                    error_ = nullptr;
                    exec::set_error(std::move(receiver_), std::move(err));
                    return;
                }
                case Outcome::kStopped:
                    exec::set_stopped(std::move(receiver_));
                    return;
                case Outcome::kNone:
                    return;
                }
            }

            void on_stage_done(Phase target) noexcept {
                Phase expected = Phase::kStarting;
                if (phase_.compare_exchange_strong(expected, target, std::memory_order_acq_rel,
                                                   std::memory_order_acquire)) {
                    return;
                }
                first_op_.reset();
                second_op_.reset();
                if (target == Phase::kFallback) {
                    run(next_is_first_, false);
                } else {
                    deliver();
                }
            }

            void run(bool pull_first, bool allow_fallback) noexcept {
                auto token = exec::get_stop_token(exec::get_env(receiver_));
                for (;;) {
                    if (token.stop_requested()) {
                        exec::set_stopped(std::move(receiver_));
                        return;
                    }
                    try {
                        if (pull_first) {
                            first_op_.emplace(exec_conduit::next(self_->first_),
                                              Inner{this, token, true, allow_fallback});
                        } else {
                            second_op_.emplace(exec_conduit::next(self_->second_),
                                               Inner{this, token, false, allow_fallback});
                        }
                    } catch (...) {
                        first_op_.reset();
                        second_op_.reset();
                        exec::set_error(std::move(receiver_), std::current_exception());
                        return;
                    }
                    phase_.store(Phase::kStarting, std::memory_order_relaxed);
                    if (pull_first) {
                        exec::start(*first_op_);
                    } else {
                        exec::start(*second_op_);
                    }
                    Phase prev = phase_.exchange(Phase::kStartDone, std::memory_order_acq_rel);
                    if (prev == Phase::kStarting) {
                        return;
                    }
                    first_op_.reset();
                    second_op_.reset();
                    if (prev == Phase::kFallback) {
                        pull_first = next_is_first_;
                        allow_fallback = false;
                        continue;
                    }
                    deliver();
                    return;
                }
            }

            void start() & noexcept {
                if (exec::get_stop_token(exec::get_env(receiver_)).stop_requested()) {
                    exec::set_stopped(std::move(receiver_));
                    return;
                }
                if (self_->first_done_ && self_->second_done_) {
                    exec::set_value(std::move(receiver_), std::optional<value_type>());
                    return;
                }
                if (self_->first_done_) {
                    run(false, false);
                    return;
                }
                if (self_->second_done_) {
                    run(true, false);
                    return;
                }
                // Alternate starting side on each pull so neither hot stream starves the other.
                self_->pull_first_ = !self_->pull_first_;
                run(self_->pull_first_, true);
            }
        };

        template <exec::receiver Rcvr> OpState<Rcvr> connect(Rcvr receiver) && {
            return OpState<Rcvr>(self_, std::move(receiver));
        }
    };

    A first_;
    B second_;
    bool pull_first_{false};
    bool first_done_{false};
    bool second_done_{false};
};

struct MergeFn {
    template <async_stream A, async_stream B>
        requires std::same_as<stream_value_t<A>, stream_value_t<B>>
    auto operator()(A &&lhs, B &&rhs) const {
        return MergeStream<std::remove_cvref_t<A>, std::remove_cvref_t<B>>(std::forward<A>(lhs),
                                                                           std::forward<B>(rhs));
    }
};

inline constexpr MergeFn merge{};

// ---------------------------------------------------------------------------
// Persistent-slot concurrent multiplexer core (powers async_merge & StreamMap)
// ---------------------------------------------------------------------------
//
// Pure P2300 fan-in with zero coroutine tasks and zero async_scope dependency:
// - Each source owns a persistent Slot with at most 1 in-flight pull at a time
//   (natural backpressure; bounded memory <= N buffered items).
// - When one source completes, the remaining in-flight sources stay cleanly
//   parked instead of being destroyed in-flight (strictly P2300-compliant: an
//   operation state is NEVER destroyed before its completion signal runs).
// - Concurrent completions from other sources are buffered in their slot's
//   1-item ready slot so no item is ever lost.
// - Synchronously ready sources are polled in round-robin order with O(1)
//   stack depth; exhausted sources are marked kExhausted and never re-polled.
// - Destroying the multiplexer or removing an entry requests stop on the
//   slot's dedicated inplace_stop_source; the slot stays alive via shared_ptr
//   until its in-flight pull completes and cleans up its OpSlot safely.

namespace detail {

struct EmptyMuxKey {};

template <class Key, class SourceValue, class Output>
Output make_mux_output(const Key &key, SourceValue &&value) {
    if constexpr (std::same_as<Key, EmptyMuxKey>) {
        return std::move(value);
    } else {
        return Output(key, std::move(value));
    }
}

template <async_stream Source, class Key, channel_value Output> struct StreamMux {
    using SourceValue = stream_value_t<Source>;
    using UpSender = decltype(exec_conduit::next(std::declval<Source &>()));

    struct Waiter {
        enum class Stage : unsigned char { kInit, kQueued, kDone, kStopped, kGone };
        Stage stage{Stage::kInit};
        virtual void complete_value(std::optional<Output> value) noexcept = 0;
        virtual void complete_error(std::exception_ptr error) noexcept = 0;
    };

    struct Coordinator;

    struct Slot {
        enum class State : unsigned char {
            kIdle,
            kPulling,
            kReadyValue,
            kReadyError,
            kExhausted,
        };
        enum class CompletionKind : unsigned char {
            kNone,
            kValue,
            kEnd,
            kError,
            kStopped,
        };

        struct ChildEnv {
            exec::inplace_stop_token token;
            auto query(exec::get_stop_token_t) const noexcept { return token; }
        };

        struct Inner {
            using receiver_concept = exec::receiver_tag;
            Slot *slot_;
            exec::inplace_stop_token token_;

            ChildEnv get_env() const noexcept { return ChildEnv{token_}; }

            void set_value(std::optional<SourceValue> item) noexcept {
                Slot *slot = slot_;
                if (item) {
                    slot->on_complete(CompletionKind::kValue, std::move(item), nullptr);
                } else {
                    slot->on_complete(CompletionKind::kEnd, std::nullopt, nullptr);
                }
            }

            void set_error(std::exception_ptr error) noexcept {
                Slot *slot = slot_;
                slot->on_complete(CompletionKind::kError, std::nullopt, std::move(error));
            }

            void set_stopped() noexcept {
                Slot *slot = slot_;
                slot->on_complete(CompletionKind::kStopped, std::nullopt, nullptr);
            }
        };

        std::shared_ptr<Coordinator> coord;
#if defined(_MSC_VER)
        [[msvc::no_unique_address]] Key key;
#else
        [[no_unique_address]] Key key;
#endif
        Source source;
        exec::inplace_stop_source stop_source;
        OpSlot<exec::connect_result_t<UpSender, Inner>> op;

        // Guarded by coord->mutex:
        State state{State::kIdle};
        bool detached{false};
        bool in_start{false};
        bool pull_completed{false};
        CompletionKind inline_kind{CompletionKind::kNone};
        std::optional<SourceValue> inline_value;
        std::exception_ptr inline_error;
        std::optional<SourceValue> ready_value;
        std::exception_ptr ready_error;
        std::shared_ptr<Slot> inflight_self;

        Slot(std::shared_ptr<Coordinator> c, Key k, Source s)
            : coord(std::move(c)), key(std::move(k)), source(std::move(s)) {}

        void on_complete(CompletionKind kind, std::optional<SourceValue> val,
                         std::exception_ptr err) noexcept {
            auto coord_pin = coord;
            std::shared_ptr<Slot> self_pin;
            {
                std::lock_guard lock(coord_pin->mutex);
                if (in_start) {
                    pull_completed = true;
                    inline_kind = kind;
                    inline_value = std::move(val);
                    inline_error = std::move(err);
                    return;
                }
                self_pin = std::move(inflight_self);
            }
            // exec::start() has already returned and state is still kPulling,
            // so we have exclusive access to `op`. Reset it outside the mutex
            // before making the slot eligible for future pulls.
            op.reset();

            Waiter *waiter = nullptr;
            std::optional<Output> deliver_val;
            std::exception_ptr deliver_err;
            bool deliver_is_err = false;
            {
                std::lock_guard lock(coord_pin->mutex);
                waiter = coord_pin->publish_locked(self_pin, kind, std::move(val), std::move(err),
                                                   deliver_val, deliver_err, deliver_is_err);
            }
            if (waiter != nullptr) {
                if (deliver_is_err) {
                    waiter->complete_error(std::move(deliver_err));
                } else {
                    waiter->complete_value(std::move(deliver_val));
                }
            }
        }
    };

    struct Coordinator : std::enable_shared_from_this<Coordinator> {
        mutable std::mutex mutex;
        std::vector<std::shared_ptr<Slot>> slots;
        std::deque<std::shared_ptr<Slot>> ready_queue;
        std::size_t active_slots{0};
        std::size_t rr_cursor{0};
        Waiter *waiter{nullptr};

        void add_slot(Key key, Source source) {
            auto slot = std::make_shared<Slot>(this->shared_from_this(), std::move(key),
                                               std::move(source));
            std::lock_guard lock(mutex);
            slots.push_back(std::move(slot));
            ++active_slots;
        }

        void detach_all() noexcept {
            std::vector<std::shared_ptr<Slot>> to_cancel;
            {
                std::lock_guard lock(mutex);
                for (auto &slot : slots) {
                    slot->detached = true;
                }
                to_cancel = std::move(slots);
                slots.clear();
                ready_queue.clear();
                active_slots = 0;
                rr_cursor = 0;
            }
            for (auto &slot : to_cancel) {
                slot->stop_source.request_stop();
            }
        }

        Waiter *publish_locked(const std::shared_ptr<Slot> &slot,
                               typename Slot::CompletionKind kind,
                               std::optional<SourceValue> val, std::exception_ptr err,
                               std::optional<Output> &deliver_val, std::exception_ptr &deliver_err,
                               bool &deliver_is_err) noexcept {
            if (slot->detached) {
                slot->state = Slot::State::kExhausted;
                return nullptr;
            }
            switch (kind) {
            case Slot::CompletionKind::kValue: {
                if (waiter != nullptr) {
                    slot->state = Slot::State::kIdle;
                    Waiter *w = waiter;
                    waiter = nullptr;
                    w->stage = Waiter::Stage::kDone;
                    try {
                        deliver_val.emplace(
                            make_mux_output<Key, SourceValue, Output>(slot->key, std::move(*val)));
                        deliver_is_err = false;
                    } catch (...) {
                        deliver_err = std::current_exception();
                        deliver_is_err = true;
                    }
                    return w;
                }
                slot->ready_value = std::move(val);
                slot->state = Slot::State::kReadyValue;
                ready_queue.push_back(slot);
                return nullptr;
            }
            case Slot::CompletionKind::kError: {
                if (waiter != nullptr) {
                    slot->state = Slot::State::kIdle;
                    Waiter *w = waiter;
                    waiter = nullptr;
                    w->stage = Waiter::Stage::kDone;
                    deliver_err = std::move(err);
                    deliver_is_err = true;
                    return w;
                }
                slot->ready_error = std::move(err);
                slot->state = Slot::State::kReadyError;
                ready_queue.push_back(slot);
                return nullptr;
            }
            case Slot::CompletionKind::kEnd:
            case Slot::CompletionKind::kStopped: {
                slot->state = Slot::State::kExhausted;
                if (active_slots > 0) {
                    --active_slots;
                }
                if (active_slots == 0 && waiter != nullptr) {
                    Waiter *w = waiter;
                    waiter = nullptr;
                    w->stage = Waiter::Stage::kDone;
                    deliver_val.reset();
                    deliver_is_err = false;
                    return w;
                }
                return nullptr;
            }
            case Slot::CompletionKind::kNone:
                return nullptr;
            }
            return nullptr;
        }

        // Caller holds mutex. Attempts to pop a ready item/error from ready_queue.
        enum class PopResult : unsigned char { kNone, kValue, kError };

        PopResult pop_ready_locked(std::optional<Output> &out_val,
                                   std::exception_ptr &out_err) noexcept {
            while (!ready_queue.empty()) {
                auto slot = std::move(ready_queue.front());
                ready_queue.pop_front();
                if (slot->detached) {
                    continue;
                }
                if (slot->state == Slot::State::kReadyValue) {
                    auto raw = std::move(slot->ready_value);
                    slot->ready_value.reset();
                    slot->state = Slot::State::kIdle;
                    try {
                        out_val.emplace(
                            make_mux_output<Key, SourceValue, Output>(slot->key, std::move(*raw)));
                        return PopResult::kValue;
                    } catch (...) {
                        out_err = std::current_exception();
                        return PopResult::kError;
                    }
                }
                if (slot->state == Slot::State::kReadyError) {
                    out_err = std::move(slot->ready_error);
                    slot->ready_error = nullptr;
                    slot->state = Slot::State::kIdle;
                    return PopResult::kError;
                }
            }
            return PopResult::kNone;
        }

        // Caller holds mutex. Finds the next kIdle slot in round-robin order and
        // transitions it to kPulling + in_start.
        std::shared_ptr<Slot> claim_idle_slot_locked() noexcept {
            const std::size_t n = slots.size();
            if (n == 0) {
                return nullptr;
            }
            std::size_t start_idx = rr_cursor % n;
            for (std::size_t offset = 0; offset < n; ++offset) {
                std::size_t idx = (start_idx + offset) % n;
                auto &slot = slots[idx];
                if (!slot->detached && slot->state == Slot::State::kIdle) {
                    rr_cursor = (idx + 1) % n;
                    slot->state = Slot::State::kPulling;
                    slot->in_start = true;
                    slot->pull_completed = false;
                    slot->inline_kind = Slot::CompletionKind::kNone;
                    slot->inflight_self = slot;
                    return slot;
                }
            }
            return nullptr;
        }

        void start_claimed_slot(const std::shared_ptr<Slot> &slot) noexcept {
            std::exception_ptr connect_err;
            try {
                slot->op.emplace(exec_conduit::next(slot->source),
                                 typename Slot::Inner{slot.get(), slot->stop_source.get_token()});
            } catch (...) {
                slot->op.reset();
                connect_err = std::current_exception();
            }
            if (connect_err) {
                Waiter *w = nullptr;
                std::optional<Output> deliver_val;
                std::exception_ptr deliver_err;
                bool deliver_is_err = false;
                std::shared_ptr<Slot> self_pin;
                {
                    std::lock_guard lock(mutex);
                    slot->in_start = false;
                    self_pin = std::move(slot->inflight_self);
                    w = publish_locked(slot, Slot::CompletionKind::kError, std::nullopt,
                                       std::move(connect_err), deliver_val, deliver_err,
                                       deliver_is_err);
                }
                if (w != nullptr) {
                    if (deliver_is_err) {
                        w->complete_error(std::move(deliver_err));
                    } else {
                        w->complete_value(std::move(deliver_val));
                    }
                }
                return;
            }

            exec::start(*slot->op);

            bool completed_inline = false;
            typename Slot::CompletionKind kind = Slot::CompletionKind::kNone;
            std::optional<SourceValue> val;
            std::exception_ptr err;
            std::shared_ptr<Slot> self_pin;
            {
                std::lock_guard lock(mutex);
                slot->in_start = false;
                if (slot->pull_completed) {
                    completed_inline = true;
                    slot->pull_completed = false;
                    kind = slot->inline_kind;
                    slot->inline_kind = Slot::CompletionKind::kNone;
                    val = std::move(slot->inline_value);
                    slot->inline_value.reset();
                    err = std::move(slot->inline_error);
                    slot->inline_error = nullptr;
                    self_pin = std::move(slot->inflight_self);
                }
            }
            if (completed_inline) {
                slot->op.reset();
                Waiter *w = nullptr;
                std::optional<Output> deliver_val;
                std::exception_ptr deliver_err;
                bool deliver_is_err = false;
                {
                    std::lock_guard lock(mutex);
                    w = publish_locked(slot, kind, std::move(val), std::move(err), deliver_val,
                                       deliver_err, deliver_is_err);
                }
                if (w != nullptr) {
                    if (deliver_is_err) {
                        w->complete_error(std::move(deliver_err));
                    } else {
                        w->complete_value(std::move(deliver_val));
                    }
                }
            }
        }
    };

    struct NextSender {
        using sender_concept = exec::sender_tag;
        using completion_signatures =
            exec::completion_signatures<exec::set_value_t(std::optional<Output>),
                                        exec::set_error_t(std::exception_ptr),
                                        exec::set_stopped_t()>;

        std::shared_ptr<Coordinator> coord_;

        auto get_env() const noexcept { return exec::env<>{}; }

        template <exec::receiver Rcvr> struct OpState : Waiter {
            using operation_state_concept = exec::operation_state_tag;

            struct StopFn {
                OpState *self;
                void operator()() const noexcept { self->on_stop(); }
            };

            using StopToken = exec::stop_token_of_t<exec::env_of_t<Rcvr>>;
            using StopCallback = exec::stop_callback_for_t<StopToken, StopFn>;

            std::shared_ptr<Coordinator> coord_;
            Rcvr receiver_;
            bool stop_requested_{false};
            // Declared last so it is destroyed first.
            std::optional<StopCallback> stop_callback_;

            OpState(std::shared_ptr<Coordinator> coord, Rcvr receiver)
                : coord_(std::move(coord)), receiver_(std::move(receiver)) {}

            OpState(const OpState &) = delete;
            OpState &operator=(const OpState &) = delete;
            OpState(OpState &&) = delete;
            OpState &operator=(OpState &&) = delete;

            ~OpState() {
                if (coord_) {
                    std::lock_guard lock(coord_->mutex);
                    if (this->stage == Waiter::Stage::kQueued && coord_->waiter == this) {
                        coord_->waiter = nullptr;
                        this->stage = Waiter::Stage::kGone;
                    }
                }
            }

            void complete_value(std::optional<Output> value) noexcept override {
                stop_callback_.reset();
                exec::set_value(std::move(receiver_), std::move(value));
            }

            void complete_error(std::exception_ptr error) noexcept override {
                stop_callback_.reset();
                exec::set_error(std::move(receiver_), std::move(error));
            }

            void start() & noexcept {
                auto token = exec::get_stop_token(exec::get_env(receiver_));
                if (token.stop_requested()) {
                    exec::set_stopped(std::move(receiver_));
                    return;
                }
                auto coord = coord_;
                if (!coord) {
                    exec::set_value(std::move(receiver_), std::optional<Output>());
                    return;
                }

                for (;;) {
                    if (token.stop_requested()) {
                        exec::set_stopped(std::move(receiver_));
                        return;
                    }
                    std::optional<Output> ready_val;
                    std::exception_ptr ready_err;
                    std::shared_ptr<Slot> to_start;
                    enum class Step : unsigned char {
                        kValue,
                        kError,
                        kEnd,
                        kViolation,
                        kStartSlot,
                        kPark,
                        kQueued,
                    };
                    Step step = Step::kPark;
                    {
                        std::lock_guard lock(coord->mutex);
                        if (coord->waiter != nullptr) {
                            step = Step::kViolation;
                        } else {
                            auto pop = coord->pop_ready_locked(ready_val, ready_err);
                            if (pop == Coordinator::PopResult::kValue) {
                                step = Step::kValue;
                            } else if (pop == Coordinator::PopResult::kError) {
                                step = Step::kError;
                            } else if (coord->active_slots == 0) {
                                step = Step::kEnd;
                            } else if (auto idle = coord->claim_idle_slot_locked()) {
                                to_start = std::move(idle);
                                step = Step::kStartSlot;
                            } else if constexpr (std::same_as<StopToken, exec::never_stop_token>) {
                                this->stage = Waiter::Stage::kQueued;
                                coord->waiter = this;
                                step = Step::kQueued;
                            } else {
                                step = Step::kPark;
                            }
                        }
                    }

                    switch (step) {
                    case Step::kValue:
                        exec::set_value(std::move(receiver_), std::move(ready_val));
                        return;
                    case Step::kError:
                        exec::set_error(std::move(receiver_), std::move(ready_err));
                        return;
                    case Step::kEnd:
                        exec::set_value(std::move(receiver_), std::optional<Output>());
                        return;
                    case Step::kViolation:
                        exec::set_error(std::move(receiver_),
                                        std::make_exception_ptr(std::logic_error(
                                            "exec_conduit::stream: concurrent next() on a "
                                            "single-consumer stream")));
                        return;
                    case Step::kStartSlot:
                        coord->start_claimed_slot(to_start);
                        continue;
                    case Step::kQueued:
                        return;
                    case Step::kPark:
                        break;
                    }

                    // Register stop_callback_ only when actually parking asynchronously.
                    if constexpr (!std::same_as<StopToken, exec::never_stop_token>) {
                        stop_callback_.emplace(token, StopFn{this});
                        enum class ParkStep : unsigned char {
                            kQueued,
                            kStopped,
                            kValue,
                            kError,
                            kEnd,
                            kRetry,
                            kViolation,
                        };
                        ParkStep pstep = ParkStep::kQueued;
                        {
                            std::lock_guard lock(coord->mutex);
                            if (stop_requested_) {
                                pstep = ParkStep::kStopped;
                            } else if (coord->waiter != nullptr) {
                                pstep = ParkStep::kViolation;
                            } else {
                                auto pop = coord->pop_ready_locked(ready_val, ready_err);
                                if (pop == Coordinator::PopResult::kValue) {
                                    pstep = ParkStep::kValue;
                                } else if (pop == Coordinator::PopResult::kError) {
                                    pstep = ParkStep::kError;
                                } else if (coord->active_slots == 0) {
                                    pstep = ParkStep::kEnd;
                                } else if (auto idle = coord->claim_idle_slot_locked()) {
                                    to_start = std::move(idle);
                                    pstep = ParkStep::kRetry;
                                } else {
                                    this->stage = Waiter::Stage::kQueued;
                                    coord->waiter = this;
                                    pstep = ParkStep::kQueued;
                                }
                            }
                        }
                        if (pstep == ParkStep::kQueued) {
                            return;
                        }
                        stop_callback_.reset();
                        stop_requested_ = false;
                        switch (pstep) {
                        case ParkStep::kStopped:
                            exec::set_stopped(std::move(receiver_));
                            return;
                        case ParkStep::kValue:
                            exec::set_value(std::move(receiver_), std::move(ready_val));
                            return;
                        case ParkStep::kError:
                            exec::set_error(std::move(receiver_), std::move(ready_err));
                            return;
                        case ParkStep::kEnd:
                            exec::set_value(std::move(receiver_), std::optional<Output>());
                            return;
                        case ParkStep::kViolation:
                            exec::set_error(std::move(receiver_),
                                            std::make_exception_ptr(std::logic_error(
                                                "exec_conduit::stream: concurrent next() on a "
                                                "single-consumer stream")));
                            return;
                        case ParkStep::kRetry:
                            coord->start_claimed_slot(to_start);
                            continue;
                        case ParkStep::kQueued:
                            return;
                        }
                    }
                }
            }

          private:
            void on_stop() noexcept {
                auto *coord = coord_.get();
                if (coord == nullptr) {
                    return;
                }
                bool fire = false;
                {
                    std::lock_guard lock(coord->mutex);
                    if (this->stage == Waiter::Stage::kQueued && coord->waiter == this) {
                        coord->waiter = nullptr;
                        this->stage = Waiter::Stage::kStopped;
                        fire = true;
                    } else if (this->stage == Waiter::Stage::kInit) {
                        stop_requested_ = true;
                    }
                }
                if (fire) {
                    exec::set_stopped(std::move(receiver_));
                }
            }
        };

        template <exec::receiver Rcvr> OpState<Rcvr> connect(Rcvr receiver) && {
            return OpState<Rcvr>(std::move(coord_), std::move(receiver));
        }
    };
};

} // namespace detail

// ---------------------------------------------------------------------------
// async_merge / merge_concurrent (pure P2300, zero task/async_scope)
// ---------------------------------------------------------------------------

template <async_stream S> class MergeConcurrentStream {
  public:
    using value_type = stream_value_t<S>;

    explicit MergeConcurrentStream(std::vector<S> sources)
        : coord_(std::make_shared<Coordinator>()) {
        for (auto &source : sources) {
            coord_->add_slot(detail::EmptyMuxKey{}, std::move(source));
        }
    }

    ~MergeConcurrentStream() {
        if (coord_) {
            coord_->detach_all();
        }
    }

    MergeConcurrentStream(const MergeConcurrentStream &) = delete;
    MergeConcurrentStream &operator=(const MergeConcurrentStream &) = delete;
    MergeConcurrentStream(MergeConcurrentStream &&) noexcept = default;
    MergeConcurrentStream &operator=(MergeConcurrentStream &&other) noexcept {
        if (this != &other) {
            if (coord_) {
                coord_->detach_all();
            }
            coord_ = std::move(other.coord_);
        }
        return *this;
    }

    auto next() { return typename Mux::NextSender{coord_}; }

  private:
    using Mux = detail::StreamMux<S, detail::EmptyMuxKey, value_type>;
    using Coordinator = typename Mux::Coordinator;

    std::shared_ptr<Coordinator> coord_;
};

struct AsyncMergeFn {
    template <async_stream S> auto operator()(std::vector<S> sources) const {
        return MergeConcurrentStream<S>(std::move(sources));
    }
};

inline constexpr AsyncMergeFn async_merge{};
inline constexpr AsyncMergeFn merge_concurrent{};

// ---------------------------------------------------------------------------
// Terminal consumers (pure P2300 lock-free trampoline senders)
// ---------------------------------------------------------------------------

namespace detail {

template <async_stream Stream, class Acc, class Step> struct FoldSender {
    using sender_concept = exec::sender_tag;
    using completion_signatures =
        exec::completion_signatures<exec::set_value_t(Acc), exec::set_error_t(std::exception_ptr),
                                    exec::set_stopped_t()>;

    Stream stream_;
    Acc init_;
    Step step_;

    auto get_env() const noexcept { return exec::env<>{}; }

    template <exec::receiver Rcvr> struct OpState {
        using operation_state_concept = exec::operation_state_tag;
        using Value = stream_value_t<Stream>;
        using UpSender = decltype(next(std::declval<Stream &>()));
        using StopToken = exec::stop_token_of_t<exec::env_of_t<Rcvr>>;

        enum class Phase : unsigned char { kStarting, kStartDone, kRepeat, kComplete };
        enum class Outcome : unsigned char { kNone, kValue, kError, kStopped };

        struct Inner {
            using receiver_concept = exec::receiver_tag;
            OpState *self_;
            StopToken token_;

            ForwardStopEnv<Rcvr> get_env() const noexcept { return ForwardStopEnv<Rcvr>{token_}; }

            void set_value(std::optional<Value> item) noexcept {
                OpState *self = self_;
                if (!item) {
                    self->outcome_ = Outcome::kValue;
                    self->on_inner_done(Phase::kComplete);
                    return;
                }
                try {
                    self->step_(self->acc_, std::move(*item));
                } catch (...) {
                    self->error_ = std::current_exception();
                    self->outcome_ = Outcome::kError;
                    self->on_inner_done(Phase::kComplete);
                    return;
                }
                self->on_inner_done(Phase::kRepeat);
            }

            void set_error(std::exception_ptr error) noexcept {
                OpState *self = self_;
                self->error_ = std::move(error);
                self->outcome_ = Outcome::kError;
                self->on_inner_done(Phase::kComplete);
            }

            void set_stopped() noexcept {
                OpState *self = self_;
                self->outcome_ = Outcome::kStopped;
                self->on_inner_done(Phase::kComplete);
            }
        };

        Stream stream_;
        Acc acc_;
        Step step_;
        Rcvr receiver_;
        OpSlot<exec::connect_result_t<UpSender, Inner>> inner_op_;
        std::atomic<Phase> phase_{Phase::kStartDone};
        Outcome outcome_{Outcome::kNone};
        std::exception_ptr error_;

        OpState(Stream stream, Acc init, Step step, Rcvr receiver)
            : stream_(std::move(stream)), acc_(std::move(init)), step_(std::move(step)),
              receiver_(std::move(receiver)) {}

        OpState(const OpState &) = delete;
        OpState &operator=(const OpState &) = delete;
        OpState(OpState &&) = delete;
        OpState &operator=(OpState &&) = delete;

        void deliver() noexcept {
            Outcome out = outcome_;
            outcome_ = Outcome::kNone;
            switch (out) {
            case Outcome::kValue:
                exec::set_value(std::move(receiver_), std::move(acc_));
                return;
            case Outcome::kError: {
                std::exception_ptr err = std::move(error_);
                error_ = nullptr;
                exec::set_error(std::move(receiver_), std::move(err));
                return;
            }
            case Outcome::kStopped:
                exec::set_stopped(std::move(receiver_));
                return;
            case Outcome::kNone:
                return;
            }
        }

        void on_inner_done(Phase target) noexcept {
            Phase expected = Phase::kStarting;
            if (phase_.compare_exchange_strong(expected, target, std::memory_order_acq_rel,
                                               std::memory_order_acquire)) {
                return;
            }
            inner_op_.reset();
            if (target == Phase::kRepeat) {
                pull();
            } else {
                deliver();
            }
        }

        void pull() noexcept {
            auto token = exec::get_stop_token(exec::get_env(receiver_));
            for (;;) {
                if (token.stop_requested()) {
                    exec::set_stopped(std::move(receiver_));
                    return;
                }
                try {
                    inner_op_.emplace(next(stream_), Inner{this, token});
                } catch (...) {
                    inner_op_.reset();
                    exec::set_error(std::move(receiver_), std::current_exception());
                    return;
                }
                phase_.store(Phase::kStarting, std::memory_order_relaxed);
                exec::start(*inner_op_);
                Phase prev = phase_.exchange(Phase::kStartDone, std::memory_order_acq_rel);
                if (prev == Phase::kStarting) {
                    return;
                }
                inner_op_.reset();
                if (prev == Phase::kRepeat) {
                    continue;
                }
                deliver();
                return;
            }
        }

        void start() & noexcept { pull(); }
    };

    template <exec::receiver Rcvr> OpState<Rcvr> connect(Rcvr receiver) && {
        return OpState<Rcvr>(std::move(stream_), std::move(init_), std::move(step_),
                             std::move(receiver));
    }
};

template <async_stream Stream, class F> struct ForEachSender {
    using sender_concept = exec::sender_tag;
    using completion_signatures =
        exec::completion_signatures<exec::set_value_t(), exec::set_error_t(std::exception_ptr),
                                    exec::set_stopped_t()>;

    Stream stream_;
    F func_;

    auto get_env() const noexcept { return exec::env<>{}; }

    template <exec::receiver Rcvr> struct OpState {
        using operation_state_concept = exec::operation_state_tag;
        using Value = stream_value_t<Stream>;
        using UpSender = decltype(next(std::declval<Stream &>()));
        using StopToken = exec::stop_token_of_t<exec::env_of_t<Rcvr>>;

        enum class Phase : unsigned char { kStarting, kStartDone, kRepeat, kComplete };
        enum class Outcome : unsigned char { kNone, kValue, kError, kStopped };

        struct Inner {
            using receiver_concept = exec::receiver_tag;
            OpState *self_;
            StopToken token_;

            ForwardStopEnv<Rcvr> get_env() const noexcept { return ForwardStopEnv<Rcvr>{token_}; }

            void set_value(std::optional<Value> item) noexcept {
                OpState *self = self_;
                if (!item) {
                    self->outcome_ = Outcome::kValue;
                    self->on_inner_done(Phase::kComplete);
                    return;
                }
                try {
                    std::invoke(self->func_, std::move(*item));
                } catch (...) {
                    self->error_ = std::current_exception();
                    self->outcome_ = Outcome::kError;
                    self->on_inner_done(Phase::kComplete);
                    return;
                }
                self->on_inner_done(Phase::kRepeat);
            }

            void set_error(std::exception_ptr error) noexcept {
                OpState *self = self_;
                self->error_ = std::move(error);
                self->outcome_ = Outcome::kError;
                self->on_inner_done(Phase::kComplete);
            }

            void set_stopped() noexcept {
                OpState *self = self_;
                self->outcome_ = Outcome::kStopped;
                self->on_inner_done(Phase::kComplete);
            }
        };

        Stream stream_;
        F func_;
        Rcvr receiver_;
        OpSlot<exec::connect_result_t<UpSender, Inner>> inner_op_;
        std::atomic<Phase> phase_{Phase::kStartDone};
        Outcome outcome_{Outcome::kNone};
        std::exception_ptr error_;

        OpState(Stream stream, F func, Rcvr receiver)
            : stream_(std::move(stream)), func_(std::move(func)), receiver_(std::move(receiver)) {}

        OpState(const OpState &) = delete;
        OpState &operator=(const OpState &) = delete;
        OpState(OpState &&) = delete;
        OpState &operator=(OpState &&) = delete;

        void deliver() noexcept {
            Outcome out = outcome_;
            outcome_ = Outcome::kNone;
            switch (out) {
            case Outcome::kValue:
                exec::set_value(std::move(receiver_));
                return;
            case Outcome::kError: {
                std::exception_ptr err = std::move(error_);
                error_ = nullptr;
                exec::set_error(std::move(receiver_), std::move(err));
                return;
            }
            case Outcome::kStopped:
                exec::set_stopped(std::move(receiver_));
                return;
            case Outcome::kNone:
                return;
            }
        }

        void on_inner_done(Phase target) noexcept {
            Phase expected = Phase::kStarting;
            if (phase_.compare_exchange_strong(expected, target, std::memory_order_acq_rel,
                                               std::memory_order_acquire)) {
                return;
            }
            inner_op_.reset();
            if (target == Phase::kRepeat) {
                pull();
            } else {
                deliver();
            }
        }

        void pull() noexcept {
            auto token = exec::get_stop_token(exec::get_env(receiver_));
            for (;;) {
                if (token.stop_requested()) {
                    exec::set_stopped(std::move(receiver_));
                    return;
                }
                try {
                    inner_op_.emplace(next(stream_), Inner{this, token});
                } catch (...) {
                    inner_op_.reset();
                    exec::set_error(std::move(receiver_), std::current_exception());
                    return;
                }
                phase_.store(Phase::kStarting, std::memory_order_relaxed);
                exec::start(*inner_op_);
                Phase prev = phase_.exchange(Phase::kStartDone, std::memory_order_acq_rel);
                if (prev == Phase::kStarting) {
                    return;
                }
                inner_op_.reset();
                if (prev == Phase::kRepeat) {
                    continue;
                }
                deliver();
                return;
            }
        }

        void start() & noexcept { pull(); }
    };

    template <exec::receiver Rcvr> OpState<Rcvr> connect(Rcvr receiver) && {
        return OpState<Rcvr>(std::move(stream_), std::move(func_), std::move(receiver));
    }
};

template <async_stream Stream> struct FirstSender {
    using Value = stream_value_t<Stream>;
    using sender_concept = exec::sender_tag;
    using completion_signatures =
        exec::completion_signatures<exec::set_value_t(std::optional<Value>),
                                    exec::set_error_t(std::exception_ptr),
                                    exec::set_stopped_t()>;

    Stream stream_;

    auto get_env() const noexcept { return exec::env<>{}; }

    template <exec::receiver Rcvr> struct OpState {
        using operation_state_concept = exec::operation_state_tag;
        using UpSender = decltype(next(std::declval<Stream &>()));

        Stream stream_;
        Rcvr receiver_;
        OpSlot<exec::connect_result_t<UpSender, Rcvr>> inner_op_;

        OpState(Stream stream, Rcvr receiver)
            : stream_(std::move(stream)), receiver_(std::move(receiver)) {}

        OpState(const OpState &) = delete;
        OpState &operator=(const OpState &) = delete;
        OpState(OpState &&) = delete;
        OpState &operator=(OpState &&) = delete;

        void start() & noexcept {
            if (exec::get_stop_token(exec::get_env(receiver_)).stop_requested()) {
                exec::set_stopped(std::move(receiver_));
                return;
            }
            try {
                inner_op_.emplace(next(stream_), std::move(receiver_));
            } catch (...) {
                inner_op_.reset();
                exec::set_error(std::move(receiver_), std::current_exception());
                return;
            }
            exec::start(*inner_op_);
        }
    };

    template <exec::receiver Rcvr> OpState<Rcvr> connect(Rcvr receiver) && {
        return OpState<Rcvr>(std::move(stream_), std::move(receiver));
    }
};

} // namespace detail

template <class F> struct ForEachAdaptor {
    using stream_adaptor_tag = void;
    F func_;
    template <async_stream S> auto operator()(S &&stream) && {
        return detail::ForEachSender<std::remove_cvref_t<S>, F>{std::forward<S>(stream),
                                                                std::move(func_)};
    }
    template <async_stream S>
        requires std::copy_constructible<F>
    auto operator()(S &&stream) const & {
        return detail::ForEachSender<std::remove_cvref_t<S>, F>{std::forward<S>(stream), func_};
    }
};

struct AsyncForEachFn {
    template <class F> auto operator()(F &&func) const {
        return ForEachAdaptor<std::decay_t<F>>{std::forward<F>(func)};
    }
    template <async_stream S, class F> auto operator()(S &&stream, F &&func) const {
        return detail::ForEachSender<std::remove_cvref_t<S>, std::decay_t<F>>{
            std::forward<S>(stream), std::forward<F>(func)};
    }
};

inline constexpr AsyncForEachFn async_for_each{};

template <class Acc, class F> struct FoldAdaptor {
    using stream_adaptor_tag = void;
    Acc init_;
    F func_;
    template <async_stream S> auto operator()(S &&stream) && {
        using Stream = std::remove_cvref_t<S>;
        using Value = stream_value_t<Stream>;
        struct Step {
            F func;
            void operator()(Acc &acc, Value &&item) {
                acc = std::invoke(func, std::move(acc), std::move(item));
            }
        };
        return detail::FoldSender<Stream, Acc, Step>{std::forward<S>(stream), std::move(init_),
                                                     Step{std::move(func_)}};
    }
    template <async_stream S>
        requires std::copy_constructible<Acc> && std::copy_constructible<F>
    auto operator()(S &&stream) const & {
        using Stream = std::remove_cvref_t<S>;
        using Value = stream_value_t<Stream>;
        struct Step {
            F func;
            void operator()(Acc &acc, Value &&item) {
                acc = std::invoke(func, std::move(acc), std::move(item));
            }
        };
        return detail::FoldSender<Stream, Acc, Step>{std::forward<S>(stream), init_, Step{func_}};
    }
};

struct AsyncFoldFn {
    template <class Acc, class F> auto operator()(Acc init, F &&func) const {
        return FoldAdaptor<Acc, std::decay_t<F>>{std::move(init), std::forward<F>(func)};
    }
    template <async_stream S, class Acc, class F>
    auto operator()(S &&stream, Acc init, F &&func) const {
        return FoldAdaptor<Acc, std::decay_t<F>>{std::move(init), std::forward<F>(func)}(
            std::forward<S>(stream));
    }
};

inline constexpr AsyncFoldFn async_fold{};

struct CollectAdaptor {
    using stream_adaptor_tag = void;
    template <async_stream S> auto operator()(S &&stream) const {
        using Stream = std::remove_cvref_t<S>;
        using Value = stream_value_t<Stream>;
        struct Step {
            void operator()(std::vector<Value> &out, Value &&item) const {
                out.push_back(std::move(item));
            }
        };
        return detail::FoldSender<Stream, std::vector<Value>, Step>{std::forward<S>(stream), {},
                                                                    Step{}};
    }
};

struct CollectFn {
    auto operator()() const noexcept { return CollectAdaptor{}; }
    template <async_stream S> auto operator()(S &&stream) const {
        return CollectAdaptor{}(std::forward<S>(stream));
    }
};

inline constexpr CollectFn collect{};

struct CountAdaptor {
    using stream_adaptor_tag = void;
    template <async_stream S> auto operator()(S &&stream) const {
        using Stream = std::remove_cvref_t<S>;
        using Value = stream_value_t<Stream>;
        struct Step {
            void operator()(std::size_t &total, Value &&) const noexcept { ++total; }
        };
        return detail::FoldSender<Stream, std::size_t, Step>{std::forward<S>(stream), 0, Step{}};
    }
};

struct CountFn {
    auto operator()() const noexcept { return CountAdaptor{}; }
    template <async_stream S> auto operator()(S &&stream) const {
        return CountAdaptor{}(std::forward<S>(stream));
    }
};

inline constexpr CountFn count{};

struct FirstAdaptor {
    using stream_adaptor_tag = void;
    template <async_stream S> auto operator()(S &&stream) const {
        return detail::FirstSender<std::remove_cvref_t<S>>{std::forward<S>(stream)};
    }
};

struct FirstFn {
    auto operator()() const noexcept { return FirstAdaptor{}; }
    template <async_stream S> auto operator()(S &&stream) const {
        return FirstAdaptor{}(std::forward<S>(stream));
    }
};

inline constexpr FirstFn first{};

// ---------------------------------------------------------------------------
// subscribe (pure P2300 push-based consumption, zero task/async_scope)
// ---------------------------------------------------------------------------

namespace detail {

struct SubscribeShared {
    struct EmptyWaiter {
        EmptyWaiter *prev{nullptr};
        EmptyWaiter *next{nullptr};
        enum class Stage : unsigned char { kInit, kQueued, kDone, kStopped, kGone };
        Stage stage{Stage::kInit};
        virtual void complete(std::exception_ptr error) noexcept = 0;
    };

    exec::inplace_stop_source stop_source;
    std::mutex mutex;
    bool finished{false};
    std::exception_ptr background_error;
    EmptyWaiter *wait_head{nullptr};
    EmptyWaiter *wait_tail{nullptr};

    void link_locked(EmptyWaiter *w) noexcept {
        w->prev = wait_tail;
        w->next = nullptr;
        if (wait_tail != nullptr) {
            wait_tail->next = w;
        } else {
            wait_head = w;
        }
        wait_tail = w;
    }

    void unlink_locked(EmptyWaiter *w) noexcept {
        if (w->prev != nullptr) {
            w->prev->next = w->next;
        } else {
            wait_head = w->next;
        }
        if (w->next != nullptr) {
            w->next->prev = w->prev;
        } else {
            wait_tail = w->prev;
        }
        w->prev = w->next = nullptr;
    }

    void store_error(std::exception_ptr err) noexcept {
        if (!err) {
            return;
        }
        std::lock_guard lock(mutex);
        if (!background_error) {
            background_error = std::move(err);
        }
    }

    void mark_finished() noexcept {
        EmptyWaiter *pending = nullptr;
        std::exception_ptr err;
        {
            std::lock_guard lock(mutex);
            finished = true;
            err = background_error;
            pending = wait_head;
            wait_head = wait_tail = nullptr;
            for (auto *w = pending; w != nullptr; w = w->next) {
                w->stage = EmptyWaiter::Stage::kDone;
            }
        }
        while (pending != nullptr) {
            auto *w = pending;
            pending = pending->next;
            w->prev = w->next = nullptr;
            w->complete(err);
        }
    }
};

struct SubscribeOnEmptySender {
    using sender_concept = exec::sender_tag;
    using completion_signatures =
        exec::completion_signatures<exec::set_value_t(), exec::set_error_t(std::exception_ptr),
                                    exec::set_stopped_t()>;

    std::shared_ptr<SubscribeShared> shared_;

    auto get_env() const noexcept { return exec::env<>{}; }

    template <exec::receiver Rcvr> struct OpState : SubscribeShared::EmptyWaiter {
        using operation_state_concept = exec::operation_state_tag;
        using Waiter = SubscribeShared::EmptyWaiter;

        struct StopFn {
            OpState *self;
            void operator()() const noexcept { self->on_stop(); }
        };

        using StopToken = exec::stop_token_of_t<exec::env_of_t<Rcvr>>;
        using StopCallback = exec::stop_callback_for_t<StopToken, StopFn>;

        std::shared_ptr<SubscribeShared> shared_;
        Rcvr receiver_;
        bool stop_requested_{false};
        // Declared last so it is destroyed first.
        std::optional<StopCallback> stop_callback_;

        OpState(std::shared_ptr<SubscribeShared> shared, Rcvr receiver)
            : shared_(std::move(shared)), receiver_(std::move(receiver)) {}

        OpState(const OpState &) = delete;
        OpState &operator=(const OpState &) = delete;
        OpState(OpState &&) = delete;
        OpState &operator=(OpState &&) = delete;

        ~OpState() {
            if (shared_) {
                std::lock_guard lock(shared_->mutex);
                if (this->stage == Waiter::Stage::kQueued) {
                    shared_->unlink_locked(this);
                    this->stage = Waiter::Stage::kGone;
                }
            }
        }

        void complete(std::exception_ptr error) noexcept override {
            stop_callback_.reset();
            if (error) {
                exec::set_error(std::move(receiver_), std::move(error));
            } else {
                exec::set_value(std::move(receiver_));
            }
        }

        void start() & noexcept {
            auto *shared = shared_.get();
            if (shared == nullptr) {
                exec::set_value(std::move(receiver_));
                return;
            }
            auto token = exec::get_stop_token(exec::get_env(receiver_));
            if (token.stop_requested()) {
                exec::set_stopped(std::move(receiver_));
                return;
            }
            bool done = false;
            std::exception_ptr err;
            {
                std::lock_guard lock(shared->mutex);
                if (shared->finished) {
                    done = true;
                    err = shared->background_error;
                } else if constexpr (std::same_as<StopToken, exec::never_stop_token>) {
                    this->stage = Waiter::Stage::kQueued;
                    shared->link_locked(this);
                    return;
                }
            }
            if (done) {
                if (err) {
                    exec::set_error(std::move(receiver_), std::move(err));
                } else {
                    exec::set_value(std::move(receiver_));
                }
                return;
            }
            if constexpr (!std::same_as<StopToken, exec::never_stop_token>) {
                stop_callback_.emplace(token, StopFn{this});
                enum class ParkOutcome : unsigned char { kQueued, kDone, kStopped };
                ParkOutcome po = ParkOutcome::kQueued;
                {
                    std::lock_guard lock(shared->mutex);
                    if (stop_requested_) {
                        po = ParkOutcome::kStopped;
                    } else if (shared->finished) {
                        po = ParkOutcome::kDone;
                        err = shared->background_error;
                    } else {
                        this->stage = Waiter::Stage::kQueued;
                        shared->link_locked(this);
                        po = ParkOutcome::kQueued;
                    }
                }
                if (po == ParkOutcome::kQueued) {
                    return;
                }
                stop_callback_.reset();
                if (po == ParkOutcome::kStopped) {
                    exec::set_stopped(std::move(receiver_));
                } else if (err) {
                    exec::set_error(std::move(receiver_), std::move(err));
                } else {
                    exec::set_value(std::move(receiver_));
                }
            }
        }

      private:
        void on_stop() noexcept {
            auto *shared = shared_.get();
            if (shared == nullptr) {
                return;
            }
            bool fire = false;
            {
                std::lock_guard lock(shared->mutex);
                if (this->stage == Waiter::Stage::kQueued) {
                    shared->unlink_locked(this);
                    this->stage = Waiter::Stage::kStopped;
                    fire = true;
                } else if (this->stage == Waiter::Stage::kInit) {
                    stop_requested_ = true;
                }
            }
            if (fire) {
                exec::set_stopped(std::move(receiver_));
            }
        }
    };

    template <exec::receiver Rcvr> OpState<Rcvr> connect(Rcvr receiver) && {
        return OpState<Rcvr>(std::move(shared_), std::move(receiver));
    }
};

// Default error policy tag: store failure for rethrow at on_empty().
struct StoreForJoin {};

struct SubscribeNoop {
    void operator()() const noexcept {}
};

template <async_stream S, class OnNext, class OnDone, class OnError>
struct SubscribeDriver {
    using Value = stream_value_t<S>;
    using UpSender = decltype(exec_conduit::next(std::declval<S &>()));

    enum class Phase : unsigned char { kStarting, kStartDone, kInlineComplete };
    enum class PullOutcome : unsigned char { kNone, kValue, kEnd, kError, kStopped };

    struct StopEnv {
        exec::inplace_stop_token token;
        auto query(exec::get_stop_token_t) const noexcept { return token; }
    };

    struct Inner {
        using receiver_concept = exec::receiver_tag;
        SubscribeDriver *self_;
        exec::inplace_stop_token token_;

        StopEnv get_env() const noexcept { return StopEnv{token_}; }

        void set_value(std::optional<Value> item) noexcept {
            SubscribeDriver *self = self_;
            if (item) {
                self->pending_value_ = std::move(item);
                self->pending_outcome_ = PullOutcome::kValue;
            } else {
                self->pending_value_.reset();
                self->pending_outcome_ = PullOutcome::kEnd;
            }
            self->on_pull_complete();
        }

        void set_error(std::exception_ptr error) noexcept {
            SubscribeDriver *self = self_;
            self->pending_error_ = std::move(error);
            self->pending_outcome_ = PullOutcome::kError;
            self->on_pull_complete();
        }

        void set_stopped() noexcept {
            SubscribeDriver *self = self_;
            self->pending_outcome_ = PullOutcome::kStopped;
            self->on_pull_complete();
        }
    };

    S stream_;
    std::shared_ptr<SubscribeShared> shared_;
    OnNext on_next_;
    OnDone on_done_;
    OnError on_error_;
    OpSlot<exec::connect_result_t<UpSender, Inner>> op_;
    std::shared_ptr<SubscribeDriver> self_pin_;
    std::atomic<Phase> phase_{Phase::kStartDone};
    PullOutcome pending_outcome_{PullOutcome::kNone};
    std::optional<Value> pending_value_;
    std::exception_ptr pending_error_;

    SubscribeDriver(S stream, std::shared_ptr<SubscribeShared> shared, OnNext on_next,
                    OnDone on_done, OnError on_error)
        : stream_(std::move(stream)), shared_(std::move(shared)), on_next_(std::move(on_next)),
          on_done_(std::move(on_done)), on_error_(std::move(on_error)) {}

    void report_error(std::exception_ptr error) noexcept {
        if constexpr (std::same_as<OnError, StoreForJoin>) {
            shared_->store_error(std::move(error));
        } else {
            try {
                on_error_(std::move(error));
            } catch (...) {
                shared_->store_error(std::current_exception());
            }
        }
    }

    static void finish_driver(std::shared_ptr<SubscribeDriver> self) noexcept {
        // Destroy stream_, op_, and user callbacks BEFORE waking on_empty()
        // waiters so user-captured references can safely go out of scope right
        // after awaiting on_empty().
        auto shared = std::move(self->shared_);
        self->op_.reset();
        self->self_pin_.reset();
        self.reset();
        shared->mark_finished();
    }

    // Returns true if the driver should pull the next item, false if done.
    bool handle_outcome() noexcept {
        PullOutcome out = pending_outcome_;
        pending_outcome_ = PullOutcome::kNone;
        if (shared_->stop_source.stop_requested()) {
            pending_value_.reset();
            pending_error_ = nullptr;
            return false;
        }
        switch (out) {
        case PullOutcome::kValue: {
            Value val = std::move(*pending_value_);
            pending_value_.reset();
            try {
                on_next_(std::move(val));
            } catch (...) {
                report_error(std::current_exception());
                return false;
            }
            return !shared_->stop_source.stop_requested();
        }
        case PullOutcome::kEnd:
            try {
                on_done_();
            } catch (...) {
                report_error(std::current_exception());
            }
            return false;
        case PullOutcome::kError: {
            std::exception_ptr err = std::move(pending_error_);
            pending_error_ = nullptr;
            report_error(std::move(err));
            return false;
        }
        case PullOutcome::kStopped:
        case PullOutcome::kNone:
            return false;
        }
        return false;
    }

    void on_pull_complete() noexcept {
        Phase expected = Phase::kStarting;
        if (phase_.compare_exchange_strong(expected, Phase::kInlineComplete,
                                           std::memory_order_acq_rel, std::memory_order_acquire)) {
            return;
        }
        // pull() has exited start(). Take ownership of self_pin_ on stack and
        // destroy op_ before running callbacks or starting the next pull.
        auto self = std::move(self_pin_);
        self->op_.reset();
        if (self->handle_outcome()) {
            self->pull(std::move(self));
        } else {
            finish_driver(std::move(self));
        }
    }

    void pull(std::shared_ptr<SubscribeDriver> self) noexcept {
        auto token = shared_->stop_source.get_token();
        for (;;) {
            if (token.stop_requested()) {
                finish_driver(std::move(self));
                return;
            }
            try {
                op_.emplace(exec_conduit::next(stream_), Inner{this, token});
            } catch (...) {
                op_.reset();
                report_error(std::current_exception());
                finish_driver(std::move(self));
                return;
            }
            self_pin_ = self;
            phase_.store(Phase::kStarting, std::memory_order_relaxed);
            exec::start(*op_);
            Phase prev = phase_.exchange(Phase::kStartDone, std::memory_order_acq_rel);
            if (prev == Phase::kStarting) {
                return;
            }
            // Completed inline (or before start() returned). Reset op_ cleanly
            // after start() has returned before running user callbacks.
            self_pin_.reset();
            op_.reset();
            if (!handle_outcome()) {
                finish_driver(std::move(self));
                return;
            }
        }
    }
};

} // namespace detail

// Live push-based subscription: pulls items sequentially in the background
// (providing natural backpressure to bounded sources), invoking `on_next` for
// each item, `on_done` on normal end, and `on_error` on first failure.
//
// Destroying the subscription (or calling `unsubscribe()`) requests stop
// without blocking: pending pulls complete with `set_stopped`, no further
// callbacks run, and the background driver exits. Await `on_empty()` to join
// completion (and rethrow any stored failure under the default error policy).
template <class OnNext, class OnDone, class OnError> class Subscription {
  public:
    template <async_stream S>
    Subscription(S &&stream, OnNext on_next, OnDone on_done, OnError on_error)
        : shared_(std::make_shared<detail::SubscribeShared>()) {
        using Driver = detail::SubscribeDriver<std::remove_cvref_t<S>, OnNext, OnDone, OnError>;
        auto driver = std::make_shared<Driver>(std::forward<S>(stream), shared_, std::move(on_next),
                                               std::move(on_done), std::move(on_error));
        driver->pull(driver);
    }

    Subscription(const Subscription &) = delete;
    Subscription &operator=(const Subscription &) = delete;
    Subscription(Subscription &&) noexcept = default;
    Subscription &operator=(Subscription &&other) noexcept {
        if (this != &other) {
            unsubscribe();
            shared_ = std::move(other.shared_);
        }
        return *this;
    }

    ~Subscription() { unsubscribe(); }

    void unsubscribe() noexcept {
        if (shared_) {
            shared_->stop_source.request_stop();
        }
    }

    detail::SubscribeOnEmptySender on_empty() const {
        return detail::SubscribeOnEmptySender{shared_};
    }

  private:
    std::shared_ptr<detail::SubscribeShared> shared_;
};

template <async_stream S, class OnNext, class OnDone, class OnError>
auto subscribe(S &&stream, OnNext &&on_next, OnDone &&on_done, OnError &&on_error) {
    return Subscription<std::decay_t<OnNext>, std::decay_t<OnDone>, std::decay_t<OnError>>(
        std::forward<S>(stream), std::forward<OnNext>(on_next), std::forward<OnDone>(on_done),
        std::forward<OnError>(on_error));
}

template <async_stream S, class OnNext, class OnDone>
auto subscribe(S &&stream, OnNext &&on_next, OnDone &&on_done) {
    return subscribe(std::forward<S>(stream), std::forward<OnNext>(on_next),
                     std::forward<OnDone>(on_done), detail::StoreForJoin{});
}

template <async_stream S, class OnNext> auto subscribe(S &&stream, OnNext &&on_next) {
    return subscribe(std::forward<S>(stream), std::forward<OnNext>(on_next),
                     detail::SubscribeNoop{}, detail::StoreForJoin{});
}

// ---------------------------------------------------------------------------
// Type-erased stream (compilation firewall / heterogeneous storage)
// ---------------------------------------------------------------------------

namespace detail {

template <channel_value T> using AnyPullSender = AnySender<std::optional<T>>;

} // namespace detail

template <channel_value T> class AnyAsyncStream {
    struct Concept {
        virtual ~Concept() = default;
        virtual detail::AnyPullSender<T> pull() = 0;
    };

    template <async_stream S>
        requires std::same_as<stream_value_t<S>, T>
    struct Model : Concept {
        S stream_;
        explicit Model(S stream) : stream_(std::move(stream)) {}
        detail::AnyPullSender<T> pull() override {
            return detail::AnyPullSender<T>{exec_conduit::next(stream_)};
        }
    };

  public:
    using value_type = T;

    template <async_stream S>
        requires std::same_as<stream_value_t<S>, T>
    AnyAsyncStream(S stream)
        : impl_(std::make_unique<Model<std::remove_cvref_t<S>>>(std::move(stream))) {}

    AnyAsyncStream(const AnyAsyncStream &) = delete;
    AnyAsyncStream &operator=(const AnyAsyncStream &) = delete;
    AnyAsyncStream(AnyAsyncStream &&) noexcept = default;
    AnyAsyncStream &operator=(AnyAsyncStream &&) noexcept = default;

    detail::AnyPullSender<T> next() { return impl_->pull(); }

  private:
    std::unique_ptr<Concept> impl_;
};

template <async_stream S> AnyAsyncStream<stream_value_t<S>> erase_stream(S &&stream) {
    return AnyAsyncStream<stream_value_t<S>>(std::forward<S>(stream));
}

template <channel_value T> AnyAsyncStream<T> erase_stream(AnyAsyncStream<T> &&stream) {
    return std::move(stream);
}

// ---------------------------------------------------------------------------
// StreamMap: readiness-based fan-in over named heterogeneous streams
// ---------------------------------------------------------------------------
//
// tokio_stream::StreamMap style multiplexer backed by StreamMux:
// - At most one in-flight pull per registered stream; no items lost on
//   concurrent completions, no in-flight operation states destroyed.
// - Exhausted streams are marked done and never re-polled.
// - At most one `next()` may be in flight at a time, and insert/remove should
//   not be called concurrently with an active pull.

template <channel_value T> class StreamMap {
  public:
    using value_type = std::pair<std::string, T>;

    StreamMap() : coord_(std::make_shared<Coordinator>()) {}

    ~StreamMap() {
        if (coord_) {
            coord_->detach_all();
        }
    }

    StreamMap(const StreamMap &) = delete;
    StreamMap &operator=(const StreamMap &) = delete;
    StreamMap(StreamMap &&) noexcept = default;
    StreamMap &operator=(StreamMap &&other) noexcept {
        if (this != &other) {
            if (coord_) {
                coord_->detach_all();
            }
            coord_ = std::move(other.coord_);
        }
        return *this;
    }

    template <async_stream S>
        requires std::same_as<stream_value_t<S>, T>
    void insert(std::string key, S stream) {
        if (!coord_) {
            coord_ = std::make_shared<Coordinator>();
        }
        remove(key);
        coord_->add_slot(std::move(key), AnyAsyncStream<T>(std::move(stream)));
    }

    bool remove(const std::string &key) {
        if (!coord_) {
            return false;
        }
        std::shared_ptr<Slot> removed;
        {
            std::lock_guard lock(coord_->mutex);
            auto &slots = coord_->slots;
            auto it = std::find_if(slots.begin(), slots.end(),
                                   [&](const std::shared_ptr<Slot> &s) { return s->key == key; });
            if (it == slots.end()) {
                return false;
            }
            removed = std::move(*it);
            slots.erase(it);
            removed->detached = true;
            if (removed->state != Slot::State::kExhausted && coord_->active_slots > 0) {
                --coord_->active_slots;
            }
            auto &rq = coord_->ready_queue;
            rq.erase(std::remove(rq.begin(), rq.end(), removed), rq.end());
            if (!slots.empty()) {
                coord_->rr_cursor %= slots.size();
            } else {
                coord_->rr_cursor = 0;
            }
        }
        removed->stop_source.request_stop();
        return true;
    }

    bool contains(const std::string &key) const {
        if (!coord_) {
            return false;
        }
        std::lock_guard lock(coord_->mutex);
        return std::any_of(coord_->slots.begin(), coord_->slots.end(),
                           [&](const std::shared_ptr<Slot> &s) { return s->key == key; });
    }

    std::size_t size() const {
        if (!coord_) {
            return 0;
        }
        std::lock_guard lock(coord_->mutex);
        return coord_->slots.size();
    }

    bool empty() const { return size() == 0; }

    auto next() { return typename Mux::NextSender{coord_}; }

  private:
    using Mux = detail::StreamMux<AnyAsyncStream<T>, std::string, value_type>;
    using Coordinator = typename Mux::Coordinator;
    using Slot = typename Mux::Slot;

    std::shared_ptr<Coordinator> coord_;
};

} // namespace exec_conduit
