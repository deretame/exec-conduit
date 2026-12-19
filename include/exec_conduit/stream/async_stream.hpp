#pragma once

#include <exec_conduit/channel_concepts.hpp>
#include <exec_conduit/channels/mpsc.hpp>
#include <exec_conduit/exec_compat.hpp>
#include <exec_conduit/utils/any_sender.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <concepts>
#include <cstddef>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

// Sender 原生的异步流。
//
// 流是任何带有 `value_type` 成员、且其 `next()` 成员返回一个 *sender*（而不是
// 包装 sender 的协程 task）的仅可移动对象。每次 pull 恰好以其中一种完成：
//   set_value(std::optional<value_type>) - engaged 的条目，或在结束时 disengaged
//   set_error(std::exception_ptr)        - 流出错
//   set_stopped()                        - pull 被取消
//
// 由于 `next()` 返回真正的 sender，运算符静态组合（无虚调用，无每级堆分配），
// 且 stop token 贯穿整条管道：取消最外层的 pull 即取消未完成的上游 pull。每个
// 流同一时刻最多只能有一个 `next()` 操作未完成（单消费者契约，由 mpsc receiver
// 在运行时强制，并被各运算符所假定）。
//
// 管道从左到右阅读，可嵌套也可用管道写法：
//
//   auto total = co_await (from_vector<int>({1, 2, 3})
//                         | async_map([](int v) { return v * 2; })
//                         | async_filter([](int v) { return v > 2; })
//                         | async_fold(0, std::plus<>{}));
//
//   exec::sync_wait(std::move(pipeline));  // 在协程之外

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
concept async_stream = channel_value<stream_value_t<S>> && std::movable<std::remove_cvref_t<S>> &&
                       requires(std::remove_cvref_t<S> &stream) {
                           { next(stream) } -> exec::sender;
                       };

template <class A>
concept stream_adaptor = requires { typename std::remove_cvref_t<A>::stream_adaptor_tag; };

// 让流通过一元 adaptor：`s | async_map(f)`。
template <async_stream S, stream_adaptor A> auto operator|(S &&stream, A &&adaptor) {
    return std::forward<A>(adaptor)(std::forward<S>(stream));
}

namespace detail {

// 仅转发 stop token 的环境，且立即求值解析。按值返回外层环境通常不可行（类型
// 擦除的 receiver 环境不可移动），而按引用返回在外部 get_env() 返回 prvalue 时
// 又会悬垂，因此运算符 adaptor 改为快照该 token。token 是廉价的视图，因此
// 存活性不受影响。不转发其他任何查询：本库没有任何 sender 会从 receiver 的环境
// 查询 scheduler 或 domain。
template <class Rcvr> struct ForwardStopEnv {
    exec::stop_token_of_t<exec::env_of_t<Rcvr>> token;
    auto query(exec::get_stop_token_t) const noexcept { return token; }
};

// 嵌套操作状态的原地槽位。操作状态通常不可移动（通道等待节点按地址链接），而
// `std::optional<Op>::emplace(connect(...))` 会通过转发移动该 prvalue，因此改为
// 直接把操作连接进手工存储（保证省略到 placement new 中）。
template <class Op> struct OpSlot {
    OpSlot() = default;
    OpSlot(const OpSlot &) = delete;
    OpSlot &operator=(const OpSlot &) = delete;

    ~OpSlot() { reset(); }

    template <class Sender, class Receiver> void emplace(Sender &&sender, Receiver &&receiver) {
        reset();
        slot_ = ::new (static_cast<void *>(storage_))
            Op(exec::connect(std::forward<Sender>(sender), std::forward<Receiver>(receiver)));
    }

    void reset() {
        if (slot_ != nullptr) {
            slot_->~Op();
            slot_ = nullptr;
        }
    }

    Op &operator*() { return *slot_; }
    const Op &operator*() const { return *slot_; }
    explicit operator bool() const { return slot_ != nullptr; }

  private:
    alignas(Op) unsigned char storage_[sizeof(Op)];
    Op *slot_{nullptr};
};

// 带纯变换的单次上游 pull。Func 为 `std::optional<U>(T&&)`；流结束会绕过它。
// `upstream_` 为 disengaged 时不解 pull，直接以流结束完成（take 与 take_while
// 在耗尽后使用）。
template <class UpSender, class T, class U, class Func> struct TransformSender {
    using sender_concept = exec::sender_tag;
    using completion_signatures =
        exec::completion_signatures<exec::set_value_t(std::optional<U>),
                                       exec::set_error_t(std::exception_ptr),
                                       exec::set_stopped_t()>;

    std::optional<UpSender> upstream_;
    Func func_;

    template <exec::receiver Rcvr> struct OpState {
        using operation_state_concept = exec::operation_state_tag;

        struct Inner {
            // 注意：下面的完成处理不加引用限定。擦除后的 pull sender 以左值
            // 调用被包装的 receiver，而普通 sender 以右值调用；只有不加限定的
            // 重载才能同时接受两者。请勿在此添加引用限定。
            using receiver_concept = exec::receiver_tag;
            OpState *self_;
            detail::ForwardStopEnv<Rcvr> get_env() const noexcept {
                return detail::ForwardStopEnv<Rcvr>{
                    exec::get_stop_token(exec::get_env(self_->receiver_))};
            }
            void set_value(std::optional<T> value) noexcept {
                if (!value) {
                    exec::set_value(std::move(self_->receiver_), std::optional<U>());
                    return;
                }
                try {
                    exec::set_value(std::move(self_->receiver_),
                                       self_->func_(std::move(*value)));
                } catch (...) {
                    exec::set_error(std::move(self_->receiver_), std::current_exception());
                }
            }
            void set_error(std::exception_ptr error) noexcept {
                exec::set_error(std::move(self_->receiver_), std::move(error));
            }
            void set_stopped() noexcept { exec::set_stopped(std::move(self_->receiver_)); }
        };

        std::optional<UpSender> upstream_;
        Func func_;
        Rcvr receiver_;
        OpSlot<exec::connect_result_t<UpSender, Inner>> inner_op_;

        void start() noexcept {
            if (exec::get_stop_token(exec::get_env(receiver_)).stop_requested()) {
                exec::set_stopped(std::move(receiver_));
                return;
            }
            if (!upstream_) {
                exec::set_value(std::move(receiver_), std::optional<U>());
                return;
            }
            inner_op_.emplace(std::move(*upstream_), Inner{this});
            upstream_.reset();
            exec::start(*inner_op_);
        }
    };

    template <exec::receiver Rcvr> OpState<Rcvr> connect(Rcvr receiver) && {
        return OpState<Rcvr>{std::move(upstream_), std::move(func_), std::move(receiver)};
    }
};

// 重复拉取上游直到某一步产出交付。Step 为
// `std::optional<std::optional<U>>(T&&)`：disengaged 表示“再拉一次”，engaged
// 表示“交付”（一个条目或流结束）。上游的流结束总是交付流结束。流通过借用的
// `Stream*` 重新轮询，因此任何上游 sender 在被移动后都不会再使用。流必须比 pull
// 活得更久（单次未完成 pull 契约）。
template <class Stream, class T, class U, class Step> struct RepeatSender {
    using sender_concept = exec::sender_tag;
    using completion_signatures =
        exec::completion_signatures<exec::set_value_t(std::optional<U>),
                                       exec::set_error_t(std::exception_ptr),
                                       exec::set_stopped_t()>;

    Stream *stream_;
    Step step_;

    template <exec::receiver Rcvr> struct OpState {
        using operation_state_concept = exec::operation_state_tag;
        using UpSender = decltype(next(std::declval<Stream &>()));

        struct Inner {
            // 注意：下面的完成处理不加引用限定。擦除后的 pull sender 以左值
            // 调用被包装的 receiver，而普通 sender 以右值调用；只有不加限定的
            // 重载才能同时接受两者。请勿在此添加引用限定。
            using receiver_concept = exec::receiver_tag;
            OpState *self_;
            detail::ForwardStopEnv<Rcvr> get_env() const noexcept {
                return detail::ForwardStopEnv<Rcvr>{
                    exec::get_stop_token(exec::get_env(self_->receiver_))};
            }
            void set_value(std::optional<T> value) noexcept {
                if (!value) {
                    exec::set_value(std::move(self_->receiver_), std::optional<U>());
                    return;
                }
                std::optional<std::optional<U>> next;
                try {
                    next = self_->step_(std::move(*value));
                } catch (...) {
                    exec::set_error(std::move(self_->receiver_), std::current_exception());
                    return;
                }
                if (next) {
                    exec::set_value(std::move(self_->receiver_), std::move(*next));
                } else {
                    // 请求再一次 pull 而不递归：当上游内联完成（同步源）时，
                    // pull() 中的拉取循环会迭代而不是增长栈；否则从这里重新
                    // 开始等待。
                    self_->inner_op_.reset();
                    if (self_->in_frame_) {
                        self_->repeat_ = true;
                    } else {
                        self_->pull();
                    }
                }
            }
            void set_error(std::exception_ptr error) noexcept {
                exec::set_error(std::move(self_->receiver_), std::move(error));
            }
            void set_stopped() noexcept { exec::set_stopped(std::move(self_->receiver_)); }
        };

        Stream *stream_;
        Step step_;
        Rcvr receiver_;
        OpSlot<exec::connect_result_t<UpSender, Inner>> inner_op_;
        // 针对内联完成上游的 trampoline 状态（见 pull()）。
        bool in_frame_{false};
        bool repeat_{false};

        void pull_raw() noexcept {
            inner_op_.emplace(next(*stream_), Inner{this});
            in_frame_ = true;
            exec::start(*inner_op_);
            in_frame_ = false;
        }

        void pull() noexcept {
            do {
                repeat_ = false;
                pull_raw();
            } while (repeat_);
        }

        void start() noexcept {
            if (exec::get_stop_token(exec::get_env(receiver_)).stop_requested()) {
                exec::set_stopped(std::move(receiver_));
                return;
            }
            pull();
        }
    };

    template <exec::receiver Rcvr> OpState<Rcvr> connect(Rcvr receiver) && {
        return OpState<Rcvr>{stream_, std::move(step_), std::move(receiver)};
    }
};

} // namespace detail

// ---------------------------------------------------------------------------
// 工厂
// ---------------------------------------------------------------------------

template <channel_value T> class EmptyStream {
  public:
    using value_type = T;
    auto next() { return exec::just(std::optional<T>()); }
};

template <channel_value T> EmptyStream<T> empty() { return {}; }

template <channel_value T> class OnceStream {
  public:
    using value_type = T;
    explicit OnceStream(T value) : payload_(std::move(value)) {}
    auto next() {
        std::optional<T> out = std::move(payload_);
        payload_.reset();
        return exec::just(std::move(out));
    }

  private:
    std::optional<T> payload_;
};

template <channel_value T> OnceStream<T> once(T value) { return OnceStream<T>(std::move(value)); }

template <channel_value T> class FromVectorStream {
  public:
    using value_type = T;
    explicit FromVectorStream(std::vector<T> values) : items_(std::move(values)) {}
    auto next() {
        std::optional<T> out;
        if (index_ < items_.size()) {
            out = std::move(items_[index_++]);
        }
        return exec::just(std::move(out));
    }

  private:
    std::vector<T> items_;
    std::size_t index_{0};
};

template <channel_value T> FromVectorStream<T> from_vector(std::vector<T> values) {
    return FromVectorStream<T>(std::move(values));
}

// 在任意定时 scheduler（任何提供 `schedule_after(duration)` 的对象）上按
// 0、1、2…… 递增。每次 pull 的完成在 scheduler 上到达；取消该 pull 即取消
// 挂起的 sleep。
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
        using UpSender = decltype(exec_conduit::next(upstream_));
        struct Step {
            F *func_;
            std::optional<value_type> operator()(UpValue &&item) {
                return std::optional<value_type>(std::invoke(*func_, std::move(item)));
            }
        };
        return detail::TransformSender<UpSender, UpValue, value_type, Step>{
            std::optional<UpSender>(exec_conduit::next(upstream_)), Step{&func_}};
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

    TakeStream(Up upstream, std::size_t count)
        : upstream_(std::move(upstream)), remaining_(count) {}

    auto next() {
        using UpSender = decltype(exec_conduit::next(upstream_));
        struct Step {
            std::optional<value_type> operator()(value_type &&item) {
                return std::optional<value_type>(std::move(item));
            }
        };
        std::optional<UpSender> pull;
        if (remaining_ > 0) {
            --remaining_;
            pull.emplace(exec_conduit::next(upstream_));
        }
        return detail::TransformSender<UpSender, value_type, value_type, Step>{std::move(pull),
                                                                               Step{}};
    }

  private:
    Up upstream_;
    std::size_t remaining_;
};

struct TakeAdaptor {
    using stream_adaptor_tag = void;
    std::size_t count_;
    template <async_stream S> auto operator()(S &&stream) && {
        return TakeStream<std::remove_cvref_t<S>>(std::forward<S>(stream), count_);
    }
};

struct AsyncTakeFn {
    auto operator()(std::size_t count) const { return TakeAdaptor{count}; }
    template <async_stream S> auto operator()(S &&stream, std::size_t count) const {
        return TakeStream<std::remove_cvref_t<S>>(std::forward<S>(stream), count);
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
        using UpSender = decltype(exec_conduit::next(upstream_));
        struct Step {
            F *func_;
            bool *done_;
            std::optional<value_type> operator()(value_type &&item) {
                if (*done_) {
                    return std::nullopt;
                }
                if (!std::invoke(*func_, item)) {
                    *done_ = true;
                    return std::nullopt;
                }
                return std::optional<value_type>(std::move(item));
            }
        };
        std::optional<UpSender> pull;
        if (!done_) {
            pull.emplace(exec_conduit::next(upstream_));
        }
        return detail::TransformSender<UpSender, value_type, value_type, Step>{
            std::move(pull), Step{&func_, &done_}};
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

    SkipStream(Up upstream, std::size_t count)
        : upstream_(std::move(upstream)), remaining_(count) {}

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
    template <async_stream S> auto operator()(S &&stream) && {
        return SkipStream<std::remove_cvref_t<S>>(std::forward<S>(stream), count_);
    }
};

struct AsyncSkipFn {
    auto operator()(std::size_t count) const { return SkipAdaptor{count}; }
    template <async_stream S> auto operator()(S &&stream, std::size_t count) const {
        return SkipStream<std::remove_cvref_t<S>>(std::forward<S>(stream), count);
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
        using UpSender = decltype(exec_conduit::next(upstream_));
        using UpValue = stream_value_t<Up>;
        struct Step {
            Acc *acc_;
            F *func_;
            std::optional<Acc> operator()(UpValue &&item) {
                *acc_ = std::invoke(*func_, std::move(*acc_), std::move(item));
                return std::optional<Acc>(*acc_);
            }
        };
        return detail::TransformSender<UpSender, UpValue, Acc, Step>{
            std::optional<UpSender>(exec_conduit::next(upstream_)), {&acc_, &func_}};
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

        template <exec::receiver Rcvr> struct OpState {
            using operation_state_concept = exec::operation_state_tag;
            using OuterSender = decltype(exec_conduit::next(std::declval<Up &>()));
            using InnerNextSender =
                decltype(exec_conduit::next(std::declval<InnerStream &>()));

            struct OuterInner {
                // 注意：下面的完成处理不加引用限定。擦除后的 pull sender 以左值
                // 调用被包装的 receiver，而普通 sender 以右值调用；只有不加限定
                // 的重载才能同时接受两者。请勿在此添加引用限定。
                using receiver_concept = exec::receiver_tag;
                OpState *self_;
                detail::ForwardStopEnv<Rcvr> get_env() const noexcept {
                    return detail::ForwardStopEnv<Rcvr>{
                        exec::get_stop_token(exec::get_env(self_->receiver_))};
                }
                void set_value(std::optional<UpValue> value) noexcept {
                    self_->on_outer(std::move(value));
                }
                void set_error(std::exception_ptr error) noexcept {
                    exec::set_error(std::move(self_->receiver_), std::move(error));
                }
                void set_stopped() noexcept { exec::set_stopped(std::move(self_->receiver_)); }
            };

            struct InnerInner {
                // 注意：下面的完成处理不加引用限定。擦除后的 pull sender 以左值
                // 调用被包装的 receiver，而普通 sender 以右值调用；只有不加限定
                // 的重载才能同时接受两者。请勿在此添加引用限定。
                using receiver_concept = exec::receiver_tag;
                OpState *self_;
                detail::ForwardStopEnv<Rcvr> get_env() const noexcept {
                    return detail::ForwardStopEnv<Rcvr>{
                        exec::get_stop_token(exec::get_env(self_->receiver_))};
                }
                void set_value(std::optional<value_type> value) noexcept {
                    self_->on_inner(std::move(value));
                }
                void set_error(std::exception_ptr error) noexcept {
                    exec::set_error(std::move(self_->receiver_), std::move(error));
                }
                void set_stopped() noexcept { exec::set_stopped(std::move(self_->receiver_)); }
            };

            FlatMapStream *self_;
            Rcvr receiver_;
            detail::OpSlot<exec::connect_result_t<OuterSender, OuterInner>> outer_op_;
            detail::OpSlot<exec::connect_result_t<InnerNextSender, InnerInner>> inner_op_;
            // Trampoline：内联完成的上游在 run() 中迭代，而不是经由完成
            // 处理器递归。
            enum class Next : unsigned char { kNone, kOuter, kInner };
            Next pending_{Next::kNone};
            bool in_frame_{false};

            void pull_outer_raw() noexcept {
                inner_op_.reset();
                outer_op_.emplace(exec_conduit::next(self_->upstream_), OuterInner{this});
                in_frame_ = true;
                exec::start(*outer_op_);
                in_frame_ = false;
            }

            void pull_inner_raw() noexcept {
                outer_op_.reset();
                inner_op_.emplace(exec_conduit::next(*self_->current_), InnerInner{this});
                in_frame_ = true;
                exec::start(*inner_op_);
                in_frame_ = false;
            }

            void run() noexcept {
                do {
                    Next step = pending_;
                    pending_ = Next::kNone;
                    if (step == Next::kOuter) {
                        pull_outer_raw();
                    } else if (step == Next::kInner) {
                        pull_inner_raw();
                    }
                } while (pending_ != Next::kNone);
            }

            void request(Next step) noexcept {
                pending_ = step;
                if (!in_frame_) {
                    run();
                }
            }

            void on_outer(std::optional<UpValue> value) noexcept {
                if (!value) {
                    self_->current_.reset();
                    exec::set_value(std::move(receiver_), std::optional<value_type>());
                    return;
                }
                try {
                    self_->current_.emplace(std::invoke(self_->func_, std::move(*value)));
                } catch (...) {
                    exec::set_error(std::move(receiver_), std::current_exception());
                    return;
                }
                request(Next::kInner);
            }

            void on_inner(std::optional<value_type> value) noexcept {
                if (value) {
                    exec::set_value(std::move(receiver_), std::move(value));
                } else {
                    self_->current_.reset();
                    request(Next::kOuter);
                }
            }

            void start() noexcept {
                if (exec::get_stop_token(exec::get_env(receiver_)).stop_requested()) {
                    exec::set_stopped(std::move(receiver_));
                    return;
                }
                request(self_->current_ ? Next::kInner : Next::kOuter);
            }
        };

        template <exec::receiver Rcvr> OpState<Rcvr> connect(Rcvr receiver) && {
            return OpState<Rcvr>{self_, std::move(receiver)};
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

    ZipStream(A first, B second) : first_(std::move(first)), second_(std::move(second)) {}

    auto next() { return ZipSender{this}; }

  private:
    struct ZipSender {
        using sender_concept = exec::sender_tag;
        using completion_signatures =
            exec::completion_signatures<exec::set_value_t(std::optional<value_type>),
                                           exec::set_error_t(std::exception_ptr),
                                           exec::set_stopped_t()>;

        ZipStream *self_;

        template <exec::receiver Rcvr> struct OpState {
            using operation_state_concept = exec::operation_state_tag;
            using FirstSender = decltype(exec_conduit::next(std::declval<A &>()));
            using SecondSender = decltype(exec_conduit::next(std::declval<B &>()));

            struct FirstInner {
                // 注意：下面的完成处理不加引用限定。擦除后的 pull sender 以左值
                // 调用被包装的 receiver，而普通 sender 以右值调用；只有不加限定
                // 的重载才能同时接受两者。请勿在此添加引用限定。
                using receiver_concept = exec::receiver_tag;
                OpState *self_;
                detail::ForwardStopEnv<Rcvr> get_env() const noexcept {
                    return detail::ForwardStopEnv<Rcvr>{
                        exec::get_stop_token(exec::get_env(self_->receiver_))};
                }
                void set_value(std::optional<AValue> value) noexcept {
                    if (!value) {
                        exec::set_value(std::move(self_->receiver_),
                                           std::optional<value_type>());
                        return;
                    }
                    self_->held_.emplace(std::move(*value));
                    self_->first_op_.reset();
                    self_->second_op_.emplace(exec_conduit::next(self_->self_->second_),
                                              SecondInner{self_});
                    exec::start(*self_->second_op_);
                }
                void set_error(std::exception_ptr error) noexcept {
                    exec::set_error(std::move(self_->receiver_), std::move(error));
                }
                void set_stopped() noexcept { exec::set_stopped(std::move(self_->receiver_)); }
            };

            struct SecondInner {
                // 注意：下面的完成处理不加引用限定。擦除后的 pull sender 以左值
                // 调用被包装的 receiver，而普通 sender 以右值调用；只有不加限定
                // 的重载才能同时接受两者。请勿在此添加引用限定。
                using receiver_concept = exec::receiver_tag;
                OpState *self_;
                detail::ForwardStopEnv<Rcvr> get_env() const noexcept {
                    return detail::ForwardStopEnv<Rcvr>{
                        exec::get_stop_token(exec::get_env(self_->receiver_))};
                }
                void set_value(std::optional<BValue> value) noexcept {
                    if (!value) {
                        exec::set_value(std::move(self_->receiver_),
                                           std::optional<value_type>());
                        return;
                    }
                    exec::set_value(std::move(self_->receiver_),
                                       std::optional<value_type>(value_type(
                                           std::move(*self_->held_), std::move(*value))));
                }
                void set_error(std::exception_ptr error) noexcept {
                    exec::set_error(std::move(self_->receiver_), std::move(error));
                }
                void set_stopped() noexcept { exec::set_stopped(std::move(self_->receiver_)); }
            };

            ZipStream *self_;
            Rcvr receiver_;
            std::optional<AValue> held_;
            detail::OpSlot<exec::connect_result_t<FirstSender, FirstInner>> first_op_;
            detail::OpSlot<exec::connect_result_t<SecondSender, SecondInner>> second_op_;

            void start() noexcept {
                if (exec::get_stop_token(exec::get_env(receiver_)).stop_requested()) {
                    exec::set_stopped(std::move(receiver_));
                    return;
                }
                first_op_.emplace(exec_conduit::next(self_->first_), FirstInner{this});
                exec::start(*first_op_);
            }
        };

        template <exec::receiver Rcvr> OpState<Rcvr> connect(Rcvr receiver) && {
            return OpState<Rcvr>{self_, std::move(receiver)};
        }
    };

    A first_;
    B second_;
};

struct AsyncZipFn {
    template <async_stream A, async_stream B> auto operator()(A &&first, B &&second) const {
        return ZipStream<std::remove_cvref_t<A>, std::remove_cvref_t<B>>(std::forward<A>(first),
                                                                         std::forward<B>(second));
    }
};

inline constexpr AsyncZipFn async_zip{};

// ---------------------------------------------------------------------------
// merge（顺序 round-robin）与 async_merge（并发）
// ---------------------------------------------------------------------------

template <async_stream A, async_stream B>
    requires std::same_as<stream_value_t<A>, stream_value_t<B>>
class MergeStream {
  public:
    using value_type = stream_value_t<A>;

    MergeStream(A first, B second) : first_(std::move(first)), second_(std::move(second)) {}

    auto next() {
        // 每次 pull 交替起始侧，避免某一路热流把另一路永久饿死。
        pull_first_ = !pull_first_;
        return MergeSender{this, pull_first_};
    }

  private:
    struct MergeSender {
        using sender_concept = exec::sender_tag;
        using completion_signatures =
            exec::completion_signatures<exec::set_value_t(std::optional<value_type>),
                                           exec::set_error_t(std::exception_ptr),
                                           exec::set_stopped_t()>;

        MergeStream *self_;
        bool primary_is_first_;

        template <exec::receiver Rcvr> struct OpState {
            using operation_state_concept = exec::operation_state_tag;
            using FirstSender = decltype(exec_conduit::next(std::declval<A &>()));
            using SecondSender = decltype(exec_conduit::next(std::declval<B &>()));

            struct PrimaryInner {
                // 注意：下面的完成处理不加引用限定。擦除后的 pull sender 以左值
                // 调用被包装的 receiver，而普通 sender 以右值调用；只有不加限定
                // 的重载才能同时接受两者。请勿在此添加引用限定。
                using receiver_concept = exec::receiver_tag;
                OpState *self_;
                detail::ForwardStopEnv<Rcvr> get_env() const noexcept {
                    return detail::ForwardStopEnv<Rcvr>{
                        exec::get_stop_token(exec::get_env(self_->receiver_))};
                }
                void set_value(std::optional<value_type> value) noexcept {
                    if (value) {
                        exec::set_value(std::move(self_->receiver_), std::move(value));
                        return;
                    }
                    // 主侧结束：转而使用另一侧。两个主侧槽位中最多只有一个
                    // 处于 engaged，因此两个都重置。
                    self_->first_as_primary_.reset();
                    self_->second_as_primary_.reset();
                    self_->pull_fallback();
                }
                void set_error(std::exception_ptr error) noexcept {
                    exec::set_error(std::move(self_->receiver_), std::move(error));
                }
                void set_stopped() noexcept { exec::set_stopped(std::move(self_->receiver_)); }
            };

            struct FallbackInner {
                // 注意：下面的完成处理不加引用限定。擦除后的 pull sender 以左值
                // 调用被包装的 receiver，而普通 sender 以右值调用；只有不加限定
                // 的重载才能同时接受两者。请勿在此添加引用限定。
                using receiver_concept = exec::receiver_tag;
                OpState *self_;
                detail::ForwardStopEnv<Rcvr> get_env() const noexcept {
                    return detail::ForwardStopEnv<Rcvr>{
                        exec::get_stop_token(exec::get_env(self_->receiver_))};
                }
                void set_value(std::optional<value_type> value) noexcept {
                    exec::set_value(std::move(self_->receiver_), std::move(value));
                }
                void set_error(std::exception_ptr error) noexcept {
                    exec::set_error(std::move(self_->receiver_), std::move(error));
                }
                void set_stopped() noexcept { exec::set_stopped(std::move(self_->receiver_)); }
            };

            // 任一侧的类型擦除 pull：两侧共享 value_type，因此每种侧别只需
            // 一个可选的 operation state 槽位。同一时刻只有一个未完成的 pull。
            MergeStream *self_;
            bool primary_is_first_;
            Rcvr receiver_;
            detail::OpSlot<exec::connect_result_t<FirstSender, PrimaryInner>> first_as_primary_;
            detail::OpSlot<exec::connect_result_t<SecondSender, PrimaryInner>>
                second_as_primary_;
            detail::OpSlot<exec::connect_result_t<FirstSender, FallbackInner>>
                first_as_fallback_;
            detail::OpSlot<exec::connect_result_t<SecondSender, FallbackInner>>
                second_as_fallback_;

            void pull_fallback() noexcept {
                if (primary_is_first_) {
                    second_as_fallback_.emplace(exec_conduit::next(self_->second_),
                                                FallbackInner{this});
                    exec::start(*second_as_fallback_);
                } else {
                    first_as_fallback_.emplace(exec_conduit::next(self_->first_),
                                               FallbackInner{this});
                    exec::start(*first_as_fallback_);
                }
            }

            void start() noexcept {
                if (exec::get_stop_token(exec::get_env(receiver_)).stop_requested()) {
                    exec::set_stopped(std::move(receiver_));
                    return;
                }
                if (primary_is_first_) {
                    first_as_primary_.emplace(exec_conduit::next(self_->first_),
                                              PrimaryInner{this});
                    exec::start(*first_as_primary_);
                } else {
                    second_as_primary_.emplace(exec_conduit::next(self_->second_),
                                               PrimaryInner{this});
                    exec::start(*second_as_primary_);
                }
            }
        };

        template <exec::receiver Rcvr> OpState<Rcvr> connect(Rcvr receiver) && {
            return OpState<Rcvr>{self_, primary_is_first_, std::move(receiver)};
        }
    };

    A first_;
    B second_;
    // next() 在 pull 之前先取反，因此初值为 false 使首次 pull 从第一侧开始。
    bool pull_first_{false};
};

struct MergeFn {
    template <async_stream A, async_stream B>
        requires std::same_as<stream_value_t<A>, stream_value_t<B>>
    auto operator()(A &&first, B &&second) const {
        return MergeStream<std::remove_cvref_t<A>, std::remove_cvref_t<B>>(std::forward<A>(first),
                                                                           std::forward<B>(second));
    }
};

inline constexpr MergeFn merge{};

#if EXEC_CONDUIT_HAS_TASK && EXEC_CONDUIT_HAS_ASYNC_SCOPE

namespace detail {

template <channel_value T> struct MergeShared {
    mpsc::Channel<std::optional<T>> channel = mpsc::unbounded<std::optional<T>>();
    std::mutex mutex;
    std::exception_ptr error;
    std::size_t total{0};
    std::atomic<std::size_t> consumed{0};
    // 驱动器的结构化并发：每个驱动器都是在此 spawn 的协程 task，因此不会
    // 为任何源阻塞或创建线程。挂起的驱动器会挂起（其 operation state 仍
    // 排在该源的队列中），并在源完成处内联恢复。销毁合并流会请求 stop，
    // 从而唤醒挂起的驱动器，让它们送出哨兵后退出；共享状态存活到最后一个
    // 驱动器结束。
    exec::async_scope scope;
};

// 每个源一个驱动器。取消（例如 scope.request_stop() 造成的 stopped pull）
// 会被转换成流结束，因此驱动器始终恰好送出一个哨兵，合并计数保持准确。
template <channel_value T, async_stream S>
    requires std::same_as<stream_value_t<S>, T>
exec::task<void> merge_driver_task(S source, std::shared_ptr<MergeShared<T>> shared) {
    using Item = std::optional<T>;
    try {
        while (true) {
            auto item = co_await (exec_conduit::next(source) |
                                  exec::let_stopped([] { return exec::just(Item()); }));
            if (!item) {
                break;
            }
            shared->channel.sender.send(Item(std::move(*item)));
        }
    } catch (...) {
        std::lock_guard lock(shared->mutex);
        if (!shared->error) {
            shared->error = std::current_exception();
        }
    }
    // 每条退出路径上，每个驱动器恰好送出一个结束哨兵。
    shared->channel.sender.send(Item());
}

} // namespace detail

// 并发合并：每个源流由其自己的驱动器协程拉取（spawn 进共享的 async_scope；
// 不创建也不阻塞任何线程），条目按到达顺序出现。所有源结束后才结束；第一个
// 源错误胜出，并以 set_error 交付。源在创建时即开始被消费（非惰性）。销毁
// 合并流会在 scope 上请求 stop，使挂起的驱动器及时收尾；忽略 stop token 且
// 永不结束的源仍会一直占住其驱动器（以及共享状态），因此优先选用可取消的源。
template <async_stream S> class MergeConcurrentStream {
  public:
    using value_type = stream_value_t<S>;

    explicit MergeConcurrentStream(std::vector<S> sources) : shared_(std::make_shared<Shared>()) {
        shared_->total = sources.size();
        if (sources.empty()) {
            // 不会再有驱动器产出：关闭内部通道，让首次 pull 以流结束完成，
            // 而不是一直挂起。
            shared_->channel.sender.close();
            return;
        }
        for (auto &source : sources) {
            shared_->scope.spawn(
                detail::merge_driver_task<value_type, S>(std::move(source), shared_));
        }
    }

    ~MergeConcurrentStream() {
        if (shared_) {
            shared_->scope.request_stop();
        }
    }

    MergeConcurrentStream(const MergeConcurrentStream &) = delete;
    MergeConcurrentStream &operator=(const MergeConcurrentStream &) = delete;
    MergeConcurrentStream(MergeConcurrentStream &&) noexcept = default;
    MergeConcurrentStream &operator=(MergeConcurrentStream &&) noexcept = default;

    auto next() { return MergeNextSender{shared_}; }

  private:
    using Shared = detail::MergeShared<value_type>;

    struct MergeNextSender {
        using sender_concept = exec::sender_tag;
        using completion_signatures =
            exec::completion_signatures<exec::set_value_t(std::optional<value_type>),
                                           exec::set_error_t(std::exception_ptr),
                                           exec::set_stopped_t()>;

        std::shared_ptr<Shared> shared_;

        template <exec::receiver Rcvr> struct OpState {
            using operation_state_concept = exec::operation_state_tag;
            using PullSender = mpsc::RecvSender<std::optional<value_type>>;

            struct Inner {
                // 注意：下面的完成处理不加引用限定。擦除后的 pull sender 以左值
                // 调用被包装的 receiver，而普通 sender 以右值调用；只有不加限定
                // 的重载才能同时接受两者。请勿在此添加引用限定。
                using receiver_concept = exec::receiver_tag;
                OpState *self_;
                detail::ForwardStopEnv<Rcvr> get_env() const noexcept {
                    return detail::ForwardStopEnv<Rcvr>{
                        exec::get_stop_token(exec::get_env(self_->receiver_))};
                }
                void set_value(std::optional<std::optional<value_type>> slot) noexcept {
                    self_->on_pulled(std::move(slot));
                }
                void set_error(std::exception_ptr error) noexcept {
                    exec::set_error(std::move(self_->receiver_), std::move(error));
                }
                void set_stopped() noexcept { exec::set_stopped(std::move(self_->receiver_)); }
            };

            std::shared_ptr<Shared> shared_;
            Rcvr receiver_;
            detail::OpSlot<exec::connect_result_t<PullSender, Inner>> pull_op_;
            // Trampoline：被缓冲的哨兵会内联完成，因此连续哨兵在此迭代，
            // 而不是递归。
            bool in_frame_{false};
            bool repeat_{false};

            void pull_raw() noexcept {
                pull_op_.reset();
                {
                    std::lock_guard lock(shared_->mutex);
                    if (shared_->error) {
                        std::exception_ptr error = shared_->error;
                        exec::set_error(std::move(receiver_), std::move(error));
                        return;
                    }
                }
                pull_op_.emplace(shared_->channel.receiver.recv(), Inner{this});
                in_frame_ = true;
                exec::start(*pull_op_);
                in_frame_ = false;
            }

            void pull() noexcept {
                do {
                    repeat_ = false;
                    pull_raw();
                } while (repeat_);
            }

            void on_pulled(std::optional<std::optional<value_type>> slot) noexcept {
                if (!slot) {
                    // 内部通道意外关闭；上报流结束。
                    exec::set_value(std::move(receiver_), std::optional<value_type>());
                    return;
                }
                if (*slot) {
                    exec::set_value(std::move(receiver_), std::move(*slot));
                    return;
                }
                // 只有在没有源失败时，结束哨兵才终止合并：驱动器先存下错误，
                // 再发送哨兵，而通道在该存储之后才把哨兵交出，因此这里的
                // 错误（若有）已经可见。
                {
                    std::lock_guard lock(shared_->mutex);
                    if (shared_->error) {
                        std::exception_ptr error = shared_->error;
                        exec::set_error(std::move(receiver_), std::move(error));
                        return;
                    }
                }
                std::size_t done = shared_->consumed.fetch_add(1, std::memory_order_acq_rel) + 1;
                if (done >= shared_->total) {
                    exec::set_value(std::move(receiver_), std::optional<value_type>());
                } else if (in_frame_) {
                    repeat_ = true;
                } else {
                    pull();
                }
            }

            void start() noexcept {
                if (exec::get_stop_token(exec::get_env(receiver_)).stop_requested()) {
                    exec::set_stopped(std::move(receiver_));
                    return;
                }
                pull();
            }
        };

        template <exec::receiver Rcvr> OpState<Rcvr> connect(Rcvr receiver) && {
            return OpState<Rcvr>{std::move(shared_), std::move(receiver)};
        }
    };

    std::shared_ptr<Shared> shared_;
};

struct AsyncMergeFn {
    template <async_stream S> auto operator()(std::vector<S> sources) const {
        return MergeConcurrentStream<S>(std::move(sources));
    }
};

inline constexpr AsyncMergeFn async_merge{};
inline constexpr AsyncMergeFn merge_concurrent{};

#endif // EXEC_CONDUIT_HAS_TASK && EXEC_CONDUIT_HAS_ASYNC_SCOPE

// ---------------------------------------------------------------------------
// Terminal consumers (pure P2300 trampoline senders — no coroutine frame)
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

    template <exec::receiver Rcvr> struct OpState {
        using operation_state_concept = exec::operation_state_tag;
        using Value = stream_value_t<Stream>;
        using UpSender = decltype(next(std::declval<Stream &>()));
        using StopToken = exec::stop_token_of_t<exec::env_of_t<Rcvr>>;

        struct Inner {
            // Intentionally unqualified so erased senders invoking as lvalue compile.
            using receiver_concept = exec::receiver_tag;
            OpState *self_;
            StopToken token_;

            ForwardStopEnv<Rcvr> get_env() const noexcept { return ForwardStopEnv<Rcvr>{token_}; }

            void set_value(std::optional<Value> item) noexcept {
                // Save locals before inner_op_.reset() destroys `*this`.
                OpState *self = self_;
                StopToken token = token_;
                if (!item) {
                    self->inner_op_.reset();
                    exec::set_value(std::move(self->receiver_), std::move(self->acc_));
                    return;
                }
                try {
                    self->step_(self->acc_, std::move(*item));
                } catch (...) {
                    self->inner_op_.reset();
                    exec::set_error(std::move(self->receiver_), std::current_exception());
                    return;
                }
                self->inner_op_.reset();
                if (token.stop_requested()) {
                    exec::set_stopped(std::move(self->receiver_));
                    return;
                }
                if (self->in_frame_) {
                    self->repeat_ = true;
                } else {
                    self->pull(token);
                }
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

        Stream stream_;
        Acc acc_;
        Step step_;
        Rcvr receiver_;
        OpSlot<exec::connect_result_t<UpSender, Inner>> inner_op_;
        bool in_frame_{false};
        bool repeat_{false};

        void pull(StopToken token) noexcept {
            do {
                repeat_ = false;
                inner_op_.emplace(next(stream_), Inner{this, token});
                in_frame_ = true;
                exec::start(*inner_op_);
                in_frame_ = false;
            } while (repeat_);
        }

        void start() noexcept {
            auto token = exec::get_stop_token(exec::get_env(receiver_));
            if (token.stop_requested()) {
                exec::set_stopped(std::move(receiver_));
                return;
            }
            pull(token);
        }
    };

    template <exec::receiver Rcvr> OpState<Rcvr> connect(Rcvr receiver) && {
        return OpState<Rcvr>{std::move(stream_), std::move(init_), std::move(step_),
                             std::move(receiver)};
    }
};

template <async_stream Stream, class F> struct ForEachSender {
    using sender_concept = exec::sender_tag;
    using completion_signatures =
        exec::completion_signatures<exec::set_value_t(), exec::set_error_t(std::exception_ptr),
                                    exec::set_stopped_t()>;

    Stream stream_;
    F func_;

    template <exec::receiver Rcvr> struct OpState {
        using operation_state_concept = exec::operation_state_tag;
        using Value = stream_value_t<Stream>;
        using UpSender = decltype(next(std::declval<Stream &>()));
        using StopToken = exec::stop_token_of_t<exec::env_of_t<Rcvr>>;

        struct Inner {
            using receiver_concept = exec::receiver_tag;
            OpState *self_;
            StopToken token_;

            ForwardStopEnv<Rcvr> get_env() const noexcept { return ForwardStopEnv<Rcvr>{token_}; }

            void set_value(std::optional<Value> item) noexcept {
                OpState *self = self_;
                StopToken token = token_;
                if (!item) {
                    self->inner_op_.reset();
                    exec::set_value(std::move(self->receiver_));
                    return;
                }
                try {
                    std::invoke(self->func_, std::move(*item));
                } catch (...) {
                    self->inner_op_.reset();
                    exec::set_error(std::move(self->receiver_), std::current_exception());
                    return;
                }
                self->inner_op_.reset();
                if (token.stop_requested()) {
                    exec::set_stopped(std::move(self->receiver_));
                    return;
                }
                if (self->in_frame_) {
                    self->repeat_ = true;
                } else {
                    self->pull(token);
                }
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

        Stream stream_;
        F func_;
        Rcvr receiver_;
        OpSlot<exec::connect_result_t<UpSender, Inner>> inner_op_;
        bool in_frame_{false};
        bool repeat_{false};

        void pull(StopToken token) noexcept {
            do {
                repeat_ = false;
                inner_op_.emplace(next(stream_), Inner{this, token});
                in_frame_ = true;
                exec::start(*inner_op_);
                in_frame_ = false;
            } while (repeat_);
        }

        void start() noexcept {
            auto token = exec::get_stop_token(exec::get_env(receiver_));
            if (token.stop_requested()) {
                exec::set_stopped(std::move(receiver_));
                return;
            }
            pull(token);
        }
    };

    template <exec::receiver Rcvr> OpState<Rcvr> connect(Rcvr receiver) && {
        return OpState<Rcvr>{std::move(stream_), std::move(func_), std::move(receiver)};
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

    template <exec::receiver Rcvr> struct OpState {
        using operation_state_concept = exec::operation_state_tag;
        using UpSender = decltype(next(std::declval<Stream &>()));

        Stream stream_;
        Rcvr receiver_;
        OpSlot<exec::connect_result_t<UpSender, Rcvr>> inner_op_;

        void start() noexcept {
            inner_op_.emplace(next(stream_), std::move(receiver_));
            exec::start(*inner_op_);
        }
    };

    template <exec::receiver Rcvr> OpState<Rcvr> connect(Rcvr receiver) && {
        return OpState<Rcvr>{std::move(stream_), std::move(receiver)};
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

template <async_stream S, class Acc, class F> auto async_fold(S stream, Acc init, F func) {
    using Value = stream_value_t<S>;
    struct Step {
        std::decay_t<F> func;
        void operator()(Acc &acc, Value &&item) {
            acc = std::invoke(func, std::move(acc), std::move(item));
        }
    };
    return detail::FoldSender<S, Acc, Step>{std::move(stream), std::move(init),
                                            Step{std::move(func)}};
}

template <async_stream S> auto collect(S stream) {
    using Value = stream_value_t<S>;
    struct Step {
        void operator()(std::vector<Value> &out, Value &&item) const {
            out.push_back(std::move(item));
        }
    };
    return detail::FoldSender<S, std::vector<Value>, Step>{std::move(stream), {}, Step{}};
}

template <async_stream S> auto count(S stream) {
    using Value = stream_value_t<S>;
    struct Step {
        void operator()(std::size_t &total, Value &&) const noexcept { ++total; }
    };
    return detail::FoldSender<S, std::size_t, Step>{std::move(stream), 0, Step{}};
}

template <async_stream S> auto first(S stream) {
    return detail::FirstSender<S>{std::move(stream)};
}

#if EXEC_CONDUIT_HAS_TASK && EXEC_CONDUIT_HAS_ASYNC_SCOPE

// ---------------------------------------------------------------------------
// subscribe (push-based consumption)
// ---------------------------------------------------------------------------

namespace detail {

struct SubscribeShared {
    // 后台循环的结构化并发：循环 task 在此 spawn，因此挂起的订阅不会占用
    // 任何线程。该 task 持有指向本状态的 shared_ptr，使 scope 恰好存活到
    // 最后一个循环退出；销毁仍有未完成操作的 scope 是未定义行为，这种
    // 所有权关系使该情形不可能出现。
    exec::async_scope scope;
    std::mutex mutex;
    // 无人处理的错误：默认 on_error 把它们存到这里，使其在 on_empty() 处
    // 浮现而不是终止进程（此版 stdexec 会在 async_scope 子任务失败时终止，
    // 因此循环自身绝不能以错误完成）。
    std::exception_ptr background_error;
};

// 默认错误策略的标签：把失败存起来供 on_empty() 使用。
struct StoreForJoin {};

struct SubscribeNoop {
    void operator()() const noexcept {}
};

template <async_stream S, class OnNext, class OnDone, class OnError>
exec::task<void> subscribe_loop(S stream, std::shared_ptr<SubscribeShared> alive, OnNext on_next,
                                   OnDone on_done, OnError on_error) {
    // 把失败路由到显式处理器，或在默认策略下送到汇合点。绝不抛出：被 spawn
    // 的 task 必须以值完成（见 SubscribeShared）。
    auto report = [&](std::exception_ptr error) noexcept {
        if constexpr (std::same_as<OnError, StoreForJoin>) {
            std::lock_guard lock(alive->mutex);
            if (!alive->background_error) {
                alive->background_error = error;
            }
        } else {
            try {
                on_error(error);
            } catch (...) {
                std::lock_guard lock(alive->mutex);
                if (!alive->background_error) {
                    alive->background_error = std::current_exception();
                }
            }
        }
    };
    try {
        while (auto item = co_await exec_conduit::next(stream)) {
            try {
                on_next(std::move(*item));
            } catch (...) {
                report(std::current_exception());
                co_return;
            }
        }
        try {
            on_done();
        } catch (...) {
            report(std::current_exception());
        }
    } catch (...) {
        report(std::current_exception());
    }
    co_return;
}

} // namespace detail

// 活的推送式订阅：值到达时被投递给 on_next（后台逐个拉取，因此慢回调会
// 自然对有界源形成背压），正常结束时触发 on_done，首次失败时 on_error
// 触发一次。回调运行在完成各次 pull 的线程上，因此当源会在多个线程上完成
// 时（例如位于 async_merge 之后），回调必须是线程安全的。
//
// 销毁订阅（或调用 unsubscribe()）会请求 stop：未完成的 pull 以 set_stopped
// 完成，不再触发任何回调，后台循环退出。需要汇合语义请 await on_empty()；
// 在默认错误策略下它会在那里重抛已存储的失败。
template <class OnNext, class OnDone, class OnError> class Subscription {
  public:
    template <async_stream S>
    Subscription(S &&stream, OnNext on_next, OnDone on_done, OnError on_error)
        : shared_(std::make_shared<detail::SubscribeShared>()) {
        shared_->scope.spawn(detail::subscribe_loop(std::forward<S>(stream), shared_,
                                                    std::move(on_next), std::move(on_done),
                                                    std::move(on_error)));
    }

    Subscription(const Subscription &) = delete;
    Subscription &operator=(const Subscription &) = delete;
    Subscription(Subscription &&) noexcept = default;
    Subscription &operator=(Subscription &&) noexcept = default;

    // 从不阻塞。本函数返回后不会再触发回调；后台循环在其未完成的 pull
    // 观察到 stop 后退出。销毁订阅会隐式取消订阅。
    ~Subscription() { unsubscribe(); }

    void unsubscribe() noexcept {
        if (shared_) {
            shared_->scope.request_stop();
        }
    }

    // 后台循环退出后完成的 sender（在默认错误策略下还会重抛已存储的失败）。
    // 不要在已被移动的订阅上调用。
    auto on_empty() {
        return shared_->scope.on_empty() | exec::then([shared = shared_] {
                   std::exception_ptr error;
                   {
                       std::lock_guard lock(shared->mutex);
                       error = shared->background_error;
                   }
                   if (error) {
                       std::rethrow_exception(error);
                   }
               });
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

#endif // EXEC_CONDUIT_HAS_TASK && EXEC_CONDUIT_HAS_ASYNC_SCOPE

// ---------------------------------------------------------------------------
// 类型擦除流（编译防火墙 / 异构存储）
// ---------------------------------------------------------------------------

namespace detail {

// 类型擦除的 pull sender：与所有流 pull 一样，以条目、流结束、错误或
// stopped 完成。协程 task 在此不可用：此版 stdexec 的 task 类型没有
// connect() 成员，只能通过协程 await 机制连接，因此扇入子任务永远无法把它
// 接到自定义 receiver 上。类型擦除的 sender 则直接与任意 receiver 连接。
// 额外声明了 stop-token 查询，使取消能穿过类型擦除传到具体操作（否则内部
// 操作只会观察到 never_stop_token，挂起的 pull 永远无法被取消）。
template <channel_value T>
using AnyPullSender = AnySender<std::optional<T>>;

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
        : impl_(std::make_shared<Model<std::remove_cvref_t<S>>>(std::move(stream))) {}

    AnyAsyncStream(const AnyAsyncStream &) = delete;
    AnyAsyncStream &operator=(const AnyAsyncStream &) = delete;
    AnyAsyncStream(AnyAsyncStream &&) noexcept = default;
    AnyAsyncStream &operator=(AnyAsyncStream &&) noexcept = default;

    detail::AnyPullSender<T> next() { return impl_->pull(); }

  private:
    std::shared_ptr<Concept> impl_;
};

template <async_stream S> AnyAsyncStream<stream_value_t<S>> erase_stream(S &&stream) {
    return AnyAsyncStream<stream_value_t<S>>(std::forward<S>(stream));
}

template <channel_value T> AnyAsyncStream<T> erase_stream(AnyAsyncStream<T> &&stream) {
    return std::move(stream);
}

// ---------------------------------------------------------------------------
// StreamMap：基于就绪状态对具名流做扇入
// ---------------------------------------------------------------------------
//
// tokio::StreamMap 风格的多路复用，无需线程、通道或 scheduler：一次 next()
// 调用同时对每个已注册源发起一次 pull，最先完成的源胜出。任意源产生的值或
// 错误都会立即完成该 pull（其余源上未完成的 pull 经 stop token 取消）；某个
// 源的流结束只计入结束计数，等到所有源都结束后才交付结束（已结束的源在后续
// 轮次中只是内联地立即完成）。
//
// 每个 map 同一时刻最多只能有一个未完成的 next()，且在 pull 未完成期间不得
// 修改 map（insert/remove）。

template <channel_value T> class StreamMap {
  public:
    using value_type = std::pair<std::string, T>;

    StreamMap() = default;
    StreamMap(const StreamMap &) = delete;
    StreamMap &operator=(const StreamMap &) = delete;
    StreamMap(StreamMap &&) noexcept = default;
    StreamMap &operator=(StreamMap &&) noexcept = default;

    // 插入或替换注册在 key 下的流。任意（单一）值类型的流都可接受；插入
    // 时会做类型擦除。
    template <async_stream S>
        requires std::same_as<stream_value_t<S>, T>
    void insert(std::string key, S stream) {
        remove(key);
        entries_.push_back(Entry{std::move(key), AnyAsyncStream<T>(std::move(stream))});
    }

    // 移除注册在 key 下的流。返回其原本是否存在。
    bool remove(const std::string &key) {
        const auto end = entries_.end();
        const auto found = std::find_if(entries_.begin(), end,
                                        [&](const Entry &entry) { return entry.key == key; });
        if (found == end) {
            return false;
        }
        entries_.erase(found);
        return true;
    }

    bool contains(const std::string &key) const {
        return std::any_of(entries_.begin(), entries_.end(),
                           [&](const Entry &entry) { return entry.key == key; });
    }

    std::size_t size() const { return entries_.size(); }

    bool empty() const { return entries_.empty(); }

    auto next() { return MapNextSender{this}; }

  private:
    struct Entry {
        std::string key;
        AnyAsyncStream<T> stream;
    };

    std::vector<Entry> entries_;

    struct MapNextSender {
        using sender_concept = exec::sender_tag;
        using completion_signatures =
            exec::completion_signatures<exec::set_value_t(std::optional<value_type>),
                                           exec::set_error_t(std::exception_ptr),
                                           exec::set_stopped_t()>;

        StreamMap *map_;

        template <exec::receiver Rcvr> struct OpState {
            using operation_state_concept = exec::operation_state_tag;

            // 前向声明：Shared 只按指针跟踪未完成的落败者（见 pending）；
            // 子操作状态定义在下方。
            struct ChildOp;

            // 每次 pull 的共享状态。按引用计数持有：map 操作持有一个引用，
            // 每个未完成的子 pull 各持有一个。子任务从不触碰 map 操作（胜者
            // 交付后下游可能立刻销毁它），只触碰本状态；由裁决者直接销毁
            // 落败者（见下）。
            struct Shared {
                std::mutex mutex;
                enum class Outcome : unsigned char { kRacing, kValue, kEnd, kError, kCancelled };
                Outcome outcome{Outcome::kRacing};
                // 由把状态从 kRacing 迁出的那一方恰好移出一次：胜者用它交付，
                // 放弃路径把它丢弃。只会被移动构造，绝不移动赋值：stdexec
                // 的 receiver 不要求可移动赋值。
                std::optional<Rcvr> receiver;
                std::size_t total{0};
                std::size_t finished{0};
                // 未完成的子 pull。裁决者（胜者、放弃路径或外层 stop）直接
                // 销毁落败者，而不是用 stop 唤醒它们：在 stop 回调里同步
                // 删除自己的 operation state 会在
                // inplace_stop_source::request_stop 内部造成 use-after-free
                // （回调返回后源会被重新加锁，而嵌套交付又会去锁一个由刚被
                // 删除的子任务持有的内部源）。由 mutex 保护。
                std::vector<ChildOp *> pending;
                // 供下方子环境使用的 token 源。从不发起请求：取消通过直接
                // 销毁落败者完成，因此不会有任何子 stop 回调被触发。
                exec::inplace_stop_source stop;
            };

            struct ChildEnv {
                exec::inplace_stop_token token;
                auto query(exec::get_stop_token_t) const noexcept { return token; }
            };

            // 某个源上的一个未完成 pull。堆分配且自删除：map 操作销毁后，
            // 仍在飞行中的落败者完成处理必须运行在有效内存上，因此子任务
            // 不能内嵌在 map 的 operation state 里。
            struct ChildOp {
                using UpSender = detail::AnyPullSender<T>;

                struct Inner {
                    // 注意：此处不加引用限定。擦除后的 pull sender 以左值调用
                    // 被包装的 receiver，而普通 sender 以右值调用；不加限定
                    // 的完成处理可同时接受两者。
                    using receiver_concept = exec::receiver_tag;
                    ChildOp *self_;
                    exec::inplace_stop_token token_;
                    ChildEnv get_env() const noexcept {
                        return ChildEnv{token_};
                    }
                    void set_value(std::optional<T> item) noexcept {
                        self_->on_value(std::move(item));
                    }
                    void set_error(std::exception_ptr error) noexcept {
                        self_->on_error(std::move(error));
                    }
                    void set_stopped() noexcept { self_->on_stopped(); }
                };

                std::shared_ptr<Shared> shared_;
                std::string key_;
                detail::OpSlot<exec::connect_result_t<UpSender, Inner>> op_;

                void start_pull(UpSender sender) {
                    op_.emplace(std::move(sender), Inner{this, shared_->stop.get_token()});
                    exec::start(*op_);
                }

                void remove_from_pending() noexcept {
                    // 调用方需持有 shared_->mutex。
                    auto &pending = shared_->pending;
                    for (auto it = pending.begin(); it != pending.end(); ++it) {
                        if (*it == this) {
                            pending.erase(it);
                            return;
                        }
                    }
                }

                void on_value(std::optional<T> item) noexcept {
                    // 单次交付的认领是排他的：只有一条路径能观察到 kRacing，
                    // 因此认领后（不持锁）移出 receiver 不存在竞争。receiver
                    // 只会被移动构造，绝不移动赋值（见 Shared）。
                    bool claimed = false;
                    std::optional<value_type> result;
                    std::vector<ChildOp *> losers;
                    {
                        std::lock_guard lock(shared_->mutex);
                        remove_from_pending();
                        if (shared_->outcome == Shared::Outcome::kRacing) {
                            if (!item) {
                                // 一个源结束了：只有所有源都结束 map 才结束；
                                // 其余源继续竞争，本子任务到此完成。
                                if (++shared_->finished >= shared_->total) {
                                    shared_->outcome = Shared::Outcome::kEnd;
                                    claimed = true;
                                }
                            } else {
                                shared_->outcome = Shared::Outcome::kValue;
                                result.emplace(std::move(key_), std::move(*item));
                                claimed = true;
                            }
                        }
                        if (claimed) {
                            losers = std::move(shared_->pending);
                        }
                    }
                    if (!claimed) {
                        delete this;
                        return;
                    }
                    // 交付前先销毁落败者：它们的 pull 可能借用 map 中的条目，
                    // 而本次 pull 完成后下游可能修改 map。销毁挂起的 pull 会
                    // 取消其等待且不触发完成（通道会校验等待槽位的地址，该
                    // 地址随子任务一同失效）。
                    for (auto *loser : losers) {
                        delete loser;
                    }
                    std::optional<Rcvr> receiver(std::move(shared_->receiver));
                    if (result) {
                        exec::set_value(std::move(*receiver), std::move(result));
                    } else {
                        exec::set_value(std::move(*receiver), std::optional<value_type>());
                    }
                    delete this;
                }

                void on_error(std::exception_ptr error) noexcept {
                    bool claimed = false;
                    std::vector<ChildOp *> losers;
                    {
                        std::lock_guard lock(shared_->mutex);
                        remove_from_pending();
                        if (shared_->outcome == Shared::Outcome::kRacing) {
                            shared_->outcome = Shared::Outcome::kError;
                            claimed = true;
                        }
                        if (claimed) {
                            losers = std::move(shared_->pending);
                        }
                    }
                    if (!claimed) {
                        delete this;
                        return;
                    }
                    for (auto *loser : losers) {
                        delete loser;
                    }
                    std::optional<Rcvr> receiver(std::move(shared_->receiver));
                    exec::set_error(std::move(*receiver), std::move(error));
                    delete this;
                }

                void on_stopped() noexcept {
                    // 现在没人会请求共享 stop（取消改为直接销毁落败者），因此
                    // 任何子任务都不应被 stopped。防御性地摘除并保持静默。
                    {
                        std::lock_guard lock(shared_->mutex);
                        remove_from_pending();
                    }
                    delete this;
                }
            };

            struct StopFn {
                OpState *self_;
                void operator()() const noexcept { self_->on_stop(); }
            };

            using StopToken = exec::stop_token_of_t<exec::env_of_t<Rcvr>>;
            using StopCallback = exec::stop_callback_for_t<StopToken, StopFn>;

            StreamMap *map_;
            Rcvr receiver_;
            std::shared_ptr<Shared> shared_;
            // 声明在最后以便最先析构：注销可能阻塞到在飞的回调返回，而该
            // 回调会触碰上面的成员。在自身回调执行期间销毁它是安全的：
            // request_stop 会先摘除回调再运行它们。
            std::optional<StopCallback> stop_callback_;

            OpState(StreamMap *map, Rcvr receiver) : map_(map), receiver_(std::move(receiver)) {}

            OpState(const OpState &) = delete;
            OpState &operator=(const OpState &) = delete;

            ~OpState() {
                // 放弃仍在竞争的 pull：收回 receiver（下游已消失，不能再向它
                // 交付任何东西），并直接销毁挂起的落败者。销毁挂起的 pull 会
                // 取消其等待且不触发完成。除非嵌套交付仍持有一个引用，否则
                // Shared 随这最后一个引用一同销毁（见下）。
                if (shared_) {
                    std::vector<ChildOp *> losers;
                    {
                        std::lock_guard lock(shared_->mutex);
                        if (shared_->outcome == Shared::Outcome::kRacing) {
                            shared_->outcome = Shared::Outcome::kCancelled;
                            shared_->receiver.reset();
                        }
                        losers = std::move(shared_->pending);
                    }
                    for (auto *loser : losers) {
                        delete loser;
                    }
                }
            }

            void start() noexcept {
                auto token = exec::get_stop_token(exec::get_env(receiver_));
                if (token.stop_requested()) {
                    exec::set_stopped(std::move(receiver_));
                    return;
                }
                shared_ = std::make_shared<Shared>();
                shared_->receiver.emplace(std::move(receiver_));
                stop_callback_.emplace(token, StopFn{this});
                // 本地锚点：同步源可能内联胜出，并让下游在交付过程中销毁本
                // operation state。下面的堆状态通过这个本地引用保持存活，
                // 而 map 对象按契约比 pull 活得更久，因此下面的循环绝不会
                // 触碰已失效的内存（从成员函数返回是安全的）。
                auto shared = shared_;
                {
                    std::lock_guard abandon_check(shared->mutex);
                    if (shared->outcome != Shared::Outcome::kRacing) {
                        // 在任何子任务启动前 stop 已经胜出。
                        return;
                    }
                }
                if (map_->entries_.empty()) {
                    finish_empty();
                    return;
                }
                shared->total = map_->entries_.size();
                for (auto &entry : map_->entries_) {
                    {
                        std::lock_guard won_check(shared->mutex);
                        if (shared->outcome != Shared::Outcome::kRacing) {
                            // 已有内联胜者完成交付。
                            return;
                        }
                    }
                    auto *child = new ChildOp{shared, entry.key};
                    {
                        std::lock_guard track(shared->mutex);
                        shared->pending.push_back(child);
                    }
                    // entry.stream.next() 借用 entry 中的流；map 必须比该
                    // pull 活得更久（单次未完成 pull 契约）。
                    child->start_pull(entry.stream.next());
                }
            }

          private:
            void finish_empty() noexcept {
                bool claimed = false;
                {
                    std::lock_guard lock(shared_->mutex);
                    if (shared_->outcome == Shared::Outcome::kRacing) {
                        shared_->outcome = Shared::Outcome::kEnd;
                        claimed = true;
                    }
                }
                stop_callback_.reset();
                if (!claimed) {
                    return;
                }
                std::optional<Rcvr> receiver(std::move(shared_->receiver));
                exec::set_value(std::move(*receiver), std::optional<value_type>());
            }
            void on_stop() noexcept {
                if (!shared_) {
                    return;
                }
                std::vector<ChildOp *> losers;
                bool claimed = false;
                {
                    std::lock_guard lock(shared_->mutex);
                    if (shared_->outcome == Shared::Outcome::kRacing) {
                        shared_->outcome = Shared::Outcome::kCancelled;
                        claimed = true;
                    }
                    losers = std::move(shared_->pending);
                }
                for (auto *loser : losers) {
                    delete loser;
                }
                if (!claimed) {
                    return;
                }
                std::optional<Rcvr> receiver(std::move(shared_->receiver));
                exec::set_stopped(std::move(*receiver));
            }
        };

        template <exec::receiver Rcvr> OpState<Rcvr> connect(Rcvr receiver) && {
            return OpState<Rcvr>(map_, std::move(receiver));
        }
    };
};

} // namespace exec_conduit
