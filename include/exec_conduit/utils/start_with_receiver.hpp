#pragma once

#include <exec_conduit/exec_compat.hpp>

#include <exception>
#include <type_traits>
#include <utility>

namespace exec_conduit {

// Connects `sndr` to `rcvr` on a heap-allocated operation state and starts it.
// The operation state deletes itself when any completion signal fires,
// forwarding all three channels (set_value, set_error, set_stopped) and
// propagating the receiver's environment.
template <exec::sender S, typename Rcvr> void start_with_receiver(S &&sndr, Rcvr rcvr);

namespace detail {

template <typename Rcvr> struct StartWithReceiverOpBase {
    virtual ~StartWithReceiverOpBase() = default;

    Rcvr rcvr_;

    explicit StartWithReceiverOpBase(Rcvr rcvr) : rcvr_(std::move(rcvr)) {}
};

template <typename Rcvr> struct StartWithReceiverReceiver {
    using receiver_concept = exec::receiver_tag;

    StartWithReceiverOpBase<Rcvr> *op_;

    // Intentionally unqualified so both lvalue and rvalue calls from erased
    // senders are accepted.
    template <class... As> void set_value(As &&...as) noexcept {
        std::move(op_->rcvr_).set_value(std::forward<As>(as)...);
        delete op_;
    }

    void set_error(std::exception_ptr error) noexcept {
        std::move(op_->rcvr_).set_error(std::move(error));
        delete op_;
    }

    void set_stopped() noexcept {
        std::move(op_->rcvr_).set_stopped();
        delete op_;
    }

    auto get_env() const noexcept {
        if constexpr (requires { op_->rcvr_.get_env(); }) {
            return op_->rcvr_.get_env();
        } else {
            return exec::env<>{};
        }
    }
};

template <exec::sender S, typename Rcvr>
struct StartWithReceiverOp : StartWithReceiverOpBase<Rcvr> {
    using Receiver = StartWithReceiverReceiver<Rcvr>;
    using OpState = decltype(exec::connect(std::declval<S>(), std::declval<Receiver>()));

    OpState op_;

    StartWithReceiverOp(S sndr, Rcvr rcvr)
        : StartWithReceiverOpBase<Rcvr>(std::move(rcvr)),
          op_(exec::connect(std::move(sndr), Receiver{this})) {}

    StartWithReceiverOp(const StartWithReceiverOp &) = delete;
    StartWithReceiverOp(StartWithReceiverOp &&) = delete;
    StartWithReceiverOp &operator=(const StartWithReceiverOp &) = delete;
    StartWithReceiverOp &operator=(StartWithReceiverOp &&) = delete;
};

} // namespace detail

template <exec::sender S, typename Rcvr> void start_with_receiver(S &&sndr, Rcvr rcvr) {
    using Op = detail::StartWithReceiverOp<std::decay_t<S>, std::decay_t<Rcvr>>;
    auto *state = new Op(std::forward<S>(sndr), std::move(rcvr));
    exec::start(state->op_);
}

} // namespace exec_conduit
