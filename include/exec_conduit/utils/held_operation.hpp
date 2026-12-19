#pragma once

#include <exec_conduit/exec_compat.hpp>

#include <memory>
#include <type_traits>
#include <utility>

namespace exec_conduit {

// Holds a connected sender operation state on the heap. Destroying the holder
// destroys the operation state, cancelling in-flight work per the sender's
// cancellation semantics.
template <typename Sender, typename Receiver> struct HeldOperation {
    using Op = decltype(exec::connect(std::declval<Sender>(), std::declval<Receiver>()));

    template <typename S, typename R>
    HeldOperation(S &&sender, R &&receiver)
        : op(exec::connect(std::forward<S>(sender), std::forward<R>(receiver))) {}

    void start() noexcept { exec::start(op); }

    Op op;
};

template <typename Sender, typename Receiver>
std::shared_ptr<HeldOperation<std::decay_t<Sender>, std::decay_t<Receiver>>>
hold_operation(Sender &&sender, Receiver &&receiver) {
    using Held = HeldOperation<std::decay_t<Sender>, std::decay_t<Receiver>>;
    return std::make_shared<Held>(std::forward<Sender>(sender), std::forward<Receiver>(receiver));
}

} // namespace exec_conduit
