#pragma once

#include <exec_conduit/channel_concepts.hpp>
#include <exec_conduit/exec_compat.hpp>

#include <atomic>
#include <concepts>
#include <cstdint>
#include <exception>
#include <optional>
#include <type_traits>
#include <utility>

namespace exec_conduit::oneshot {

template <channel_value T> class Sender;
template <channel_value T> class Receiver;

template <channel_value T> struct Channel {
    Sender<T> sender;
    Receiver<T> receiver;
};

// Lock-free single-word atomic state machine with intrusive refcounting
// (no std::mutex, no std::shared_ptr control block or virtual destructor;
// Sender, Receiver, and OpState each hold a single raw pointer).
template <channel_value T> struct State {
    static constexpr std::uint8_t kSettled = 1u << 0;
    static constexpr std::uint8_t kWaiting = 1u << 1;
    static constexpr std::uint8_t kDetached = 1u << 2;
    static constexpr std::uint8_t kWriting = 1u << 3;
    static constexpr std::uint8_t kStopReq = 1u << 4;

    enum class Status : unsigned char { kEmpty, kValue, kError };

    // Starts at 2: one ref for Sender, one ref for Receiver (transferred to OpState).
    std::atomic<std::uint32_t> refs{2};
    std::atomic<std::uint8_t> flags{0};
    Status status{Status::kEmpty};
    std::optional<T> value;
    std::exception_ptr error;
    void *waiter{nullptr};
    using DeliverFn = void (*)(void *op, std::optional<T> &&value, std::exception_ptr error,
                               bool is_error);
    DeliverFn deliver{nullptr};

    void release() noexcept {
        if (refs.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            delete this;
        }
    }
};

template <channel_value T> class Sender {
  public:
    Sender() = default;

    explicit Sender(State<T> *state) : state_(state) {}

    Sender(const Sender &) = delete;
    Sender &operator=(const Sender &) = delete;

    Sender(Sender &&other) noexcept : state_(std::exchange(other.state_, nullptr)) {}

    Sender &operator=(Sender &&other) noexcept {
        if (this != &other) {
            close();
            state_ = std::exchange(other.state_, nullptr);
        }
        return *this;
    }

    ~Sender() { close(); }

    explicit operator bool() const { return state_ != nullptr; }

    bool send(T value) {
        std::optional<T> wrapped(std::move(value));
        return settle(State<T>::Status::kValue, wrapped, nullptr);
    }

    bool send(std::optional<T> &value) { return settle(State<T>::Status::kValue, value, nullptr); }

    bool send_error(std::exception_ptr error) {
        std::optional<T> empty;
        return settle(State<T>::Status::kError, empty, std::move(error));
    }

    void close() {
        std::optional<T> empty;
        (void)settle(State<T>::Status::kValue, empty, nullptr);
    }

    bool receiver_detached() const {
        if (state_ == nullptr) {
            return true;
        }
        return (state_->flags.load(std::memory_order_acquire) & State<T>::kDetached) != 0;
    }

  private:
    bool settle(typename State<T>::Status status, std::optional<T> &value,
                std::exception_ptr error) {
        State<T> *state = state_;
        if (state == nullptr) {
            return false;
        }
        std::uint8_t s = state->flags.load(std::memory_order_acquire);
        for (;;) {
            if (s & (State<T>::kWriting | State<T>::kSettled | State<T>::kDetached)) {
                return false;
            }
            if (state->flags.compare_exchange_weak(
                    s, static_cast<std::uint8_t>(s | State<T>::kWriting),
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                break;
            }
        }
        // Exclusive write ownership acquired. Write payload before publishing kSettled.
        state->status = status;
        state->value = std::move(value);
        state->error = std::move(error);

        const std::uint8_t prev =
            state->flags.fetch_or(State<T>::kSettled, std::memory_order_acq_rel);
        // Transfer pointer out before calling deliver() so we never touch `this` afterward.
        state_ = nullptr;
        if ((prev & State<T>::kWaiting) && !(prev & State<T>::kDetached)) {
            void *waiter = state->waiter;
            typename State<T>::DeliverFn deliver = state->deliver;
            state->waiter = nullptr;
            state->deliver = nullptr;
            deliver(waiter, std::move(state->value), std::move(state->error),
                    status == State<T>::Status::kError);
        }
        state->release();
        return true;
    }

    State<T> *state_{nullptr};
};

template <channel_value T> class Receiver {
  public:
    using sender_concept = exec::sender_tag;
    using completion_signatures =
        exec::completion_signatures<exec::set_value_t(std::optional<T>),
                                    exec::set_error_t(std::exception_ptr),
                                    exec::set_stopped_t()>;

    Receiver() = default;

    explicit Receiver(State<T> *state) : state_(state) {}

    Receiver(const Receiver &) = delete;
    Receiver &operator=(const Receiver &) = delete;

    Receiver(Receiver &&other) noexcept : state_(std::exchange(other.state_, nullptr)) {}

    Receiver &operator=(Receiver &&other) noexcept {
        if (this != &other) {
            if (state_ != nullptr) {
                state_->release();
            }
            state_ = std::exchange(other.state_, nullptr);
        }
        return *this;
    }

    ~Receiver() {
        if (state_ != nullptr) {
            state_->release();
        }
    }

    explicit operator bool() const { return state_ != nullptr; }

    bool is_ready() const {
        if (state_ == nullptr) {
            return true;
        }
        return (state_->flags.load(std::memory_order_acquire) & State<T>::kSettled) != 0;
    }

    template <exec::receiver Rcvr> struct OpState {
        using operation_state_concept = exec::operation_state_tag;

        struct StopFn {
            OpState *self;
            void operator()() const noexcept { self->on_stop(); }
        };

        using StopToken = exec::stop_token_of_t<exec::env_of_t<Rcvr>>;
        using StopCallback = exec::stop_callback_for_t<StopToken, StopFn>;

        State<T> *state_{nullptr};
        Rcvr receiver_;
        // Declared last so it is destroyed first.
        std::optional<StopCallback> stop_callback_;

        OpState(State<T> *state, Rcvr receiver) : state_(state), receiver_(std::move(receiver)) {}

        OpState(const OpState &) = delete;
        OpState &operator=(const OpState &) = delete;

        ~OpState() {
            if (state_ == nullptr) {
                return;
            }
            std::uint8_t s = state_->flags.load(std::memory_order_acquire);
            while ((s & State<T>::kWaiting) && !(s & State<T>::kSettled)) {
                const auto next = static_cast<std::uint8_t>((s & ~State<T>::kWaiting) |
                                                            State<T>::kDetached);
                if (state_->flags.compare_exchange_weak(s, next, std::memory_order_acq_rel,
                                                        std::memory_order_acquire)) {
                    break;
                }
            }
            state_->release();
        }

        static void deliver(void *op, std::optional<T> &&value, std::exception_ptr error,
                            bool is_error) {
            auto *self = static_cast<OpState *>(op);
            self->stop_callback_.reset();
            if (is_error) {
                exec::set_error(std::move(self->receiver_), std::move(error));
            } else {
                exec::set_value(std::move(self->receiver_), std::move(value));
            }
        }

        void start() noexcept {
            if (state_ == nullptr) {
                exec::set_value(std::move(receiver_), std::optional<T>());
                return;
            }
            auto token = exec::get_stop_token(exec::get_env(receiver_));
            if (token.stop_requested()) {
                exec::set_stopped(std::move(receiver_));
                return;
            }

            std::uint8_t s = state_->flags.load(std::memory_order_acquire);
            if (s & State<T>::kSettled) {
                complete_settled();
                return;
            }

            if constexpr (!std::same_as<StopToken, exec::never_stop_token>) {
                stop_callback_.emplace(token, StopFn{this});
            }

            state_->waiter = this;
            state_->deliver = &OpState::deliver;

            s = state_->flags.load(std::memory_order_acquire);
            for (;;) {
                if (s & State<T>::kSettled) {
                    state_->waiter = nullptr;
                    state_->deliver = nullptr;
                    stop_callback_.reset();
                    complete_settled();
                    return;
                }
                if (s & State<T>::kStopReq) {
                    state_->waiter = nullptr;
                    state_->deliver = nullptr;
                    stop_callback_.reset();
                    exec::set_stopped(std::move(receiver_));
                    return;
                }
                if (state_->flags.compare_exchange_weak(
                        s, static_cast<std::uint8_t>(s | State<T>::kWaiting),
                        std::memory_order_acq_rel, std::memory_order_acquire)) {
                    return;
                }
            }
        }

      private:
        void complete_settled() noexcept {
            if (state_->status == State<T>::Status::kError) {
                auto err = std::move(state_->error);
                exec::set_error(std::move(receiver_), std::move(err));
            } else {
                auto val = std::move(state_->value);
                exec::set_value(std::move(receiver_), std::move(val));
            }
        }

        void on_stop() noexcept {
            State<T> *state = state_;
            if (state == nullptr) {
                return;
            }
            std::uint8_t s = state->flags.load(std::memory_order_acquire);
            for (;;) {
                if (s & (State<T>::kSettled | State<T>::kWriting)) {
                    return;
                }
                if (s & State<T>::kWaiting) {
                    const auto next = static_cast<std::uint8_t>((s & ~State<T>::kWaiting) |
                                                                State<T>::kDetached);
                    if (state->flags.compare_exchange_weak(s, next, std::memory_order_acq_rel,
                                                            std::memory_order_acquire)) {
                        exec::set_stopped(std::move(receiver_));
                        return;
                    }
                } else {
                    const auto next = static_cast<std::uint8_t>(s | State<T>::kStopReq);
                    if (state->flags.compare_exchange_weak(s, next, std::memory_order_acq_rel,
                                                            std::memory_order_acquire)) {
                        return;
                    }
                }
            }
        }
    };

    template <exec::receiver Rcvr> OpState<Rcvr> connect(Rcvr receiver) && {
        return OpState<Rcvr>(std::exchange(state_, nullptr), std::move(receiver));
    }

  private:
    State<T> *state_{nullptr};
};

template <channel_value T> Channel<T> channel() {
    auto *state = new State<T>();
    return {Sender<T>{state}, Receiver<T>{state}};
}

} // namespace exec_conduit::oneshot
