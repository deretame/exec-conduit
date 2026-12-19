#pragma once

#include <exec_conduit/channel_concepts.hpp>
#include <exec_conduit/exec_compat.hpp>

#include <atomic>
#include <exception>
#include <memory>
#include <mutex>
#include <optional>
#include <utility>

namespace exec_conduit::oneshot {

template <channel_value T> class Sender;
template <channel_value T> class Receiver;

template <channel_value T> struct Channel {
    Sender<T> sender;
    Receiver<T> receiver;
};

template <channel_value T> struct State {
    mutable std::mutex mutex;
    enum class Status : unsigned char { kEmpty, kValue, kError };
    Status status{Status::kEmpty};
    std::optional<T> value;
    std::exception_ptr error;
    // Waiter operation state and delivery trampoline installed by OpState::start().
    // `waiter` is non-owning: P2300 guarantees the operation state outlives completion.
    void *waiter{nullptr};
    using DeliverFn = void (*)(void *op, std::optional<T> &&value, std::exception_ptr error,
                               bool is_error);
    DeliverFn deliver{nullptr};
    // Set (under `mutex`) when a parked waiter is destroyed or cancelled before
    // completion. Subsequent settle() calls fail instead of storing an unread value.
    bool detached{false};
    std::atomic<bool> settled{false};
};

template <channel_value T> class Sender {
  public:
    Sender() = default;

    explicit Sender(std::shared_ptr<State<T>> state) : state_(std::move(state)) {}

    Sender(const Sender &) = delete;
    Sender &operator=(const Sender &) = delete;

    Sender(Sender &&other) noexcept : state_(std::move(other.state_)) {}

    Sender &operator=(Sender &&other) noexcept {
        if (this != &other) {
            close();
            state_ = std::move(other.state_);
        }
        return *this;
    }

    ~Sender() { close(); }

    explicit operator bool() const { return static_cast<bool>(state_); }

    // Non-blocking. Returns false if already sent, closed, or receiver detached.
    bool send(T value) {
        std::optional<T> wrapped(std::move(value));
        return settle(State<T>::Status::kValue, wrapped, nullptr);
    }

    // Non-blocking. Like send(), but leaves `value` engaged on failure so the
    // caller can reroute instead of dropping it.
    bool send(std::optional<T> &value) { return settle(State<T>::Status::kValue, value, nullptr); }

    // Non-blocking. Completes the receiver with an error. Returns false if
    // already settled or receiver detached.
    bool send_error(std::exception_ptr error) {
        std::optional<T> empty;
        return settle(State<T>::Status::kError, empty, std::move(error));
    }

    // Completes a waiting receiver with an empty optional.
    void close() {
        std::optional<T> empty;
        (void)settle(State<T>::Status::kValue, empty, nullptr);
    }

    // Returns true if the receiver had a parked waiter that was destroyed or
    // cancelled before completion, or if this sender is empty.
    bool receiver_detached() const {
        if (!state_) {
            return true;
        }
        std::lock_guard lock(state_->mutex);
        return state_->detached;
    }

  private:
    bool settle(typename State<T>::Status status, std::optional<T> &value,
                std::exception_ptr error) {
        if (!state_) {
            return false;
        }
        void *waiter = nullptr;
        typename State<T>::DeliverFn deliver = nullptr;
        {
            std::lock_guard lock(state_->mutex);
            if (state_->status != State<T>::Status::kEmpty || state_->detached) {
                return false;
            }
            // Write payload before publishing `settled` under `mutex`.
            state_->status = status;
            state_->value = std::move(value);
            state_->error = std::move(error);
            state_->settled.store(true, std::memory_order_release);
            waiter = state_->waiter;
            deliver = state_->deliver;
            state_->waiter = nullptr;
            state_->deliver = nullptr;
        }
        if (waiter != nullptr && deliver != nullptr) {
            deliver(waiter, std::move(state_->value), std::move(state_->error),
                    status == State<T>::Status::kError);
        }
        state_.reset();
        return true;
    }

    std::shared_ptr<State<T>> state_;
};

template <channel_value T> class Receiver {
  public:
    using sender_concept = exec::sender_tag;
    using completion_signatures =
        exec::completion_signatures<exec::set_value_t(std::optional<T>),
                                    exec::set_error_t(std::exception_ptr),
                                    exec::set_stopped_t()>;

    Receiver() = default;

    explicit Receiver(std::shared_ptr<State<T>> state) : state_(std::move(state)) {}

    Receiver(const Receiver &) = delete;
    Receiver &operator=(const Receiver &) = delete;

    Receiver(Receiver &&) noexcept = default;
    Receiver &operator=(Receiver &&) noexcept = default;

    explicit operator bool() const { return static_cast<bool>(state_); }

    bool is_ready() const {
        if (!state_) {
            return true;
        }
        return state_->settled.load(std::memory_order_acquire);
    }

    template <exec::receiver Rcvr> struct OpState {
        using operation_state_concept = exec::operation_state_tag;

        struct StopFn {
            OpState *self;
            void operator()() const noexcept { self->on_stop(); }
        };

        using StopToken = exec::stop_token_of_t<exec::env_of_t<Rcvr>>;
        using StopCallback = exec::stop_callback_for_t<StopToken, StopFn>;

        std::shared_ptr<State<T>> state_;
        Rcvr receiver_;
        // Observed before parking; guarded by state_->mutex.
        bool stop_requested_{false};
        // Declared last so it is destroyed first (unregistration may wait on an
        // in-flight stop callback touching the members above).
        std::optional<StopCallback> stop_callback_;

        OpState(std::shared_ptr<State<T>> state, Rcvr receiver)
            : state_(std::move(state)), receiver_(std::move(receiver)) {}

        OpState(const OpState &) = delete;
        OpState &operator=(const OpState &) = delete;

        ~OpState() {
            if (state_) {
                std::lock_guard lock(state_->mutex);
                if (state_->waiter == this) {
                    state_->waiter = nullptr;
                    state_->deliver = nullptr;
                    state_->detached = true;
                }
            }
        }

        static void deliver(void *op, std::optional<T> &&value, std::exception_ptr error,
                            bool is_error) {
            auto *self = static_cast<OpState *>(op);
            // Never called while holding state_->mutex; unregister before completing.
            self->stop_callback_.reset();
            if (is_error) {
                exec::set_error(std::move(self->receiver_), std::move(error));
            } else {
                exec::set_value(std::move(self->receiver_), std::move(value));
            }
        }

        void start() noexcept {
            if (!state_) {
                exec::set_value(std::move(receiver_), std::optional<T>());
                return;
            }
            stop_callback_.emplace(exec::get_stop_token(exec::get_env(receiver_)), StopFn{this});
            enum class Outcome : unsigned char { kStopped, kValue, kError, kQueued };
            Outcome outcome;
            std::optional<T> value;
            std::exception_ptr error;
            {
                std::lock_guard lock(state_->mutex);
                if (stop_requested_) {
                    outcome = Outcome::kStopped;
                } else if (state_->settled.load(std::memory_order_acquire)) {
                    if (state_->status == State<T>::Status::kError) {
                        error = state_->error;
                        outcome = Outcome::kError;
                    } else {
                        value = std::move(state_->value);
                        outcome = Outcome::kValue;
                    }
                } else {
                    state_->waiter = this;
                    state_->deliver = &OpState::deliver;
                    outcome = Outcome::kQueued;
                }
            }
            if (outcome != Outcome::kQueued) {
                stop_callback_.reset();
            }
            switch (outcome) {
            case Outcome::kStopped:
                exec::set_stopped(std::move(receiver_));
                return;
            case Outcome::kValue:
                exec::set_value(std::move(receiver_), std::move(value));
                return;
            case Outcome::kError:
                exec::set_error(std::move(receiver_), std::move(error));
                return;
            case Outcome::kQueued:
                return;
            }
        }

      private:
        void on_stop() noexcept {
            auto *state = state_.get();
            if (state == nullptr) {
                return;
            }
            bool fire = false;
            {
                std::lock_guard lock(state->mutex);
                if (state->waiter == this) {
                    state->waiter = nullptr;
                    state->deliver = nullptr;
                    state->detached = true;
                    fire = true;
                } else if (!state->settled.load(std::memory_order_acquire)) {
                    stop_requested_ = true;
                }
            }
            if (fire) {
                exec::set_stopped(std::move(receiver_));
            }
        }
    };

    template <exec::receiver Rcvr> OpState<Rcvr> connect(Rcvr receiver) && {
        return OpState<Rcvr>(std::move(state_), std::move(receiver));
    }

  private:
    std::shared_ptr<State<T>> state_;
};

template <channel_value T> Channel<T> channel() {
    auto state = std::make_shared<State<T>>();
    return {Sender<T>{state}, Receiver<T>{state}};
}

} // namespace exec_conduit::oneshot
