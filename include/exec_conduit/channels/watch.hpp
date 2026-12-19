#pragma once

#include <exec_conduit/channel_concepts.hpp>
#include <exec_conduit/exec_compat.hpp>

#include <atomic>
#include <concepts>
#include <cstdint>
#include <exception>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <type_traits>
#include <utility>

// Sender-native single-producer, multi-consumer latest-value channel
// (tokio::watch style). New receivers start having already seen the current
// version, so the first pull parks until the next update (use mark_changed()
// to observe the current value immediately).

namespace exec_conduit::watch {

template <typename T>
concept watch_value = channel_value<T> && std::copyable<T>;

namespace detail {

template <typename T,
          bool = std::is_trivially_copyable_v<T> && std::is_default_constructible_v<T> &&
                 std::is_copy_constructible_v<T> && std::is_copy_assignable_v<T>>
struct is_atomic_watch_fast : std::false_type {};

template <typename T>
struct is_atomic_watch_fast<T, true> : std::bool_constant<std::atomic<T>::is_always_lock_free> {};

template <typename T> inline constexpr bool kWatchAtomicFastPath = is_atomic_watch_fast<T>::value;

struct EmptyAtomicSlot {};

} // namespace detail

template <watch_value T> class Receiver;
template <watch_value T> class Sender;

template <watch_value T> struct Channel {
    Sender<T> sender;
    Receiver<T> receiver;
};

template <watch_value T> struct State {
    struct WaitNode {
        WaitNode *prev = nullptr;
        WaitNode *next = nullptr;
        enum class Stage : unsigned char { kInit, kQueued, kDone, kStopped, kGone };
        Stage stage = Stage::kInit;
        const std::uint64_t *owner = nullptr;
        std::uint64_t seen = 0;
        bool closed = false;
        virtual void complete() noexcept = 0;
    };

    mutable std::mutex mutex;
    T current;
    using AtomicSlot = std::conditional_t<detail::kWatchAtomicFastPath<T>, std::atomic<T>,
                                          detail::EmptyAtomicSlot>;
#if defined(_MSC_VER)
    [[msvc::no_unique_address]] AtomicSlot atomic_current{};
#else
    [[no_unique_address]] AtomicSlot atomic_current{};
#endif
    std::uint64_t version = 1;
    bool closed = false;
    WaitNode *park_head = nullptr;
    WaitNode *park_tail = nullptr;

    explicit State(T initial) : current(std::move(initial)) {
        if constexpr (detail::kWatchAtomicFastPath<T>) {
            atomic_current.store(current, std::memory_order_relaxed);
        }
    }

    std::optional<T> borrow() const {
        if constexpr (detail::kWatchAtomicFastPath<T>) {
            return atomic_current.load(std::memory_order_acquire);
        } else {
            std::lock_guard lock(mutex);
            return current;
        }
    }

    void link(WaitNode *node) {
        node->prev = park_tail;
        node->next = nullptr;
        if (park_tail != nullptr) {
            park_tail->next = node;
        } else {
            park_head = node;
        }
        park_tail = node;
    }

    void unlink(WaitNode *node) {
        if (node->prev != nullptr) {
            node->prev->next = node->next;
        } else {
            park_head = node->next;
        }
        if (node->next != nullptr) {
            node->next->prev = node->prev;
        } else {
            park_tail = node->prev;
        }
        node->prev = node->next = nullptr;
    }

    bool store(T value) {
        WaitNode *pending = nullptr;
        {
            std::lock_guard lock(mutex);
            if (closed) {
                return false;
            }
            current = std::move(value);
            if constexpr (detail::kWatchAtomicFastPath<T>) {
                atomic_current.store(current, std::memory_order_release);
            }
            ++version;
            // Detach the entire wait list without heap allocation.
            pending = park_head;
            park_head = park_tail = nullptr;
            for (auto *node = pending; node != nullptr; node = node->next) {
                node->stage = WaitNode::Stage::kDone;
            }
        }
        while (pending != nullptr) {
            auto *node = pending;
            pending = pending->next;
            node->prev = node->next = nullptr;
            node->complete();
        }
        return true;
    }

    void close() {
        WaitNode *pending = nullptr;
        {
            std::lock_guard lock(mutex);
            if (closed) {
                return;
            }
            closed = true;
            pending = park_head;
            park_head = park_tail = nullptr;
            for (auto *node = pending; node != nullptr; node = node->next) {
                node->stage = WaitNode::Stage::kDone;
                node->closed = true;
            }
        }
        while (pending != nullptr) {
            auto *node = pending;
            pending = pending->next;
            node->prev = node->next = nullptr;
            node->complete();
        }
    }
};

template <watch_value T, exec::receiver Rcvr> class WaitOpState : public State<T>::WaitNode {
    using Node = typename State<T>::WaitNode;

    struct StopFn {
        WaitOpState *self;
        void operator()() const noexcept { self->on_stop(); }
    };

    using StopToken = exec::stop_token_of_t<exec::env_of_t<Rcvr>>;
    using StopCallback = exec::stop_callback_for_t<StopToken, StopFn>;

  public:
    using operation_state_concept = exec::operation_state_tag;

    WaitOpState(std::shared_ptr<State<T>> state, std::uint64_t *seen, Rcvr receiver)
        : state_(std::move(state)), seen_(seen), receiver_(std::move(receiver)) {
        this->owner = seen;
    }

    WaitOpState(const WaitOpState &) = delete;
    WaitOpState &operator=(const WaitOpState &) = delete;

    ~WaitOpState() {
        if (state_) {
            std::lock_guard lock(state_->mutex);
            if (this->stage == Node::Stage::kQueued) {
                state_->unlink(this);
                this->stage = Node::Stage::kGone;
            }
        }
    }

    void complete() noexcept override {
        stop_callback_.reset();
        auto *state = state_.get();
        std::optional<T> out;
        if (state != nullptr) {
            std::lock_guard lock(state->mutex);
            if (seen_ != nullptr && *seen_ < state->version) {
                out = state->current;
                *seen_ = state->version;
            }
        }
        exec::set_value(std::move(receiver_), std::move(out));
    }

    void start() noexcept {
        auto *state = state_.get();
        if (state == nullptr || seen_ == nullptr) {
            exec::set_value(std::move(receiver_), std::optional<T>());
            return;
        }
        auto token = exec::get_stop_token(exec::get_env(receiver_));
        if (token.stop_requested()) {
            exec::set_stopped(std::move(receiver_));
            return;
        }
        enum class Outcome : unsigned char { kValue, kClosed, kViolation, kQueued, kStopped };
        Outcome outcome = Outcome::kQueued;
        std::optional<T> out;
        auto try_read_locked = [&]() -> Outcome {
            this->seen = *seen_;
            if (*seen_ < state->version) {
                out = state->current;
                *seen_ = state->version;
                return Outcome::kValue;
            }
            if (state->closed) {
                return Outcome::kClosed;
            }
            for (auto *node = state->park_head; node != nullptr; node = node->next) {
                if (node != this && node->owner != nullptr && node->owner == this->owner) {
                    return Outcome::kViolation;
                }
            }
            return Outcome::kQueued;
        };
        // Fast path: avoid stop_callback_ register/unregister when a new version is ready.
        {
            std::lock_guard lock(state->mutex);
            outcome = try_read_locked();
            if constexpr (std::same_as<StopToken, exec::never_stop_token>) {
                if (outcome == Outcome::kQueued) {
                    this->stage = Node::Stage::kQueued;
                    state->link(this);
                }
            }
        }
        if (outcome == Outcome::kQueued) {
            if constexpr (!std::same_as<StopToken, exec::never_stop_token>) {
                stop_callback_.emplace(token, StopFn{this});
                {
                    std::lock_guard lock(state->mutex);
                    if (stop_requested_) {
                        outcome = Outcome::kStopped;
                    } else {
                        outcome = try_read_locked();
                        if (outcome == Outcome::kQueued) {
                            this->stage = Node::Stage::kQueued;
                            state->link(this);
                        }
                    }
                }
                if (outcome != Outcome::kQueued) {
                    stop_callback_.reset();
                }
            }
        }
        switch (outcome) {
        case Outcome::kValue:
            exec::set_value(std::move(receiver_), std::move(out));
            return;
        case Outcome::kClosed:
            exec::set_value(std::move(receiver_), std::optional<T>());
            return;
        case Outcome::kViolation:
            exec::set_error(std::move(receiver_),
                            std::make_exception_ptr(std::logic_error(
                                "exec_conduit::watch: concurrent wait on a "
                                "single-consumer Receiver")));
            return;
        case Outcome::kStopped:
            exec::set_stopped(std::move(receiver_));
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
            if (this->stage == Node::Stage::kQueued) {
                state->unlink(this);
                this->stage = Node::Stage::kStopped;
                fire = true;
            } else if (this->stage == Node::Stage::kInit) {
                stop_requested_ = true;
            }
        }
        if (fire) {
            exec::set_stopped(std::move(receiver_));
        }
    }

    std::shared_ptr<State<T>> state_;
    std::uint64_t *seen_;
    Rcvr receiver_;
    bool stop_requested_ = false;
    // Declared last so it is destroyed first.
    std::optional<StopCallback> stop_callback_;
};

template <watch_value T> class ChangeSender {
  public:
    using sender_concept = exec::sender_tag;
    using completion_signatures =
        exec::completion_signatures<exec::set_value_t(std::optional<T>),
                                    exec::set_error_t(std::exception_ptr),
                                    exec::set_stopped_t()>;

    ChangeSender(std::shared_ptr<State<T>> state, std::uint64_t *seen)
        : state_(std::move(state)), seen_(seen) {}

    template <exec::receiver Rcvr> WaitOpState<T, Rcvr> connect(Rcvr receiver) && {
        return WaitOpState<T, Rcvr>(std::move(state_), seen_, std::move(receiver));
    }

  private:
    std::shared_ptr<State<T>> state_;
    std::uint64_t *seen_;
};

template <watch_value T> class Sender {
  public:
    Sender() = default;

    explicit Sender(std::shared_ptr<State<T>> state) : state_(std::move(state)) {}

    Sender(const Sender &) = delete;
    Sender &operator=(const Sender &) = delete;

    Sender(Sender &&) noexcept = default;
    Sender &operator=(Sender &&other) noexcept {
        if (this != &other) {
            close();
            state_ = std::move(other.state_);
        }
        return *this;
    }

    ~Sender() { close(); }

    explicit operator bool() const { return static_cast<bool>(state_); }

    bool send(T value) const {
        if (!state_) {
            return false;
        }
        return state_->store(std::move(value));
    }

    std::optional<T> borrow() const {
        if (!state_) {
            return std::nullopt;
        }
        return state_->borrow();
    }

    bool is_closed() const {
        if (!state_) {
            return true;
        }
        std::lock_guard lock(state_->mutex);
        return state_->closed;
    }

    void close() {
        if (state_) {
            state_->close();
            state_.reset();
        }
    }

    Receiver<T> subscribe() const { return Receiver<T>(state_); }

  private:
    std::shared_ptr<State<T>> state_;
};

template <watch_value T> class Receiver {
  public:
    using value_type = T;

    Receiver() = default;

    explicit Receiver(std::shared_ptr<State<T>> state) : state_(std::move(state)) {
        if (state_) {
            std::lock_guard lock(state_->mutex);
            seen_ = state_->version;
        }
    }

    Receiver(const Receiver &other) : state_(other.state_), seen_(other.seen_) {}

    Receiver &operator=(const Receiver &other) {
        if (this != &other) {
            state_ = other.state_;
            seen_ = other.seen_;
        }
        return *this;
    }

    Receiver(Receiver &&) noexcept = default;
    Receiver &operator=(Receiver &&) noexcept = default;

    explicit operator bool() const { return static_cast<bool>(state_); }

    ChangeSender<T> next() { return ChangeSender<T>(state_, state_ ? &seen_ : nullptr); }
    ChangeSender<T> recv() { return next(); }
    ChangeSender<T> changed() { return next(); }

    std::optional<T> borrow() const {
        if (!state_) {
            return std::nullopt;
        }
        return state_->borrow();
    }

    bool has_changed() const {
        if (!state_) {
            return false;
        }
        std::lock_guard lock(state_->mutex);
        return seen_ < state_->version;
    }

    std::uint64_t version() const {
        if (!state_) {
            return 0;
        }
        std::lock_guard lock(state_->mutex);
        return state_->version;
    }

    void mark_changed() {
        if (!state_) {
            return;
        }
        std::lock_guard lock(state_->mutex);
        if (seen_ == state_->version && state_->version > 0) {
            --seen_;
        }
    }

    bool is_closed() const {
        if (!state_) {
            return true;
        }
        std::lock_guard lock(state_->mutex);
        return state_->closed;
    }

    void close() { state_.reset(); }

  private:
    std::shared_ptr<State<T>> state_;
    std::uint64_t seen_ = 0;
};

template <watch_value T> Channel<T> channel(T initial) {
    auto state = std::make_shared<State<T>>(std::move(initial));
    return {Sender<T>{state}, Receiver<T>{state}};
}

} // namespace exec_conduit::watch
