#pragma once

#include <exec_conduit/channel_concepts.hpp>
#include <exec_conduit/channels/detail/ring_buffer.hpp>
#include <exec_conduit/exec_compat.hpp>

#include <atomic>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <utility>

// Sender-native multi-producer, multi-consumer broadcast channel (tokio::broadcast style).
// Each receiver observes every value via its own cursor; Receiver::next() returns a
// sender compatible with all stream adaptors.
//
// Each pull completes with exactly one of:
//   set_value(optional<T>)   - next value at the receiver's cursor, or disengaged when
//                              all senders are gone and the receiver is drained;
//   set_error(exception_ptr) - broadcast_lagged when the receiver fell behind (cursor
//                              advances to oldest buffered value so the next pull resumes
//                              cleanly), or logic_error on concurrent pull;
//   set_stopped()            - pull cancelled.

namespace exec_conduit::broadcast {

template <typename T>
concept broadcast_value = channel_value<T> && std::copyable<T>;

struct broadcast_lagged : std::runtime_error {
    std::size_t skipped;
    explicit broadcast_lagged(std::size_t skipped)
        : std::runtime_error("exec_conduit::broadcast: receiver lagged"), skipped(skipped) {}
};

template <broadcast_value T> class Receiver;
template <broadcast_value T> class Sender;

template <broadcast_value T> struct Channel {
    Sender<T> sender;
    Receiver<T> receiver;
};

template <broadcast_value T> struct State {
    struct RecvNode {
        RecvNode *prev = nullptr;
        RecvNode *next = nullptr;
        enum class Stage : unsigned char { kInit, kQueued, kDone, kStopped, kGone };
        Stage stage = Stage::kInit;
        std::uint64_t *cursor = nullptr;
        std::uint64_t pos = 0;
        enum class Outcome : unsigned char { kValue, kLagged, kClosed };
        Outcome outcome = Outcome::kClosed;
        std::optional<T> held;
        std::size_t lagged = 0;
        virtual void complete() noexcept = 0;
    };

    mutable std::mutex mutex;
    detail::RingBuffer<T> buffer;
    std::size_t capacity = 0;
    std::uint64_t base_seq = 0;
    std::uint64_t next_seq() const { return base_seq + buffer.size(); }
    RecvNode *park_head = nullptr;
    RecvNode *park_tail = nullptr;
    std::atomic<int> senders{1};
    std::atomic<int> receivers{0};
    std::atomic<bool> closed{false};

    explicit State(std::size_t cap) : buffer(cap), capacity(cap) {}

    void link(RecvNode *node) {
        node->prev = park_tail;
        node->next = nullptr;
        if (park_tail != nullptr) {
            park_tail->next = node;
        } else {
            park_head = node;
        }
        park_tail = node;
    }

    void unlink(RecvNode *node) {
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

    void resolve(RecvNode *node) {
        if (closed.load(std::memory_order_relaxed)) {
            node->stage = RecvNode::Stage::kDone;
            node->outcome = RecvNode::Outcome::kClosed;
            return;
        }
        if (node->pos < base_seq) {
            node->stage = RecvNode::Stage::kDone;
            node->outcome = RecvNode::Outcome::kLagged;
            node->lagged = static_cast<std::size_t>(base_seq - node->pos);
            node->pos = base_seq;
        } else {
            node->stage = RecvNode::Stage::kDone;
            node->outcome = RecvNode::Outcome::kValue;
            node->held = buffer[static_cast<std::size_t>(node->pos - base_seq)];
            ++node->pos;
        }
        if (node->cursor != nullptr) {
            *node->cursor = node->pos;
        }
    }

    bool try_send(T value) {
        if (closed.load(std::memory_order_acquire)) {
            return false;
        }
        RecvNode *pending = nullptr;
        {
            std::lock_guard lock(mutex);
            if (closed.load(std::memory_order_relaxed) ||
                receivers.load(std::memory_order_relaxed) == 0) {
                return false;
            }
            if (buffer.size() == capacity) {
                (void)buffer.pop_front();
                ++base_seq;
            }
            buffer.push_back(std::move(value));
            // Detach the entire wait list without heap allocation.
            pending = park_head;
            park_head = park_tail = nullptr;
            for (auto *node = pending; node != nullptr; node = node->next) {
                resolve(node);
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
        RecvNode *pending = nullptr;
        {
            std::lock_guard lock(mutex);
            bool expected = false;
            if (!closed.compare_exchange_strong(expected, true, std::memory_order_acq_rel,
                                                std::memory_order_relaxed)) {
                return;
            }
            pending = park_head;
            park_head = park_tail = nullptr;
            for (auto *node = pending; node != nullptr; node = node->next) {
                node->stage = RecvNode::Stage::kDone;
                node->outcome = RecvNode::Outcome::kClosed;
            }
        }
        while (pending != nullptr) {
            auto *node = pending;
            pending = pending->next;
            node->prev = node->next = nullptr;
            node->complete();
        }
    }

    bool is_closed() const { return closed.load(std::memory_order_acquire); }
};

template <broadcast_value T, exec::receiver Rcvr> class RecvOpState : public State<T>::RecvNode {
    using Node = typename State<T>::RecvNode;

    struct StopFn {
        RecvOpState *self;
        void operator()() const noexcept { self->on_stop(); }
    };

    using StopToken = exec::stop_token_of_t<exec::env_of_t<Rcvr>>;
    using StopCallback = exec::stop_callback_for_t<StopToken, StopFn>;

  public:
    using operation_state_concept = exec::operation_state_tag;

    RecvOpState(std::shared_ptr<State<T>> state, std::uint64_t *cursor, Rcvr receiver)
        : state_(std::move(state)), cursor_(cursor), receiver_(std::move(receiver)) {
        this->cursor = cursor;
    }

    RecvOpState(const RecvOpState &) = delete;
    RecvOpState &operator=(const RecvOpState &) = delete;

    ~RecvOpState() {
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
        switch (this->outcome) {
        case Node::Outcome::kValue:
            exec::set_value(std::move(receiver_), std::move(this->held));
            return;
        case Node::Outcome::kLagged: {
            auto lagged = this->lagged;
            this->lagged = 0;
            this->held.reset();
            exec::set_error(std::move(receiver_),
                            std::make_exception_ptr(broadcast_lagged(lagged)));
            return;
        }
        case Node::Outcome::kClosed:
            exec::set_value(std::move(receiver_), std::optional<T>());
            return;
        }
    }

    void start() noexcept {
        auto *state = state_.get();
        if (state == nullptr || cursor_ == nullptr) {
            exec::set_value(std::move(receiver_), std::optional<T>());
            return;
        }
        auto token = exec::get_stop_token(exec::get_env(receiver_));
        if (token.stop_requested()) {
            exec::set_stopped(std::move(receiver_));
            return;
        }
        enum class Outcome : unsigned char {
            kValue,
            kLagged,
            kClosed,
            kViolation,
            kQueued,
            kStopped
        };
        Outcome outcome = Outcome::kQueued;
        std::optional<T> out;
        std::size_t lagged = 0;
        auto try_pull_locked = [&]() -> Outcome {
            this->pos = *cursor_;
            if (this->pos < state->base_seq) {
                lagged = static_cast<std::size_t>(state->base_seq - this->pos);
                this->pos = state->base_seq;
                *cursor_ = this->pos;
                return Outcome::kLagged;
            }
            if (this->pos < state->next_seq()) {
                out = state->buffer[static_cast<std::size_t>(this->pos - state->base_seq)];
                ++this->pos;
                *cursor_ = this->pos;
                return Outcome::kValue;
            }
            if (state->closed.load(std::memory_order_relaxed)) {
                return Outcome::kClosed;
            }
            for (auto *node = state->park_head; node != nullptr; node = node->next) {
                if (node != this && node->cursor != nullptr && node->cursor == this->cursor) {
                    return Outcome::kViolation;
                }
            }
            return Outcome::kQueued;
        };
        // Fast path: avoid stop_callback_ register/unregister when ready.
        {
            std::lock_guard lock(state->mutex);
            outcome = try_pull_locked();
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
                        outcome = try_pull_locked();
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
        case Outcome::kLagged:
            exec::set_error(std::move(receiver_),
                            std::make_exception_ptr(broadcast_lagged(lagged)));
            return;
        case Outcome::kClosed:
            exec::set_value(std::move(receiver_), std::optional<T>());
            return;
        case Outcome::kViolation:
            exec::set_error(std::move(receiver_),
                            std::make_exception_ptr(std::logic_error(
                                "exec_conduit::broadcast: concurrent receive on a "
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
    std::uint64_t *cursor_;
    Rcvr receiver_;
    bool stop_requested_ = false;
    // Declared last so it is destroyed first.
    std::optional<StopCallback> stop_callback_;
};

template <broadcast_value T> class RecvSender {
  public:
    using sender_concept = exec::sender_tag;
    using completion_signatures =
        exec::completion_signatures<exec::set_value_t(std::optional<T>),
                                    exec::set_error_t(std::exception_ptr),
                                    exec::set_stopped_t()>;

    RecvSender(std::shared_ptr<State<T>> state, std::uint64_t *cursor)
        : state_(std::move(state)), cursor_(cursor) {}

    template <exec::receiver Rcvr> RecvOpState<T, Rcvr> connect(Rcvr receiver) && {
        return RecvOpState<T, Rcvr>(std::move(state_), cursor_, std::move(receiver));
    }

  private:
    std::shared_ptr<State<T>> state_;
    std::uint64_t *cursor_;
};

template <broadcast_value T> class Sender {
  public:
    Sender() = default;

    explicit Sender(std::shared_ptr<State<T>> state) : state_(std::move(state)) {}

    Sender(const Sender &other) : state_(other.state_) {
        if (state_) {
            state_->senders.fetch_add(1, std::memory_order_relaxed);
        }
    }

    Sender &operator=(const Sender &other) {
        if (this != &other) {
            Sender copy(other);
            release();
            state_ = std::move(copy.state_);
        }
        return *this;
    }

    Sender(Sender &&) noexcept = default;
    Sender &operator=(Sender &&other) noexcept {
        if (this != &other) {
            release();
            state_ = std::move(other.state_);
        }
        return *this;
    }

    ~Sender() { release(); }

    explicit operator bool() const { return static_cast<bool>(state_); }

    bool send(T value) const {
        if (!state_) {
            return false;
        }
        return state_->try_send(std::move(value));
    }

    void close() const {
        if (state_) {
            state_->close();
        }
    }

    bool is_closed() const { return state_ ? state_->is_closed() : true; }
    std::size_t capacity() const { return state_ ? state_->capacity : 0; }

    std::size_t len() const {
        if (!state_) {
            return 0;
        }
        std::lock_guard lock(state_->mutex);
        return state_->buffer.size();
    }

    int receiver_count() const {
        return state_ ? state_->receivers.load(std::memory_order_acquire) : 0;
    }

    Receiver<T> subscribe() const { return Receiver<T>(state_, /*tail=*/true); }

  private:
    void release() {
        if (!state_) {
            return;
        }
        bool last_sender = (state_->senders.fetch_sub(1, std::memory_order_acq_rel) == 1);
        if (last_sender) {
            state_->close();
        }
        state_.reset();
    }

    std::shared_ptr<State<T>> state_;
};

template <broadcast_value T> class Receiver {
  public:
    using value_type = T;

    Receiver() = default;

    explicit Receiver(std::shared_ptr<State<T>> state) : Receiver(std::move(state), false) {}

    Receiver(std::shared_ptr<State<T>> state, bool tail) : state_(std::move(state)) {
        if (state_) {
            std::lock_guard lock(state_->mutex);
            if (tail) {
                pos_ = state_->next_seq();
            }
            state_->receivers.fetch_add(1, std::memory_order_relaxed);
        }
    }

    Receiver(const Receiver &) = delete;
    Receiver &operator=(const Receiver &) = delete;

    Receiver(Receiver &&other) noexcept : state_(std::move(other.state_)), pos_(other.pos_) {}

    Receiver &operator=(Receiver &&other) noexcept {
        if (this != &other) {
            release();
            state_ = std::move(other.state_);
            pos_ = other.pos_;
        }
        return *this;
    }

    ~Receiver() { release(); }

    explicit operator bool() const { return static_cast<bool>(state_); }

    RecvSender<T> next() { return RecvSender<T>(state_, state_ ? &pos_ : nullptr); }
    RecvSender<T> recv() { return next(); }
    RecvSender<T> recv_raw() { return next(); }

    std::optional<T> try_recv() {
        if (!state_) {
            return std::nullopt;
        }
        std::lock_guard lock(state_->mutex);
        if (pos_ < state_->base_seq) {
            auto skipped = static_cast<std::size_t>(state_->base_seq - pos_);
            pos_ = state_->base_seq;
            throw broadcast_lagged(skipped);
        }
        if (pos_ < state_->next_seq()) {
            std::optional<T> out =
                state_->buffer[static_cast<std::size_t>(pos_ - state_->base_seq)];
            ++pos_;
            return out;
        }
        return std::nullopt;
    }

    std::size_t len() const {
        if (!state_) {
            return 0;
        }
        std::lock_guard lock(state_->mutex);
        std::uint64_t base = pos_ < state_->base_seq ? state_->base_seq : pos_;
        return base >= state_->next_seq() ? 0 : static_cast<std::size_t>(state_->next_seq() - base);
    }

    bool is_empty() const { return len() == 0; }
    bool is_closed() const { return state_ ? state_->is_closed() : true; }
    void close() { release(); }

  private:
    void release() {
        if (!state_) {
            return;
        }
        state_->receivers.fetch_sub(1, std::memory_order_acq_rel);
        state_.reset();
    }

    std::shared_ptr<State<T>> state_;
    std::uint64_t pos_ = 0;
};

template <broadcast_value T> Channel<T> channel(std::size_t capacity) {
    if (capacity == 0) {
        throw std::invalid_argument(
            "exec_conduit::broadcast::channel: capacity must be at least 1");
    }
    auto state = std::make_shared<State<T>>(capacity);
    return {Sender<T>{state}, Receiver<T>{state}};
}

} // namespace exec_conduit::broadcast
