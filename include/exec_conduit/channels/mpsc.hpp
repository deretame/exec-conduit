#pragma once

#include <exec_conduit/channel_concepts.hpp>
#include <exec_conduit/channels/detail/ring_buffer.hpp>
#include <exec_conduit/exec_compat.hpp>

#include <atomic>
#include <concepts>
#include <cstddef>
#include <deque>
#include <exception>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <utility>

namespace exec_conduit::mpsc {

inline constexpr std::size_t kUnbounded = (std::numeric_limits<std::size_t>::max)();

template <channel_value T> class Receiver;
template <channel_value T> class Sender;
template <channel_value T> class BoundedSender;

template <channel_value T> struct Channel {
    Sender<T> sender;
    Receiver<T> receiver;
};

template <channel_value T> struct BoundedChannel {
    BoundedSender<T> sender;
    Receiver<T> receiver;
};

template <channel_value T> struct State {
    // Type-erased intrusive wait node for parked bounded sends. Embedded inside
    // the operation state (zero heap allocation on suspend). The value stays in
    // the node until claimed by a receiver; destroying the opstate withdraws it.
    struct SendNode {
        SendNode *prev = nullptr;
        SendNode *next = nullptr;
        enum class Stage : unsigned char { kInit, kQueued, kClaimed, kClosed, kStopped, kGone };
        Stage stage = Stage::kInit;
        virtual T take_value() = 0;
        virtual void complete(bool accepted) noexcept = 0;
    };

    // Type-erased intrusive wait node for the single parked receiver.
    struct RecvNode {
        enum class Stage : unsigned char { kInit, kQueued, kClaimed, kClosed, kStopped, kGone };
        Stage stage = Stage::kInit;
        virtual void store(T &&value) = 0;
        virtual void complete_value() noexcept = 0;
        virtual void complete_closed() noexcept = 0;
    };

    // Buffered values. Unbounded uses std::deque to avoid copying large buffers
    // on growth; bounded uses a fixed-capacity contiguous RingBuffer (no
    // allocation at all for rendezvous capacity == 0).
    std::deque<T> buffer;
    detail::RingBuffer<T> ring;
    std::size_t capacity{kUnbounded};
    bool bounded_mode{false};
    // Guards buffer/ring, `recv_slot`, `closed`, and the intrusive sender wait list.
    // Never held while invoking completion callbacks.
    mutable std::mutex mutex;
    RecvNode *recv_slot = nullptr;
    SendNode *wait_head = nullptr;
    SendNode *wait_tail = nullptr;
    std::atomic<int> senders{1};
    std::atomic<bool> closed{false};

    State() = default;
    explicit State(std::size_t cap) : ring(cap), capacity(cap), bounded_mode(true) {}

    // Helper accessors (caller must hold mutex).
    bool has_buffered() const noexcept { return bounded_mode ? !ring.empty() : !buffer.empty(); }
    std::size_t buffered_size() const noexcept { return bounded_mode ? ring.size() : buffer.size(); }
    void push_buffered(T value) {
        if (bounded_mode) {
            ring.push_back(std::move(value));
        } else {
            buffer.push_back(std::move(value));
        }
    }
    T pop_buffered() {
        if (bounded_mode) {
            return ring.pop_front();
        }
        T out = std::move(buffer.front());
        buffer.pop_front();
        return out;
    }

    void queue_send(SendNode *node) {
        node->prev = wait_tail;
        node->next = nullptr;
        if (wait_tail != nullptr) {
            wait_tail->next = node;
        } else {
            wait_head = node;
        }
        wait_tail = node;
    }

    void unlink_send(SendNode *node) {
        if (node->prev != nullptr) {
            node->prev->next = node->next;
        } else {
            wait_head = node->next;
        }
        if (node->next != nullptr) {
            node->next->prev = node->prev;
        } else {
            wait_tail = node->prev;
        }
        node->prev = node->next = nullptr;
    }

    bool try_send(T value) {
        if (closed.load(std::memory_order_acquire)) {
            return false;
        }
        RecvNode *slot = nullptr;
        {
            std::lock_guard lock(mutex);
            if (closed.load(std::memory_order_relaxed)) {
                return false;
            }
            if (recv_slot != nullptr) {
                slot = recv_slot;
                recv_slot = nullptr;
                slot->store(std::move(value));
            } else if (!bounded_mode || ring.size() < capacity) {
                push_buffered(std::move(value));
            } else {
                return false;
            }
        }
        if (slot != nullptr) {
            slot->complete_value();
        }
        return true;
    }

    void close() {
        RecvNode *slot = nullptr;
        SendNode *pending = nullptr;
        {
            std::lock_guard lock(mutex);
            bool expected = false;
            if (!closed.compare_exchange_strong(expected, true, std::memory_order_acq_rel,
                                                std::memory_order_relaxed)) {
                return;
            }
            slot = recv_slot;
            recv_slot = nullptr;
            if (slot != nullptr) {
                slot->stage = RecvNode::Stage::kClosed;
            }
            pending = wait_head;
            wait_head = wait_tail = nullptr;
            for (auto *node = pending; node != nullptr; node = node->next) {
                node->stage = SendNode::Stage::kClosed;
            }
        }
        if (slot != nullptr) {
            slot->complete_closed();
        }
        while (pending != nullptr) {
            auto *node = pending;
            pending = pending->next;
            node->prev = node->next = nullptr;
            node->complete(false);
        }
    }

    std::optional<T> try_recv() {
        std::optional<T> out;
        SendNode *claimed = nullptr;
        {
            std::lock_guard lock(mutex);
            if (has_buffered()) {
                out.emplace(pop_buffered());
                if (bounded_mode && wait_head != nullptr) {
                    claimed = wait_head;
                    unlink_send(claimed);
                    ring.push_back(claimed->take_value());
                }
            } else if (bounded_mode && wait_head != nullptr) {
                claimed = wait_head;
                unlink_send(claimed);
                out.emplace(claimed->take_value());
            }
        }
        if (claimed != nullptr) {
            claimed->complete(true);
        }
        return out;
    }

    template <typename OutIt>
    std::size_t try_recv_batch(OutIt out, std::size_t max_items) {
        if (max_items == 0) {
            return 0;
        }
        std::size_t count = 0;
        SendNode *claimed_head = nullptr;
        SendNode *claimed_tail = nullptr;
        auto push_claimed = [&](SendNode *node) {
            node->prev = nullptr;
            node->next = nullptr;
            if (claimed_tail != nullptr) {
                claimed_tail->next = node;
            } else {
                claimed_head = node;
            }
            claimed_tail = node;
        };
        {
            std::lock_guard lock(mutex);
            while (count < max_items) {
                if (has_buffered()) {
                    *out++ = pop_buffered();
                    ++count;
                    if (bounded_mode && wait_head != nullptr) {
                        auto *node = wait_head;
                        unlink_send(node);
                        ring.push_back(node->take_value());
                        push_claimed(node);
                    }
                } else if (bounded_mode && wait_head != nullptr) {
                    auto *node = wait_head;
                    unlink_send(node);
                    *out++ = node->take_value();
                    ++count;
                    push_claimed(node);
                } else {
                    break;
                }
            }
        }
        while (claimed_head != nullptr) {
            auto *node = claimed_head;
            claimed_head = claimed_head->next;
            node->next = nullptr;
            node->complete(true);
        }
        return count;
    }

    bool is_closed() const { return closed.load(std::memory_order_acquire); }
};

template <channel_value T, exec::receiver Rcvr> class SendOpState : public State<T>::SendNode {
    using Node = typename State<T>::SendNode;

    struct StopFn {
        SendOpState *self;
        void operator()() const noexcept { self->on_stop(); }
    };

    using StopToken = exec::stop_token_of_t<exec::env_of_t<Rcvr>>;
    using StopCallback = exec::stop_callback_for_t<StopToken, StopFn>;

  public:
    using operation_state_concept = exec::operation_state_tag;

    SendOpState(std::shared_ptr<State<T>> state, T value, Rcvr receiver)
        : state_(std::move(state)), value_(std::move(value)), receiver_(std::move(receiver)) {}

    SendOpState(const SendOpState &) = delete;
    SendOpState &operator=(const SendOpState &) = delete;

    ~SendOpState() {
        if (state_) {
            std::lock_guard lock(state_->mutex);
            if (this->stage == Node::Stage::kQueued) {
                state_->unlink_send(this);
                this->stage = Node::Stage::kGone;
            }
        }
    }

    T take_value() override {
        this->stage = Node::Stage::kClaimed;
        T out = std::move(*value_);
        value_.reset();
        return out;
    }

    void complete(bool accepted) noexcept override {
        stop_callback_.reset();
        exec::set_value(std::move(receiver_), accepted);
    }

    void start() noexcept {
        auto *state = state_.get();
        if (state == nullptr) {
            exec::set_value(std::move(receiver_), false);
            return;
        }
        auto token = exec::get_stop_token(exec::get_env(receiver_));
        if (token.stop_requested()) {
            exec::set_stopped(std::move(receiver_));
            return;
        }
        typename State<T>::RecvNode *direct = nullptr;
        enum class Outcome : unsigned char { kClosed, kDirect, kAccepted, kQueued, kStopped };
        Outcome outcome = Outcome::kQueued;
        // Fast path: complete without registering stop_callback_ when we don't need to park.
        {
            std::lock_guard lock(state->mutex);
            if (state->closed.load(std::memory_order_relaxed)) {
                outcome = Outcome::kClosed;
            } else if (state->recv_slot != nullptr) {
                direct = state->recv_slot;
                state->recv_slot = nullptr;
                direct->store(std::move(*value_));
                outcome = Outcome::kDirect;
            } else if (!state->bounded_mode || state->ring.size() < state->capacity) {
                state->push_buffered(std::move(*value_));
                value_.reset();
                outcome = Outcome::kAccepted;
            } else if constexpr (std::same_as<StopToken, exec::never_stop_token>) {
                this->stage = Node::Stage::kQueued;
                state->queue_send(this);
                outcome = Outcome::kQueued;
            }
        }
        if (outcome == Outcome::kQueued) {
            if constexpr (!std::same_as<StopToken, exec::never_stop_token>) {
                stop_callback_.emplace(token, StopFn{this});
                {
                    std::lock_guard lock(state->mutex);
                    if (stop_requested_) {
                        outcome = Outcome::kStopped;
                    } else if (state->closed.load(std::memory_order_relaxed)) {
                        outcome = Outcome::kClosed;
                    } else if (state->recv_slot != nullptr) {
                        direct = state->recv_slot;
                        state->recv_slot = nullptr;
                        direct->store(std::move(*value_));
                        outcome = Outcome::kDirect;
                    } else if (!state->bounded_mode || state->ring.size() < state->capacity) {
                        state->push_buffered(std::move(*value_));
                        value_.reset();
                        outcome = Outcome::kAccepted;
                    } else {
                        this->stage = Node::Stage::kQueued;
                        state->queue_send(this);
                        outcome = Outcome::kQueued;
                    }
                }
                if (outcome != Outcome::kQueued) {
                    stop_callback_.reset();
                }
            }
        }
        switch (outcome) {
        case Outcome::kClosed:
            exec::set_value(std::move(receiver_), false);
            return;
        case Outcome::kAccepted:
            exec::set_value(std::move(receiver_), true);
            return;
        case Outcome::kStopped:
            exec::set_stopped(std::move(receiver_));
            return;
        case Outcome::kQueued:
            return;
        case Outcome::kDirect:
            direct->complete_value();
            exec::set_value(std::move(receiver_), true);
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
                state->unlink_send(this);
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
    std::optional<T> value_;
    Rcvr receiver_;
    bool stop_requested_{false};
    // Declared last so it is destroyed first.
    std::optional<StopCallback> stop_callback_;
};

template <channel_value T> class SendSender {
  public:
    using sender_concept = exec::sender_tag;
    using completion_signatures =
        exec::completion_signatures<exec::set_value_t(bool), exec::set_stopped_t()>;

    SendSender(std::shared_ptr<State<T>> state, T value)
        : state_(std::move(state)), value_(std::move(value)) {}

    template <exec::receiver Rcvr> SendOpState<T, Rcvr> connect(Rcvr receiver) && {
        return SendOpState<T, Rcvr>(std::move(state_), std::move(value_), std::move(receiver));
    }

  private:
    std::shared_ptr<State<T>> state_;
    T value_;
};

template <channel_value T, exec::receiver Rcvr> class RecvOpState : public State<T>::RecvNode {
    using Node = typename State<T>::RecvNode;

    struct StopFn {
        RecvOpState *self;
        void operator()() const noexcept { self->on_stop(); }
    };

    using StopToken = exec::stop_token_of_t<exec::env_of_t<Rcvr>>;
    using StopCallback = exec::stop_callback_for_t<StopToken, StopFn>;

  public:
    using operation_state_concept = exec::operation_state_tag;

    RecvOpState(std::shared_ptr<State<T>> state, Rcvr receiver)
        : state_(std::move(state)), receiver_(std::move(receiver)) {}

    RecvOpState(const RecvOpState &) = delete;
    RecvOpState &operator=(const RecvOpState &) = delete;

    ~RecvOpState() {
        if (state_) {
            std::lock_guard lock(state_->mutex);
            if (this->stage == Node::Stage::kQueued) {
                state_->recv_slot = nullptr;
                this->stage = Node::Stage::kGone;
            }
        }
    }

    void store(T &&value) override {
        held_ = std::move(value);
        this->stage = Node::Stage::kClaimed;
    }

    void complete_value() noexcept override {
        stop_callback_.reset();
        exec::set_value(std::move(receiver_), std::move(held_));
    }

    void complete_closed() noexcept override {
        stop_callback_.reset();
        exec::set_value(std::move(receiver_), std::optional<T>());
    }

    void start() noexcept {
        auto *state = state_.get();
        if (state == nullptr) {
            exec::set_value(std::move(receiver_), std::optional<T>());
            return;
        }
        auto token = exec::get_stop_token(exec::get_env(receiver_));
        if (token.stop_requested()) {
            exec::set_stopped(std::move(receiver_));
            return;
        }
        std::optional<T> out;
        typename State<T>::SendNode *claimed = nullptr;
        enum class Outcome : unsigned char { kValue, kClosed, kViolation, kQueued, kStopped };
        Outcome outcome = Outcome::kQueued;
        auto try_take_locked = [&]() -> Outcome {
            if (state->has_buffered()) {
                out.emplace(state->pop_buffered());
                if (state->bounded_mode && state->wait_head != nullptr) {
                    claimed = state->wait_head;
                    state->unlink_send(claimed);
                    state->ring.push_back(claimed->take_value());
                }
                return Outcome::kValue;
            }
            if (state->bounded_mode && state->wait_head != nullptr) {
                claimed = state->wait_head;
                state->unlink_send(claimed);
                out.emplace(claimed->take_value());
                return Outcome::kValue;
            }
            if (state->closed.load(std::memory_order_relaxed)) {
                return Outcome::kClosed;
            }
            if (state->recv_slot != nullptr) {
                return Outcome::kViolation;
            }
            return Outcome::kQueued;
        };
        // Fast path: avoid stop_callback_ register/unregister when data or close is ready.
        {
            std::lock_guard lock(state->mutex);
            outcome = try_take_locked();
            if constexpr (std::same_as<StopToken, exec::never_stop_token>) {
                if (outcome == Outcome::kQueued) {
                    this->stage = Node::Stage::kQueued;
                    state->recv_slot = this;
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
                        outcome = try_take_locked();
                        if (outcome == Outcome::kQueued) {
                            this->stage = Node::Stage::kQueued;
                            state->recv_slot = this;
                        }
                    }
                }
                if (outcome != Outcome::kQueued) {
                    stop_callback_.reset();
                }
            }
        }
        if (claimed != nullptr) {
            claimed->complete(true);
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
                                "exec_conduit::mpsc: concurrent receive on a "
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
                state->recv_slot = nullptr;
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
    Rcvr receiver_;
    std::optional<T> held_;
    bool stop_requested_{false};
    // Declared last so it is destroyed first.
    std::optional<StopCallback> stop_callback_;
};

template <channel_value T> class RecvSender {
  public:
    using sender_concept = exec::sender_tag;
    using completion_signatures =
        exec::completion_signatures<exec::set_value_t(std::optional<T>),
                                    exec::set_error_t(std::exception_ptr),
                                    exec::set_stopped_t()>;

    explicit RecvSender(std::shared_ptr<State<T>> state) : state_(std::move(state)) {}

    template <exec::receiver Rcvr> RecvOpState<T, Rcvr> connect(Rcvr receiver) && {
        return RecvOpState<T, Rcvr>(std::move(state_), std::move(receiver));
    }

  private:
    std::shared_ptr<State<T>> state_;
};

template <channel_value T> class Sender {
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

    bool is_closed() const {
        if (!state_) {
            return true;
        }
        return state_->is_closed();
    }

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

template <channel_value T> class BoundedSender {
  public:
    BoundedSender() = default;

    explicit BoundedSender(std::shared_ptr<State<T>> state) : state_(std::move(state)) {}

    BoundedSender(const BoundedSender &other) : state_(other.state_) {
        if (state_) {
            state_->senders.fetch_add(1, std::memory_order_relaxed);
        }
    }

    BoundedSender &operator=(const BoundedSender &other) {
        if (this != &other) {
            BoundedSender copy(other);
            release();
            state_ = std::move(copy.state_);
        }
        return *this;
    }

    BoundedSender(BoundedSender &&) noexcept = default;
    BoundedSender &operator=(BoundedSender &&other) noexcept {
        if (this != &other) {
            release();
            state_ = std::move(other.state_);
        }
        return *this;
    }

    ~BoundedSender() { release(); }

    explicit operator bool() const { return static_cast<bool>(state_); }

    SendSender<T> send(T value) const { return SendSender<T>(state_, std::move(value)); }

    void close() const {
        if (state_) {
            state_->close();
        }
    }

    bool is_closed() const {
        if (!state_) {
            return true;
        }
        return state_->is_closed();
    }

    std::size_t capacity() const { return state_ ? state_->capacity : 0; }

    std::size_t remaining_capacity() const {
        if (!state_) {
            return 0;
        }
        std::lock_guard lock(state_->mutex);
        return state_->ring.size() >= state_->capacity ? 0
                                                       : state_->capacity - state_->ring.size();
    }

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

template <channel_value T> class Receiver {
  public:
    using value_type = T;

    Receiver() = default;

    explicit Receiver(std::shared_ptr<State<T>> state) : state_(std::move(state)) {}

    Receiver(const Receiver &) = delete;
    Receiver &operator=(const Receiver &) = delete;

    Receiver(Receiver &&) noexcept = default;
    Receiver &operator=(Receiver &&other) noexcept {
        if (this != &other) {
            close();
            state_ = std::move(other.state_);
        }
        return *this;
    }

    ~Receiver() { close(); }

    explicit operator bool() const { return static_cast<bool>(state_); }

    RecvSender<T> next() { return RecvSender<T>(state_); }
    RecvSender<T> recv() { return RecvSender<T>(state_); }
    RecvSender<T> recv_raw() { return RecvSender<T>(state_); }

    std::optional<T> try_recv() {
        if (!state_) {
            return std::nullopt;
        }
        return state_->try_recv();
    }

    // Drains up to `max_items` ready items under a single mutex acquisition and
    // wakes any unblocked bounded senders outside the lock without heap allocation.
    template <typename OutIt>
    std::size_t try_recv_batch(OutIt out, std::size_t max_items = kUnbounded) {
        if (!state_) {
            return 0;
        }
        return state_->try_recv_batch(out, max_items);
    }

    bool is_closed() const { return state_ ? state_->is_closed() : true; }

    void close() {
        if (state_) {
            state_->close();
            state_.reset();
        }
    }

  private:
    std::shared_ptr<State<T>> state_;
};

template <channel_value T> Channel<T> unbounded() {
    auto state = std::make_shared<State<T>>();
    return {Sender<T>{state}, Receiver<T>{state}};
}

template <channel_value T> BoundedChannel<T> bounded(std::size_t capacity) {
    auto state = std::make_shared<State<T>>(capacity);
    return {BoundedSender<T>{state}, Receiver<T>{state}};
}

} // namespace exec_conduit::mpsc
