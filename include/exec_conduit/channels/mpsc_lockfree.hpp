#pragma once

#include <exec_conduit/channel_concepts.hpp>
#include <exec_conduit/channels/mpsc.hpp>
#include <exec_conduit/exec_compat.hpp>

#if defined(__has_include)
    #if __has_include(<concurrentqueue/moodycamel/concurrentqueue.h>)
        #include <concurrentqueue/moodycamel/concurrentqueue.h>
    #elif __has_include(<moodycamel/concurrentqueue.h>)
        #include <moodycamel/concurrentqueue.h>
    #else
        #include <concurrentqueue.h>
    #endif
#else
    #include <concurrentqueue/moodycamel/concurrentqueue.h>
#endif

#include <atomic>
#include <concepts>
#include <cstddef>
#include <exception>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <utility>

// Lock-free unbounded MPSC channel backed by moodycamel::ConcurrentQueue.
//
// Trade-off vs mpsc::unbounded():
//   - Guarantees per-producer FIFO, NOT strict global FIFO across producers.
//   - Scales dramatically better with multiple producers (no shared mutex on
//     fast-path send() or try_recv()), including for std::string and move-only
//     payloads such as std::unique_ptr<T>.
//   - Requires T to be default-initializable (moodycamel try_dequeue contract).
//   - Supports full P2300 next() parking, close(), stop_token cancellation,
//     optional ProducerToken for peak multi-producer throughput, and
//     try_recv_batch() bulk draining.

namespace exec_conduit::mpsc {

template <typename T>
concept lockfree_channel_value = channel_value<T> && std::default_initializable<T>;

template <lockfree_channel_value T> class LockfreeReceiver;
template <lockfree_channel_value T> class LockfreeSender;

template <lockfree_channel_value T> struct LockfreeChannel {
    LockfreeSender<T> sender;
    LockfreeReceiver<T> receiver;
};

template <lockfree_channel_value T> struct LockfreeState {
    using ProducerToken = moodycamel::ProducerToken;
    using ConsumerToken = moodycamel::ConsumerToken;

    struct RecvNode {
        enum class Stage : unsigned char { kInit, kQueued, kClaimed, kClosed, kStopped, kGone };
        Stage stage = Stage::kInit;
        virtual void store(T &&value) = 0;
        virtual void complete_value() noexcept = 0;
        virtual void complete_closed() noexcept = 0;
    };

    moodycamel::ConcurrentQueue<T> queue;
    std::atomic<int> senders{1};
    std::atomic<bool> closed{false};
    // Dekker flag paired with seq_cst fence in send() and try_dequeue re-check
    // in RecvOpState::start(): fast-path send() avoids wake_mutex completely
    // whenever no receiver is parked.
    std::atomic<bool> has_waiter{false};
    // Guards only recv_slot and park/wake/close transitions. Never held during
    // completion callbacks or fast-path enqueue/dequeue.
    mutable std::mutex wake_mutex;
    RecvNode *recv_slot = nullptr;

    explicit LockfreeState(std::size_t initial_capacity = 64) : queue(initial_capacity) {}

    void wake_waiter() {
        RecvNode *slot = nullptr;
        {
            std::lock_guard lock(wake_mutex);
            if (recv_slot != nullptr) {
                T item{};
                if (queue.try_dequeue(item)) {
                    slot = recv_slot;
                    recv_slot = nullptr;
                    has_waiter.store(false, std::memory_order_release);
                    slot->store(std::move(item));
                }
            }
        }
        if (slot != nullptr) {
            slot->complete_value();
        }
    }

    bool try_send(T value) {
        if (closed.load(std::memory_order_acquire)) {
            return false;
        }
        queue.enqueue(std::move(value));
        std::atomic_thread_fence(std::memory_order_seq_cst);
        if (has_waiter.load(std::memory_order_seq_cst)) {
            wake_waiter();
        }
        return true;
    }

    bool try_send(const ProducerToken &token, T value) {
        if (closed.load(std::memory_order_acquire)) {
            return false;
        }
        queue.enqueue(token, std::move(value));
        std::atomic_thread_fence(std::memory_order_seq_cst);
        if (has_waiter.load(std::memory_order_seq_cst)) {
            wake_waiter();
        }
        return true;
    }

    void close() {
        RecvNode *slot = nullptr;
        {
            std::lock_guard lock(wake_mutex);
            bool expected = false;
            if (!closed.compare_exchange_strong(expected, true, std::memory_order_acq_rel,
                                                std::memory_order_relaxed)) {
                return;
            }
            if (recv_slot != nullptr) {
                T item{};
                if (queue.try_dequeue(item)) {
                    slot = recv_slot;
                    recv_slot = nullptr;
                    has_waiter.store(false, std::memory_order_release);
                    slot->store(std::move(item));
                } else {
                    slot = recv_slot;
                    recv_slot = nullptr;
                    has_waiter.store(false, std::memory_order_release);
                    slot->stage = RecvNode::Stage::kClosed;
                }
            }
        }
        if (slot != nullptr) {
            if (slot->stage == RecvNode::Stage::kClaimed) {
                slot->complete_value();
            } else {
                slot->complete_closed();
            }
        }
    }

    bool is_closed() const { return closed.load(std::memory_order_acquire); }
};

template <lockfree_channel_value T, exec::receiver Rcvr>
class LockfreeRecvOpState : public LockfreeState<T>::RecvNode {
    using Node = typename LockfreeState<T>::RecvNode;

    struct StopFn {
        LockfreeRecvOpState *self;
        void operator()() const noexcept { self->on_stop(); }
    };

    using StopToken = exec::stop_token_of_t<exec::env_of_t<Rcvr>>;
    using StopCallback = exec::stop_callback_for_t<StopToken, StopFn>;

  public:
    using operation_state_concept = exec::operation_state_tag;

    LockfreeRecvOpState(std::shared_ptr<LockfreeState<T>> state,
                        typename LockfreeState<T>::ConsumerToken *ctok, Rcvr receiver)
        : state_(std::move(state)), ctok_(ctok), receiver_(std::move(receiver)) {}

    LockfreeRecvOpState(const LockfreeRecvOpState &) = delete;
    LockfreeRecvOpState &operator=(const LockfreeRecvOpState &) = delete;

    ~LockfreeRecvOpState() {
        if (state_) {
            std::lock_guard lock(state_->wake_mutex);
            if (this->stage == Node::Stage::kQueued) {
                state_->recv_slot = nullptr;
                state_->has_waiter.store(false, std::memory_order_release);
                this->stage = Node::Stage::kGone;
            }
        }
    }

    void store(T &&value) override {
        held_.emplace(std::move(value));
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

        auto try_pop = [&](T &out) {
            return ctok_ != nullptr ? state->queue.try_dequeue(*ctok_, out)
                                    : state->queue.try_dequeue(out);
        };

        // Lock-free fast path: zero mutex, zero stop_callback_ registration.
        {
            T item{};
            if (try_pop(item)) {
                exec::set_value(std::move(receiver_), std::optional<T>(std::move(item)));
                return;
            }
            if (state->closed.load(std::memory_order_acquire)) {
                if (try_pop(item)) {
                    exec::set_value(std::move(receiver_), std::optional<T>(std::move(item)));
                } else {
                    exec::set_value(std::move(receiver_), std::optional<T>());
                }
                return;
            }
        }

        // Slow path: queue looked empty; register stop_callback_ and park with Dekker re-check.
        enum class Outcome : unsigned char { kValue, kClosed, kViolation, kQueued, kStopped };
        Outcome outcome = Outcome::kQueued;
        std::optional<T> out;

        if constexpr (!std::same_as<StopToken, exec::never_stop_token>) {
            stop_callback_.emplace(token, StopFn{this});
        }
        {
            std::lock_guard lock(state->wake_mutex);
            if (stop_requested_) {
                outcome = Outcome::kStopped;
            } else if (state->recv_slot != nullptr) {
                outcome = Outcome::kViolation;
            } else {
                state->has_waiter.store(true, std::memory_order_seq_cst);
                T item{};
                if (try_pop(item)) {
                    state->has_waiter.store(false, std::memory_order_release);
                    out.emplace(std::move(item));
                    outcome = Outcome::kValue;
                } else if (state->closed.load(std::memory_order_acquire)) {
                    if (try_pop(item)) {
                        out.emplace(std::move(item));
                        outcome = Outcome::kValue;
                    } else {
                        outcome = Outcome::kClosed;
                    }
                    state->has_waiter.store(false, std::memory_order_release);
                } else {
                    this->stage = Node::Stage::kQueued;
                    state->recv_slot = this;
                    outcome = Outcome::kQueued;
                }
            }
        }
        if (outcome != Outcome::kQueued) {
            stop_callback_.reset();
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
                                "single-consumer LockfreeReceiver")));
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
            std::lock_guard lock(state->wake_mutex);
            if (this->stage == Node::Stage::kQueued) {
                state->recv_slot = nullptr;
                state->has_waiter.store(false, std::memory_order_release);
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

    std::shared_ptr<LockfreeState<T>> state_;
    typename LockfreeState<T>::ConsumerToken *ctok_;
    Rcvr receiver_;
    std::optional<T> held_;
    bool stop_requested_{false};
    // Declared last so it is destroyed first.
    std::optional<StopCallback> stop_callback_;
};

template <lockfree_channel_value T> class LockfreeRecvSender {
  public:
    using sender_concept = exec::sender_tag;
    using completion_signatures =
        exec::completion_signatures<exec::set_value_t(std::optional<T>),
                                    exec::set_error_t(std::exception_ptr),
                                    exec::set_stopped_t()>;

    LockfreeRecvSender(std::shared_ptr<LockfreeState<T>> state,
                       typename LockfreeState<T>::ConsumerToken *ctok)
        : state_(std::move(state)), ctok_(ctok) {}

    template <exec::receiver Rcvr> LockfreeRecvOpState<T, Rcvr> connect(Rcvr receiver) && {
        return LockfreeRecvOpState<T, Rcvr>(std::move(state_), ctok_, std::move(receiver));
    }

  private:
    std::shared_ptr<LockfreeState<T>> state_;
    typename LockfreeState<T>::ConsumerToken *ctok_;
};

template <lockfree_channel_value T> class LockfreeSender {
  public:
    using ProducerToken = typename LockfreeState<T>::ProducerToken;

    LockfreeSender() = default;
    explicit LockfreeSender(std::shared_ptr<LockfreeState<T>> state) : state_(std::move(state)) {}

    LockfreeSender(const LockfreeSender &other) : state_(other.state_) {
        if (state_) {
            state_->senders.fetch_add(1, std::memory_order_relaxed);
        }
    }

    LockfreeSender &operator=(const LockfreeSender &other) {
        if (this != &other) {
            LockfreeSender copy(other);
            release();
            state_ = std::move(copy.state_);
        }
        return *this;
    }

    LockfreeSender(LockfreeSender &&) noexcept = default;
    LockfreeSender &operator=(LockfreeSender &&other) noexcept {
        if (this != &other) {
            release();
            state_ = std::move(other.state_);
        }
        return *this;
    }

    ~LockfreeSender() { release(); }

    explicit operator bool() const { return static_cast<bool>(state_); }

    // Create a per-thread producer token for peak multi-producer throughput.
    ProducerToken make_producer_token() const { return ProducerToken(state_->queue); }

    bool send(T value) const {
        if (!state_) {
            return false;
        }
        return state_->try_send(std::move(value));
    }

    bool send(const ProducerToken &token, T value) const {
        if (!state_) {
            return false;
        }
        return state_->try_send(token, std::move(value));
    }

    void close() const {
        if (state_) {
            state_->close();
        }
    }

    bool is_closed() const { return state_ ? state_->is_closed() : true; }

  private:
    void release() {
        if (!state_) {
            return;
        }
        const bool last = (state_->senders.fetch_sub(1, std::memory_order_acq_rel) == 1);
        if (last) {
            state_->close();
        }
        state_.reset();
    }

    std::shared_ptr<LockfreeState<T>> state_;
};

template <lockfree_channel_value T> class LockfreeReceiver {
  public:
    using value_type = T;
    using ConsumerToken = typename LockfreeState<T>::ConsumerToken;

    LockfreeReceiver() = default;

    explicit LockfreeReceiver(std::shared_ptr<LockfreeState<T>> state)
        : state_(std::move(state)) {
        if (state_) {
            ctok_ = std::make_unique<ConsumerToken>(state_->queue);
        }
    }

    LockfreeReceiver(const LockfreeReceiver &) = delete;
    LockfreeReceiver &operator=(const LockfreeReceiver &) = delete;

    LockfreeReceiver(LockfreeReceiver &&) noexcept = default;
    LockfreeReceiver &operator=(LockfreeReceiver &&other) noexcept {
        if (this != &other) {
            close();
            state_ = std::move(other.state_);
            ctok_ = std::move(other.ctok_);
        }
        return *this;
    }

    ~LockfreeReceiver() { close(); }

    explicit operator bool() const { return static_cast<bool>(state_); }

    LockfreeRecvSender<T> next() { return LockfreeRecvSender<T>(state_, ctok_.get()); }
    LockfreeRecvSender<T> recv() { return next(); }
    LockfreeRecvSender<T> recv_raw() { return next(); }

    std::optional<T> try_recv() {
        if (!state_) {
            return std::nullopt;
        }
        T item{};
        bool ok = ctok_ ? state_->queue.try_dequeue(*ctok_, item) : state_->queue.try_dequeue(item);
        if (ok) {
            return std::optional<T>(std::move(item));
        }
        return std::nullopt;
    }

    template <typename OutIt>
    std::size_t try_recv_batch(OutIt out, std::size_t max_items) {
        if (!state_ || max_items == 0) {
            return 0;
        }
        return ctok_ ? state_->queue.try_dequeue_bulk(*ctok_, out, max_items)
                     : state_->queue.try_dequeue_bulk(out, max_items);
    }

    bool is_closed() const { return state_ ? state_->is_closed() : true; }

    void close() {
        if (state_) {
            state_->close();
            state_.reset();
            ctok_.reset();
        }
    }

  private:
    std::shared_ptr<LockfreeState<T>> state_;
    std::unique_ptr<ConsumerToken> ctok_;
};

template <lockfree_channel_value T>
LockfreeChannel<T> lockfree_unbounded(std::size_t initial_capacity = 64) {
    auto state = std::make_shared<LockfreeState<T>>(initial_capacity);
    return {LockfreeSender<T>{state}, LockfreeReceiver<T>{state}};
}

} // namespace exec_conduit::mpsc
