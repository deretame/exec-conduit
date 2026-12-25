#pragma once

// Type-erased sender with configurable inline SBO for both the sender object
// and its operation state.
//
// Supported surface (deliberately small):
// - AnySender<T, SenderSbo, OpSbo>: move-only sender constructible from any
//   sender completing with a subset of
//   set_value(T) / set_error(std::exception_ptr) / set_stopped().
// - Receivers must present inplace_stop_token or never_stop_token. Exotic stop
//   tokens are rejected at compile time to avoid hidden heap adaptation.
// - No scheduler/domain queries cross the erasure boundary.
// - Receivers are never type-erased: AnySenderOp is templated on the concrete
//   receiver and forwards its stop token via a lightweight thunk.

#include <exec_conduit/exec_compat.hpp>

#include <concepts>
#include <cstddef>
#include <exception>
#include <new>
#include <type_traits>
#include <utility>

namespace exec_conduit::detail {

// Default inline buffer capacities (bytes). Override per call site via
// AnySender<T, SenderSbo, OpSbo>.
inline constexpr std::size_t kDefaultAnySenderSboSize = 128;
inline constexpr std::size_t kDefaultAnyOpSboSize = 256;

enum class AnyTokenKind : unsigned char { kInplace, kNever };

template <typename T> struct AnyRecvOps {
    void (*set_value)(void *, T);
    void (*set_error)(void *, std::exception_ptr);
    void (*set_stopped)(void *);
    exec::inplace_stop_token (*inplace_token)(void *);
};

template <typename T, typename R> const AnyRecvOps<T> *any_recv_ops_inplace() {
    static constexpr AnyRecvOps<T> kOps{
        [](void *obj, T value) {
            exec::set_value(std::move(*static_cast<R *>(obj)), std::move(value));
        },
        [](void *obj, std::exception_ptr error) {
            exec::set_error(std::move(*static_cast<R *>(obj)), std::move(error));
        },
        [](void *obj) { exec::set_stopped(std::move(*static_cast<R *>(obj))); },
        [](void *obj) -> exec::inplace_stop_token {
            return exec::get_stop_token(exec::get_env(*static_cast<const R *>(obj)));
        },
    };
    return &kOps;
}

template <typename T, typename R> const AnyRecvOps<T> *any_recv_ops_never() {
    static constexpr AnyRecvOps<T> kOps{
        [](void *obj, T value) {
            exec::set_value(std::move(*static_cast<R *>(obj)), std::move(value));
        },
        [](void *obj, std::exception_ptr error) {
            exec::set_error(std::move(*static_cast<R *>(obj)), std::move(error));
        },
        [](void *obj) { exec::set_stopped(std::move(*static_cast<R *>(obj))); },
        [](void *) -> exec::inplace_stop_token { return exec::inplace_stop_token{}; },
    };
    return &kOps;
}

// Note: completion methods are intentionally unqualified so both lvalue and
// rvalue invocations from wrapped senders compile.
template <typename T> struct AnyInplaceThunk {
    using receiver_concept = exec::receiver_tag;
    void *obj = nullptr;
    const AnyRecvOps<T> *ops = nullptr;

    struct Env {
        void *obj = nullptr;
        const AnyRecvOps<T> *ops = nullptr;
        auto query(exec::get_stop_token_t) const noexcept { return ops->inplace_token(obj); }
    };

    auto get_env() const noexcept { return Env{obj, ops}; }
    void set_value(T value) noexcept { ops->set_value(obj, std::move(value)); }
    void set_error(std::exception_ptr error) noexcept { ops->set_error(obj, std::move(error)); }
    void set_stopped() noexcept { ops->set_stopped(obj); }
};

template <typename T> struct AnyNeverThunk {
    using receiver_concept = exec::receiver_tag;
    void *obj = nullptr;
    const AnyRecvOps<T> *ops = nullptr;

    struct Env {
        auto query(exec::get_stop_token_t) const noexcept { return exec::never_stop_token{}; }
    };

    auto get_env() const noexcept { return Env{}; }
    void set_value(T value) noexcept { ops->set_value(obj, std::move(value)); }
    void set_error(std::exception_ptr error) noexcept { ops->set_error(obj, std::move(error)); }
    void set_stopped() noexcept { ops->set_stopped(obj); }
};

struct AnyOpOps {
    void (*start)(void *);
    void (*destroy_inline)(void *) noexcept;
    void (*destroy_heap)(void *) noexcept;
};

template <typename Op> const AnyOpOps *any_op_ops_for() {
    using Bare = std::decay_t<Op>;
    static constexpr AnyOpOps kOps{
        [](void *op) { exec::start(*static_cast<Bare *>(op)); },
        [](void *op) noexcept { static_cast<Bare *>(op)->~Bare(); },
        [](void *op) noexcept { delete static_cast<Bare *>(op); },
    };
    return &kOps;
}

template <typename T, std::size_t OpSbo> struct AnySenderOps {
    void (*destroy_inline)(void *self) noexcept;
    void (*destroy_heap)(void *self) noexcept;
    void (*move_to)(void *src, void *dst) noexcept;
    const AnyOpOps *(*connect_op)(void *sender, void *op_buffer, void *receiver,
                                  const AnyRecvOps<T> *recv_ops, AnyTokenKind kind,
                                  void *&heap_out);
};

template <typename T, typename S, typename Thunk, std::size_t OpSbo>
const AnyOpOps *connect_op_impl(S sender, void *op_buffer, void *receiver,
                                const AnyRecvOps<T> *recv_ops, Thunk thunk, void *&heap_out) {
    thunk.obj = receiver;
    thunk.ops = recv_ops;
    using Op = exec::connect_result_t<S, Thunk>;
    if constexpr (sizeof(Op) <= OpSbo && alignof(Op) <= alignof(void *)) {
        new (op_buffer) Op(exec::connect(std::move(sender), std::move(thunk)));
        heap_out = nullptr;
    } else {
        heap_out = new Op(exec::connect(std::move(sender), std::move(thunk)));
    }
    return any_op_ops_for<Op>();
}

template <typename T, typename S, std::size_t OpSbo>
const AnySenderOps<T, OpSbo> *any_sender_ops_for() {
    static constexpr AnySenderOps<T, OpSbo> kOps{
        [](void *self) noexcept { static_cast<S *>(self)->~S(); },
        [](void *self) noexcept { delete static_cast<S *>(self); },
        [](void *src, void *dst) noexcept {
            new (dst) S(std::move(*static_cast<S *>(src)));
            static_cast<S *>(src)->~S();
        },
        [](void *sender, void *op_buffer, void *receiver, const AnyRecvOps<T> *recv_ops,
           AnyTokenKind kind, void *&heap_out) -> const AnyOpOps * {
            S owned = std::move(*static_cast<S *>(sender));
            if (kind == AnyTokenKind::kInplace) {
                return connect_op_impl<T, S, AnyInplaceThunk<T>, OpSbo>(
                    std::move(owned), op_buffer, receiver, recv_ops, AnyInplaceThunk<T>{},
                    heap_out);
            }
            return connect_op_impl<T, S, AnyNeverThunk<T>, OpSbo>(
                std::move(owned), op_buffer, receiver, recv_ops, AnyNeverThunk<T>{}, heap_out);
        },
    };
    return &kOps;
}

} // namespace exec_conduit::detail

namespace exec_conduit {

template <typename T, typename R, std::size_t OpSbo = detail::kDefaultAnyOpSboSize>
class AnySenderOp;

template <typename T, typename R, std::size_t OpSbo> class AnySenderOp {
  public:
    using operation_state_concept = exec::operation_state_tag;

    AnySenderOp(const AnySenderOp &) = delete;
    AnySenderOp &operator=(const AnySenderOp &) = delete;
    AnySenderOp(AnySenderOp &&) = delete;
    AnySenderOp &operator=(AnySenderOp &&) = delete;

    ~AnySenderOp() {
        if (op_ops_ == nullptr) {
            return;
        }
        if (heap_ != nullptr) {
            op_ops_->destroy_heap(heap_);
        } else {
            op_ops_->destroy_inline(op_buffer());
        }
    }

    void start() & noexcept { op_ops_->start(heap_ != nullptr ? heap_ : op_buffer()); }

  private:
    template <typename U, std::size_t SSbo, std::size_t OSbo> friend class AnySender;

    AnySenderOp(const detail::AnySenderOps<T, OpSbo> *sender_ops, void *sender_ptr, R receiver,
                const detail::AnyRecvOps<T> *recv_ops, detail::AnyTokenKind kind)
        : receiver_(std::move(receiver)), op_ops_(nullptr), heap_(nullptr) {
        op_ops_ =
            sender_ops->connect_op(sender_ptr, op_buffer(), &receiver_, recv_ops, kind, heap_);
    }

    void *op_buffer() noexcept { return static_cast<void *>(op_storage_); }

    R receiver_;
    const detail::AnyOpOps *op_ops_ = nullptr;
    void *heap_ = nullptr;
    alignas(void *) unsigned char op_storage_[OpSbo];
};

template <typename T, std::size_t SenderSbo = detail::kDefaultAnySenderSboSize,
          std::size_t OpSbo = detail::kDefaultAnyOpSboSize>
class AnySender {
  public:
    using sender_concept = exec::sender_tag;
    using completion_signatures =
        exec::completion_signatures<exec::set_value_t(T), exec::set_error_t(std::exception_ptr),
                                    exec::set_stopped_t()>;

    AnySender() = delete;
    AnySender(const AnySender &) = delete;
    AnySender &operator=(const AnySender &) = delete;

    template <typename S>
        requires(!std::same_as<std::decay_t<S>, AnySender> && exec::sender<std::decay_t<S>>)
    AnySender(S &&sender) {
        using Bare = std::decay_t<S>;
        sender_ops_ = detail::any_sender_ops_for<T, Bare, OpSbo>();
        if constexpr (sizeof(Bare) <= SenderSbo && alignof(Bare) <= alignof(void *) &&
                      std::is_nothrow_move_constructible_v<Bare>) {
            new (sender_buffer()) Bare(std::forward<S>(sender));
            heap_ = nullptr;
        } else {
            heap_ = new Bare(std::forward<S>(sender));
        }
    }

    AnySender(AnySender &&other) noexcept : sender_ops_(other.sender_ops_), heap_(other.heap_) {
        if (sender_ops_ != nullptr && heap_ == nullptr) {
            sender_ops_->move_to(other.sender_buffer(), sender_buffer());
        } else {
            other.heap_ = nullptr;
        }
        other.sender_ops_ = nullptr;
    }

    AnySender &operator=(AnySender &&other) noexcept {
        if (this != &other) {
            reset();
            sender_ops_ = other.sender_ops_;
            heap_ = other.heap_;
            if (sender_ops_ != nullptr && heap_ == nullptr) {
                sender_ops_->move_to(other.sender_buffer(), sender_buffer());
            } else {
                other.heap_ = nullptr;
            }
            other.sender_ops_ = nullptr;
        }
        return *this;
    }

    void reset() noexcept {
        if (sender_ops_ == nullptr) {
            return;
        }
        if (heap_ != nullptr) {
            sender_ops_->destroy_heap(heap_);
        } else {
            sender_ops_->destroy_inline(sender_buffer());
        }
        sender_ops_ = nullptr;
        heap_ = nullptr;
    }

    ~AnySender() { reset(); }

    auto get_env() const noexcept { return exec::env<>{}; }

    template <exec::receiver_of<completion_signatures> R>
    AnySenderOp<T, std::decay_t<R>, OpSbo> connect(R &&receiver) && {
        using Tok = exec::stop_token_of_t<exec::env_of_t<std::decay_t<R>>>;
        if constexpr (std::is_convertible_v<Tok, exec::inplace_stop_token>) {
            return AnySenderOp<T, std::decay_t<R>, OpSbo>(
                sender_ops_, sender_ptr(), std::forward<R>(receiver),
                detail::any_recv_ops_inplace<T, std::decay_t<R>>(), detail::AnyTokenKind::kInplace);
        } else if constexpr (std::same_as<Tok, exec::never_stop_token>) {
            return AnySenderOp<T, std::decay_t<R>, OpSbo>(
                sender_ops_, sender_ptr(), std::forward<R>(receiver),
                detail::any_recv_ops_never<T, std::decay_t<R>>(), detail::AnyTokenKind::kNever);
        } else {
            static_assert(std::same_as<Tok, void>,
                          "AnySender receivers must present inplace_stop_token or "
                          "never_stop_token; normalizing an exotic token needs heap "
                          "adaptation that this erasure deliberately avoids");
        }
    }

  private:
    void *sender_buffer() noexcept { return static_cast<void *>(sender_storage_); }
    void *sender_ptr() noexcept { return heap_ != nullptr ? heap_ : sender_buffer(); }

    const detail::AnySenderOps<T, OpSbo> *sender_ops_ = nullptr;
    void *heap_ = nullptr;
    alignas(void *) unsigned char sender_storage_[SenderSbo];
};

} // namespace exec_conduit
