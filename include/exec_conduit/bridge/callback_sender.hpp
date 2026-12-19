#pragma once

#include <exec_conduit/bridge/move_only_function.hpp>
#include <exec_conduit/exec_compat.hpp>

#include <boost/smart_ptr/detail/spinlock.hpp>

#include <atomic>
#include <exception>
#include <functional>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>

namespace exec_conduit {

// Adapts callback/handler-style initiation into a P2300 sender with
// first-claim-wins settlement via a small late-shared control block.
//
// - Initiate: CallbackAbortFn(Handler). Starts the underlying work and returns
//   its idempotent, non-blocking, noexcept aborter. Handler must be called
//   exactly once.
// - Translate: void(Rcvr&&, Args...). Delivers exactly one completion signal to
//   the moved receiver without throwing.
// - Sigs: declared completion_signatures.
template <class Sigs, class Initiate, class Translate> class CallbackSender {
  public:
    using sender_concept = exec::sender_tag;
    using completion_signatures = Sigs;

    CallbackSender(Initiate initiate, Translate translate)
        : initiate_(std::move(initiate)), translate_(std::move(translate)) {}

    template <exec::receiver Rcvr> class OpState {
        struct StopFn {
            OpState *self;
            void operator()() const noexcept { self->on_stop(); }
        };

        using StopToken = exec::stop_token_of_t<exec::env_of_t<Rcvr>>;
        using StopCallback = exec::stop_callback_for_t<StopToken, StopFn>;

        // Intrusively refcounted late-shared settlement block guarded by
        // boost::detail::spinlock (same primitive backing Boost/std shared_ptr).
        struct Shared {
            boost::detail::spinlock spin = BOOST_DETAIL_SPINLOCK_INIT;
            bool done = false;
            CallbackAbortFn aborter;
            std::atomic<int> refs{1};
        };

        struct SpinGuard {
            Shared *shared;
            explicit SpinGuard(Shared *s) noexcept : shared(s) { shared->spin.lock(); }
            SpinGuard(const SpinGuard &) = delete;
            SpinGuard &operator=(const SpinGuard &) = delete;
            ~SpinGuard() { shared->spin.unlock(); }
        };

        static void release(Shared *shared) noexcept {
            if (shared->refs.fetch_sub(1, std::memory_order_acq_rel) == 1) {
                delete shared;
            }
        }

      public:
        OpState(Initiate initiate, Translate translate, Rcvr receiver)
            : initiate_(std::move(initiate)), translate_(std::move(translate)),
              receiver_(std::move(receiver)), shared_(new Shared()) {}

        OpState(const OpState &) = delete;
        OpState &operator=(const OpState &) = delete;

        ~OpState() {
            CallbackAbortFn aborter;
            if (claim(aborter) && aborter) {
                invoke_aborter(aborter);
            }
            release(shared_);
        }

        void start() noexcept {
            auto token = exec::get_stop_token(exec::get_env(receiver_));
            if (token.stop_requested()) {
                exec::set_stopped(std::move(receiver_));
                return;
            }
            stop_callback_.emplace(token, StopFn{this});
            Shared *shared = shared_;
            OpState *self = this;
            // Refs: state (dtor), terminal (callback or catch), start-frame (tail or catch).
            shared->refs.fetch_add(2, std::memory_order_relaxed);
            auto initiate = std::move(initiate_);
            try {
                CallbackAbortFn aborter = initiate([shared, self](auto &&...args) {
                    CallbackAbortFn dropped;
                    bool won = false;
                    {
                        SpinGuard guard(shared);
                        if (!shared->done) {
                            shared->done = true;
                            won = true;
                            dropped = std::move(shared->aborter);
                        }
                    }
                    if (!won) {
                        release(shared);
                        return;
                    }
                    dropped = nullptr;
                    self->stop_callback_.reset();
                    self->translate_(std::move(self->receiver_),
                                     std::forward<decltype(args)>(args)...);
                    release(shared);
                });
                CallbackAbortFn orphan;
                CallbackAbortFn stored;
                {
                    SpinGuard guard(shared);
                    if (shared->done) {
                        // Stop or inline completion may have already destroyed `this`;
                        // touch only `shared` and local variables.
                        orphan = std::move(aborter);
                        stored = std::move(shared->aborter);
                    } else {
                        shared->aborter = std::move(aborter);
                    }
                }
                release(shared);
                if (stored) {
                    invoke_aborter(stored);
                }
                if (orphan) {
                    invoke_aborter(orphan);
                }
            } catch (...) {
                stop_callback_.reset();
                {
                    CallbackAbortFn retired;
                    {
                        SpinGuard guard(shared);
                        shared->done = true;
                        retired = std::move(shared->aborter);
                    }
                    release(shared);
                    release(shared);
                }
                exec::set_error(std::move(receiver_), std::current_exception());
            }
        }

      private:
        bool claim(CallbackAbortFn &out) {
            SpinGuard guard(shared_);
            if (shared_->done) {
                return false;
            }
            shared_->done = true;
            out = std::move(shared_->aborter);
            return true;
        }

        static void invoke_aborter(CallbackAbortFn &aborter) noexcept {
            try {
                aborter();
            } catch (...) {
                // Aborter must not throw on teardown paths.
            }
        }

        void on_stop() noexcept {
            CallbackAbortFn aborter;
            if (!claim(aborter)) {
                return;
            }
            if (aborter) {
                invoke_aborter(aborter);
            }
            stop_callback_.reset();
            exec::set_stopped(std::move(receiver_));
        }

        Initiate initiate_;
        Translate translate_;
        Rcvr receiver_;
        Shared *shared_;
        // Declared last so it is destroyed first.
        std::optional<StopCallback> stop_callback_;
    };

    template <exec::receiver Rcvr> OpState<Rcvr> connect(Rcvr receiver) & = delete;
    template <exec::receiver Rcvr> OpState<Rcvr> connect(Rcvr receiver) const & = delete;

    template <exec::receiver Rcvr> OpState<Rcvr> connect(Rcvr receiver) && {
        return OpState<Rcvr>(std::move(initiate_), std::move(translate_), std::move(receiver));
    }

  private:
    Initiate initiate_;
    Translate translate_;
};

template <class Sigs, class Initiate, class Translate>
CallbackSender<Sigs, std::decay_t<Initiate>, std::decay_t<Translate>>
callback_sender(Initiate &&initiate, Translate &&translate) {
    return CallbackSender<Sigs, std::decay_t<Initiate>, std::decay_t<Translate>>(
        std::forward<Initiate>(initiate), std::forward<Translate>(translate));
}

template <typename Result> using BridgeHandler = std::function<void(Result)>;

template <typename Result> struct BridgeTranslate {
    void operator()(exec::receiver auto &&receiver, Result result) const {
        exec::set_value(std::forward<decltype(receiver)>(receiver), std::move(result));
    }
};

template <typename Result>
using BridgeSignatures = exec::completion_signatures<exec::set_value_t(Result),
                                                     exec::set_error_t(std::exception_ptr),
                                                     exec::set_stopped_t()>;

template <typename Result, typename Initiate> auto bridge_sender(Initiate &&initiate) {
    return CallbackSender<BridgeSignatures<Result>, std::decay_t<Initiate>,
                          BridgeTranslate<Result>>(std::forward<Initiate>(initiate),
                                                   BridgeTranslate<Result>{});
}

// Helper enforcing inline SBO fit for hot-path aborters when using the fallback
// move_only_function implementation.
template <typename F> CallbackAbortFn make_relay_aborter(F &&aborter) {
#if defined(__cpp_lib_move_only_function)
    return CallbackAbortFn(std::forward<F>(aborter));
#else
    using Decayed = std::decay_t<F>;
    static_assert(sizeof(Decayed) <= kMoveOnlyFunctionSboSize &&
                      alignof(Decayed) <= alignof(void *),
                  "Relay aborter must fit move_only_function SBO");
    return CallbackAbortFn(std::forward<F>(aborter));
#endif
}

} // namespace exec_conduit
