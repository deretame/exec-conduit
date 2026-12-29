#pragma once

// Backend compatibility layer for exec-conduit.
//
// Define EXEC_CONDUIT_USE_STD_EXECUTION=1 to compile against C++26
// <execution> + <stop_token> instead of NVIDIA stdexec.
//
// Note: In C++26, stop-token types and CPOs live in namespace std:: (from
// <stop_token>), whereas core sender/receiver primitives live in
// std::execution::. Explicit per-symbol imports keep every header backend
// agnostic without macro-rewriting prefixes.

#if defined(__has_include)
    #if __has_include(<exec_conduit/config.hpp>)
        #include <exec_conduit/config.hpp>
    #endif
#endif

#if defined(EXEC_CONDUIT_USE_STD_EXECUTION) && EXEC_CONDUIT_USE_STD_EXECUTION
    #include <execution>
    #include <stop_token>

    #if !defined(EXEC_CONDUIT_HAS_TASK)
        #if defined(EXEC_CONDUIT_STD_HAS_TASK) && EXEC_CONDUIT_STD_HAS_TASK
            #define EXEC_CONDUIT_HAS_TASK 1
        #else
            #define EXEC_CONDUIT_HAS_TASK 0
        #endif
    #endif

    #if !defined(EXEC_CONDUIT_HAS_ASYNC_SCOPE)
        #define EXEC_CONDUIT_HAS_ASYNC_SCOPE 0
    #endif
#else
    #include <stdexec/execution.hpp>

    #if !defined(EXEC_CONDUIT_HAS_TASK)
        #define EXEC_CONDUIT_HAS_TASK 1
    #endif

    #if !defined(EXEC_CONDUIT_HAS_ASYNC_SCOPE)
        #include <exec/async_scope.hpp>
        #define EXEC_CONDUIT_HAS_ASYNC_SCOPE 1
    #elif EXEC_CONDUIT_HAS_ASYNC_SCOPE
        #include <exec/async_scope.hpp>
    #endif
#endif

namespace exec_conduit::exec {

#if defined(EXEC_CONDUIT_USE_STD_EXECUTION) && EXEC_CONDUIT_USE_STD_EXECUTION

// Core P2300 tags & concepts
using std::execution::operation_state_tag;
using std::execution::receiver;
using std::execution::receiver_of;
using std::execution::receiver_tag;
using std::execution::scheduler;
using std::execution::sender;
using std::execution::sender_tag;

// Completion signatures & CPOs
using std::execution::completion_signatures;
using std::execution::set_error;
using std::execution::set_error_t;
using std::execution::set_stopped;
using std::execution::set_stopped_t;
using std::execution::set_value;
using std::execution::set_value_t;

// Operation state connection & start
using std::execution::connect;
using std::execution::connect_result_t;
using std::execution::start;

// Environments & queries
using std::execution::env;
using std::execution::env_of_t;
using std::execution::get_env;

// Core algorithms
using std::execution::continues_on;
using std::execution::just;
using std::execution::let_stopped;
using std::execution::starts_on;
using std::execution::then;
using std::execution::upon_error;
using std::this_thread::sync_wait;

// Stop tokens (namespace std:: in C++26 <stop_token>)
using std::get_stop_token;
using std::get_stop_token_t;
using std::inplace_stop_source;
using std::inplace_stop_token;
using std::never_stop_token;
using std::stop_callback_for_t;
using std::stop_token_of_t;

    #if EXEC_CONDUIT_HAS_TASK
using std::execution::task;
    #endif

#else

// Core P2300 tags & concepts
using stdexec::operation_state_tag;
using stdexec::receiver;
using stdexec::receiver_of;
using stdexec::receiver_tag;
using stdexec::scheduler;
using stdexec::sender;
using stdexec::sender_tag;

// Completion signatures & CPOs
using stdexec::completion_signatures;
using stdexec::set_error;
using stdexec::set_error_t;
using stdexec::set_stopped;
using stdexec::set_stopped_t;
using stdexec::set_value;
using stdexec::set_value_t;

// Operation state connection & start
using stdexec::connect;
using stdexec::connect_result_t;
using stdexec::start;

// Environments & queries
using stdexec::env;
using stdexec::env_of_t;
using stdexec::get_env;

// Core algorithms
using stdexec::continues_on;
using stdexec::just;
using stdexec::let_stopped;
using stdexec::starts_on;
using stdexec::sync_wait;
using stdexec::then;
using stdexec::upon_error;

// Stop tokens
using stdexec::get_stop_token;
using stdexec::get_stop_token_t;
using stdexec::inplace_stop_source;
using stdexec::inplace_stop_token;
using stdexec::never_stop_token;
using stdexec::stop_callback_for_t;
using stdexec::stop_token_of_t;

    #if EXEC_CONDUIT_HAS_TASK
using stdexec::task;
    #endif

    #if EXEC_CONDUIT_HAS_ASYNC_SCOPE
using ::exec::async_scope;
    #endif

#endif

} // namespace exec_conduit::exec
