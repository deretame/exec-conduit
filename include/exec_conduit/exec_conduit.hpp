#pragma once

// Umbrella header for exec-conduit.

#include <exec_conduit/channel_concepts.hpp>
#include <exec_conduit/channels/broadcast.hpp>
#include <exec_conduit/channels/mpsc.hpp>
#include <exec_conduit/channels/oneshot.hpp>
#include <exec_conduit/channels/watch.hpp>
#include <exec_conduit/exec_compat.hpp>
#include <exec_conduit/stream/async_stream.hpp>
#include <exec_conduit/utils/any_sender.hpp>
#include <exec_conduit/utils/held_operation.hpp>
#include <exec_conduit/utils/start_with_receiver.hpp>

#if defined(EXEC_CONDUIT_ENABLE_CONCURRENTQUEUE) && EXEC_CONDUIT_ENABLE_CONCURRENTQUEUE
    #include <exec_conduit/channels/mpsc_lockfree.hpp>
#endif

#if defined(EXEC_CONDUIT_ENABLE_BRIDGE) && EXEC_CONDUIT_ENABLE_BRIDGE
    #include <exec_conduit/bridge/callback_sender.hpp>
    #include <exec_conduit/bridge/move_only_function.hpp>
#endif
