#include <exec_conduit/exec_conduit.hpp>

#include <atomic>
#include <chrono>
#include <functional>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace ec = exec_conduit;
namespace ex = exec_conduit::exec;

// 1. oneshot: request/response handoff across threads (supports move-only values)
void demo_oneshot() {
    auto [tx, rx] = ec::oneshot::channel<std::string>();

    std::jthread worker([tx = std::move(tx)]() mutable {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        tx.send("pong");
    });

    auto res = ex::sync_wait(std::move(rx));
    std::cout << "[oneshot] got: " << std::get<0>(*res).value_or("<closed>") << "\n";
}

// 2. mpsc: bounded channel with backpressure (capacity == 0 for rendezvous)
void demo_mpsc_bounded() {
    auto [tx, rx] = ec::mpsc::bounded<int>(2);

    std::jthread producer([tx]() mutable {
        for (int i = 1; i <= 4; ++i) {
            // Suspends when the buffer is full instead of blocking an OS thread
            auto accepted = ex::sync_wait(tx.send(i));
            (void)accepted;
        }
        tx.close();
    });

    auto values = ex::sync_wait(ec::collect(std::move(rx)));
    std::cout << "[mpsc::bounded] received:";
    for (int v : std::get<0>(*values)) {
        std::cout << ' ' << v;
    }
    std::cout << "\n";
}

// 3. broadcast: multi-consumer fan-out with lag reporting
void demo_broadcast() {
    auto [tx, rx_fast] = ec::broadcast::channel<int>(2);
    auto rx_slow = tx.subscribe(); // receives only messages sent after subscribe()

    tx.send(1);
    tx.send(2);
    tx.send(3); // buffer capacity is 2 -> evicts 1; both receivers lag
    tx.close();

    try {
        (void)ex::sync_wait(rx_slow.next());
    } catch (const ec::broadcast::broadcast_lagged &e) {
        std::cout << "[broadcast] slow receiver lagged, skipped=" << e.skipped << "\n";
    }

    auto remaining = ex::sync_wait(ec::collect(std::move(rx_slow)));
    std::cout << "[broadcast] resumed values:";
    for (int v : std::get<0>(*remaining)) {
        std::cout << ' ' << v;
    }
    std::cout << "\n";
    (void)rx_fast;
}

// 4. watch: latest-value state/config distribution
void demo_watch() {
    auto [tx, rx] = ec::watch::channel<std::string>("v1");
    std::cout << "[watch] current: " << *rx.borrow() << "\n";

    std::jthread updater([&tx] {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        tx.send("v2");
    });

    auto next = ex::sync_wait(rx.next());
    std::cout << "[watch] updated: " << std::get<0>(*next).value_or("<closed>") << "\n";
}

// 5. Composable stream pipeline + async_merge + StreamMap
void demo_streams() {
    auto pipeline = ec::from_vector(std::vector<int>{1, 2, 3, 4, 5, 6})
                    | ec::async_map([](int v) { return v * 2; })
                    | ec::async_filter([](int v) { return v > 4; })
                    | ec::async_take(3);

    auto sum = ex::sync_wait(ec::async_fold(std::move(pipeline), 0, std::plus<>{}));
    std::cout << "[stream] pipeline fold sum: " << std::get<0>(*sum) << "\n";

    // Multiplex named heterogeneous streams into one stream
    ec::StreamMap<int> map;
    map.insert("alpha", ec::from_vector(std::vector<int>{1, 2}));
    map.insert("beta", ec::once(99) | ec::async_map([](int v) { return v + 1; }));

    std::cout << "[StreamMap] entries:";
    auto merged = ex::sync_wait(ec::collect(std::move(map)));
    for (const auto &[name, value] : std::get<0>(*merged)) {
        std::cout << " " << name << "=" << value;
    }
    std::cout << "\n";
}

#if defined(EXEC_CONDUIT_ENABLE_BRIDGE) && EXEC_CONDUIT_ENABLE_BRIDGE
// 6. bridge_sender: adapt callback-style async APIs into cancellable senders
void demo_bridge() {
    std::jthread io_thread;
    auto sender = ec::bridge_sender<std::string>([&io_thread](auto complete) {
        auto cancelled = std::make_shared<std::atomic<bool>>(false);
        io_thread = std::jthread([cancelled, h = std::move(complete)]() mutable {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
            if (!cancelled->load()) {
                h("callback result");
            }
        });
        // Aborter must be idempotent, non-blocking, and noexcept
        return ec::CallbackAbortFn{[cancelled] { cancelled->store(true); }};
    });

    auto res = ex::sync_wait(std::move(sender));
    std::cout << "[bridge] got: " << std::get<0>(*res) << "\n";
}
#endif

// 7. AnySender: type-erased sender with configurable inline SBO
void demo_any_sender() {
    ec::AnySender<int> erased = ex::just(21) | ex::then([](int v) { return v * 2; });
    auto res = ex::sync_wait(std::move(erased));
    std::cout << "[AnySender] got: " << std::get<0>(*res) << "\n";
}

int main() {
    demo_oneshot();
    demo_mpsc_bounded();
    demo_broadcast();
    demo_watch();
    demo_streams();
#if defined(EXEC_CONDUIT_ENABLE_BRIDGE) && EXEC_CONDUIT_ENABLE_BRIDGE
    demo_bridge();
#endif
    demo_any_sender();
    return 0;
}
