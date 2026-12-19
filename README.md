# exec-conduit

English | [中文](README.zh-CN.md)

Header-only, sender/receiver-native async channels, composable stream pipelines, and callback bridges for **NVIDIA `stdexec`** and **C++26 `std::execution`**.

## What's Inside

- **Channels** (`exec_conduit/channels/`): intrusive wait nodes (zero heap allocation on suspend) and full stop-token cancellation.
  - `oneshot` — lock-free atomic single-value channel with intrusive refcounting (`send`, `send_error`, `close`, `receiver_detached`).
  - `mpsc` — unbounded (strict global FIFO), bounded (contiguous ring buffer + backpressure), rendezvous (`capacity == 0`), `try_recv_batch`, and optional `lockfree_unbounded` (feature `concurrentqueue`, per-producer FIFO backed by `moodycamel::ConcurrentQueue`).
  - `broadcast` — MPMC contiguous ring-buffered channel with per-receiver cursors, zero-alloc intrusive wakeups, and `broadcast_lagged`.
  - `watch` — SPMC latest-value channel with version tracking, `mark_changed()`, zero-alloc intrusive wakeups, and lock-free atomic `borrow()` for small lock-free trivially copyable types.
- **Async Streams** (`exec_conduit/stream/async_stream.hpp`): statically composed sender-native pipelines with `operator|`.
  - Sources: `empty`, `once`, `from_vector`, `interval_on`.
  - Adaptors: `async_map`, `async_filter`, `async_take`, `async_take_while`, `async_skip`, `async_skip_while`, `async_scan`, `async_flat_map`, `async_zip`, `merge`, `async_merge` (`stdexec` backend).
  - Consumers: `async_for_each`, `async_fold`, `collect`, `count`, `first` (pure stack-safe trampoline senders, zero coroutine frame — work without `task`); `subscribe` (guarded by `EXEC_CONDUIT_HAS_TASK && EXEC_CONDUIT_HAS_ASYNC_SCOPE`).
  - Erasure & fan-in: `AnyAsyncStream` (powered by `exec_conduit::AnySender`), `StreamMap`.
- **Utilities** (`exec_conduit/utils/`):
  - `AnySender<T, SenderSbo, OpSbo>` — move-only type-erased sender with configurable inline SBO (no Boost dependency).
  - `HeldOperation` / `hold_operation`.
  - `start_with_receiver`.
- **Bridge** (`exec_conduit/bridge/`, feature `bridge`, **enabled by default**):
  - `CallbackSender` / `callback_sender` / `bridge_sender` — adapt callback-style async APIs into cancellable senders (uses `boost::detail::spinlock`).
  - `move_only_function` — aliases `std::move_only_function` when available, with an inline-SBO fallback.

## Examples

A complete runnable version lives in [`examples/quickstart.cpp`](examples/quickstart.cpp). Build it with `-DEXEC_CONDUIT_BUILD_EXAMPLES=ON`.

### 1. `oneshot` — single-value handoff

```cpp
#include <exec_conduit/channels/oneshot.hpp>

auto [tx, rx] = exec_conduit::oneshot::channel<std::string>();

std::jthread worker([tx = std::move(tx)]() mutable {
    tx.send("pong");
});

auto res = exec_conduit::exec::sync_wait(std::move(rx));
// std::get<0>(*res) == std::optional<std::string>{"pong"}
// If tx.close() is called instead, the receiver gets std::nullopt.
// If tx.send_error(ep) is called, set_error(ep) is delivered.
```

### 2. `mpsc` — bounded backpressure & rendezvous

```cpp
#include <exec_conduit/channels/mpsc.hpp>
#include <exec_conduit/stream/async_stream.hpp>

// Use capacity == 0 for rendezvous (direct sender-to-receiver handoff).
auto [tx, rx] = exec_conduit::mpsc::bounded<int>(2);

std::jthread producer([tx]() mutable {
    for (int i = 1; i <= 4; ++i) {
        // Suspends when the buffer is full rather than blocking a thread.
        // Inside a coroutine: bool ok = co_await tx.send(i);
        exec_conduit::exec::sync_wait(tx.send(i));
    }
    tx.close();
});

// Receiver satisfies async_stream directly.
auto values = exec_conduit::exec::sync_wait(exec_conduit::collect(std::move(rx)));
// std::get<0>(*values) == std::vector<int>{1, 2, 3, 4}
```

### 3. `broadcast` — multi-consumer fan-out with lag detection

```cpp
#include <exec_conduit/channels/broadcast.hpp>
#include <exec_conduit/stream/async_stream.hpp>

auto [tx, rx_fast] = exec_conduit::broadcast::channel<int>(2);
auto rx_slow = tx.subscribe(); // observes values sent after subscribe()

tx.send(1);
tx.send(2);
tx.send(3); // evicts 1; slow receiver lags behind
tx.close();

try {
    exec_conduit::exec::sync_wait(rx_slow.next());
} catch (const exec_conduit::broadcast::broadcast_lagged &e) {
    // e.skipped == 1; cursor jumped to oldest retained item (2).
}

auto remaining = exec_conduit::exec::sync_wait(exec_conduit::collect(std::move(rx_slow)));
// std::get<0>(*remaining) == std::vector<int>{2, 3}
```

### 4. `watch` — latest-value state & config updates

```cpp
#include <exec_conduit/channels/watch.hpp>

auto [tx, rx] = exec_conduit::watch::channel<std::string>("v1");
auto current = rx.borrow(); // std::optional<std::string>{"v1"}

std::jthread updater([&tx] {
    tx.send("v2");
});

auto updated = exec_conduit::exec::sync_wait(rx.next());
// std::get<0>(*updated) == std::optional<std::string>{"v2"}
// Call rx.mark_changed() if the next pull should immediately re-observe current.
```

### 5. Composable stream pipelines & `StreamMap`

```cpp
#include <exec_conduit/stream/async_stream.hpp>

namespace ec = exec_conduit;

// Static composition: zero virtual calls, zero per-stage heap allocation.
auto pipeline = ec::from_vector(std::vector<int>{1, 2, 3, 4, 5, 6})
                | ec::async_map([](int v) { return v * 2; })
                | ec::async_filter([](int v) { return v > 4; })
                | ec::async_take(3);

auto sum = ec::exec::sync_wait(ec::async_fold(std::move(pipeline), 0, std::plus<>{}));
// std::get<0>(*sum) == 24 (6 + 8 + 10)

// Multiplex named heterogeneous streams (type-erased with ec::AnySender).
ec::StreamMap<int> map;
map.insert("alpha", ec::from_vector(std::vector<int>{1, 2}));
map.insert("beta", ec::once(99) | ec::async_map([](int v) { return v + 1; }));
auto entries = ec::exec::sync_wait(ec::collect(std::move(map)));
```

### 6. Push-based `subscribe` (`stdexec` backend)

```cpp
auto sub = ec::subscribe(
    ec::from_vector(std::vector<int>{3, 4, 5}),
    [](int v) { /* on_next */ },
    [] { /* on_done */ });

ec::exec::sync_wait(sub.on_empty());
```

### 7. `bridge_sender` — wrap callback APIs into cancellable senders

Requires feature `bridge` (enabled by default).

```cpp
#include <exec_conduit/bridge/callback_sender.hpp>

std::jthread io_thread;
auto sender = exec_conduit::bridge_sender<std::string>([&io_thread](auto complete) {
    auto cancelled = std::make_shared<std::atomic<bool>>(false);
    io_thread = std::jthread([cancelled, h = std::move(complete)]() mutable {
        if (!cancelled->load()) {
            h("callback result");
        }
    });
    // Aborter must be idempotent, non-blocking, and noexcept.
    return exec_conduit::CallbackAbortFn{[cancelled] { cancelled->store(true); }};
});

auto res = exec_conduit::exec::sync_wait(std::move(sender));
// Cancelling via stop_token triggers the aborter and completes with set_stopped().
```

### 8. `AnySender` — SBO type erasure without Boost

```cpp
#include <exec_conduit/utils/any_sender.hpp>

exec_conduit::AnySender<int> erased =
    exec_conduit::exec::just(21) | exec_conduit::exec::then([](int v) { return v * 2; });

auto res = exec_conduit::exec::sync_wait(std::move(erased));
// std::get<0>(*res) == 42
```

## Backend Selection (`stdexec` vs C++26 `std::execution`)

All headers go through [`exec_compat.hpp`](include/exec_conduit/exec_compat.hpp), which maps P2300 primitives into `exec_conduit::exec`:

- Core sender/receiver types & algorithms map to `stdexec::*` or `std::execution::*`.
- Stop-token primitives map to `stdexec::*` or `std::*` (`<stop_token>` in C++26).
- Optional extensions (`task`, `async_scope`) are gated by `EXEC_CONDUIT_HAS_TASK` and `EXEC_CONDUIT_HAS_ASYNC_SCOPE`.

### CMake Options

| Option | Default | Description |
| --- | --- | --- |
| `EXEC_CONDUIT_USE_STD_EXECUTION` | `OFF` | Use C++26 `<execution>` + `<stop_token>` instead of `stdexec` |
| `EXEC_CONDUIT_ENABLE_BRIDGE` | `ON` | Enable callback bridge headers (`Boost::smart_ptr`) |
| `EXEC_CONDUIT_ENABLE_CONCURRENTQUEUE` | `OFF` | Enable `mpsc::lockfree_unbounded` (`unofficial::concurrentqueue`) |
| `EXEC_CONDUIT_BUILD_TESTS` | `ON` (top-level) | Build Catch2 unit tests |
| `EXEC_CONDUIT_BUILD_EXAMPLES` | `OFF` | Build `examples/quickstart.cpp` |

### CMake Integration

```cmake
find_package(exec-conduit CONFIG REQUIRED)
target_link_libraries(my_app PRIVATE exec_conduit::exec_conduit)
```

### vcpkg Usage

```json
{
  "dependencies": [
    "exec-conduit"
  ]
}
```

- Default features: `stdexec`, `bridge`.
- Enable high-throughput lock-free `mpsc::lockfree_unbounded` (per-producer FIFO):
  ```json
  { "name": "exec-conduit", "features": ["concurrentqueue"] }
  ```
- Channels + streams + `AnySender` without Boost:
  ```json
  { "name": "exec-conduit", "default-features": false, "features": ["stdexec"] }
  ```
- C++26 `std::execution` backend (zero third-party dependencies without `bridge`):
  ```json
  { "name": "exec-conduit", "default-features": false, "features": ["std-execution"] }
  ```

## License

MIT License — see [`LICENSE`](LICENSE).
