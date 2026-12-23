# exec-conduit

[English](README.md) | 中文

纯头文件（header-only）、**受 Rust Tokio 启发（Tokio-inspired）**、基于 Sender/Receiver 原生设计的异步通道、可组合异步流管道与回调桥接库，同时支持 **NVIDIA `stdexec`** 与 **C++26 `std::execution`**。

你可以把它理解为把 Rust `tokio::sync` 通道和 `tokio_stream` / `futures::Stream` 的使用体验带到 C++20 P2300 sender/receiver 生态里——运行时调度本身仍交给 `stdexec` / `std::execution`。

| `exec-conduit` | Rust / Tokio 对应概念 |
| --- | --- |
| `oneshot` | `tokio::sync::oneshot` |
| `mpsc`（`unbounded`、`bounded`、rendezvous、`lockfree_unbounded`） | `tokio::sync::mpsc` |
| `broadcast`（`broadcast_lagged`） | `tokio::sync::broadcast` |
| `watch`（`borrow`、`mark_changed`） | `tokio::sync::watch` |
| `async_stream` 算子与 `StreamMap` | `tokio_stream::StreamExt` / `StreamMap` |

## 模块一览

- **通道**（`exec_conduit/channels/`）：侵入式等待节点（挂起零堆分配），支持完整的 `stop_token` 取消语义。
  - `oneshot` — 无锁原子状态机 + 侵入式引用计数单值通道（`send`、`send_error`、`close`、`receiver_detached`）。
  - `mpsc` — 无界（严格全局 FIFO）、有界（连续环形缓冲 + 背压）、会合（`capacity == 0`）、`try_recv_batch` 批量 drain，以及可选的 `lockfree_unbounded`（feature `concurrentqueue`，基于 `moodycamel::ConcurrentQueue`，单生产者内部 FIFO，多核 8P1C 实测 > 400 M/s）。
  - `broadcast` — 多生产者多消费者连续环形缓冲通道，每个 receiver 独立游标、零堆分配侵入式唤醒，支持 `broadcast_lagged` 落后感知。
  - `watch` — 单生产者多消费者最新值通道，带版本号、`mark_changed()`、零堆分配侵入式唤醒，以及对小标量类型的无锁 `borrow()` 快路径。
- **异步流**（`exec_conduit/stream/async_stream.hpp`）：基于 `operator|` 静态组合的 sender 原生流管道。
  - 源：`empty`、`once`、`from_vector`、`interval_on`。
  - 算子：`async_map`、`async_filter`、`async_take`、`async_take_while`、`async_skip`、`async_skip_while`、`async_scan`、`async_flat_map`、`async_zip`、`merge`、`async_merge`（`stdexec` 后端）。
  - 消费者：`async_for_each`、`async_fold`、`collect`、`count`、`first`（纯栈安全 trampoline sender，零协程帧，不依赖 `task`）；`subscribe`（受 `EXEC_CONDUIT_HAS_TASK && EXEC_CONDUIT_HAS_ASYNC_SCOPE` 控制）。
  - 类型擦除与扇入：`AnyAsyncStream`（内部使用自家 `exec_conduit::AnySender`）、`StreamMap`。
- **通用工具**（`exec_conduit/utils/`）：
  - `AnySender<T, SenderSbo, OpSbo>` — 仅可移动的类型擦除 sender，可配置内联 SBO（**不依赖 Boost**）。
  - `HeldOperation` / `hold_operation`。
  - `start_with_receiver`。
- **回调桥接**（`exec_conduit/bridge/`，feature `bridge`，**默认开启**）：
  - `CallbackSender` / `callback_sender` / `bridge_sender` — 把回调风格异步 API 包装成可取消的 P2300 sender（使用 `boost::detail::spinlock`）。
  - `move_only_function` — 工具链提供 `std::move_only_function` 时直接别名，否则使用内置 SBO 回退实现。

## 使用示例

完整可编译运行的示例见 [`examples/quickstart.cpp`](examples/quickstart.cpp)，构建时传入 `-DEXEC_CONDUIT_BUILD_EXAMPLES=ON` 即可。

### 1. `oneshot` — 单次值传递

```cpp
#include <exec_conduit/channels/oneshot.hpp>

auto [tx, rx] = exec_conduit::oneshot::channel<std::string>();

std::jthread worker([tx = std::move(tx)]() mutable {
    tx.send("pong");
});

auto res = exec_conduit::exec::sync_wait(std::move(rx));
// std::get<0>(*res) == std::optional<std::string>{"pong"}
// 若调用 tx.close()，接收端会收到 std::nullopt。
// 若调用 tx.send_error(ep)，则会通过 set_error(ep) 传递错误。
```

### 2. `mpsc` — 有界背压与会合通道

```cpp
#include <exec_conduit/channels/mpsc.hpp>
#include <exec_conduit/stream/async_stream.hpp>

// capacity == 0 表示会合模式（rendezvous）：值直接从 sender 交给挂起的 receiver。
auto [tx, rx] = exec_conduit::mpsc::bounded<int>(2);

std::jthread producer([tx]() mutable {
    for (int i = 1; i <= 4; ++i) {
        // 缓冲区满时挂起而不是阻塞线程。
        // 在协程中可直接写：bool ok = co_await tx.send(i);
        exec_conduit::exec::sync_wait(tx.send(i));
    }
    tx.close();
});

// Receiver 直接满足 async_stream concept。
auto values = exec_conduit::exec::sync_wait(exec_conduit::collect(std::move(rx)));
// std::get<0>(*values) == std::vector<int>{1, 2, 3, 4}
```

### 3. `broadcast` — 多消费者广播与 lagging 感知

```cpp
#include <exec_conduit/channels/broadcast.hpp>
#include <exec_conduit/stream/async_stream.hpp>

auto [tx, rx_fast] = exec_conduit::broadcast::channel<int>(2);
auto rx_slow = tx.subscribe(); // 仅接收 subscribe() 之后发送的值

tx.send(1);
tx.send(2);
tx.send(3); // 逐出 1；慢消费者落后
tx.close();

try {
    exec_conduit::exec::sync_wait(rx_slow.next());
} catch (const exec_conduit::broadcast::broadcast_lagged &e) {
    // e.skipped == 1；游标自动跳到最旧的保留元素（2）。
}

auto remaining = exec_conduit::exec::sync_wait(exec_conduit::collect(std::move(rx_slow)));
// std::get<0>(*remaining) == std::vector<int>{2, 3}
```

### 4. `watch` — 最新值状态 / 配置通知

```cpp
#include <exec_conduit/channels/watch.hpp>

auto [tx, rx] = exec_conduit::watch::channel<std::string>("v1");
auto current = rx.borrow(); // std::optional<std::string>{"v1"}

std::jthread updater([&tx] {
    tx.send("v2");
});

auto updated = exec_conduit::exec::sync_wait(rx.next());
// std::get<0>(*updated) == std::optional<std::string>{"v2"}
// 若希望下一次 pull 立即重新读取当前值，可调用 rx.mark_changed()。
```

### 5. 可组合异步流管道与 `StreamMap`

```cpp
#include <exec_conduit/stream/async_stream.hpp>

namespace ec = exec_conduit;

// 静态组合：无虚函数调用，无每级堆分配。
auto pipeline = ec::from_vector(std::vector<int>{1, 2, 3, 4, 5, 6})
                | ec::async_map([](int v) { return v * 2; })
                | ec::async_filter([](int v) { return v > 4; })
                | ec::async_take(3);

auto sum = ec::exec::sync_wait(ec::async_fold(std::move(pipeline), 0, std::plus<>{}));
// std::get<0>(*sum) == 24 (6 + 8 + 10)

// 多路复用多个具名异构流（内部使用 ec::AnySender 做类型擦除）。
ec::StreamMap<int> map;
map.insert("alpha", ec::from_vector(std::vector<int>{1, 2}));
map.insert("beta", ec::once(99) | ec::async_map([](int v) { return v + 1; }));
auto entries = ec::exec::sync_wait(ec::collect(std::move(map)));
```

### 6. 推送式消费 `subscribe`（`stdexec` 后端）

```cpp
auto sub = ec::subscribe(
    ec::from_vector(std::vector<int>{3, 4, 5}),
    [](int v) { /* on_next */ },
    [] { /* on_done */ });

ec::exec::sync_wait(sub.on_empty());
```

### 7. `bridge_sender` — 把回调 API 桥接为可取消 sender

需要 `bridge` feature（默认开启）。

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
    // aborter 必须幂等、非阻塞且不抛异常。
    return exec_conduit::CallbackAbortFn{[cancelled] { cancelled->store(true); }};
});

auto res = exec_conduit::exec::sync_wait(std::move(sender));
// 通过 stop_token 取消时会调用 aborter 并以 set_stopped() 完成。
```

### 8. `AnySender` — 不依赖 Boost 的 SBO 类型擦除 sender

```cpp
#include <exec_conduit/utils/any_sender.hpp>

exec_conduit::AnySender<int> erased =
    exec_conduit::exec::just(21) | exec_conduit::exec::then([](int v) { return v * 2; });

auto res = exec_conduit::exec::sync_wait(std::move(erased));
// std::get<0>(*res) == 42
```

## 后端切换（`stdexec` vs C++26 `std::execution`）

所有头文件都通过 [`exec_compat.hpp`](include/exec_conduit/exec_compat.hpp) 统一从 `exec_conduit::exec` 取用 P2300 原语：

- 核心 sender / receiver 类型与算法映射到 `stdexec::*` 或 `std::execution::*`。
- `stop_token` 系列映射到 `stdexec::*` 或 `std::*`（C++26 的 `<stop_token>`）。
- 非通用扩展（`task`、`async_scope`）通过 `EXEC_CONDUIT_HAS_TASK` 和 `EXEC_CONDUIT_HAS_ASYNC_SCOPE` 条件保护。

### CMake 选项

| 选项 | 默认值 | 说明 |
| --- | --- | --- |
| `EXEC_CONDUIT_USE_STD_EXECUTION` | `OFF` | 使用 C++26 `<execution>` + `<stop_token>` 替代 `stdexec` |
| `EXEC_CONDUIT_ENABLE_BRIDGE` | `ON` | 启用回调桥接头文件（依赖 `Boost::smart_ptr` 或 `Boost::headers`） |
| `EXEC_CONDUIT_ENABLE_CONCURRENTQUEUE` | `OFF` | 启用 `mpsc::lockfree_unbounded`（依赖 `unofficial::concurrentqueue` 或 `concurrentqueue`） |
| `EXEC_CONDUIT_INSTALL` | `ON`（顶层工程时） | 生成 install 规则与 CMake 包导出文件 |
| `EXEC_CONDUIT_INSTALL_CPS` | `OFF` | 安装 CPS（`exec-conduit.cps`）包元数据（需要 CMake >= 4.3，且依赖目标需满足规范 CPS 命名空间） |
| `EXEC_CONDUIT_BUILD_TESTS` | `ON`（顶层工程时） | 构建 Catch2 单元测试 |
| `EXEC_CONDUIT_BUILD_EXAMPLES` | `OFF` | 构建 `examples/quickstart.cpp` |

### CMake 接入

**已安装包引入（`find_package`）：**

```cmake
find_package(exec-conduit CONFIG REQUIRED)
target_link_libraries(my_app PRIVATE exec_conduit::exec_conduit)
```

**源码子工程引入（`FetchContent` / `add_subdirectory`）：**

作为子工程引入时，`EXEC_CONDUIT_INSTALL` 与 `EXEC_CONDUIT_BUILD_TESTS` 会自动默认为 `OFF`。请确保依赖（`stdexec` 以及可选的 `Boost` / `concurrentqueue`）在父工程中已可被 CMake 找到。

```cmake
include(FetchContent)
FetchContent_Declare(
    exec-conduit
    GIT_REPOSITORY https://github.com/deretame/exec-conduit.git
    GIT_TAG v0.2.2
)
FetchContent_MakeAvailable(exec-conduit)

target_link_libraries(my_app PRIVATE exec_conduit::exec_conduit)
```

> **关于 CPS（`EXEC_CONDUIT_INSTALL_CPS`）：** 在 CMake 4.3+ 下开启 `-DEXEC_CONDUIT_INSTALL_CPS=ON` 会同时生成 `cps/exec-conduit/exec-conduit.cps`。当前 CMake 要求所有被链接的依赖目标位于其所属包的规范命名空间下（如 `stdexec::*`），因此在零依赖配置（`EXEC_CONDUIT_USE_STD_EXECUTION=ON` + `EXEC_CONDUIT_ENABLE_BRIDGE=OFF`）或使用规范命名空间的依赖下可直接生成；而目前 vcpkg 提供的 `STDEXEC::stdexec` / `Boost::smart_ptr` 会被 CMake 的 CPS 导出校验拒绝。

### Conan 2 使用

暂未收录至 ConanCenterIndex（见 [conan-io/conan-center-index#31807](https://github.com/conan-io/conan-center-index/pull/31807)——需等待更长的发布历史与外部采用后再重新提交）。

**直接从 GitHub 引入（Conan 2.35+，实验性特性）：**

仓库根目录已提供 [`conanfile.py`](conanfile.py)，可在消费者的 `conanfile.py` 中使用 Conan 的 [`git` 依赖语法](https://docs.conan.io/2/devops/git_requires.html#example)（不支持 `conanfile.txt` 或 `--requires`）：

```python
def requirements(self):
    self.requires("exec-conduit/0.2.2", git="deretame/exec-conduit")
    # 包含根目录 conanfile.py 的后续版本 tag（v0.2.2 之后）也可直接锁定 tag：
    # self.requires("exec-conduit/0.2.3", git="deretame/exec-conduit@v0.2.3")
```

**或者本地导出：**

```bash
conan create . -tf conan/all/test_package -s compiler.cppstd=20 -o "boost/*:header_only=True" --build=missing
```

`conanfile.txt` 示例：

```ini
[requires]
exec-conduit/0.2.2

[options]
boost/*:header_only=True

[generators]
CMakeDeps
CMakeToolchain
```

- 默认 options：`use_std_execution=False`、`with_bridge=True`、`with_concurrentqueue=False`。
- 不引入 Boost：`-o "exec-conduit/*:with_bridge=False"`。
- 启用无锁 `mpsc::lockfree_unbounded`：`-o "exec-conduit/*:with_concurrentqueue=True"`。
- 提示：ConanCenter 的 `boost` 默认 `header_only=False`，如不需要编译版 Boost 库请传入 `-o "boost/*:header_only=True"`。

### vcpkg 使用

```json
{
  "dependencies": [
    "exec-conduit"
  ]
}
```

- 默认 features：`stdexec`、`bridge`。
- 启用高吞吐无锁 `mpsc::lockfree_unbounded`（单生产者内部 FIFO）：
  ```json
  { "name": "exec-conduit", "features": ["concurrentqueue"] }
  ```
- 只要通道 + 流 + `AnySender`（不引入 Boost）：
  ```json
  { "name": "exec-conduit", "default-features": false, "features": ["stdexec"] }
  ```
- 使用 C++26 `std::execution` 后端（不开启 `bridge` 时零第三方依赖）：
  ```json
  { "name": "exec-conduit", "default-features": false, "features": ["std-execution"] }
  ```

## 许可证

MIT License — 详见 [`LICENSE`](LICENSE)。
