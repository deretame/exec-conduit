#pragma once

#include <concepts>
#include <type_traits>

namespace exec_conduit {

// Value type transferable through channels and async streams.
// Supports move-only payloads and rejects cv-qualified types.
template <typename T>
concept channel_value = std::movable<T> && !std::is_const_v<T> && !std::is_volatile_v<T>;

} // namespace exec_conduit
