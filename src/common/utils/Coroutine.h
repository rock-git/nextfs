#pragma once

#include <common/utils/Result.h>
#include <folly/Unit.h>
#include <folly/coro/Task.h>
#include <folly/coro/WithCancellation.h>
#include <type_traits>

namespace nextfs {
template <typename T>
using CoTask = folly::coro::Task<T>;

template <typename T>
using CoTryTask = CoTask<std::conditional_t<std::is_void_v<T>, nextfs::Result<Void>, nextfs::Result<T>>>;

template <typename T>
struct IsCoTask : std::false_type {};

template <typename T>
struct IsCoTask<CoTask<T>> : std::true_type {};

template <typename T>
inline constexpr bool IsCoTaskV = IsCoTask<T>::value;

template <typename T>
struct RemoveCoroutine {
  using type = T;
};

template <typename T>
struct RemoveCoroutine<CoTask<T>> {
  using type = T;
};

using CancellationToken = folly::CancellationToken;
using CancellationSource = folly::CancellationSource;
using OperationCancelled = folly::OperationCancelled;

}  // namespace nextfs
