#pragma once

#include "common/exceptions.h"
#include "common/typedefs.h"
#include "transaction/svcc/inpage/lock_granularity.h"
#include "transaction/svcc/inpage/lock_policy.h"
#include "transaction/svcc/inpage/lock_state/no_wait_lock_state.h"
#include "transaction/svcc/inpage/lock_state/wait_die_lock_state.h"

#include <cstring>
#include <span>
#include <type_traits>
#include <vector>

namespace leanstore::transaction::svcc::inpage {

/**
 * @brief Stores separate lock states for a key and the gap before it
 */
template <class LockState>
class NextKeyLockState {
 public:
  auto TryAcquire(const LockAcquisitionParams &params, LockScope upgrade_scope) -> LockAcquisitionResult;
  auto Release(LockScope scope, timestamp_t txn_ts, bool exclusive) -> std::vector<wid_t>;
  auto IsFree() const -> bool;
  auto IsRangeLockFree() const -> bool;

  auto ToRawBytes() const -> std::vector<u8>;
  static auto FromRawBytes(std::span<const u8> payload) -> NextKeyLockState;

 private:
  LockState exact_key_;
  LockState range_;
};

template <typename LockState>
inline constexpr bool IS_NEXT_KEY_LOCK_STATE = false;

template <typename LockState>
inline constexpr bool IS_NEXT_KEY_LOCK_STATE<NextKeyLockState<LockState>> = true;

// Implementation
template <class LockState>
auto NextKeyLockState<LockState>::TryAcquire(const LockAcquisitionParams &params, LockScope upgrade_scope)
  -> LockAcquisitionResult {
  LockAcquisitionStatus result = LockAcquisitionStatus::ACQUIRED;
  bool exact_key_acquired = false;
  bool range_acquired = false;

  if (params.scope.CoversRange()) {
    result = range_.TryAcquire(params.policy, upgrade_scope.CoversRange());
    range_acquired = (result == LockAcquisitionStatus::ACQUIRED);
  }

  if (result == LockAcquisitionStatus::ACQUIRED && params.scope.CoversExactKey()) {
    result = exact_key_.TryAcquire(params.policy, upgrade_scope.CoversExactKey());
    exact_key_acquired = (result == LockAcquisitionStatus::ACQUIRED);
  }

  return {result, LockScope(exact_key_acquired, range_acquired)};
}

template <class LockState>
auto NextKeyLockState<LockState>::Release(LockScope scope, timestamp_t txn_ts, bool exclusive)
  -> std::vector<wid_t> {
  Ensure(!scope.IsEmpty());

  const bool covers_exact_key = scope.CoversExactKey();
  const bool covers_range = scope.CoversRange();

  std::vector<wid_t> workers_to_wake;

  if (covers_exact_key) {
    workers_to_wake = exact_key_.Release(txn_ts, exclusive);
  }

  if (covers_range) {
    auto range_workers_to_wake = range_.Release(txn_ts, exclusive);
    workers_to_wake.insert(workers_to_wake.end(), range_workers_to_wake.begin(), range_workers_to_wake.end());
  }

  return workers_to_wake;
}

template <class LockState>
auto NextKeyLockState<LockState>::IsFree() const -> bool {
  return exact_key_.IsFree() && range_.IsFree();
}

template <class LockState>
auto NextKeyLockState<LockState>::IsRangeLockFree() const -> bool {
  return range_.IsFree();
}

template <class LockState>
auto NextKeyLockState<LockState>::ToRawBytes() const -> std::vector<u8> {
  const auto exact_key_payload = exact_key_.ToRawBytes();
  const auto range_payload = range_.ToRawBytes();

  std::vector<u8> payload;
  payload.reserve(exact_key_payload.size() + range_payload.size());

  if constexpr (std::is_same_v<LockState, WaitDieLockState>) {
    const auto exact_key_size = static_cast<u32>(exact_key_payload.size());

    payload.resize(sizeof(exact_key_size));
    std::memcpy(payload.data(), &exact_key_size, sizeof(exact_key_size));
  }

  payload.insert(payload.end(), exact_key_payload.begin(), exact_key_payload.end());
  payload.insert(payload.end(), range_payload.begin(), range_payload.end());

  return payload;
}

template <class LockState>
auto NextKeyLockState<LockState>::FromRawBytes(std::span<const u8> payload) -> NextKeyLockState {
  size_t exact_key_size;

  if constexpr (std::is_same_v<LockState, NoWaitLockState>) {
    Ensure(payload.size() % 2 == 0);
    exact_key_size = payload.size() / 2;
  } else {
    Ensure(payload.size() >= sizeof(u32));

    u32 size;
    std::memcpy(&size, payload.data(), sizeof(size));

    payload = payload.subspan(sizeof(size));
    exact_key_size = size;
  }

  Ensure(payload.size() >= exact_key_size);

  NextKeyLockState state;
  state.exact_key_ = LockState::FromRawBytes(payload.first(exact_key_size));
  state.range_ = LockState::FromRawBytes(payload.subspan(exact_key_size));

  return state;
}

}  // namespace leanstore::transaction::svcc::inpage
