#include "transaction/svcc/inpage/page_lock_table.h"
#include "common/exceptions.h"
#include "transaction/svcc/inpage/lock_state/next_key_lock_state.h"

#include <type_traits>

namespace leanstore::transaction::svcc::inpage {

auto PageLockTable::TryAcquire(std::span<const u8> key, const LockAcquisitionParams &params, LockScope upgrade_scope)
  -> LockAcquisitionResult {
  LockAcquisitionResult result;

  locks_.Visit([&](auto &locks) {
    using LockState = typename std::decay_t<decltype(locks)>::LockStateType;

    locks.UpdateOrInsert(key, [&](LockState &lock) {
      if constexpr (IS_NEXT_KEY_LOCK_STATE<LockState>) {
        result = lock.TryAcquire(params, upgrade_scope);
      } else {
        Ensure(params.scope == LockScope(true, false));
        const auto status = lock.TryAcquire(params.policy, upgrade_scope.CoversExactKey());
        result = {status, LockScope(status != LockAcquisitionStatus::ABORT, false)};
      }
    });
  });

  return result;
}

auto PageLockTable::TryRelease(std::span<const u8> key,
                               LockReleaseParams params) -> std::optional<std::vector<wid_t>> {
  std::vector<wid_t> workers_to_wake;

  const bool lock_exists = locks_.Visit([&](auto &locks) {
    using LockState = typename std::decay_t<decltype(locks)>::LockStateType;

    return locks.UpdateIfExists(key, [&](LockState &lock) {
      if constexpr (IS_NEXT_KEY_LOCK_STATE<LockState>) {
        workers_to_wake = lock.Release(params.scope, params.policy.txn_ts, params.policy.exclusive);
      } else {
        Ensure(params.scope == LockScope(true, false));
        workers_to_wake = lock.Release(params.policy.txn_ts, params.policy.exclusive);
      }
    });
  });

  if (!lock_exists) {
    return std::nullopt;
  }

  return workers_to_wake;
}

}  // namespace leanstore::transaction::svcc::inpage
