#include "transaction/svcc/inpage/page_lock_table.h"
#include "common/exceptions.h"

#include <type_traits>

namespace leanstore::transaction::svcc::inpage {

auto PageLockTable::TryAcquire(std::span<const u8> key, const LockPolicyParams &params, bool holds_shared)
  -> LockAcquisitionStatus {
  LockAcquisitionStatus status;

  locks_.Visit([&](auto &locks) {
    using LockState = typename std::decay_t<decltype(locks)>::LockStateType;

    locks.UpdateOrInsert(key, [&](LockState &lock) { status = lock.TryAcquire(params, holds_shared); });
  });

  return status;
}

auto PageLockTable::TryRelease(std::span<const u8> key,
                               const LockPolicyParams &params) -> std::optional<std::vector<wid_t>> {
  std::vector<wid_t> workers_to_wake;

  const bool lock_exists = locks_.Visit([&](auto &locks) {
    using LockState = typename std::decay_t<decltype(locks)>::LockStateType;

    return locks.UpdateIfExists(key, [&](LockState &lock) {
      workers_to_wake = lock.Release(params.txn_ts, params.exclusive);
    });
  });

  if (!lock_exists) {
    return std::nullopt;
  }

  return workers_to_wake;
}

}  // namespace leanstore::transaction::svcc::inpage
