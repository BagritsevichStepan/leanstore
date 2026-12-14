#pragma once

#include "common/exceptions.h"
#include "common/typedefs.h"
#include "transaction/svcc/inpage/lock_policy.h"
#include "transaction/svcc/inpage/page_lock/page_lock_mode.h"

#include <vector>

namespace leanstore::transaction::svcc::inpage {

/**
 * @brief Hierarchical page lock, No-Wait: a worker that meets a conflicting mode gives up and aborts.
 */
class NoWaitHierarchicalLock {
 public:
  auto TryAcquire(PageLockParams params, bool holds_intention_shared) -> LockAcquisitionStatus;
  auto Release(PageLockMode mode, timestamp_t txn_ts, bool restore_intention_shared) -> std::vector<wid_t>;

 private:
  void Acquire(PageLockParams params, bool holds_intention_shared);

  auto HasForeignShared(PageLockParams params) const -> bool;
  auto HasForeignExclusive(PageLockParams params) const -> bool;
  auto HasForeignIntentionShared(PageLockParams params) const -> bool;
  auto HasForeignIntentionExclusive(PageLockParams params) const -> bool;

  u32 intention_shared_count_{0};
  u32 intention_exclusive_count_{0};
  u16 shared_count_{0};
  bool exclusive_held_{false};
};

// Implementation
inline auto NoWaitHierarchicalLock::HasForeignShared(PageLockParams params) const -> bool {
  return shared_count_ > (params.own_shared ? 1 : 0);
}

inline auto NoWaitHierarchicalLock::HasForeignExclusive(PageLockParams params) const -> bool {
  return exclusive_held_ && !params.own_exclusive;
}

inline auto NoWaitHierarchicalLock::HasForeignIntentionShared(PageLockParams params) const -> bool {
  return intention_shared_count_ > params.own_intention_shared;
}

inline auto NoWaitHierarchicalLock::HasForeignIntentionExclusive(PageLockParams params) const -> bool {
  return intention_exclusive_count_ > params.own_intention_exclusive;
}

}  // namespace leanstore::transaction::svcc::inpage
