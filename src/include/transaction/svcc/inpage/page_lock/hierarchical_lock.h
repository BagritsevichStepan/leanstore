#pragma once

#include "transaction/svcc/inpage/lock_policy.h"
#include "transaction/svcc/inpage/page_lock/no_wait_hierarchical_lock.h"
#include "transaction/svcc/inpage/page_lock/page_lock_mode.h"
#include "transaction/svcc/inpage/page_lock/wait_die_hierarchical_lock.h"

#include <variant>
#include <vector>

namespace leanstore::transaction::svcc::inpage {

/**
 * @brief The lock of a page under hierarchical granularity, of the lock policy of this run.
 */
class HierarchicalLock {
 public:
  HierarchicalLock();

  auto TryAcquire(PageLockParams params, bool holds_intention_shared) -> LockAcquisitionStatus;
  auto Release(PageLockMode mode, timestamp_t txn_ts, bool restore_intention_shared) -> std::vector<wid_t>;

 private:
  std::variant<NoWaitHierarchicalLock, WaitDieHierarchicalLock> lock_;
};

// Implementation
inline HierarchicalLock::HierarchicalLock() {
  if (IsNoWait()) {
    lock_.emplace<NoWaitHierarchicalLock>();
  } else {
    lock_.emplace<WaitDieHierarchicalLock>();
  }
}

inline auto HierarchicalLock::TryAcquire(PageLockParams params, bool holds_intention_shared) -> LockAcquisitionStatus {
  Ensure(params.wanted_lock_mode != PageLockMode::NONE);
  Ensure(!holds_intention_shared || params.wanted_lock_mode == PageLockMode::INTENTION_EXCLUSIVE);
  return std::visit([&](auto &lock) { return lock.TryAcquire(params, holds_intention_shared); }, lock_);
}

inline auto HierarchicalLock::Release(PageLockMode mode, timestamp_t txn_ts,
                                      bool restore_intention_shared) -> std::vector<wid_t> {
  Ensure(!restore_intention_shared || mode == PageLockMode::INTENTION_EXCLUSIVE);
  return std::visit([&](auto &lock) { return lock.Release(mode, txn_ts, restore_intention_shared); }, lock_);
}

}  // namespace leanstore::transaction::svcc::inpage
