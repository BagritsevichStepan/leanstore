#pragma once

#include "common/exceptions.h"
#include "common/typedefs.h"
#include "transaction/svcc/inpage/detail/timestamp_sorted_list.h"
#include "transaction/svcc/inpage/lock_policy.h"
#include "transaction/svcc/inpage/page_lock/page_lock_mode.h"

#include <vector>

namespace leanstore::transaction::svcc::inpage {

struct PageOwnerNode {
  auto ConflictsWith(PageLockMode wanted_lock_mode) const -> bool;
  auto HoldsNothing() const -> bool;

  timestamp_t ts{0};
  u16 intention_shared_count{0};
  u16 intention_exclusive_count{0};
  bool holds_shared{false};
  bool holds_exclusive{false};
};

struct PageWaiterNode {
  timestamp_t ts{0};
  wid_t worker_id{0};
  PageLockMode wanted_lock_mode{PageLockMode::NONE};
  bool holds_intention_shared{false};
};

/**
 * @brief Hierarchical page lock, Wait-Die: a worker older than the holders waits for them, a younger one dies.
 */
class WaitDieHierarchicalLock {
 public:
  auto TryAcquire(PageLockParams params, bool holds_intention_shared) -> LockAcquisitionStatus;
  auto Release(PageLockMode mode, timestamp_t txn_ts, bool restore_intention_shared) -> std::vector<wid_t>;

 private:
  void Acquire(PageLockParams params, bool holds_intention_shared);
  auto PromoteWaiters() -> std::vector<wid_t>;

  auto HasConflictingOwner(PageLockMode wanted_lock_mode, timestamp_t txn_ts) const -> bool;

  auto GetOldestOwnerTimestamp() const -> timestamp_t;

  detail::TimestampSortedList<PageOwnerNode> owners_;
  detail::TimestampSortedList<PageWaiterNode> waiters_;
};

}  // namespace leanstore::transaction::svcc::inpage
