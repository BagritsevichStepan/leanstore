#pragma once

#include "common/exceptions.h"
#include "common/typedefs.h"
#include "transaction/svcc/inpage/detail/timestamp_sorted_list.h"
#include "transaction/svcc/inpage/lock_state/wait_die_lock_state.h"
#include "transaction/svcc/inpage/page_lock/hierarchical_lock.h"

#include <vector>

namespace leanstore::transaction::svcc::inpage {

struct PageOwnerNode {
  auto ConflictsWith(PageLockMode wanted_lock_mode) const -> bool;

  timestamp_t ts{0};
  u32 intention_exclusive_count{0};
  bool holds_shared{false};
};

struct PageWaiterNode {
  timestamp_t ts{0};
  wid_t worker_id{0};
  PageLockMode wanted_lock_mode{PageLockMode::NONE};
};

/**
 * @brief Hierarchical page lock, Wait-Die: a worker older than the holders waits for them, a younger one dies.
 */
class WaitDieHierarchicalLock : public HierarchicalLock {
 public:
  WaitDieHierarchicalLock() = default;
  WaitDieHierarchicalLock(timestamp_t txn_ts, bool holds_shared);

  auto TryAcquire(const PageLockAcquisitionParams &params) -> LockAcquisitionStatus override;
  auto Release(PageLockReleaseParams params) -> std::vector<wid_t> override;

  auto HasForeignCoarseLock(timestamp_t txn_ts, bool own_shared) const -> bool override;
  
  auto GetWaiters() const -> std::vector<wid_t> override;
  
  auto MergeInto(HierarchicalLock &right) -> std::vector<wid_t> override;

  /* Leaf split: counts into this lock the intentions that the lock of one key of its page holds above it */
  void AddIntentionsOfKeyLock(const WaitDieLockState &key_lock);

 private:
  auto HasForeignIntentionExclusiveLock(timestamp_t txn_ts, wid_t worker_id) const -> bool override;

  void AddIntentionExclusive(timestamp_t txn_ts);

  auto WakeWaitersToRetry() -> std::vector<wid_t>;

  auto HasConflictingOwner(PageLockMode wanted_lock_mode, timestamp_t txn_ts) const -> bool;
  auto HasForeignLock(timestamp_t txn_ts, bool check_shared) const -> bool;

  auto GetOldestOwnerTimestamp() const -> timestamp_t;

  detail::TimestampSortedList<PageOwnerNode> owners_;
  detail::TimestampSortedList<PageWaiterNode> waiters_;
};

// Implementation
inline WaitDieHierarchicalLock::WaitDieHierarchicalLock(timestamp_t txn_ts, bool holds_shared) {
  if (holds_shared) {
    owners_.Insert({txn_ts}).holds_shared = true;
  }
}

inline auto WaitDieHierarchicalLock::HasForeignCoarseLock(timestamp_t txn_ts,
                                                   [[maybe_unused]] bool own_shared) const -> bool {
  return HasForeignLock(txn_ts, true);
}

inline auto WaitDieHierarchicalLock::HasForeignIntentionExclusiveLock(
  timestamp_t txn_ts, [[maybe_unused]] wid_t worker_id) const -> bool {
  return HasForeignLock(txn_ts, false);
}

inline auto WaitDieHierarchicalLock::HasForeignLock(timestamp_t txn_ts, bool check_shared) const -> bool {
  return owners_.FindIf([&](const PageOwnerNode &owner) {
           if (owner.ts == txn_ts) {
             return false;
           }

           return check_shared ? owner.holds_shared : owner.intention_exclusive_count > 0;
         }) != nullptr;
}

}  // namespace leanstore::transaction::svcc::inpage
