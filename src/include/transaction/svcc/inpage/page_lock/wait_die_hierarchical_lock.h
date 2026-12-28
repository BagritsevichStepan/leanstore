#pragma once

#include "common/exceptions.h"
#include "common/typedefs.h"
#include "transaction/svcc/inpage/detail/node_pool.h"
#include "transaction/svcc/inpage/detail/timestamp_linked_list.h"
#include "transaction/svcc/inpage/lock_policy.h"
#include "transaction/svcc/inpage/lock_state/wait_die_lock_state.h"
#include "transaction/svcc/inpage/page_lock/page_lock_mode.h"

#include <memory>
#include <vector>

namespace leanstore::transaction::svcc::inpage {

struct PageOwnerNode {
  timestamp_t ts{0};
  u32 intention_exclusive_count{0};
  PageOwnerNode *next{nullptr};
};

using PageOwnerNodePool = detail::NodePool<PageOwnerNode, 256>;

struct PageWaiterNode {
  timestamp_t ts{0};
  wid_t worker_id{0};
  PageLockMode wanted_lock_mode{PageLockMode::NONE};
  PageWaiterNode *next{nullptr};
};

using PageWaiterNodePool = detail::NodePool<PageWaiterNode, 32>;

/**
 * @brief Hierarchical page lock, Wait-Die: a worker older than the holders waits for them, a younger one dies.
 */
class WaitDieHierarchicalLock {
 public:
  WaitDieHierarchicalLock() = default;
  WaitDieHierarchicalLock(timestamp_t txn_ts, bool holds_shared);

  auto TryAcquire(const PageLockAcquisitionParams &params) -> LockAcquisitionStatus;
  auto Release(PageLockReleaseParams params) -> std::vector<wid_t>;

  auto HasForeignCoarseLock(timestamp_t txn_ts, bool own_shared) const -> bool;
  auto HasForeignIntentionExclusiveLock(timestamp_t txn_ts, wid_t worker_id) const -> bool;

  /* Leaf split */
  void AddIntentionsOfKeyLock(const WaitDieLockState &key_lock);
  /* Leaf merge */
  auto MergeInto(WaitDieHierarchicalLock &right) -> std::vector<wid_t>;

  auto GetWaiters() const -> std::vector<wid_t>;

 private:
  struct Overflow {
    detail::TimestampLinkedList<PageOwnerNode, PageOwnerNodePool> other_owners;
    detail::TimestampLinkedList<PageWaiterNode, PageWaiterNodePool> waiters;
  };

  auto HasConflictingOwner(timestamp_t txn_ts, PageLockMode wanted_lock_mode) const -> bool;
  auto IsSingleOwner(timestamp_t txn_ts) const -> bool;

  auto GetOwnerIXCount(timestamp_t txn_ts) -> u32 &;
  auto GetOwnerIXCountIfExists(timestamp_t txn_ts) -> u32 *;
  auto GetOrInsertOwnerIXCount(timestamp_t txn_ts) -> u32 &;
  void RemoveOwner(timestamp_t txn_ts);

  auto GetOrCreateOverflow() -> Overflow &;
  void DeleteOverflowIfEmpty();

  timestamp_t oldest_owner_ts_{0};
  u32 oldest_owner_intention_exclusive_count_{0};
  u16 shared_count_{0};
  std::unique_ptr<Overflow> overflow_;
};

// Implementation
inline WaitDieHierarchicalLock::WaitDieHierarchicalLock(timestamp_t txn_ts, bool holds_shared)
    : oldest_owner_ts_(holds_shared ? txn_ts : 0), shared_count_(holds_shared ? 1 : 0) {}

inline auto WaitDieHierarchicalLock::HasForeignCoarseLock(timestamp_t txn_ts,
                                                   [[maybe_unused]] bool own_shared) const -> bool {
  return shared_count_ > 0 && !IsSingleOwner(txn_ts);
}

inline auto WaitDieHierarchicalLock::HasForeignIntentionExclusiveLock(
  timestamp_t txn_ts, [[maybe_unused]] wid_t worker_id) const -> bool {
  return oldest_owner_intention_exclusive_count_ > 0 && !IsSingleOwner(txn_ts);
}

inline auto WaitDieHierarchicalLock::GetWaiters() const -> std::vector<wid_t> {
  if (overflow_ == nullptr) {
    return {};
  }

  std::vector<wid_t> workers;
  workers.reserve(overflow_->waiters.Size());
  overflow_->waiters.ForEach([&](const PageWaiterNode &waiter) { workers.push_back(waiter.worker_id); });
  return workers;
}

inline auto WaitDieHierarchicalLock::IsSingleOwner(timestamp_t txn_ts) const -> bool {
  return txn_ts == oldest_owner_ts_ && (overflow_ == nullptr || overflow_->other_owners.IsEmpty());
}

}  // namespace leanstore::transaction::svcc::inpage
