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

  auto GetWaiters() const -> std::vector<wid_t>;

  auto MergeInto(WaitDieHierarchicalLock &right) -> std::vector<wid_t>;

  /* Leaf split: counts into this lock the intentions that the lock of one key of its page holds above it */
  void AddIntentionsOfKeyLock(const WaitDieLockState &key_lock);

 private:
  struct Contention {
    detail::TimestampLinkedList<PageOwnerNode, PageOwnerNodePool> other_owners;
    detail::TimestampLinkedList<PageWaiterNode, PageWaiterNodePool> waiters;
  };

  void AddIntentionExclusive(timestamp_t txn_ts);
  void AddShared(timestamp_t txn_ts);

  auto WakeWaitersToRetry() -> std::vector<wid_t>;

  auto HasConflictingOwner(PageLockMode wanted_lock_mode, timestamp_t txn_ts) const -> bool;

  auto IsOwner(timestamp_t txn_ts) const -> bool;
  auto IsSingleOwner(timestamp_t txn_ts) const -> bool;
  auto HasWaiters() const -> bool;

  /* Both return the intention exclusive count of the owner */
  auto GetOwner(timestamp_t txn_ts) -> u32 &;
  auto GetOrInsertOwner(timestamp_t txn_ts) -> u32 &;
  void RemoveOwner(timestamp_t txn_ts);

  auto GetOrCreateContention() -> Contention &;
  void DeleteContentionIfEmpty();

  /* 0 if the lock is free */
  timestamp_t oldest_owner_ts_{0};
  u32 oldest_owner_intention_exclusive_count_{0};
  /* Number of owners that hold the page shared. An owner with an intention next to it is the single owner */
  u16 shared_count_{0};
  /* Null if there are neither other owners nor waiters */
  std::unique_ptr<Contention> contention_;
};

// Implementation
inline WaitDieHierarchicalLock::WaitDieHierarchicalLock(timestamp_t txn_ts, bool holds_shared) {
  if (holds_shared) {
    AddShared(txn_ts);
  }
}

inline auto WaitDieHierarchicalLock::HasForeignCoarseLock(timestamp_t txn_ts,
                                                   [[maybe_unused]] bool own_shared) const -> bool {
  return shared_count_ > 0 && !IsSingleOwner(txn_ts);
}

inline auto WaitDieHierarchicalLock::HasForeignIntentionExclusiveLock(
  timestamp_t txn_ts, [[maybe_unused]] wid_t worker_id) const -> bool {
  return oldest_owner_intention_exclusive_count_ > 0 && !IsSingleOwner(txn_ts);
}

inline auto WaitDieHierarchicalLock::IsOwner(timestamp_t txn_ts) const -> bool {
  return txn_ts == oldest_owner_ts_ || (contention_ != nullptr && contention_->other_owners.Contains(txn_ts));
}

inline auto WaitDieHierarchicalLock::IsSingleOwner(timestamp_t txn_ts) const -> bool {
  return txn_ts == oldest_owner_ts_ && (contention_ == nullptr || contention_->other_owners.IsEmpty());
}

inline auto WaitDieHierarchicalLock::HasWaiters() const -> bool {
  return contention_ != nullptr && !contention_->waiters.IsEmpty();
}

}  // namespace leanstore::transaction::svcc::inpage
