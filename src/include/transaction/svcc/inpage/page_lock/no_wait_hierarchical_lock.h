#pragma once

#include "common/exceptions.h"
#include "common/typedefs.h"
#include "transaction/svcc/inpage/lock_policy.h"
#include "transaction/svcc/inpage/lock_state/no_wait_lock_state.h"
#include "transaction/svcc/inpage/page_lock/page_lock_mode.h"

#include <limits>
#include <vector>

namespace leanstore::transaction::svcc::inpage {

/**
 * @brief Hierarchical page lock, No-Wait: a worker that meets a conflicting mode gives up and aborts.
 */
class NoWaitHierarchicalLock {
 public:
  NoWaitHierarchicalLock() = default;
  NoWaitHierarchicalLock(timestamp_t txn_ts, bool holds_shared);

  auto TryAcquire(const PageLockAcquisitionParams &params) -> LockAcquisitionStatus;
  auto Release(PageLockReleaseParams params) -> std::vector<wid_t>;

  auto HasForeignCoarseLock(timestamp_t txn_ts, bool own_shared) const -> bool;
  auto HasForeignIntentionExclusiveLock(timestamp_t txn_ts, wid_t worker_id) const -> bool;

  /* Leaf split */
  void AddIntentionsOfKeyLock(const NoWaitLockState &key_lock);
  /* Leaf merge */
  auto MergeInto(NoWaitHierarchicalLock &right) -> std::vector<wid_t>;

  auto GetWaiters() const -> std::vector<wid_t>;

 private:
  void AddIntentionExclusive(u64 worker_id);
  void RemoveIntentionExclusive(u64 worker_id);

  auto HasForeignShared(bool own_shared) const -> bool;
  auto HasForeignIntentionExclusive(u64 asking_worker_id) const -> bool;

  u64 intention_exclusive_owners_sum_{0};
  u64 intention_exclusive_owners_square_sum_{0};
  u32 intention_exclusive_count_{0};
  u16 shared_count_{0};
};

// Implementation
inline NoWaitHierarchicalLock::NoWaitHierarchicalLock([[maybe_unused]] timestamp_t txn_ts, bool holds_shared)
    : shared_count_(holds_shared ? 1 : 0) {
}

inline auto NoWaitHierarchicalLock::HasForeignCoarseLock([[maybe_unused]] timestamp_t txn_ts,
                                                         bool own_shared) const -> bool {
  return HasForeignShared(own_shared);
}

inline auto NoWaitHierarchicalLock::HasForeignIntentionExclusiveLock([[maybe_unused]] timestamp_t txn_ts,
                                                                     wid_t worker_id) const -> bool {
  return HasForeignIntentionExclusive(worker_id);
}

inline void NoWaitHierarchicalLock::AddIntentionsOfKeyLock(const NoWaitLockState &key_lock) {
  const auto exclusive_owner = key_lock.GetExclusiveOwnerIfAny();
  if (exclusive_owner.has_value()) {
    AddIntentionExclusive(exclusive_owner.value());
  }
}

inline auto NoWaitHierarchicalLock::MergeInto(NoWaitHierarchicalLock &right) -> std::vector<wid_t> {
  right.intention_exclusive_owners_sum_ += intention_exclusive_owners_sum_;
  right.intention_exclusive_owners_square_sum_ += intention_exclusive_owners_square_sum_;
  right.intention_exclusive_count_ += intention_exclusive_count_;

  if (shared_count_ > 0) {
    right.shared_count_ = 1;
  }

  *this = NoWaitHierarchicalLock();

  return {};
}

inline auto NoWaitHierarchicalLock::GetWaiters() const -> std::vector<wid_t> {
  return {};
}

inline void NoWaitHierarchicalLock::AddIntentionExclusive(u64 worker_id) {
  Ensure(intention_exclusive_count_ < std::numeric_limits<u32>::max());
  intention_exclusive_owners_sum_ += worker_id;
  intention_exclusive_owners_square_sum_ += worker_id * worker_id;
  intention_exclusive_count_++;
}

inline void NoWaitHierarchicalLock::RemoveIntentionExclusive(u64 worker_id) {
  Ensure(intention_exclusive_count_ > 0);
  intention_exclusive_owners_sum_ -= worker_id;
  intention_exclusive_owners_square_sum_ -= worker_id * worker_id;
  intention_exclusive_count_--;
}

inline auto NoWaitHierarchicalLock::HasForeignShared(bool own_shared) const -> bool {
  return shared_count_ > (own_shared ? 1U : 0U);
}

inline auto NoWaitHierarchicalLock::HasForeignIntentionExclusive(u64 asking_worker_id) const -> bool {
  const u64 own_sum = intention_exclusive_count_ * asking_worker_id;
  return intention_exclusive_owners_sum_ != own_sum ||
         intention_exclusive_owners_square_sum_ != own_sum * asking_worker_id;
}

}  // namespace leanstore::transaction::svcc::inpage
