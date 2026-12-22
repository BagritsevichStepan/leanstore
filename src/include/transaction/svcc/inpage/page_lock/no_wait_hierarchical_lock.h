#pragma once

#include "common/exceptions.h"
#include "common/typedefs.h"
#include "transaction/svcc/inpage/detail/worker_flat_map.h"
#include "transaction/svcc/inpage/lock_state/no_wait_lock_state.h"
#include "transaction/svcc/inpage/page_lock/hierarchical_lock.h"

#include <limits>
#include <vector>

namespace leanstore::transaction::svcc::inpage {

/**
 * @brief Hierarchical page lock, No-Wait: a worker that meets a conflicting mode gives up and aborts.
 */
class NoWaitHierarchicalLock : public HierarchicalLock {
 public:
  NoWaitHierarchicalLock() = default;
  NoWaitHierarchicalLock(timestamp_t txn_ts, bool holds_shared);

  auto TryAcquire(const PageLockAcquisitionParams &params) -> LockAcquisitionStatus override;
  auto Release(PageLockReleaseParams params) -> std::vector<wid_t> override;

  auto HasForeignCoarseLock(timestamp_t txn_ts, bool own_shared) const -> bool override;
  
  auto GetWaiters() const -> std::vector<wid_t> override;
  
  auto MergeInto(HierarchicalLock &right) -> std::vector<wid_t> override;

  void AddIntentionsOfKeyLock(const NoWaitLockState &key_lock);

 private:
  auto HasForeignIntentionExclusiveLock(timestamp_t txn_ts, wid_t worker_id) const -> bool override;

  void AddIntentionExclusive(wid_t worker_id);

  auto HasForeignShared(bool own_shared) const -> bool;
  auto HasForeignIntentionExclusive(wid_t asking_worker_id) const -> bool;

  detail::WorkerFlatMap<u16> intention_exclusive_owners_;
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

inline auto NoWaitHierarchicalLock::GetWaiters() const -> std::vector<wid_t> {
  return {};
}

inline auto NoWaitHierarchicalLock::MergeInto(HierarchicalLock &right) -> std::vector<wid_t> {
  auto &right_lock = static_cast<NoWaitHierarchicalLock &>(right);

  intention_exclusive_owners_.ForEach([&](wid_t worker_id, u16 count) {
    right_lock.intention_exclusive_owners_.GetOrInsert(worker_id) += count;
  });

  if (shared_count_ > 0) {
    right_lock.shared_count_ = 1;
  }

  intention_exclusive_owners_ = {};
  shared_count_ = 0;

  return {};
}

inline void NoWaitHierarchicalLock::AddIntentionsOfKeyLock(const NoWaitLockState &key_lock) {
  const auto exclusive_owner = key_lock.GetExclusiveOwnerIfAny();
  if (exclusive_owner.has_value()) {
    AddIntentionExclusive(exclusive_owner.value());
  }
}

inline void NoWaitHierarchicalLock::AddIntentionExclusive(wid_t worker_id) {
  auto &count = intention_exclusive_owners_.GetOrInsert(worker_id);
  Ensure(count < std::numeric_limits<u16>::max());
  count++;
}

inline auto NoWaitHierarchicalLock::HasForeignShared(bool own_shared) const -> bool {
  return shared_count_ > (own_shared ? 1U : 0U);
}

inline auto NoWaitHierarchicalLock::HasForeignIntentionExclusive(wid_t asking_worker_id) const -> bool {
  const auto owners_count = intention_exclusive_owners_.Size();
  return owners_count >= 2 || (owners_count == 1 && !intention_exclusive_owners_.Contains(asking_worker_id));
}

}  // namespace leanstore::transaction::svcc::inpage
