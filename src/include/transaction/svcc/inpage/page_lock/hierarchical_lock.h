#pragma once

#include "common/exceptions.h"
#include "common/typedefs.h"
#include "transaction/svcc/inpage/lock_policy.h"
#include "transaction/svcc/inpage/page_lock/no_wait_hierarchical_lock.h"
#include "transaction/svcc/inpage/page_lock/page_lock_mode.h"
#include "transaction/svcc/inpage/page_lock/wait_die_hierarchical_lock.h"

#include <memory>
#include <type_traits>
#include <vector>

namespace leanstore::transaction::svcc::inpage {

/**
 * @brief The lock of a page under hierarchical granularity
 */
class HierarchicalLock {
 public:
  HierarchicalLock();
  ~HierarchicalLock();

  HierarchicalLock(const HierarchicalLock &) = delete;
  auto operator=(const HierarchicalLock &) -> HierarchicalLock & = delete;

  auto TryAcquire(const PageLockAcquisitionParams &params) -> LockAcquisitionStatus;
  auto Release(PageLockReleaseParams params) -> std::vector<wid_t>;

  auto HasForeignCoarseLock(timestamp_t txn_ts, bool own_shared) const -> bool;
  auto GetWaiters() const -> std::vector<wid_t>;

  auto CanMergeInto(const HierarchicalLock &right, PageLockMergeParams params) const -> bool;
  auto MergeInto(HierarchicalLock &right) -> std::vector<wid_t>;

  template <class LockState>
  void AddIntentionsOfKeyLock(const LockState &key_lock);

  void Reset(timestamp_t txn_ts, bool holds_shared);

 private:
  auto HasForeignIntentionExclusiveLock(timestamp_t txn_ts, wid_t worker_id) const -> bool;

  union {
    NoWaitHierarchicalLock no_wait_;
    WaitDieHierarchicalLock wait_die_;
  };
};

// Implementation
inline HierarchicalLock::HierarchicalLock() {
  if (IsNoWait()) {
    std::construct_at(&no_wait_);
  } else {
    std::construct_at(&wait_die_);
  }
}

inline HierarchicalLock::~HierarchicalLock() {
  if (IsNoWait()) {
    std::destroy_at(&no_wait_);
  } else {
    std::destroy_at(&wait_die_);
  }
}

inline auto HierarchicalLock::TryAcquire(const PageLockAcquisitionParams &params) -> LockAcquisitionStatus {
  return IsNoWait() ? no_wait_.TryAcquire(params) : wait_die_.TryAcquire(params);
}

inline auto HierarchicalLock::Release(PageLockReleaseParams params) -> std::vector<wid_t> {
  return IsNoWait() ? no_wait_.Release(params) : wait_die_.Release(params);
}

inline auto HierarchicalLock::HasForeignCoarseLock(timestamp_t txn_ts, bool own_shared) const -> bool {
  return IsNoWait() ? no_wait_.HasForeignCoarseLock(txn_ts, own_shared)
                    : wait_die_.HasForeignCoarseLock(txn_ts, own_shared);
}

inline auto HierarchicalLock::HasForeignIntentionExclusiveLock(timestamp_t txn_ts, wid_t worker_id) const -> bool {
  return IsNoWait() ? no_wait_.HasForeignIntentionExclusiveLock(txn_ts, worker_id)
                    : wait_die_.HasForeignIntentionExclusiveLock(txn_ts, worker_id);
}

inline auto HierarchicalLock::GetWaiters() const -> std::vector<wid_t> {
  return IsNoWait() ? no_wait_.GetWaiters() : wait_die_.GetWaiters();
}

inline auto HierarchicalLock::CanMergeInto(const HierarchicalLock &right, PageLockMergeParams params) const -> bool {
  if (right.HasForeignCoarseLock(params.txn_ts, params.own_right_shared)) {
    return false;
  }

  if (params.own_left_shared == params.own_right_shared) {
    return true;
  }

  if (params.own_left_shared) {
    return !right.HasForeignIntentionExclusiveLock(params.txn_ts, params.worker_id);
  }

  return !HasForeignIntentionExclusiveLock(params.txn_ts, params.worker_id);
}

inline auto HierarchicalLock::MergeInto(HierarchicalLock &right) -> std::vector<wid_t> {
  return IsNoWait() ? no_wait_.MergeInto(right.no_wait_) : wait_die_.MergeInto(right.wait_die_);
}

template <class LockState>
void HierarchicalLock::AddIntentionsOfKeyLock(const LockState &key_lock) {
  if constexpr (std::is_same_v<LockState, NoWaitLockState>) {
    no_wait_.AddIntentionsOfKeyLock(key_lock);
  } else if constexpr (std::is_same_v<LockState, WaitDieLockState>) {
    wait_die_.AddIntentionsOfKeyLock(key_lock);
  } else {
    UnreachableCode();
  }
}

inline void HierarchicalLock::Reset(timestamp_t txn_ts, bool holds_shared) {
  if (IsNoWait()) {
    no_wait_ = NoWaitHierarchicalLock(txn_ts, holds_shared);
  } else {
    wait_die_ = WaitDieHierarchicalLock(txn_ts, holds_shared);
  }
}

}  // namespace leanstore::transaction::svcc::inpage
