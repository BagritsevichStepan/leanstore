#include "transaction/svcc/inpage/page_lock/no_wait_hierarchical_lock.h"

namespace leanstore::transaction::svcc::inpage {

auto NoWaitHierarchicalLock::TryAcquire(PageLockParams params, bool holds_intention_shared) -> LockAcquisitionStatus {
  switch (params.wanted_lock_mode) {
    case PageLockMode::INTENTION_SHARED:
      if (HasForeignExclusive(params)) {
        return LockAcquisitionStatus::ABORT;
      }
      break;
    case PageLockMode::INTENTION_EXCLUSIVE:
      if (HasForeignExclusive(params) || HasForeignShared(params)) {
        return LockAcquisitionStatus::ABORT;
      }
      break;
    case PageLockMode::SHARED:
      if (HasForeignExclusive(params) || HasForeignIntentionExclusive(params)) {
        return LockAcquisitionStatus::ABORT;
      }
      break;
    case PageLockMode::EXCLUSIVE:
      if (HasForeignExclusive(params) || HasForeignShared(params) || HasForeignIntentionShared(params) ||
          HasForeignIntentionExclusive(params)) {
        return LockAcquisitionStatus::ABORT;
      }
      break;
    default:
      UnreachableCode();
  }

  Acquire(params, holds_intention_shared);
  return LockAcquisitionStatus::ACQUIRED;
}

auto NoWaitHierarchicalLock::Release(PageLockMode mode, [[maybe_unused]] timestamp_t txn_ts,
                                     bool restore_intention_shared) -> std::vector<wid_t> {
  switch (mode) {
    case PageLockMode::INTENTION_SHARED:
      Ensure(intention_shared_count_ > 0);
      intention_shared_count_--;
      break;
    case PageLockMode::INTENTION_EXCLUSIVE:
      Ensure(intention_exclusive_count_ > 0);
      intention_exclusive_count_--;
      if (restore_intention_shared) {
        intention_shared_count_++;
      }
      break;
    case PageLockMode::SHARED:
      Ensure(shared_count_ > 0);
      shared_count_--;
      break;
    case PageLockMode::EXCLUSIVE:
      Ensure(exclusive_held_);
      exclusive_held_ = false;
      break;
    default:
      UnreachableCode();
  }

  return {};
}

void NoWaitHierarchicalLock::Acquire(PageLockParams params, bool holds_intention_shared) {
  switch (params.wanted_lock_mode) {
    case PageLockMode::INTENTION_SHARED:
      intention_shared_count_++;
      return;
    case PageLockMode::INTENTION_EXCLUSIVE:
      intention_exclusive_count_++;
      if (holds_intention_shared) {
        Ensure(intention_shared_count_ > 0);
        intention_shared_count_--;
      }
      return;
    case PageLockMode::SHARED:
      shared_count_++;
      return;
    case PageLockMode::EXCLUSIVE:
      if (params.own_shared) {
        Ensure(shared_count_ > 0);
        shared_count_--;
      }
      exclusive_held_ = true;
      return;
    default:
      UnreachableCode();
  }
}

}  // namespace leanstore::transaction::svcc::inpage
