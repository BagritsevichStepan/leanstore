#include "transaction/svcc/inpage/page_lock/no_wait_hierarchical_lock.h"

namespace leanstore::transaction::svcc::inpage {

auto NoWaitHierarchicalLock::TryAcquire(const PageLockAcquisitionParams &params) -> LockAcquisitionStatus {
  switch (params.wanted_lock_mode) {
    case PageLockMode::INTENTION_EXCLUSIVE:
      if (HasForeignShared(params.own_shared)) {
        return LockAcquisitionStatus::ABORT;
      }

      AddIntentionExclusive(params.worker_id);
      break;
    case PageLockMode::SHARED:
      if (HasForeignIntentionExclusive(params.worker_id)) {
        return LockAcquisitionStatus::ABORT;
      }

      shared_count_++;
      break;
    default:
      UnreachableCode();
  }

  return LockAcquisitionStatus::ACQUIRED;
}

auto NoWaitHierarchicalLock::Release(PageLockReleaseParams params) -> std::vector<wid_t> {
  switch (params.held_lock_mode) {
    case PageLockMode::INTENTION_EXCLUSIVE: {
      auto owner = intention_exclusive_owners_.Find(params.worker_id);
      Ensure(owner != intention_exclusive_owners_.End() && owner->second > 0);

      owner->second--;
      
      if (owner->second == 0) {
        intention_exclusive_owners_.Remove(owner);
      }
      break;
    }
    case PageLockMode::SHARED:
      Ensure(shared_count_ > 0);
      shared_count_--;
      break;
    default:
      UnreachableCode();
  }

  return {};
}

}  // namespace leanstore::transaction::svcc::inpage
