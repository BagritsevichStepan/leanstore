#include "transaction/svcc/inpage/page_lock/hierarchical_lock.h"

#include "common/exceptions.h"
#include "transaction/svcc/inpage/lock_state/next_key_lock_state.h"
#include "transaction/svcc/inpage/page_lock/no_wait_hierarchical_lock.h"
#include "transaction/svcc/inpage/page_lock/wait_die_hierarchical_lock.h"

#include <type_traits>

namespace leanstore::transaction::svcc::inpage {

auto HierarchicalLock::Make() -> std::unique_ptr<HierarchicalLock> {
  if (IsNoWait()) {
    return std::make_unique<NoWaitHierarchicalLock>();
  }

  return std::make_unique<WaitDieHierarchicalLock>();
}

auto HierarchicalLock::Make(timestamp_t txn_ts, bool holds_shared) -> std::unique_ptr<HierarchicalLock> {
  if (IsNoWait()) {
    return std::make_unique<NoWaitHierarchicalLock>(txn_ts, holds_shared);
  }

  return std::make_unique<WaitDieHierarchicalLock>(txn_ts, holds_shared);
}

auto HierarchicalLock::CanMergeInto(const HierarchicalLock &right, PageLockMergeParams params) const -> bool {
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

template <class LockState>
void HierarchicalLock::AddIntentionsOfKeyLock(const LockState &key_lock) {
  if constexpr (std::is_same_v<LockState, NoWaitLockState>) {
    static_cast<NoWaitHierarchicalLock &>(*this).AddIntentionsOfKeyLock(key_lock);
  } else if constexpr (std::is_same_v<LockState, WaitDieLockState>) {
    static_cast<WaitDieHierarchicalLock &>(*this).AddIntentionsOfKeyLock(key_lock);
  } else {
    UnreachableCode();
  }
}

template void HierarchicalLock::AddIntentionsOfKeyLock(const NoWaitLockState &);
template void HierarchicalLock::AddIntentionsOfKeyLock(const WaitDieLockState &);
template void HierarchicalLock::AddIntentionsOfKeyLock(const NextKeyLockState<NoWaitLockState> &);
template void HierarchicalLock::AddIntentionsOfKeyLock(const NextKeyLockState<WaitDieLockState> &);

}  // namespace leanstore::transaction::svcc::inpage
