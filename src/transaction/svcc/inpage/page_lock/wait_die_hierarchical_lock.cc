#include "transaction/svcc/inpage/page_lock/wait_die_hierarchical_lock.h"

namespace leanstore::transaction::svcc::inpage {

namespace {

auto IsAlreadyGranted(PageLockMode wanted_lock_mode, const PageOwnerNode* owner) -> bool {
  return owner != nullptr && ((wanted_lock_mode == PageLockMode::SHARED && owner->holds_shared) ||
         (wanted_lock_mode == PageLockMode::EXCLUSIVE && owner->holds_exclusive));
}

}  // namespace

auto PageOwnerNode::ConflictsWith(PageLockMode wanted_lock_mode) const -> bool {
  switch (wanted_lock_mode) {
    case PageLockMode::INTENTION_SHARED:
      return holds_exclusive;
    case PageLockMode::INTENTION_EXCLUSIVE:
      return holds_exclusive || holds_shared;
    case PageLockMode::SHARED:
      return holds_exclusive || intention_exclusive_count > 0;
    case PageLockMode::EXCLUSIVE:
      return holds_exclusive || holds_shared || intention_shared_count > 0 || intention_exclusive_count > 0;
    default:
      UnreachableCode();
  }
}

auto PageOwnerNode::HoldsNothing() const -> bool {
  return intention_shared_count == 0 && intention_exclusive_count == 0 && !holds_shared && !holds_exclusive;
}

auto WaitDieHierarchicalLock::TryAcquire(PageLockParams params,
                                         bool holds_intention_shared) -> LockAcquisitionStatus {
  const auto *own_owner = owners_.Find(params.txn_ts);

  if (IsAlreadyGranted(params.wanted_lock_mode, own_owner)) {
    return LockAcquisitionStatus::ACQUIRED;
  }

  const bool has_conflicting_owner = HasConflictingOwner(params.wanted_lock_mode, params.txn_ts);
  if (!has_conflicting_owner && (own_owner != nullptr || waiters_.IsEmpty())) {
    Acquire(params, holds_intention_shared);
    return LockAcquisitionStatus::ACQUIRED;
  }

  if (params.txn_ts <= GetOldestOwnerTimestamp()) {
    Ensure(!waiters_.Contains(params.txn_ts));
    waiters_.Insert(
      {params.txn_ts, params.worker_id, params.wanted_lock_mode, holds_intention_shared});
    return LockAcquisitionStatus::MUST_WAIT;
  }

  return LockAcquisitionStatus::ABORT;
}

auto WaitDieHierarchicalLock::Release(PageLockMode mode, timestamp_t txn_ts,
                                      bool restore_intention_shared) -> std::vector<wid_t> {
  auto *owner = owners_.Find(txn_ts);
  Ensure(owner != nullptr);

  switch (mode) {
    case PageLockMode::INTENTION_SHARED:
      Ensure(owner->intention_shared_count > 0);
      owner->intention_shared_count--;
      break;
    case PageLockMode::INTENTION_EXCLUSIVE:
      Ensure(owner->intention_exclusive_count > 0);
      owner->intention_exclusive_count--;
      if (restore_intention_shared) {
        owner->intention_shared_count++;
      }
      break;
    case PageLockMode::SHARED:
      Ensure(owner->holds_shared);
      owner->holds_shared = false;
      break;
    case PageLockMode::EXCLUSIVE:
      Ensure(owner->holds_exclusive);
      owner->holds_exclusive = false;
      break;
    default:
      UnreachableCode();
  }

  if (owner->HoldsNothing()) {
    owners_.Remove(txn_ts);
  }

  return PromoteWaiters();
}

void WaitDieHierarchicalLock::Acquire(PageLockParams params, bool holds_intention_shared) {
  auto &owner = owners_.GetOrInsert({params.txn_ts});

  switch (params.wanted_lock_mode) {
    case PageLockMode::INTENTION_SHARED:
      owner.intention_shared_count++;
      return;
    case PageLockMode::INTENTION_EXCLUSIVE:
      owner.intention_exclusive_count++;
      if (holds_intention_shared) {
        Ensure(owner.intention_shared_count > 0);
        owner.intention_shared_count--;
      }
      return;
    case PageLockMode::SHARED:
      owner.holds_shared = true;
      return;
    case PageLockMode::EXCLUSIVE:
      owner.holds_shared = false;
      owner.holds_exclusive = true;
      return;
    default:
      UnreachableCode();
  }
}

auto WaitDieHierarchicalLock::PromoteWaiters() -> std::vector<wid_t> {
  std::vector<wid_t> workers_to_wake;

  const size_t waiter_count = waiters_.Size();
  for (size_t i = 0; i < waiter_count; i++) {
    const auto waiter = waiters_.Back();

    if (HasConflictingOwner(waiter.wanted_lock_mode, waiter.ts)) {
      break;
    }

    Acquire({waiter.wanted_lock_mode, waiter.worker_id, waiter.ts}, waiter.holds_intention_shared);

    workers_to_wake.push_back(waiter.worker_id);
    waiters_.PopBack();
  }

  return workers_to_wake;
}

auto WaitDieHierarchicalLock::HasConflictingOwner(PageLockMode wanted_lock_mode, timestamp_t txn_ts) const -> bool {
  return owners_.FindIf([&](const PageOwnerNode &owner) {
           return owner.ts != txn_ts && owner.ConflictsWith(wanted_lock_mode);
         }) != nullptr;
}

auto WaitDieHierarchicalLock::GetOldestOwnerTimestamp() const -> timestamp_t {
  Ensure(!owners_.IsEmpty());
  return owners_.Front().ts;
}

}  // namespace leanstore::transaction::svcc::inpage
