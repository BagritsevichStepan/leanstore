#include "transaction/svcc/inpage/page_lock/wait_die_hierarchical_lock.h"

#include <limits>

namespace leanstore::transaction::svcc::inpage {

auto PageOwnerNode::ConflictsWith(PageLockMode wanted_lock_mode) const -> bool {
  switch (wanted_lock_mode) {
    case PageLockMode::INTENTION_EXCLUSIVE:
      return holds_shared;
    case PageLockMode::SHARED:
      return intention_exclusive_count > 0;
    default:
      UnreachableCode();
  }
}

auto WaitDieHierarchicalLock::TryAcquire(const PageLockAcquisitionParams &params) -> LockAcquisitionStatus {
  auto *own_owner = owners_.Find(params.txn_ts);

  if (own_owner != nullptr && params.wanted_lock_mode == PageLockMode::SHARED && own_owner->holds_shared) {
    return LockAcquisitionStatus::ACQUIRED;
  }

  const bool has_conflicting_owner = HasConflictingOwner(params.wanted_lock_mode, params.txn_ts);
  if (!has_conflicting_owner && (own_owner != nullptr || waiters_.IsEmpty())) {
    if (own_owner == nullptr) {
      own_owner = &owners_.Insert({params.txn_ts});
    }

    switch (params.wanted_lock_mode) {
      case PageLockMode::INTENTION_EXCLUSIVE:
        Ensure(own_owner->intention_exclusive_count < std::numeric_limits<u32>::max());
        own_owner->intention_exclusive_count++;
        break;
      case PageLockMode::SHARED:
        own_owner->holds_shared = true;
        break;
      default:
        UnreachableCode();
    }

    return LockAcquisitionStatus::ACQUIRED;
  }

  if (params.txn_ts <= GetOldestOwnerTimestamp()) {
    Ensure(!waiters_.Contains(params.txn_ts));
    waiters_.Insert({params.txn_ts, params.worker_id, params.wanted_lock_mode});
    return LockAcquisitionStatus::MUST_WAIT;
  }

  return LockAcquisitionStatus::ABORT;
}

auto WaitDieHierarchicalLock::Release(PageLockReleaseParams params) -> std::vector<wid_t> {
  auto *owner = owners_.Find(params.txn_ts);
  Ensure(owner != nullptr);

  switch (params.held_lock_mode) {
    case PageLockMode::INTENTION_EXCLUSIVE:
      Ensure(owner->intention_exclusive_count > 0);
      owner->intention_exclusive_count--;
      break;
    case PageLockMode::SHARED:
      Ensure(owner->holds_shared);
      owner->holds_shared = false;
      break;
    default:
      UnreachableCode();
  }

  if (!owner->holds_shared && owner->intention_exclusive_count == 0) {
    owners_.Remove(params.txn_ts);
  }

  return WakeWaitersToRetry();
}

auto WaitDieHierarchicalLock::WakeWaitersToRetry() -> std::vector<wid_t> {
  std::vector<wid_t> workers_to_wake;

  const size_t waiter_count = waiters_.Size();
  for (size_t i = 0; i < waiter_count; i++) {
    const auto waiter = waiters_.Back();

    if (HasConflictingOwner(waiter.wanted_lock_mode, waiter.ts)) {
      break;
    }

    workers_to_wake.push_back(waiter.worker_id);
    waiters_.PopBack();
  }

  return workers_to_wake;
}

void WaitDieHierarchicalLock::AddIntentionsOfKeyLock(const WaitDieLockState &key_lock) {
  if (key_lock.owners_mode_ == LockMode::EXCLUSIVE) {
    key_lock.owners_.ForEach([&](const OwnerNode &key_owner) { AddIntentionExclusive(key_owner.ts); });
  }

  key_lock.waiters_.ForEach([&](const WaiterNode &waiter) {
    if (waiter.mode != LockMode::SHARED) {
      AddIntentionExclusive(waiter.ts);
    }
  });
}

void WaitDieHierarchicalLock::AddIntentionExclusive(timestamp_t txn_ts) {
  auto& owner = owners_.GetOrInsert({txn_ts});
  Ensure(owner.intention_exclusive_count < std::numeric_limits<u32>::max());
  owner.intention_exclusive_count++;
}

auto WaitDieHierarchicalLock::GetWaiters() const -> std::vector<wid_t> {
  std::vector<wid_t> workers;
  workers.reserve(waiters_.Size());

  waiters_.ForEach([&](const PageWaiterNode &waiter) { workers.push_back(waiter.worker_id); });

  return workers;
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

auto WaitDieHierarchicalLock::MergeInto(HierarchicalLock &right) -> std::vector<wid_t> {
  auto &right_lock = static_cast<WaitDieHierarchicalLock &>(right);

  owners_.ForEach([&](const PageOwnerNode &owner) {
    auto &right_owner = right_lock.owners_.GetOrInsert({owner.ts});
    right_owner.intention_exclusive_count += owner.intention_exclusive_count;
    right_owner.holds_shared |= owner.holds_shared;
  });

  auto workers_to_wake = GetWaiters();
  const auto right_workers_to_wake = right_lock.GetWaiters();
  workers_to_wake.insert(workers_to_wake.end(), right_workers_to_wake.begin(), right_workers_to_wake.end());

  owners_ = {};
  waiters_ = {};
  right_lock.waiters_ = {};

  return workers_to_wake;
}

}  // namespace leanstore::transaction::svcc::inpage
