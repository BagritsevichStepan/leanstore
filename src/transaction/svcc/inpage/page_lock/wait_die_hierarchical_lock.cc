#include "transaction/svcc/inpage/page_lock/wait_die_hierarchical_lock.h"

#include <limits>
#include <memory>

namespace leanstore::transaction::svcc::inpage {

auto WaitDieHierarchicalLock::TryAcquire(const PageLockAcquisitionParams &params) -> LockAcquisitionStatus {
  const auto txn_ts = params.txn_ts;
  const bool is_owner = IsOwner(txn_ts);

  if (is_owner && params.wanted_lock_mode == PageLockMode::SHARED && shared_count_ > 0) {
    return LockAcquisitionStatus::ACQUIRED;
  }

  if (!HasConflictingOwner(params.wanted_lock_mode, txn_ts) && (is_owner || !HasWaiters())) {
    switch (params.wanted_lock_mode) {
      case PageLockMode::INTENTION_EXCLUSIVE:
        AddIntentionExclusive(txn_ts);
        break;
      case PageLockMode::SHARED:
        AddShared(txn_ts);
        break;
      default:
        UnreachableCode();
    }

    return LockAcquisitionStatus::ACQUIRED;
  }

  Ensure(oldest_owner_ts_ != 0);
  if (txn_ts <= oldest_owner_ts_) {
    auto &waiters = GetOrCreateContention().waiters;
    Ensure(!waiters.Contains(txn_ts));
    waiters.Insert(txn_ts, params.worker_id, params.wanted_lock_mode);
    return LockAcquisitionStatus::MUST_WAIT;
  }

  return LockAcquisitionStatus::ABORT;
}

auto WaitDieHierarchicalLock::Release(PageLockReleaseParams params) -> std::vector<wid_t> {
  auto &intention_exclusive_count = GetOwner(params.txn_ts);
  bool still_holds_page = false;

  switch (params.held_lock_mode) {
    case PageLockMode::INTENTION_EXCLUSIVE:
      Ensure(intention_exclusive_count > 0);
      intention_exclusive_count--;
      still_holds_page = intention_exclusive_count > 0 || shared_count_ > 0;
      break;
    case PageLockMode::SHARED:
      Ensure(shared_count_ > 0);
      shared_count_--;
      still_holds_page = intention_exclusive_count > 0;
      break;
    default:
      UnreachableCode();
  }

  if (!still_holds_page) {
    RemoveOwner(params.txn_ts);
  }

  if (contention_ == nullptr) {
    return {};
  }

  auto workers_to_wake = WakeWaitersToRetry();
  DeleteContentionIfEmpty();

  return workers_to_wake;
}

auto WaitDieHierarchicalLock::WakeWaitersToRetry() -> std::vector<wid_t> {
  std::vector<wid_t> workers_to_wake;

  auto &waiters = contention_->waiters;
  while (!waiters.IsEmpty()) {
    const auto &waiter = waiters.GetYoungest();

    if (HasConflictingOwner(waiter.wanted_lock_mode, waiter.ts)) {
      break;
    }

    workers_to_wake.push_back(waiter.worker_id);
    waiters.PopYoungest();
  }

  return workers_to_wake;
}

void WaitDieHierarchicalLock::AddIntentionsOfKeyLock(const WaitDieLockState &key_lock) {
  if (key_lock.GetOwnersMode() == LockMode::EXCLUSIVE) {
    AddIntentionExclusive(key_lock.GetOldestOwnerTimestamp());
  }

  key_lock.GetContention().waiters.ForEach([&](const WaiterNode &waiter) {
    if (waiter.mode != LockMode::SHARED) {
      AddIntentionExclusive(waiter.ts);
    }
  });
}

void WaitDieHierarchicalLock::AddIntentionExclusive(timestamp_t txn_ts) {
  auto &intention_exclusive_count = GetOrInsertOwner(txn_ts);
  Ensure(intention_exclusive_count < std::numeric_limits<u32>::max());
  intention_exclusive_count++;
}

void WaitDieHierarchicalLock::AddShared(timestamp_t txn_ts) {
  Ensure(shared_count_ < std::numeric_limits<u16>::max());
  GetOrInsertOwner(txn_ts);
  shared_count_++;
}

auto WaitDieHierarchicalLock::GetWaiters() const -> std::vector<wid_t> {
  if (!HasWaiters()) {
    return {};
  }

  std::vector<wid_t> workers;
  workers.reserve(contention_->waiters.Size());

  contention_->waiters.ForEach([&](const PageWaiterNode &waiter) { workers.push_back(waiter.worker_id); });

  return workers;
}

auto WaitDieHierarchicalLock::HasConflictingOwner(PageLockMode wanted_lock_mode, timestamp_t txn_ts) const -> bool {
  if (IsSingleOwner(txn_ts)) {
    return false;
  }

  switch (wanted_lock_mode) {
    case PageLockMode::INTENTION_EXCLUSIVE:
      return shared_count_ > 0;
    case PageLockMode::SHARED:
      return oldest_owner_intention_exclusive_count_ > 0;
    default:
      UnreachableCode();
  }
}

auto WaitDieHierarchicalLock::GetOwner(timestamp_t txn_ts) -> u32 & {
  if (txn_ts == oldest_owner_ts_) {
    return oldest_owner_intention_exclusive_count_;
  }

  Ensure(contention_ != nullptr);
  auto *owner = contention_->other_owners.Find(txn_ts);
  Ensure(owner != nullptr);
  return owner->intention_exclusive_count;
}

auto WaitDieHierarchicalLock::GetOrInsertOwner(timestamp_t txn_ts) -> u32 & {
  if (txn_ts == oldest_owner_ts_) {
    return oldest_owner_intention_exclusive_count_;
  }

  if (oldest_owner_ts_ != 0 && txn_ts > oldest_owner_ts_) {
    return GetOrCreateContention().other_owners.GetOrInsert(txn_ts).intention_exclusive_count;
  }

  if (oldest_owner_ts_ != 0) {
    GetOrCreateContention().other_owners.Insert(oldest_owner_ts_, oldest_owner_intention_exclusive_count_);
  }

  oldest_owner_ts_ = txn_ts;
  oldest_owner_intention_exclusive_count_ = 0;
  return oldest_owner_intention_exclusive_count_;
}

void WaitDieHierarchicalLock::RemoveOwner(timestamp_t txn_ts) {
  if (txn_ts != oldest_owner_ts_) {
    contention_->other_owners.Remove(txn_ts);
    return;
  }

  if (IsSingleOwner(txn_ts)) {
    oldest_owner_ts_ = 0;
    oldest_owner_intention_exclusive_count_ = 0;
    return;
  }

  const auto &next_oldest = contention_->other_owners.GetOldest();
  oldest_owner_ts_ = next_oldest.ts;
  oldest_owner_intention_exclusive_count_ = next_oldest.intention_exclusive_count;
  contention_->other_owners.Remove(oldest_owner_ts_);
}

auto WaitDieHierarchicalLock::GetOrCreateContention() -> Contention & {
  if (contention_ == nullptr) {
    contention_ = std::make_unique<Contention>();
  }

  return *contention_;
}

void WaitDieHierarchicalLock::DeleteContentionIfEmpty() {
  if (contention_ != nullptr && contention_->other_owners.IsEmpty() && contention_->waiters.IsEmpty()) {
    contention_.reset();
  }
}

auto WaitDieHierarchicalLock::MergeInto(WaitDieHierarchicalLock &right) -> std::vector<wid_t> {
  auto workers_to_wake = GetWaiters();
  const auto right_workers_to_wake = right.GetWaiters();
  workers_to_wake.insert(workers_to_wake.end(), right_workers_to_wake.begin(), right_workers_to_wake.end());

  if (oldest_owner_ts_ != 0) {
    right.GetOrInsertOwner(oldest_owner_ts_) += oldest_owner_intention_exclusive_count_;
  }

  if (contention_ != nullptr) {
    contention_->other_owners.ForEach([&](const PageOwnerNode &owner) {
      right.GetOrInsertOwner(owner.ts) += owner.intention_exclusive_count;
    });
  }

  /* Only the merging worker may hold the two pages shared */
  if (shared_count_ > 0) {
    right.shared_count_ = 1;
  }

  if (right.contention_ != nullptr) {
    right.contention_->waiters = {};
    right.DeleteContentionIfEmpty();
  }

  *this = WaitDieHierarchicalLock();

  return workers_to_wake;
}

}  // namespace leanstore::transaction::svcc::inpage
