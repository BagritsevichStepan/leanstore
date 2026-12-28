#include "transaction/svcc/inpage/page_lock/wait_die_hierarchical_lock.h"

#include <memory>

namespace leanstore::transaction::svcc::inpage {

auto WaitDieHierarchicalLock::TryAcquire(const PageLockAcquisitionParams &params) -> LockAcquisitionStatus {
  const auto txn_ts = params.txn_ts;

  auto *intention_exclusive_count = GetOwnerIXCountIfExists(txn_ts);

  const bool is_owner = intention_exclusive_count != nullptr;
  const bool has_waiters = overflow_ != nullptr && !overflow_->waiters.IsEmpty();

  if (HasConflictingOwner(txn_ts, params.wanted_lock_mode) || (!is_owner && has_waiters)) {
    Ensure(oldest_owner_ts_ != 0);
    if (txn_ts > oldest_owner_ts_) {
      return LockAcquisitionStatus::ABORT;
    }

    GetOrCreateOverflow().waiters.Insert(txn_ts, params.worker_id, params.wanted_lock_mode);
    return LockAcquisitionStatus::MUST_WAIT;
  }

  if (!is_owner) {
    intention_exclusive_count = &GetOrInsertOwnerIXCount(txn_ts);
  }

  if (params.wanted_lock_mode == PageLockMode::INTENTION_EXCLUSIVE) {
    (*intention_exclusive_count)++;
  } else {
    Ensure(!is_owner || shared_count_ == 0);
    shared_count_++;
  }

  return LockAcquisitionStatus::ACQUIRED;
}

auto WaitDieHierarchicalLock::Release(PageLockReleaseParams params) -> std::vector<wid_t> {
  auto& intention_exclusive_count = GetOwnerIXCount(params.txn_ts);

  bool still_holds_page = false;
  if (params.held_lock_mode == PageLockMode::INTENTION_EXCLUSIVE) {
    Ensure(intention_exclusive_count > 0);
    intention_exclusive_count--;
    still_holds_page = intention_exclusive_count > 0 || shared_count_ > 0;
  } else {
    Ensure(shared_count_ > 0);
    shared_count_--;
    still_holds_page = intention_exclusive_count > 0;
  }

  if (!still_holds_page) {
    RemoveOwner(params.txn_ts);
  }

  if (overflow_ == nullptr) {
    return {};
  }

  std::vector<wid_t> workers_to_wake;
  auto &waiters = overflow_->waiters;
  while (!waiters.IsEmpty()) {
    const auto &waiter = waiters.GetYoungest();
    if (HasConflictingOwner(waiter.ts, waiter.wanted_lock_mode)) {
      break;
    }

    workers_to_wake.push_back(waiter.worker_id);
    waiters.PopYoungest();
  }

  DeleteOverflowIfEmpty();

  return workers_to_wake;
}

void WaitDieHierarchicalLock::AddIntentionsOfKeyLock(const WaitDieLockState &key_lock) {
  if (key_lock.oldest_owner_.IsExclusive()) {
    GetOrInsertOwnerIXCount(key_lock.oldest_owner_.GetTimestamp())++;
  }

  if (key_lock.overflow_ != nullptr) {
    key_lock.overflow_->waiters.ForEach([&](const WaiterNode &waiter) {
    if (waiter.mode != LockMode::SHARED) {
      GetOrInsertOwnerIXCount(waiter.ts)++;
    }
  });
  }
}

auto WaitDieHierarchicalLock::MergeInto(WaitDieHierarchicalLock &right) -> std::vector<wid_t> {
  auto workers_to_wake = GetWaiters();
  const auto right_workers_to_wake = right.GetWaiters();
  workers_to_wake.insert(workers_to_wake.end(), right_workers_to_wake.begin(), right_workers_to_wake.end());

  if (oldest_owner_ts_ != 0) {
    right.GetOrInsertOwnerIXCount(oldest_owner_ts_) += oldest_owner_intention_exclusive_count_;
  }

  if (overflow_ != nullptr) {
    overflow_->other_owners.ForEach([&](const PageOwnerNode &owner) {
      right.GetOrInsertOwnerIXCount(owner.ts) += owner.intention_exclusive_count;
    });
  }

  if (shared_count_ > 0) {
    right.shared_count_ = 1;
  }

  if (right.overflow_ != nullptr) {
    right.overflow_->waiters = {};
    right.DeleteOverflowIfEmpty();
  }

  *this = WaitDieHierarchicalLock();

  return workers_to_wake;
}

auto WaitDieHierarchicalLock::HasConflictingOwner(timestamp_t txn_ts, PageLockMode wanted_lock_mode) const -> bool {
  const bool is_held_in_other_mode =
    wanted_lock_mode == PageLockMode::SHARED ? oldest_owner_intention_exclusive_count_ > 0 : shared_count_ > 0;
  return is_held_in_other_mode && !IsSingleOwner(txn_ts);
}

auto WaitDieHierarchicalLock::GetOwnerIXCount(timestamp_t txn_ts) -> u32 & {
  auto* count = GetOwnerIXCountIfExists(txn_ts);
  Ensure(count != nullptr);
  return *count;
}

auto WaitDieHierarchicalLock::GetOwnerIXCountIfExists(timestamp_t txn_ts) -> u32 * {
  if (txn_ts == oldest_owner_ts_) {
    return &oldest_owner_intention_exclusive_count_;
  }

  if (auto *owner = overflow_ ? overflow_->other_owners.Find(txn_ts) : nullptr) {
    return &owner->intention_exclusive_count;
  }
  return nullptr;
}

auto WaitDieHierarchicalLock::GetOrInsertOwnerIXCount(timestamp_t txn_ts) -> u32 & {
  if (txn_ts == oldest_owner_ts_) {
    return oldest_owner_intention_exclusive_count_;
  }

  if (oldest_owner_ts_ != 0 && txn_ts > oldest_owner_ts_) {
    return GetOrCreateOverflow().other_owners.GetOrInsert(txn_ts).intention_exclusive_count;
  }

  if (oldest_owner_ts_ != 0) {
    GetOrCreateOverflow().other_owners.Insert(oldest_owner_ts_, oldest_owner_intention_exclusive_count_);
  }

  oldest_owner_ts_ = txn_ts;
  oldest_owner_intention_exclusive_count_ = 0;
  return oldest_owner_intention_exclusive_count_;
}

void WaitDieHierarchicalLock::RemoveOwner(timestamp_t txn_ts) {
  if (txn_ts != oldest_owner_ts_) {
    overflow_->other_owners.Remove(txn_ts);
    return;
  }

  if (IsSingleOwner(txn_ts)) {
    oldest_owner_ts_ = 0;
    oldest_owner_intention_exclusive_count_ = 0;
    return;
  }

  const auto next_oldest = overflow_->other_owners.PopOldest();
  oldest_owner_ts_ = next_oldest.ts;
  oldest_owner_intention_exclusive_count_ = next_oldest.intention_exclusive_count;
}

auto WaitDieHierarchicalLock::GetOrCreateOverflow() -> Overflow & {
  if (overflow_ == nullptr) {
    overflow_ = std::make_unique<Overflow>();
  }

  return *overflow_;
}

void WaitDieHierarchicalLock::DeleteOverflowIfEmpty() {
  if (overflow_ != nullptr && overflow_->other_owners.IsEmpty() && overflow_->waiters.IsEmpty()) {
    overflow_.reset();
  }
}

}  // namespace leanstore::transaction::svcc::inpage
