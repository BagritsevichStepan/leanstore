#include "transaction/svcc/inpage/page_lock_state.h"

#include "common/exceptions.h"

namespace leanstore::transaction::svcc::inpage {

auto PageLockState::Guard::UnlockPageIntention(LockPolicyParams policy) -> std::vector<wid_t> {
  if (!policy.exclusive || owner_.page_lock_ == nullptr) {
    return {};
  }

  return UnlockPage({PageLockMode::INTENTION_EXCLUSIVE, policy.worker_id, policy.txn_ts});
}

auto PageLockState::Guard::TryRelease(std::span<const u8> key,
                                      LockReleaseParams params) -> std::optional<std::vector<wid_t>> {
  auto *table = GetLockTableIfExists();
  if (table == nullptr) {
    return std::nullopt;
  }

  auto workers_to_wake = table->TryRelease(key, params);
  if (!workers_to_wake.has_value()) {
    return std::nullopt;
  }

  const auto page_workers_to_wake = UnlockPageIntention(params.policy);
  workers_to_wake->insert(workers_to_wake->end(), page_workers_to_wake.begin(), page_workers_to_wake.end());

  return workers_to_wake;
}

auto PageLockState::Guard::SplitInto(timestamp_t txn_ts, bool holds_shared, Guard &right,
                                     std::span<const u8> separator,
                                     const ComparisonLambda &cmp) -> std::vector<wid_t> {
  auto *table = GetLockTableIfExists();

  if (!owner_.page_lock_) {
    if (table != nullptr) {
      table->MoveLocksAboveInto(
        separator, cmp, right.GetOrCreateLockTable(), [](const auto &) {}, [](const auto &) {});
    }
    return {};
  }

  Ensure(!owner_.page_lock_->HasForeignCoarseLock(txn_ts, holds_shared));

  auto left_lock = HierarchicalLock::Make(txn_ts, holds_shared);
  auto right_lock = HierarchicalLock::Make(txn_ts, holds_shared);

  if (table != nullptr) {
    table->MoveLocksAboveInto(
      separator, cmp, right.GetOrCreateLockTable(),
      [&](const auto &key_lock) { left_lock->AddIntentionsOfKeyLock(key_lock); },
      [&](const auto &key_lock) { right_lock->AddIntentionsOfKeyLock(key_lock); });
  }

  auto workers_to_wake = owner_.page_lock_->GetWaiters();

  owner_.page_lock_ = std::move(left_lock);
  right.owner_.page_lock_ = std::move(right_lock);

  return workers_to_wake;
}

auto PageLockState::Guard::CanMergeInto(Guard &right, PageLockMergeParams params,
                                        std::span<const u8> left_upper_fence,
                                        bool left_upper_fence_is_existing_key) -> bool {
  if (owner_.page_lock_) {
    return owner_.page_lock_->CanMergeInto(*right.owner_.page_lock_, params);
  }

  if (left_upper_fence_is_existing_key) {
    return true;
  }

  auto *table = GetLockTableIfExists();
  return table == nullptr || table->IsRangeLockFree(left_upper_fence);
}

auto PageLockState::Guard::MergeInto(Guard &right) -> std::vector<wid_t> {
  auto *table = GetLockTableIfExists();
  if (table != nullptr && !table->IsEmpty()) {
    table->MergeInto(right.GetOrCreateLockTable());
  }
  owner_.table_.reset();
  return owner_.page_lock_ ? owner_.page_lock_->MergeInto(*right.owner_.page_lock_) : std::vector<wid_t>();
}

}  // namespace leanstore::transaction::svcc::inpage
