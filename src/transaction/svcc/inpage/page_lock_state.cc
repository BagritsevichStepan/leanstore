#include "transaction/svcc/inpage/page_lock_state.h"

#include "common/exceptions.h"

namespace leanstore::transaction::svcc::inpage {

auto PageLockState::TableGuard::TryRelease(std::span<const u8> key,
                                           LockReleaseParams params) -> std::optional<std::vector<wid_t>> {
  auto workers_to_wake = lock_table.TryRelease(key, params);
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
  auto &left_tables = owner_.tables_;
  auto &right_tables = right.owner_.tables_;

  if (!IsHierarchicalLocking()) {
    for (size_t i = 0; i < left_tables.size(); i++) {
      left_tables[i].MoveLocksAboveInto(
        separator, cmp, right_tables[i], [](const auto &) {}, [](const auto &) {});
    }
    return {};
  }

  auto &left_lock = owner_.page_lock_;
  auto &right_lock = right.owner_.page_lock_;

  Ensure(!left_lock.HasForeignCoarseLock(txn_ts, holds_shared));

  auto workers_to_wake = left_lock.GetWaiters();

  left_lock.Reset(txn_ts, holds_shared);
  right_lock.Reset(txn_ts, holds_shared);

  for (size_t i = 0; i < left_tables.size(); i++) {
    left_tables[i].MoveLocksAboveInto(
      separator, cmp, right_tables[i],
      [&](const auto &key_lock) { left_lock.AddIntentionsOfKeyLock(key_lock); },
      [&](const auto &key_lock) { right_lock.AddIntentionsOfKeyLock(key_lock); });
  }

  return workers_to_wake;
}

auto PageLockState::Guard::CanMergeInto(Guard &right, PageLockMergeParams params,
                                        std::span<const u8> left_upper_fence,
                                        bool left_upper_fence_is_existing_key) -> bool {
  if (IsHierarchicalLocking()) {
    return owner_.page_lock_.CanMergeInto(right.owner_.page_lock_, params);
  }

  if (left_upper_fence_is_existing_key) {
    return true;
  }

  return owner_.tables_[GetTableIndex(left_upper_fence)].IsRangeLockFree(left_upper_fence);
}

auto PageLockState::Guard::MergeInto(Guard &right) -> std::vector<wid_t> {
  for (size_t i = 0; i < owner_.tables_.size(); i++) {
    owner_.tables_[i].MergeInto(right.owner_.tables_[i]);
  }

  if (!IsHierarchicalLocking()) {
    return {};
  }

  return owner_.page_lock_.MergeInto(right.owner_.page_lock_);
}

}  // namespace leanstore::transaction::svcc::inpage
