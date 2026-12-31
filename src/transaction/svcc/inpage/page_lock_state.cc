#include "transaction/svcc/inpage/page_lock_state.h"

#include "common/exceptions.h"

namespace leanstore::transaction::svcc::inpage {

auto PageLockState::Guard::TryRelease(std::span<const u8> key,
                                      const LockPolicyParams &params) -> std::optional<std::vector<wid_t>> {
  auto workers_to_wake = lock_table.TryRelease(key, params);
  if (!workers_to_wake.has_value()) {
    return std::nullopt;
  }

  const auto page_workers_to_wake = UnlockPageIntention(params);
  workers_to_wake->insert(workers_to_wake->end(), page_workers_to_wake.begin(), page_workers_to_wake.end());

  return workers_to_wake;
}

auto PageLockState::Guard::SplitInto(timestamp_t txn_ts, bool holds_shared, Guard &right,
                                     std::span<const u8> separator,
                                     const ComparisonLambda &cmp) -> std::vector<wid_t> {
  auto &left_lock = owner_.page_lock_;
  auto &right_lock = right.owner_.page_lock_;

  Ensure(!left_lock.HasForeignCoarseLock(txn_ts, holds_shared));

  auto workers_to_wake = left_lock.GetWaiters();

  left_lock.Reset(txn_ts, holds_shared);
  right_lock.Reset(txn_ts, holds_shared);

  lock_table.MoveLocksAboveInto(
    separator, cmp, right.lock_table,
    [&](const auto &key_lock) { left_lock.AddIntentionsOfKeyLock(key_lock); },
    [&](const auto &key_lock) { right_lock.AddIntentionsOfKeyLock(key_lock); });

  return workers_to_wake;
}

auto PageLockState::Guard::MergeInto(Guard &right) -> std::vector<wid_t> {
  lock_table.MergeInto(right.lock_table);
  return owner_.page_lock_.MergeInto(right.owner_.page_lock_);
}

}  // namespace leanstore::transaction::svcc::inpage
