#include "transaction/svcc/inpage/page_lock_state.h"

#include "common/exceptions.h"
#include "transaction/svcc/inpage/page_lock/no_wait_hierarchical_lock.h"
#include "transaction/svcc/inpage/page_lock/wait_die_hierarchical_lock.h"

#include <type_traits>

namespace leanstore::transaction::svcc::inpage {

namespace {

template <class LockState>
void AddIntentionsOfKeyLock(HierarchicalLock &page_lock, const LockState &key_lock) {
  if constexpr (std::is_same_v<LockState, NoWaitLockState>) {
    static_cast<NoWaitHierarchicalLock &>(page_lock).AddIntentionsOfKeyLock(key_lock);
  } else if constexpr (std::is_same_v<LockState, WaitDieLockState>) {
    static_cast<WaitDieHierarchicalLock &>(page_lock).AddIntentionsOfKeyLock(key_lock);
  } else {
    UnreachableCode();
  }
}

}  // namespace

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
      [&](const auto &key_lock) { AddIntentionsOfKeyLock(*left_lock, key_lock); },
      [&](const auto &key_lock) { AddIntentionsOfKeyLock(*right_lock, key_lock); });
  }

  auto workers_to_wake = owner_.page_lock_->GetWaiters();

  owner_.page_lock_ = std::move(left_lock);
  right.owner_.page_lock_ = std::move(right_lock);

  return workers_to_wake;
}

}  // namespace leanstore::transaction::svcc::inpage
