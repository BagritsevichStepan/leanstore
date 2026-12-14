#pragma once

#include "common/exceptions.h"
#include "common/typedefs.h"
#include "sync/hybrid_guard.h"
#include "sync/hybrid_latch.h"
#include "transaction/svcc/inpage/page_lock/hierarchical_lock.h"
#include "transaction/svcc/inpage/page_lock/page_lock_mode.h"
#include "transaction/svcc/inpage/page_lock_table.h"

#include <memory>
#include <optional>
#include <utility>
#include <vector>

namespace leanstore::transaction::svcc::inpage {

/**
 * @brief Lock state of a single page that holds locks (SVCC in-page locking).
 */
class PageLockState {
 public:
  enum class State : u8 {
    IN_MEMORY,           // the page is in memory, its locks (if any) are in its table
    EVICTED,             // the page is evicted, it holds no locks
    EVICTED_WITH_LOCKS,  // the page is evicted, its locks are in the EvictedLockStore
    RETIRED              // the page was merged away
  };

  // Exclusive access to the state and the lock table, for as long as the guard lives.
  class Guard {
   public:
    explicit Guard(PageLockState &owner);

    auto IsInMemory() const -> bool;
    auto IsEvictedWithLocks() const -> bool;

    auto TryLockPage(PageLockParams params,
                     bool holds_intention_shared = false) -> std::pair<LockAcquisitionStatus, PageLockTable *>;

    auto UnlockPage(PageLockMode mode, timestamp_t txn_ts,
                    bool restore_intention_shared = false) -> std::vector<wid_t>;

    auto GetLockTableIfExists() -> PageLockTable *;

   private:
    PageLockState &owner_;
    sync::HybridGuard guard_;
  };

  PageLockState();

  PageLockState(const PageLockState &) = delete;
  auto operator=(const PageLockState &) -> PageLockState & = delete;

  auto Lock() -> Guard;

 private:
  auto GetOrCreateLockTable() -> PageLockTable &;

  sync::HybridLatch latch_;

  State state_ = State::IN_MEMORY;
  std::unique_ptr<PageLockTable> table_;
  std::optional<HierarchicalLock> page_lock_;
};

// Implementation
inline PageLockState::Guard::Guard(PageLockState &owner)
    : owner_(owner), guard_(&owner.latch_, sync::GuardMode::EXCLUSIVE) {}

inline auto PageLockState::Guard::IsInMemory() const -> bool {
  return owner_.state_ == State::IN_MEMORY;
}

inline auto PageLockState::Guard::IsEvictedWithLocks() const -> bool {
  return owner_.state_ == State::EVICTED_WITH_LOCKS;
}

inline auto PageLockState::Guard::TryLockPage(PageLockParams params, bool holds_intention_shared)
  -> std::pair<LockAcquisitionStatus, PageLockTable *> {
  if (!owner_.page_lock_) {
    return {LockAcquisitionStatus::ACQUIRED, &owner_.GetOrCreateLockTable()};
  }

  const auto status = owner_.page_lock_->TryAcquire(params, holds_intention_shared);
  if (status != LockAcquisitionStatus::ACQUIRED || !IsIntentionMode(params.wanted_lock_mode)) {
    return {status, nullptr};
  }
  return {status, &owner_.GetOrCreateLockTable()};
}

inline auto PageLockState::Guard::UnlockPage(PageLockMode mode, timestamp_t txn_ts,
                                             bool restore_intention_shared) -> std::vector<wid_t> {
  if (!owner_.page_lock_) {
    return {};
  }
  return owner_.page_lock_->Release(mode, txn_ts, restore_intention_shared);
}

inline auto PageLockState::Guard::GetLockTableIfExists() -> PageLockTable * {
  return static_cast<PageLockTable *>(owner_.table_.get());
}

inline auto PageLockState::GetOrCreateLockTable() -> PageLockTable & {
  if (!table_) {
    table_ = std::make_unique<PageLockTable>(!page_lock_.has_value());
  }
  return *static_cast<PageLockTable *>(table_.get());
}

inline PageLockState::PageLockState() {
  if (IsHierarchicalLocking()) {
    page_lock_ = HierarchicalLock();
  }
}

inline auto PageLockState::Lock() -> Guard {
  return Guard(*this);
}

}  // namespace leanstore::transaction::svcc::inpage
