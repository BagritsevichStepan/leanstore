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
#include <vector>

namespace leanstore::transaction::svcc::inpage {

/**
 * @brief Lock state of a single page that holds locks (SVCC in-page locking).
 */
class PageLockState {
 public:
  enum class State : u8 {
    IN_MEMORY,          // the page is in memory, its locks are in its table
    EVICTED,            // the page is evicted, it holds no locks
    EVICTED_WITH_LOCKS  // the page is evicted, its locks are in the EvictedLockStore
  };

  // Exclusive access to the state and the lock table, for as long as the guard lives.
  class Guard {
   public:
    explicit Guard(PageLockState &owner);

    auto TryLockPage(const PageLockAcquisitionParams &params) -> LockAcquisitionStatus;
    auto UnlockPage(PageLockReleaseParams params) -> std::vector<wid_t>;
    auto UnlockPageIntention(LockPolicyParams policy) -> std::vector<wid_t>;

    auto TryRelease(std::span<const u8> key, LockReleaseParams params) -> std::optional<std::vector<wid_t>>;
    auto Release(std::span<const u8> key, LockReleaseParams params) -> std::vector<wid_t>;

    auto SplitInto(timestamp_t txn_ts, bool holds_shared, Guard &right, std::span<const u8> separator,
                   const ComparisonLambda &cmp) -> std::vector<wid_t>;

    auto CanMergeInto(Guard &right, PageLockMergeParams params, std::span<const u8> left_upper_fence,
                      bool left_upper_fence_is_existing_key) -> bool;
    auto MergeInto(Guard &right) -> std::vector<wid_t>;

    auto GetLockTableIfExists() -> PageLockTable *;
    auto GetOrCreateLockTable() -> PageLockTable &;

    auto IsInMemory() const -> bool;
    auto IsEvictedWithLocks() const -> bool;

   private:
    PageLockState &owner_;
    sync::HybridGuard guard_;
  };

  PageLockState();

  PageLockState(const PageLockState &) = delete;
  auto operator=(const PageLockState &) -> PageLockState & = delete;

  auto Lock() -> Guard;

  template <typename SpillFn>
  void Evict(SpillFn &&spill);

  template <typename RestoreFn>
  void Restore(RestoreFn &&restore);

 private:
  sync::HybridLatch latch_;

  State state_ = State::IN_MEMORY;
  std::unique_ptr<PageLockTable> table_;
  std::unique_ptr<HierarchicalLock> page_lock_;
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

inline auto PageLockState::Guard::TryLockPage(const PageLockAcquisitionParams &params) -> LockAcquisitionStatus {
  Ensure(owner_.page_lock_ != nullptr);
  return owner_.page_lock_->TryAcquire(params);
}

inline auto PageLockState::Guard::UnlockPage(PageLockReleaseParams params) -> std::vector<wid_t> {
  Ensure(owner_.page_lock_ != nullptr);
  return owner_.page_lock_->Release(params);
}

inline auto PageLockState::Guard::Release(std::span<const u8> key,
                                          LockReleaseParams params) -> std::vector<wid_t> {
  auto workers_to_wake = TryRelease(key, params);
  Ensure(workers_to_wake.has_value());
  return std::move(workers_to_wake).value();
}

inline auto PageLockState::Guard::GetLockTableIfExists() -> PageLockTable * {
  return owner_.table_.get();
}

inline auto PageLockState::Guard::GetOrCreateLockTable() -> PageLockTable & {
  if (!owner_.table_) {
    owner_.table_ = std::make_unique<PageLockTable>();
  }

  return *owner_.table_;
}

inline PageLockState::PageLockState() {
  if (IsHierarchicalLocking()) {
    page_lock_ = HierarchicalLock::Make();
  }
}

inline auto PageLockState::Lock() -> Guard {
  return Guard(*this);
}

template <typename SpillFn>
void PageLockState::Evict(SpillFn &&spill) {
  sync::HybridGuard guard(&latch_, sync::GuardMode::EXCLUSIVE);

  Ensure(state_ == State::IN_MEMORY);

  if (table_ != nullptr && !table_->IsEmpty()) {
    spill(*table_);
    state_ = State::EVICTED_WITH_LOCKS;
  } else {
    state_ = State::EVICTED;
  }

  table_.reset();
}

template <typename RestoreFn>
void PageLockState::Restore(RestoreFn &&restore) {
  sync::HybridGuard guard(&latch_, sync::GuardMode::EXCLUSIVE);

  Ensure(state_ == State::EVICTED || state_ == State::EVICTED_WITH_LOCKS);

  if (state_ == State::EVICTED_WITH_LOCKS) {
    table_ = std::make_unique<PageLockTable>();
    restore(*table_);
  }

  state_ = State::IN_MEMORY;
}

}  // namespace leanstore::transaction::svcc::inpage
