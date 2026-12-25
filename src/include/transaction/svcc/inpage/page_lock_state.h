#pragma once

#include "common/exceptions.h"
#include "common/typedefs.h"
#include "transaction/svcc/inpage/detail/key_bytes.h"
#include "transaction/svcc/inpage/detail/page_lock_latch.h"
#include "transaction/svcc/inpage/lock_granularity.h"
#include "transaction/svcc/inpage/page_lock/hierarchical_lock.h"
#include "transaction/svcc/inpage/page_lock/page_lock_mode.h"
#include "transaction/svcc/inpage/page_lock_table.h"

#include <array>
#include <optional>
#include <span>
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

  // Exclusive access to the page lock only, for as long as the guard lives.
  class PageLockGuard {
   public:
    explicit PageLockGuard(PageLockState &owner);
    ~PageLockGuard();

    PageLockGuard(const PageLockGuard &) = delete;
    auto operator=(const PageLockGuard &) -> PageLockGuard & = delete;

    auto TryLockPage(const PageLockAcquisitionParams &params) -> LockAcquisitionStatus;
    auto UnlockPage(PageLockReleaseParams params) -> std::vector<wid_t>;

   private:
    PageLockState &owner_;
  };

  // Exclusive access to the lock table of one key, for as long as the guard lives.
  class TableGuard {
   public:
    TableGuard(PageLockState &owner, size_t table_index);
    ~TableGuard();

    TableGuard(const TableGuard &) = delete;
    auto operator=(const TableGuard &) -> TableGuard & = delete;

    auto TryLockPage(const PageLockAcquisitionParams &params) -> LockAcquisitionStatus;
    auto UnlockPage(PageLockReleaseParams params) -> std::vector<wid_t>;
    auto UnlockPageIntention(LockPolicyParams policy) -> std::vector<wid_t>;

    auto TryRelease(std::span<const u8> key, LockReleaseParams params) -> std::optional<std::vector<wid_t>>;
    auto Release(std::span<const u8> key, LockReleaseParams params) -> std::vector<wid_t>;

    auto IsInMemory() const -> bool;
    auto IsEvictedWithLocks() const -> bool;

    PageLockTable &lock_table;

   private:
    PageLockState &owner_;
    size_t table_index_;
  };

  // Exclusive access to the state, all the lock tables and the page lock, for as long as the guard lives.
  class Guard {
   public:
    explicit Guard(PageLockState &owner);
    ~Guard();

    Guard(const Guard &) = delete;
    auto operator=(const Guard &) -> Guard & = delete;

    auto SplitInto(timestamp_t txn_ts, bool holds_shared, Guard &right, std::span<const u8> separator,
                   const ComparisonLambda &cmp) -> std::vector<wid_t>;

    auto CanMergeInto(Guard &right, PageLockMergeParams params, std::span<const u8> left_upper_fence,
                      bool left_upper_fence_is_existing_key) -> bool;
    auto MergeInto(Guard &right) -> std::vector<wid_t>;

   private:
    PageLockState &owner_;
  };

  PageLockState() = default;

  PageLockState(const PageLockState &) = delete;
  auto operator=(const PageLockState &) -> PageLockState & = delete;

  auto LockPageLock() -> PageLockGuard;
  auto LockTable(std::span<const u8> key) -> TableGuard;
  auto LockAll() -> Guard;

  template <typename SpillFn>
  void Evict(SpillFn &&spill);

  template <typename RestoreFn>
  void Restore(RestoreFn &&restore);

 private:
  static auto GetTableIndex(std::span<const u8> key) -> size_t;

  detail::PageLockLatch latch_;

  State state_ = State::IN_MEMORY;
  std::array<PageLockTable, detail::PageLockLatch::TABLE_COUNT> tables_;
  HierarchicalLock page_lock_;
};

// Implementation
inline PageLockState::PageLockGuard::PageLockGuard(PageLockState &owner) : owner_(owner) {
  owner_.latch_.LockPageLock();
}

inline PageLockState::PageLockGuard::~PageLockGuard() {
  owner_.latch_.UnlockPageLock();
}

inline auto PageLockState::PageLockGuard::TryLockPage(const PageLockAcquisitionParams &params)
  -> LockAcquisitionStatus {
  Ensure(IsHierarchicalLocking());
  return owner_.page_lock_.TryAcquire(params);
}

inline auto PageLockState::PageLockGuard::UnlockPage(PageLockReleaseParams params) -> std::vector<wid_t> {
  Ensure(IsHierarchicalLocking());
  return owner_.page_lock_.Release(params);
}

inline PageLockState::TableGuard::TableGuard(PageLockState &owner, size_t table_index)
    : lock_table(owner.tables_[table_index]), owner_(owner), table_index_(table_index) {
  owner_.latch_.LockTable(table_index_);
}

inline PageLockState::TableGuard::~TableGuard() {
  owner_.latch_.UnlockTable(table_index_);
}

inline auto PageLockState::TableGuard::IsInMemory() const -> bool {
  return owner_.state_ == State::IN_MEMORY;
}

inline auto PageLockState::TableGuard::IsEvictedWithLocks() const -> bool {
  return owner_.state_ == State::EVICTED_WITH_LOCKS;
}

inline auto PageLockState::TableGuard::TryLockPage(const PageLockAcquisitionParams &params) -> LockAcquisitionStatus {
  return owner_.LockPageLock().TryLockPage(params);
}

inline auto PageLockState::TableGuard::UnlockPage(PageLockReleaseParams params) -> std::vector<wid_t> {
  return owner_.LockPageLock().UnlockPage(params);
}

inline auto PageLockState::TableGuard::UnlockPageIntention(LockPolicyParams policy) -> std::vector<wid_t> {
  if (!policy.exclusive || !IsHierarchicalLocking()) {
    return {};
  }
  return UnlockPage({PageLockMode::INTENTION_EXCLUSIVE, policy.worker_id, policy.txn_ts});
}

inline auto PageLockState::TableGuard::Release(std::span<const u8> key,
                                               LockReleaseParams params) -> std::vector<wid_t> {
  auto workers_to_wake = TryRelease(key, params);
  Ensure(workers_to_wake.has_value());
  return std::move(workers_to_wake).value();
}

inline PageLockState::Guard::Guard(PageLockState &owner) : owner_(owner) {
  owner_.latch_.LockAll();
}

inline PageLockState::Guard::~Guard() {
  owner_.latch_.UnlockAll();
}

inline auto PageLockState::LockPageLock() -> PageLockGuard {
  return PageLockGuard(*this);
}

inline auto PageLockState::LockTable(std::span<const u8> key) -> TableGuard {
  return TableGuard(*this, GetTableIndex(key));
}

inline auto PageLockState::LockAll() -> Guard {
  return Guard(*this);
}

inline auto PageLockState::GetTableIndex(std::span<const u8> key) -> size_t {
  return detail::KeyBytes::Hash(key) % detail::PageLockLatch::TABLE_COUNT;
}

template <typename SpillFn>
void PageLockState::Evict(SpillFn &&spill) {
  const auto guard = LockAll();

  Ensure(state_ == State::IN_MEMORY);

  state_ = State::EVICTED;

  for (auto &table : tables_) {
    if (!table.IsEmpty()) {
      spill(table);
      state_ = State::EVICTED_WITH_LOCKS;
    }

    table.Clear();
  }
}

template <typename RestoreFn>
void PageLockState::Restore(RestoreFn &&restore) {
  const auto guard = LockAll();

  Ensure(state_ == State::EVICTED || state_ == State::EVICTED_WITH_LOCKS);

  if (state_ == State::EVICTED_WITH_LOCKS) {
    restore([&](std::span<const u8> key, std::span<const u8> lock_raw_bytes) {
      tables_[GetTableIndex(key)].InsertRawBytesLock(key, lock_raw_bytes);
    });
  }

  state_ = State::IN_MEMORY;
}

}  // namespace leanstore::transaction::svcc::inpage
