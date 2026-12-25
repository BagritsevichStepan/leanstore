#pragma once

#include "common/typedefs.h"
#include "common/utils.h"

#include <atomic>
#include <cstddef>

namespace leanstore::transaction::svcc::inpage::detail {

/**
 * @brief A spin latch with one bit per lock table of a page and one bit for its page lock.
 *
 * The bits of the tables are always taken before the bit of the page lock, otherwise there is a deadlock.
 */
class PageLockLatch {
 public:
  static constexpr size_t TABLE_COUNT = 4;

  void LockTable(size_t table_index);
  void UnlockTable(size_t table_index);

  void LockPageLock();
  void UnlockPageLock();

  void LockAll();
  void UnlockAll();

 private:
  static constexpr u8 TABLES_MASK = (1U << TABLE_COUNT) - 1;
  static constexpr u8 PAGE_LOCK_MASK = 1U << TABLE_COUNT;

  void Lock(u8 mask);
  void Unlock(u8 mask);

  std::atomic<u8> bits_{0};
};

// Implementation
inline void PageLockLatch::LockTable(size_t table_index) {
  Lock(1U << table_index);
}

inline void PageLockLatch::UnlockTable(size_t table_index) {
  Unlock(1U << table_index);
}

inline void PageLockLatch::LockPageLock() {
  Lock(PAGE_LOCK_MASK);
}

inline void PageLockLatch::UnlockPageLock() {
  Unlock(PAGE_LOCK_MASK);
}

inline void PageLockLatch::LockAll() {
  Lock(TABLES_MASK);
  Lock(PAGE_LOCK_MASK);
}

inline void PageLockLatch::UnlockAll() {
  Unlock(TABLES_MASK | PAGE_LOCK_MASK);
}

inline void PageLockLatch::Lock(u8 mask) {
  // The bits that were already set belong to other workers
  u8 missing = mask & bits_.fetch_or(mask, std::memory_order_acquire);

  while (missing != 0) {
    while ((bits_.load(std::memory_order_relaxed) & missing) == missing) {
      AsmYield();
    }

    missing &= bits_.fetch_or(missing, std::memory_order_acquire);
  }
}

inline void PageLockLatch::Unlock(u8 mask) {
  bits_.fetch_and(static_cast<u8>(~mask), std::memory_order_release);
}

}  // namespace leanstore::transaction::svcc::inpage::detail
