#pragma once

#include "common/typedefs.h"
#include "common/utils.h"

#include <atomic>
#include <utility>

namespace leanstore::transaction::svcc::inpage::detail {

/**
 * @brief Exclusive spin latch of one byte.
 */
class SpinLatch {
 public:
  void Lock();
  void Unlock();

 private:
  auto TryLock() -> bool;

  std::atomic<bool> is_locked_{false};
};

/**
 * @brief Holds a SpinLatch for as long as the guard lives.
 */
class SpinLatchGuard {
 public:
  explicit SpinLatchGuard(SpinLatch &latch);
  SpinLatchGuard(SpinLatchGuard &&other) noexcept;
  ~SpinLatchGuard();

  SpinLatchGuard(const SpinLatchGuard &) = delete;
  auto operator=(const SpinLatchGuard &) -> SpinLatchGuard & = delete;
  auto operator=(SpinLatchGuard &&) -> SpinLatchGuard & = delete;

 private:
  SpinLatch *latch_;
};

// Implementation
inline void SpinLatch::Lock() {
  for (u64 spin = 0; !TryLock(); spin++) {
    AsmYield(spin);
  }
}

inline void SpinLatch::Unlock() {
  is_locked_.store(false, std::memory_order_release);
}

inline auto SpinLatch::TryLock() -> bool {
  return !is_locked_.load(std::memory_order_relaxed) && !is_locked_.exchange(true, std::memory_order_acquire);
}

inline SpinLatchGuard::SpinLatchGuard(SpinLatch &latch) : latch_(&latch) {
  latch_->Lock();
}

inline SpinLatchGuard::SpinLatchGuard(SpinLatchGuard &&other) noexcept
    : latch_(std::exchange(other.latch_, nullptr)) {}

inline SpinLatchGuard::~SpinLatchGuard() {
  if (latch_ != nullptr) {
    latch_->Unlock();
  }
}

}  // namespace leanstore::transaction::svcc::inpage::detail
