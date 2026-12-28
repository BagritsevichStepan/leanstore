#pragma once

#include "common/exceptions.h"
#include "common/typedefs.h"
#include "leanstore/kv_interface.h"
#include "transaction/svcc/inpage/detail/variant_lock_map.h"
#include "transaction/svcc/inpage/lock_granularity.h"
#include "transaction/svcc/inpage/lock_policy.h"
#include "transaction/svcc/inpage/lock_state/next_key_lock_state.h"

#include <algorithm>
#include <optional>
#include <span>
#include <type_traits>
#include <utility>
#include <vector>

namespace leanstore::transaction::svcc::inpage {

/**
 * @brief Lock table of a single page. It holds only the held locks: a lock leaves it once it is free.
 */
class PageLockTable {
 public:
  /* Acquires the asked components of the lock of key, created if absent */
  auto TryAcquire(std::span<const u8> key, const LockAcquisitionParams &params, LockScope upgrade_scope)
    -> LockAcquisitionResult;

  /* Releases the components of scope of the lock of key, if it is in the table. Nullopt if key is absent */
  auto TryRelease(std::span<const u8> key, LockReleaseParams params) -> std::optional<std::vector<wid_t>>;

  /* Leaf split: hand the locks of every key > separator over to the new right sibling */
  template <class LeftFn, class RightFn>
  void MoveLocksAboveInto(std::span<const u8> separator, const ComparisonLambda &cmp, PageLockTable &right,
                          LeftFn &&on_left, RightFn &&on_right);
  /* Leaf merge of this (left) leaf into right: move every held lock to right lock table */
  void MergeInto(PageLockTable &right);

  /* Methods for the EvictedLockStore */
  /* Used when spilling locks into the EvictedLockStore */
  template <typename Fn>
  void ForEachHeldLock(Fn &&fn) const;
  /* Used when restoring locks from the EvictedLockStore */
  void InsertRawBytesLock(std::span<const u8> key, std::span<const u8> lock_raw_bytes);

  /* Whether nobody holds for the range of the lock of key */
  auto IsRangeLockFree(std::span<const u8> key) const -> bool;

  auto IsEmpty() const -> bool;
  void Clear();

 private:
  static auto CompareKeys(std::span<const u8> lhs, std::span<const u8> rhs, const ComparisonLambda &cmp) -> int;

  detail::VariantLockMap locks_;
};

// Implementation
template <class LeftFn, class RightFn>
void PageLockTable::MoveLocksAboveInto(std::span<const u8> separator, const ComparisonLambda &cmp,
                                      PageLockTable &right, LeftFn &&on_left, RightFn &&on_right) {
  locks_.VisitWith(right.locks_, [&](auto &locks, auto &right_locks) {
    locks.MoveInto(right_locks, [&](std::span<const u8> key, const auto &lock) {
      if (key.empty() || CompareKeys(key, separator, cmp) > 0) {
        on_right(lock);
        return true;
      }

      on_left(lock);
      return false;
    });
  });
}

inline void PageLockTable::MergeInto(PageLockTable &right) {
  locks_.VisitWith(right.locks_, [](auto &locks, auto &right_locks) {
    locks.MoveInto(right_locks, [](std::span<const u8>, const auto &) { return true; });
  });
}

template <typename Fn>
void PageLockTable::ForEachHeldLock(Fn &&fn) const {
  locks_.Visit([&](const auto &locks) {
    locks.ForEach([&](std::span<const u8> key, const auto &lock) {
      std::vector<u8> lock_raw_bytes = lock.ToRawBytes();
      fn(key, std::span<const u8>(lock_raw_bytes));
    });
  });
}

inline void PageLockTable::InsertRawBytesLock(std::span<const u8> key, std::span<const u8> lock_raw_bytes) {
  locks_.Visit([&](auto &locks) {
    using LockState = typename std::decay_t<decltype(locks)>::LockStateType;

    LockState lock = LockState::FromRawBytes(lock_raw_bytes);
    Ensure(!lock.IsFree());
    locks.Insert(key, std::move(lock));
  });
}

inline auto PageLockTable::IsRangeLockFree(std::span<const u8> key) const -> bool {
  return locks_.Visit([&](const auto &locks) {
    using LockState = typename std::decay_t<decltype(locks)>::LockStateType;

    if constexpr (IS_NEXT_KEY_LOCK_STATE<LockState>) {
      const auto *lock = locks.Find(key);
      return lock == nullptr || lock->IsRangeLockFree();
    }

    return false;
  });
}

inline auto PageLockTable::IsEmpty() const -> bool {
  return locks_.Visit([](const auto &locks) { return locks.IsEmpty(); });
}

inline void PageLockTable::Clear() {
  locks_.Visit([](auto &locks) { locks.Clear(); });
}

inline auto PageLockTable::CompareKeys(std::span<const u8> lhs, std::span<const u8> rhs,
                                      const ComparisonLambda &cmp) -> int {
  auto ret = cmp.func(lhs.data(), rhs.data(), std::min(lhs.size(), rhs.size()));
  if (ret != 0) {
    return ret;
  }

  if (lhs.size() == rhs.size()) {
    return 0;
  }

  return (lhs.size() < rhs.size()) ? -1 : 1;
}

}  // namespace leanstore::transaction::svcc::inpage
