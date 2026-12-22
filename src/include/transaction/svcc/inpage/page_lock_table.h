#pragma once

#include "common/exceptions.h"
#include "common/typedefs.h"
#include "leanstore/kv_interface.h"
#include "transaction/svcc/inpage/lock_granularity.h"
#include "transaction/svcc/inpage/lock_policy.h"
#include "transaction/svcc/inpage/lock_state/next_key_lock_state.h"
#include "transaction/svcc/inpage/lock_state/no_wait_lock_state.h"
#include "transaction/svcc/inpage/lock_state/wait_die_lock_state.h"

#include "parallel_hashmap/phmap.h"

#include <algorithm>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <variant>
#include <vector>

namespace leanstore::transaction::svcc::inpage {

/**
 * @brief Lock table of a single page. It holds only the held locks: a lock leaves it once it is free.
 */
class PageLockTable {
 private:
  template <class LockState>
  using Entries = phmap::flat_hash_map<std::string, LockState>;

  template <class LockState>
  using NextKeyEntries = Entries<NextKeyLockState<LockState>>;

  using NoWaitEntries = Entries<NoWaitLockState>;
  using WaitDieEntries = Entries<WaitDieLockState>;
  using NoWaitNextKeyEntries = NextKeyEntries<NoWaitLockState>;
  using WaitDieNextKeyEntries = NextKeyEntries<WaitDieLockState>;

  using AnyEntries = std::variant<NoWaitEntries, WaitDieEntries, NoWaitNextKeyEntries, WaitDieNextKeyEntries>;

 public:
  PageLockTable();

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
  void AddLock(std::span<const u8> key, std::span<const u8> state);

  auto IsEmpty() const -> bool;
  /* Whether nobody holds for the range of the lock of key */
  auto IsRangeLockFree(std::span<const u8> key) const -> bool;

 private:
  static auto AsKey(std::span<const u8> key) -> std::string_view;
  static auto CompareKeys(std::string_view lhs, std::string_view rhs, const ComparisonLambda &cmp) -> int;

  AnyEntries entries_;
};

// Implementation
inline PageLockTable::PageLockTable() {
  if (IsNextKeyLocking()) {
    if (IsNoWait()) {
      entries_.emplace<NoWaitNextKeyEntries>();
    } else {
      entries_.emplace<WaitDieNextKeyEntries>();
    }

    return;
  }

  if (IsNoWait()) {
    entries_.emplace<NoWaitEntries>();
  } else {
    entries_.emplace<WaitDieEntries>();
  }
}

template <class LeftFn, class RightFn>
void PageLockTable::MoveLocksAboveInto(std::span<const u8> separator, const ComparisonLambda &cmp,
                                      PageLockTable &right, LeftFn &&on_left, RightFn &&on_right) {
  auto separator_view = AsKey(separator);

  std::visit(
    [&](auto &entries) {
      auto &right_entries = std::get<std::decay_t<decltype(entries)>>(right.entries_);

      for (auto it = entries.begin(); it != entries.end();) {
        auto next = std::next(it);

        if (it->first.empty() || CompareKeys(it->first, separator_view, cmp) > 0) {
          on_right(it->second);
          auto result = right_entries.insert(entries.extract(it));
          Ensure(result.inserted);
        } else {
          on_left(it->second);
        }

        it = next;
      }
    },
    entries_);
}

template <typename Fn>
void PageLockTable::ForEachHeldLock(Fn &&fn) const {
  std::visit(
    [&](const auto &entries) {
      for (const auto &[key, lock] : entries) {
        std::vector<u8> lock_raw_bytes = lock.ToRawBytes();
        fn(std::span<const u8>(reinterpret_cast<const u8 *>(key.data()), key.size()),
           std::span<const u8>(lock_raw_bytes));
      }
    },
    entries_);
}

inline auto PageLockTable::IsEmpty() const -> bool {
  return std::visit([](const auto &entries) { return entries.empty(); }, entries_);
}

inline auto PageLockTable::AsKey(std::span<const u8> key) -> std::string_view {
  return {reinterpret_cast<const char *>(key.data()), key.size()};
}

inline auto PageLockTable::CompareKeys(std::string_view lhs, std::string_view rhs,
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
