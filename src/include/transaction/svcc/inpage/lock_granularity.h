#pragma once

#include "common/typedefs.h"
#include "leanstore/config.h"
#include "transaction/svcc/inpage/lock_policy.h"

#include <bit>

namespace leanstore::transaction::svcc::inpage {

/**
 * @brief Returns true if the locking granularity is hierarchical
 */
inline auto IsHierarchicalLocking() -> bool {
  static const bool is_hierarchical = FLAGS_txn_inpage_lock_granularity == "hierarchical";
  return is_hierarchical;
}

/**
 * @brief Returns true if the locking granularity is next-key
 */
inline auto IsNextKeyLocking() -> bool {
  static const bool is_next_key = FLAGS_txn_inpage_lock_granularity == "nextkey";
  return is_next_key;
}

/**
 * @brief What a lock covers around a key value: the value itself, the range below it, or both.
 */
class LockScope {
 private:
  static constexpr u8 EXACT_KEY_BIT = 1;
  static constexpr u8 RANGE_BIT = 2;

  explicit LockScope(u8 mask);

 public:
  LockScope() = default;
  LockScope(bool exact_key, bool range);

  auto CoversExactKey() const -> bool;
  auto CoversRange() const -> bool;

  auto IsEmpty() const -> bool;
  auto Count() const -> u8;

  auto Exclude(LockScope held) const -> LockScope;
  auto Intersect(LockScope other) const -> LockScope;

  void Add(LockScope other);
  void Remove(LockScope other);

  auto operator==(const LockScope &other) const -> bool = default;

 private:
  u8 mask_{0};
};

struct LockAcquisitionParams {
  LockPolicyParams policy;
  LockScope scope;
};

struct LockReleaseParams {
  LockPolicyParams policy;
  LockScope scope;
};

struct LockAcquisitionResult {
  LockAcquisitionStatus status;
  LockScope scope;
};

// Implementation
inline LockScope::LockScope(bool exact_key, bool range) {
  if (exact_key) {
    mask_ |= EXACT_KEY_BIT;
  }
  if (range) {
    mask_ |= RANGE_BIT;
  }
}

inline LockScope::LockScope(u8 mask) : mask_(mask) {}

inline auto LockScope::CoversExactKey() const -> bool {
  return (mask_ & EXACT_KEY_BIT) != 0;
}

inline auto LockScope::CoversRange() const -> bool {
  return (mask_ & RANGE_BIT) != 0;
}

inline auto LockScope::IsEmpty() const -> bool {
  return mask_ == 0;
}

inline auto LockScope::Count() const -> u8 {
  return static_cast<u8>(std::popcount(mask_));
}

inline auto LockScope::Exclude(LockScope held) const -> LockScope {
  return LockScope(mask_ & ~held.mask_);
}

inline auto LockScope::Intersect(LockScope other) const -> LockScope {
  return LockScope(mask_ & other.mask_);
}

inline void LockScope::Add(LockScope other) {
  mask_ |= other.mask_;
}

inline void LockScope::Remove(LockScope other) {
  mask_ &= ~other.mask_;
}

}  // namespace leanstore::transaction::svcc::inpage
