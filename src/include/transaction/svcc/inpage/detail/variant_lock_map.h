#pragma once

#include "transaction/svcc/inpage/detail/small_lock_map.h"
#include "transaction/svcc/inpage/lock_granularity.h"
#include "transaction/svcc/inpage/lock_policy.h"
#include "transaction/svcc/inpage/lock_state/next_key_lock_state.h"
#include "transaction/svcc/inpage/lock_state/no_wait_lock_state.h"
#include "transaction/svcc/inpage/lock_state/wait_die_lock_state.h"

#include <memory>

namespace leanstore::transaction::svcc::inpage::detail {

/**
 * @brief A SmallLockMap of the lock state chosen by the lock granularity and the lock policy.
 */
class VariantLockMap {
 public:
  VariantLockMap();
  ~VariantLockMap();

  VariantLockMap(const VariantLockMap &) = delete;
  auto operator=(const VariantLockMap &) -> VariantLockMap & = delete;

  template <class Fn>
  auto Visit(Fn &&fn);
  template <class Fn>
  auto Visit(Fn &&fn) const;

  template <class Fn>
  void VisitWith(VariantLockMap &other, Fn &&fn);

 private:
  union {
    SmallLockMap<NoWaitLockState, 3> no_wait_;
    SmallLockMap<WaitDieLockState, 2> wait_die_;
    SmallLockMap<NextKeyLockState<NoWaitLockState>, 2> next_key_no_wait_;
    SmallLockMap<NextKeyLockState<WaitDieLockState>, 1> next_key_wait_die_;
  };
};

static_assert(sizeof(VariantLockMap) == 88);

// Implementation
template <class Fn>
auto VariantLockMap::Visit(Fn &&fn) {
  if (IsNextKeyLocking()) {
    return IsNoWait() ? fn(next_key_no_wait_) : fn(next_key_wait_die_);
  }
  return IsNoWait() ? fn(no_wait_) : fn(wait_die_);
}

template <class Fn>
auto VariantLockMap::Visit(Fn &&fn) const {
  if (IsNextKeyLocking()) {
    return IsNoWait() ? fn(next_key_no_wait_) : fn(next_key_wait_die_);
  }
  return IsNoWait() ? fn(no_wait_) : fn(wait_die_);
}

template <class Fn>
void VariantLockMap::VisitWith(VariantLockMap &other, Fn &&fn) {
  if (IsNextKeyLocking()) {
    return IsNoWait() ? fn(next_key_no_wait_, other.next_key_no_wait_)
                      : fn(next_key_wait_die_, other.next_key_wait_die_);
  }
  return IsNoWait() ? fn(no_wait_, other.no_wait_) : fn(wait_die_, other.wait_die_);
}

inline VariantLockMap::VariantLockMap() {
  Visit([](auto &locks) { std::construct_at(&locks); });
}

inline VariantLockMap::~VariantLockMap() {
  Visit([](auto &locks) { std::destroy_at(&locks); });
}

}  // namespace leanstore::transaction::svcc::inpage::detail
