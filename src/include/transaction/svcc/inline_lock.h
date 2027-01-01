#pragma once

#include "common/typedefs.h"

#include <atomic>

namespace leanstore::transaction::svcc {

class InlineLock {
 public:
  enum class Mode : u8 { NONE, SHARED, EXCLUSIVE };

  auto TryLockShared(Mode &held) -> bool;
  auto TryLockExclusive(Mode &held) -> bool;
  void Downgrade(Mode &held, Mode previous);
  void Unlock(Mode &held);

  auto IsExclusive() const -> bool;
  auto HasConflict(Mode held, bool exclusive) const -> bool;

 private:
  static constexpr u8 MAX_READERS = 254;
  static constexpr u8 EXCLUSIVE = 255;

  u8 state_{0};
};

// Implementation
inline auto InlineLock::TryLockShared(Mode &held) -> bool {
  if (held != Mode::NONE) {
    return true;
  }

  std::atomic_ref<u8> state(state_);
  u8 readers = state.load();

  while (readers < MAX_READERS) {
    if (state.compare_exchange_weak(readers, readers + 1)) {
      held = Mode::SHARED;
      return true;
    }
  }

  return false;
}

inline auto InlineLock::TryLockExclusive(Mode &held) -> bool {
  if (held == Mode::EXCLUSIVE) {
    return true;
  }

  u8 own_readers = (held == Mode::SHARED) ? 1 : 0;
  if (!std::atomic_ref<u8>(state_).compare_exchange_strong(own_readers, EXCLUSIVE)) {
    return false;
  }

  held = Mode::EXCLUSIVE;
  return true;
}

inline void InlineLock::Downgrade(Mode &held, Mode previous) {
  std::atomic_ref<u8>(state_).store(previous == Mode::SHARED ? 1 : 0);
  held = previous;
}

inline void InlineLock::Unlock(Mode &held) {
  std::atomic_ref<u8> state(state_);

  if (held == Mode::SHARED) {
    state.fetch_sub(1);
  } else if (held == Mode::EXCLUSIVE) {
    state.store(0);
  }

  held = Mode::NONE;
}

inline auto InlineLock::IsExclusive() const -> bool {
  return state_ == EXCLUSIVE;
}

inline auto InlineLock::HasConflict(Mode held, bool exclusive) const -> bool {
  if (held == Mode::EXCLUSIVE) {
    return false;
  }

  const u8 own_readers = (held == Mode::SHARED) ? 1 : 0;
  return exclusive ? state_ != own_readers : IsExclusive();
}

}  // namespace leanstore::transaction::svcc
