#pragma once

#include "common/constants.h"
#include "transaction/svcc/inpage/detail/node_pool.h"
#include "transaction/svcc/inpage/detail/timestamp_linked_list.h"
#include "transaction/svcc/inpage/lock_policy.h"

#include <memory>
#include <span>
#include <vector>

namespace leanstore::transaction::svcc::inpage {

/**
 * @brief The mode a key is held in, or asked for.
 */
enum class LockMode : u8 {
  NONE,
  SHARED,
  EXCLUSIVE,
  UPGRADE,
};

struct OwnerNode {
  timestamp_t ts{0};
  OwnerNode *next{nullptr};
};

using OwnerNodePool = detail::NodePool<OwnerNode, 256>;

struct WaiterNode {
  timestamp_t ts{0};
  wid_t worker_id{0};
  LockMode mode{LockMode::NONE};
  WaiterNode *next{nullptr};
};

using WaiterNodePool = detail::NodePool<WaiterNode, 32>;

/**
 * @brief Wait-Die: a worker older than the holders waits for them, a younger one gives up.
 */
class WaitDieLockState {
 public:
  /* holds_shared: an upgrade of the caller's own shared lock to an exclusive one */
  auto TryAcquire(const LockPolicyParams &params, bool holds_shared) -> LockAcquisitionStatus;
  auto Release(timestamp_t txn_ts, bool exclusive) -> std::vector<wid_t>;
  auto IsFree() const -> bool;

  auto ToRawBytes() const -> std::vector<u8>;
  static auto FromRawBytes(std::span<const u8> payload) -> WaitDieLockState;

 private:
  friend class WaitDieHierarchicalLock;

  struct Contention {
    detail::TimestampLinkedList<OwnerNode, OwnerNodePool> other_owners;
    detail::TimestampLinkedList<WaiterNode, WaiterNodePool> waiters;
  };

  void SetSingleOwner(timestamp_t txn_ts, LockMode mode);
  void AddOwner(timestamp_t txn_ts, LockMode mode);
  void RemoveOwner(timestamp_t txn_ts);
  auto IsOwner(timestamp_t txn_ts) const -> bool;
  auto HasSingleOwner() const -> bool;
  auto GetOwnersMode() const -> LockMode;
  auto GetOldestOwnerTimestamp() const -> timestamp_t;
  auto UpgradeToExclusive(const LockPolicyParams &params) -> LockAcquisitionStatus;
  auto ReleaseContended(timestamp_t txn_ts) -> std::vector<wid_t>;
  auto PromoteWaiters() -> std::vector<wid_t>;

  auto GetContention() const -> const Contention &;
  auto GetOrCreateContention() -> Contention &;

  /* 0 if the lock is free. The MSB is set if it is held exclusively */
  timestamp_t oldest_owner_{0};
  /* Null if there are neither other owners nor waiters */
  std::unique_ptr<Contention> contention_;
};

// Implementation
inline auto WaitDieLockState::Release(timestamp_t txn_ts, [[maybe_unused]] bool exclusive) -> std::vector<wid_t> {
  if (contention_ != nullptr) {
    return ReleaseContended(txn_ts);
  }

  Ensure(txn_ts == GetOldestOwnerTimestamp());
  oldest_owner_ = 0;
  return {};
}

inline auto WaitDieLockState::IsFree() const -> bool {
  Ensure(oldest_owner_ != 0 || contention_ == nullptr);
  return oldest_owner_ == 0;
}

inline auto WaitDieLockState::GetOwnersMode() const -> LockMode {
  if (oldest_owner_ == 0) {
    return LockMode::NONE;
  }

  return (oldest_owner_ & MSB) != 0 ? LockMode::EXCLUSIVE : LockMode::SHARED;
}

inline auto WaitDieLockState::GetOldestOwnerTimestamp() const -> timestamp_t {
  return oldest_owner_ & MSB_MASK;
}

inline void WaitDieLockState::SetSingleOwner(timestamp_t txn_ts, LockMode mode) {
  oldest_owner_ = mode == LockMode::EXCLUSIVE ? (txn_ts | MSB) : txn_ts;
}

inline auto WaitDieLockState::HasSingleOwner() const -> bool {
  return oldest_owner_ != 0 && (contention_ == nullptr || contention_->other_owners.IsEmpty());
}

}  // namespace leanstore::transaction::svcc::inpage
