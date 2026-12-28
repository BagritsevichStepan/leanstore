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

class OldestInlineOwner {
 public:
  OldestInlineOwner() = default;
  OldestInlineOwner(timestamp_t ts, bool exclusive);

  auto IsEmpty() const -> bool;
  auto IsExclusive() const -> bool;
  auto GetTimestamp() const -> timestamp_t;

  void MakeExclusive();

 private:
  timestamp_t word_{0};
};

/**
 * @brief Wait-Die: a worker older than the holders waits for them, a younger one gives up.
 */
class WaitDieLockState {
 public:
  struct Overflow {
    detail::TimestampLinkedList<OwnerNode, OwnerNodePool> other_owners;
    detail::TimestampLinkedList<WaiterNode, WaiterNodePool> waiters;
  };

  /* holds_shared: an upgrade of the caller's own shared lock to an exclusive one */
  auto TryAcquire(const LockPolicyParams &params, bool holds_shared) -> LockAcquisitionStatus;
  auto Release(timestamp_t txn_ts, bool exclusive) -> std::vector<wid_t>;
  auto IsFree() const -> bool;

  auto ToRawBytes() const -> std::vector<u8>;
  static auto FromRawBytes(std::span<const u8> payload) -> WaitDieLockState;

 private:
  friend class WaitDieHierarchicalLock;

  auto HasConflictingOwner(timestamp_t txn_ts, LockMode wanted_lock_mode) const -> bool;
  auto IsSingleOwner(timestamp_t txn_ts) const -> bool;

  void GrantLock(timestamp_t txn_ts, LockMode mode);
  void RemoveOwner(timestamp_t txn_ts);
  auto ReleaseWithOverflow(timestamp_t txn_ts) -> std::vector<wid_t>;

  auto GetOrCreateOverflow() -> Overflow &;

  OldestInlineOwner oldest_owner_;
  std::unique_ptr<Overflow> overflow_;
};

// Implementation
inline OldestInlineOwner::OldestInlineOwner(timestamp_t ts, bool exclusive) : word_(exclusive ? (ts | MSB) : ts) {}

inline auto OldestInlineOwner::IsEmpty() const -> bool {
  return word_ == 0;
}

inline auto OldestInlineOwner::IsExclusive() const -> bool {
  return (word_ & MSB) != 0;
}

inline auto OldestInlineOwner::GetTimestamp() const -> timestamp_t {
  return word_ & MSB_MASK;
}

inline void OldestInlineOwner::MakeExclusive() {
  word_ |= MSB;
}

inline auto WaitDieLockState::Release(timestamp_t txn_ts, [[maybe_unused]] bool exclusive) -> std::vector<wid_t> {
  if (overflow_ != nullptr) {
    return ReleaseWithOverflow(txn_ts);
  }

  Ensure(txn_ts == oldest_owner_.GetTimestamp());
  oldest_owner_ = OldestInlineOwner();
  return {};
}

inline auto WaitDieLockState::IsFree() const -> bool {
  Ensure(!oldest_owner_.IsEmpty() || overflow_ == nullptr);
  return oldest_owner_.IsEmpty();
}

inline auto WaitDieLockState::IsSingleOwner(timestamp_t txn_ts) const -> bool {
  return txn_ts == oldest_owner_.GetTimestamp() && (overflow_ == nullptr || overflow_->other_owners.IsEmpty());
}

}  // namespace leanstore::transaction::svcc::inpage
