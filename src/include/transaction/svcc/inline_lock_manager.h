#pragma once

#include "common/constants.h"
#include "common/typedefs.h"
#include "storage/btree/node.h"
#include "transaction/lockable_tuple.h"
#include "transaction/svcc/inline_lock.h"
#include "transaction/svcc/inpage/detail/key_bytes.h"
#include "transaction/svcc/inpage/detail/txn_arena.h"

#include "parallel_hashmap/phmap.h"

#include <array>
#include <span>

namespace leanstore::sync {
template <class PageClass>
class PageGuard;
}

namespace leanstore::transaction::svcc {

enum class LockTarget : u8 { KEY, RANGE, KEY_AND_RANGE };

struct HeldLocks {
  std::span<const u8> undo_payload;
  pageid_t page_hint;
  leng_t slot_hint;
  InlineLock::Mode key = InlineLock::Mode::NONE;
  InlineLock::Mode range = InlineLock::Mode::NONE;
  InlineLock::Mode tail_range = InlineLock::Mode::NONE;
  bool has_undo = false;
  bool is_inserted = false;

  auto IsEmpty() const -> bool;
  void ForgetRecord();
};

class InlineLockManager {
 public:
  using Leaf = sync::PageGuard<storage::BTreeNode>;

  InlineLockManager() = default;

  InlineLockManager(const InlineLockManager &) = delete;
  auto operator=(const InlineLockManager &) -> InlineLockManager & = delete;

  auto TryLockShared(leng_t tree_id, Leaf &leaf, leng_t pos, LockTarget target) -> bool;
  auto TryLockExclusive(leng_t tree_id, Leaf &leaf, leng_t pos, LockTarget target) -> bool;
  void LockInserted(leng_t tree_id, Leaf &leaf, leng_t pos);

  void UndoWrites();
  void ReleaseAllLocks();

  auto EmptyLocalSet() -> bool;

 private:
  static constexpr size_t MAX_IDLE_CAPACITY = 3000;

  using HeldKeys = phmap::flat_hash_map<LockableTuple *, HeldLocks, inpage::detail::LockableTupleHash,
                                        inpage::detail::LockableTupleEqual>;

  struct alignas(CPU_CACHELINE_SIZE) WorkerLocalState {
    inpage::detail::TxnArena arena;
    HeldKeys held_keys;
  };

  auto GetWorkerLocalState() -> WorkerLocalState &;
  auto GetHeldLocks(leng_t tree_id, Leaf &leaf, leng_t pos) -> HeldLocks &;

  std::array<WorkerLocalState, MAX_NUMBER_OF_WORKER> local_states_;
};

// Implementation
inline auto HeldLocks::IsEmpty() const -> bool {
  return key == InlineLock::Mode::NONE && range == InlineLock::Mode::NONE && tail_range == InlineLock::Mode::NONE;
}

inline void HeldLocks::ForgetRecord() {
  key = InlineLock::Mode::NONE;
  range = InlineLock::Mode::NONE;
}

}  // namespace leanstore::transaction::svcc
