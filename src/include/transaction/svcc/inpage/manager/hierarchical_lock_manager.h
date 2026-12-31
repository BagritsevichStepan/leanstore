#pragma once

#include "common/constants.h"
#include "leanstore/leanstore.h"
#include "transaction/lockable_tuple.h"
#include "transaction/svcc/inpage/detail/key_bytes.h"
#include "transaction/svcc/inpage/detail/txn_arena.h"
#include "transaction/svcc/inpage/detail/waiter_workers_slots.h"
#include "transaction/svcc/inpage/lock_policy.h"
#include "transaction/svcc/inpage/page_lock_state.h"

#include "parallel_hashmap/phmap.h"

#include <array>
#include <functional>
#include <optional>
#include <span>
#include <vector>

namespace leanstore::transaction::svcc::inpage {

class LockablePage;

/**
 * @brief SVCC 2PL whose locks live in per-leaf PageLockTables.
 * Hierarchical granularity: a transaction holds one mode of the leaf above the locks of its keys.
 */
class HierarchicalLockManager {
 public:
  /* Re-installs the pre-image of one write of the transaction */
  using UndoFn = std::function<void(const LockableTuple *key, std::span<const u8> undo_payload)>;
  /* Releases one lock of the transaction and returns the workers to wake up */
  using ReleaseLockFn =
    std::function<std::vector<wid_t>(const LockableTuple *key, pageid_t page_id, const LockPolicyParams &params)>;

  HierarchicalLockManager() = default;

  HierarchicalLockManager(const HierarchicalLockManager &) = delete;
  auto operator=(const HierarchicalLockManager &) -> HierarchicalLockManager & = delete;

  auto TryLockPage(const LockablePage &page, const LockPolicyParams &params) -> bool;

  auto TryLockKeyShared(const LockableTuple *key, const LockablePage &page, const LockPolicyParams &params) -> bool;
  auto TryLockKeyExclusive(const LockableTuple *key, const LockablePage &page, const LockPolicyParams &params,
                           std::span<const u8> undo_payload) -> bool;

  void ReleaseAllLocks(timestamp_t txn_ts, wid_t worker_id, const UndoFn &undo_cb,
                       const ReleaseLockFn &release_lock_cb);

  auto HoldsPageLock(pageid_t page_id) -> bool;
  auto SplitPageLock(pageid_t split_page_id, pageid_t new_right_page_id) -> bool;
  void MergePageLock(pageid_t retired_left_page_id, pageid_t merged_right_page_id);

  void WakeWaiters(std::span<const wid_t> workers);

  auto EmptyLocalSet() -> bool;

 private:
  static constexpr u32 MAX_PAGE_LOCK_ATTEMPTS = 5;
  /* Above it, the table of the held locks is freed at the end of a transaction instead of cleared slot by slot */
  static constexpr size_t MAX_IDLE_CAPACITY = 3000;

  auto TryLockPageWithRetries(const LockablePage &page, const PageLockAcquisitionParams &params)
    -> std::optional<PageLockState::Guard>;

  void WaitUntilGranted(wid_t worker_id);

  static auto CopyTuple(const LockableTuple &tuple, detail::TxnArena &arena) -> const LockableTuple *;

  struct HeldWriteLock {
    std::optional<std::span<const u8>> undo_payload;
    pageid_t page_hint;
  };

  using ReadLocks = phmap::flat_hash_map<const LockableTuple *, pageid_t, detail::LockableTupleHash,
                                         detail::LockableTupleEqual>;
  using WriteLocks = phmap::flat_hash_map<const LockableTuple *, HeldWriteLock, detail::LockableTupleHash,
                                          detail::LockableTupleEqual>;

  struct alignas(CPU_CACHELINE_SIZE) WorkerLocalState {
    detail::TxnArena arena;
    ReadLocks read_locks;
    WriteLocks write_locks;
    phmap::flat_hash_set<pageid_t> held_page_locks;
  };

  auto GetWorkerLocalState() -> WorkerLocalState &;

  std::array<WorkerLocalState, MAX_NUMBER_OF_WORKER> local_states_;
  /* Used for wake up waiting workers. See Wait-Die algorithm. */
  detail::WaiterWorkersSlots waiter_slots_;
};

// Implementation
inline auto HierarchicalLockManager::GetWorkerLocalState() -> WorkerLocalState & {
  return local_states_[LeanStore::worker_thread_id];
}

inline void HierarchicalLockManager::WakeWaiters(std::span<const wid_t> workers) {
  for (auto worker_id : workers) {
    waiter_slots_.WakeWorker(worker_id);
  }
}

inline auto HierarchicalLockManager::HoldsPageLock(pageid_t page_id) -> bool {
  return GetWorkerLocalState().held_page_locks.contains(page_id);
}

inline auto HierarchicalLockManager::SplitPageLock(pageid_t split_page_id, pageid_t new_right_page_id) -> bool {
  auto &held_page_locks = GetWorkerLocalState().held_page_locks;

  if (!held_page_locks.contains(split_page_id)) {
    return false;
  }

  held_page_locks.insert(new_right_page_id);
  return true;
}

inline void HierarchicalLockManager::MergePageLock(pageid_t retired_left_page_id, pageid_t merged_right_page_id) {
  auto &held_page_locks = GetWorkerLocalState().held_page_locks;

  if (held_page_locks.erase(retired_left_page_id) > 0) {
    held_page_locks.insert(merged_right_page_id);
  }
}

inline auto HierarchicalLockManager::EmptyLocalSet() -> bool {
  const auto &state = GetWorkerLocalState();
  return state.read_locks.empty() && state.write_locks.empty() && state.held_page_locks.empty();
}

}  // namespace leanstore::transaction::svcc::inpage
