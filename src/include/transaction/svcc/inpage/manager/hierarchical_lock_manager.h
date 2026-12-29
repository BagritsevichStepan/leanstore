#pragma once

#include "common/constants.h"
#include "leanstore/leanstore.h"
#include "transaction/svcc/inpage/manager/inpage_lock_manager.h"

#include <array>
#include <optional>

namespace leanstore::transaction::svcc::inpage {

/**
 * @brief Hierarchical granularity: a transaction holds one mode of the leaf above the locks of its keys.
 */
class HierarchicalLockManager : public InPageLockManager {
 public:
  auto TryLock(const LockableTuple *key, const LockablePage &page, const LockAcquisitionParams &params,
               std::span<const u8> undo_payload) -> bool override;

  void ReleaseAllLocks(timestamp_t txn_ts, wid_t worker_id, const UndoFn &undo_cb,
                       const ReleaseLockFn &release_lock_cb) override;

  auto HoldsPageLock(pageid_t page_id) -> bool override;
  auto SplitPageLock(pageid_t split_page_id, pageid_t new_right_page_id) -> bool override;
  void MergePageLock(pageid_t retired_left_page_id, pageid_t merged_right_page_id) override;

  auto EmptyLocalSet() -> bool override;

 private:
  static constexpr u32 MAX_PAGE_LOCK_ATTEMPTS = 5;

  auto TryLockPage(const LockablePage &page, const LockPolicyParams &policy) -> bool;

  auto TryLockKeyShared(const LockableTuple *key, const LockablePage &page, const LockAcquisitionParams &params)
    -> bool;
  auto TryLockKeyExclusive(const LockableTuple *key, const LockablePage &page, const LockAcquisitionParams &params,
                           std::span<const u8> undo_payload) -> bool;

  auto TryLockPageWithRetries(const LockablePage &page, const PageLockAcquisitionParams &params)
    -> std::optional<PageLockState::Guard>;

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
};

// Implementation
inline auto HierarchicalLockManager::GetWorkerLocalState() -> WorkerLocalState & {
  return local_states_[LeanStore::worker_thread_id];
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
