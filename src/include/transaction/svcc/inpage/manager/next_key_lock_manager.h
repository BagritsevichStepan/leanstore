#pragma once

#include "common/constants.h"
#include "leanstore/leanstore.h"
#include "transaction/svcc/inpage/manager/inpage_lock_manager.h"

#include <array>
#include <utility>

namespace leanstore::transaction::svcc::inpage {

/**
 * @brief Next-key granularity: a key locks its own value and the range below it, the page itself is not locked.
 */
class NextKeyLockManager : public InPageLockManager {
 public:
  auto TryLock(const LockableTuple *key, const LockablePage &page, const LockAcquisitionParams &params,
               std::span<const u8> undo_payload) -> bool override;

  void ReleaseAllLocks(timestamp_t txn_ts, wid_t worker_id, const UndoFn &undo_cb,
                       const ReleaseLockFn &release_lock_cb) override;

  auto EmptyLocalSet() -> bool override;

 private:
  struct HeldKeyLock {
    std::span<const u8> undo_payload;
    pageid_t page_hint;
    LockScope shared;
    LockScope exclusive;
    bool has_undo;

    auto PrepareWantedAndUpgradeScopes(const LockAcquisitionParams &params) const -> std::pair<LockScope, LockScope>;
    auto NeedsUndo(const LockAcquisitionParams &params) const -> bool;
    void AddScope(LockScope scope, bool is_exclusive);
    void SetUndo(std::span<const u8> payload);
  };

  using HeldKeys = phmap::flat_hash_map<const LockableTuple *, HeldKeyLock, detail::LockableTupleHash,
                                        detail::LockableTupleEqual>;

  struct alignas(CPU_CACHELINE_SIZE) WorkerLocalState {
    detail::TxnArena arena;
    HeldKeys held_keys;
  };

  auto GetWorkerLocalState() -> WorkerLocalState &;

  std::array<WorkerLocalState, MAX_NUMBER_OF_WORKER> local_states_;
};

// Implementation
inline auto NextKeyLockManager::GetWorkerLocalState() -> WorkerLocalState & {
  return local_states_[LeanStore::worker_thread_id];
}

inline auto NextKeyLockManager::EmptyLocalSet() -> bool {
  return GetWorkerLocalState().held_keys.empty();
}

}  // namespace leanstore::transaction::svcc::inpage
