#pragma once

#include "common/constants.h"
#include "transaction/svcc/inpage/manager/inpage_lock_manager.h"

#include <array>
#include <utility>

namespace leanstore::transaction::svcc::inpage {

/**
 * @brief Next-key granularity: a key locks its own value and the range below it, the page itself is not locked.
 */
class NextKeyLockManager : public InPageLockManager {
 public:
  void ReleaseAllLocks(timestamp_t txn_ts, wid_t worker_id, const UndoFn &undo_cb,
                       const ReleaseLockFn &release_lock_cb) override;

  auto EmptyLocalSet() -> bool override;

 private:
  auto TryLockOrWait(const LockableTuple *key, pageid_t page_id, const LockAcquisitionParams &params,
                     std::span<const u8> undo_payload, PageLockState &lock_state,
                     const ValidatePageFn &validate_page) -> LockAcquisitionStatus override;

  struct HeldKeyLock {
    std::span<const u8> undo_payload;
    pageid_t page_hint;
    LockScope shared;
    LockScope exclusive;
    bool has_undo;

    auto PrepareWantedAndUpgradeScopes(const LockAcquisitionParams &params) const -> std::pair<LockScope, LockScope>;
    auto NeedsUndo(const LockAcquisitionParams &params) const -> bool;
  };

  using HeldKeys = phmap::flat_hash_map<const LockableTuple *, HeldKeyLock, detail::LockableTupleHash,
                                        detail::LockableTupleEqual>;

  /* The data of the running transaction of a worker */
  struct alignas(CPU_CACHELINE_SIZE) LocalState {
    detail::TxnArena arena;
    HeldKeys held_keys;
  };

  /* The state of the calling worker */
  auto GetLocalState() -> LocalState &;

  std::array<LocalState, MAX_NUMBER_OF_WORKER> local_states_;
};

// Implementation
inline auto NextKeyLockManager::EmptyLocalSet() -> bool {
  return GetLocalState().held_keys.empty();
}

}  // namespace leanstore::transaction::svcc::inpage
