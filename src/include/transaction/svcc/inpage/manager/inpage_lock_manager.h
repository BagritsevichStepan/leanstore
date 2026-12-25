#pragma once

#include "common/typedefs.h"
#include "transaction/lockable_tuple.h"
#include "transaction/svcc/inpage/detail/key_bytes.h"
#include "transaction/svcc/inpage/detail/txn_arena.h"
#include "transaction/svcc/inpage/detail/waiter_workers_slots.h"
#include "transaction/svcc/inpage/lock_granularity.h"
#include "transaction/svcc/inpage/page_lock_state.h"

#include <cstring>
#include <functional>
#include <span>
#include <vector>

namespace leanstore::transaction::svcc::inpage {

/**
 * @brief SVCC 2PL whose locks live in per-leaf PageLockTables instead of in one global lock table.
 */
class InPageLockManager {
 public:
  /* Re-installs the pre-image of one write of the transaction */
  using UndoFn = std::function<void(const LockableTuple *key, std::span<const u8> undo_payload)>;
  /* Releases one lock of the transaction and returns the workers to wake up */
  using ReleaseLockFn =
    std::function<std::vector<wid_t>(const LockableTuple *key, pageid_t page_id, LockReleaseParams params)>;

  /* Returns false if the page may have changed since it was read. Never throws: it is called under the latch */
  using ValidatePageFn = std::function<bool()>;

  InPageLockManager() = default;
  virtual ~InPageLockManager() = default;

  InPageLockManager(const InPageLockManager &) = delete;
  auto operator=(const InPageLockManager &) -> InPageLockManager & = delete;

  auto TryLock(const LockableTuple *key, pageid_t page_id, const LockAcquisitionParams &params,
               std::span<const u8> undo_payload, PageLockState &lock_state,
               const ValidatePageFn &validate_page) -> bool;

  virtual void ReleaseAllLocks(timestamp_t txn_ts, wid_t worker_id, const UndoFn &undo_cb,
                               const ReleaseLockFn &release_lock_cb) = 0;

  virtual auto HoldsPageLock(pageid_t page_id) -> bool;
  virtual auto SplitPageLock(pageid_t split_page_id, pageid_t new_right_page_id) -> bool;
  virtual void MergePageLock(pageid_t retired_left_page_id, pageid_t merged_right_page_id);

  void WakeWaiters(std::span<const wid_t> workers);

  virtual auto EmptyLocalSet() -> bool = 0;

 protected:
  /* MUST_WAIT: the worker has waited already and has to try again */
  virtual auto TryLockOrWait(const LockableTuple *key, pageid_t page_id, const LockAcquisitionParams &params,
                             std::span<const u8> undo_payload, PageLockState &lock_state,
                             const ValidatePageFn &validate_page) -> LockAcquisitionStatus = 0;

  void WaitUntilGranted(wid_t worker_id);

  /* Above it, the table of the held locks is freed at the end of a transaction instead of cleared slot by slot */
  static constexpr size_t MAX_IDLE_CAPACITY = 3000;

  static auto CopyTuple(const LockableTuple &tuple, detail::TxnArena &arena) -> const LockableTuple *;

 private:
  static constexpr u32 MAX_LOCK_WAITS = 8;

  /* Used for wake up waiting workers. See Wait-Die algorithm. */
  detail::WaiterWorkersSlots waiter_slots_;
};

// Implementation
inline auto InPageLockManager::TryLock(const LockableTuple *key, pageid_t page_id,
                                       const LockAcquisitionParams &params, std::span<const u8> undo_payload,
                                       PageLockState &lock_state, const ValidatePageFn &validate_page) -> bool {
  for (u32 wait_count = 0; wait_count < MAX_LOCK_WAITS; wait_count++) {
    const auto status = TryLockOrWait(key, page_id, params, undo_payload, lock_state, validate_page);

    if (status != LockAcquisitionStatus::MUST_WAIT) {
      return status == LockAcquisitionStatus::ACQUIRED;
    }
  }

  return false;
}

inline void InPageLockManager::WaitUntilGranted(wid_t worker_id) {
  waiter_slots_.Wait(worker_id);
}

inline auto InPageLockManager::CopyTuple(const LockableTuple &tuple, detail::TxnArena &arena)
  -> const LockableTuple * {
  auto copy = reinterpret_cast<LockableTuple *>(arena.Allocate(sizeof(LockableTuple) + tuple.key_len,
                                                               alignof(LockableTuple)));
  copy->tree_id = tuple.tree_id;
  copy->key_len = tuple.key_len;
  std::memcpy(copy->key, tuple.key, tuple.key_len);
  return copy;
}

inline void InPageLockManager::WakeWaiters(std::span<const wid_t> workers) {
  for (auto worker_id : workers) {
    waiter_slots_.WakeWorker(worker_id);
  }
}

inline auto InPageLockManager::HoldsPageLock([[maybe_unused]] pageid_t page_id) -> bool {
  return false;
}

inline auto InPageLockManager::SplitPageLock([[maybe_unused]] pageid_t split_page_id,
                                      [[maybe_unused]] pageid_t new_right_page_id) -> bool {
  return false;
}

inline void InPageLockManager::MergePageLock([[maybe_unused]] pageid_t retired_left_page_id,
                                             [[maybe_unused]] pageid_t merged_right_page_id) {
}

}  // namespace leanstore::transaction::svcc::inpage
