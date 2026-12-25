#include "transaction/svcc/inpage/manager/hierarchical_lock_manager.h"
#include "buffer/buffer_manager.h"
#include "common/exceptions.h"
#include "leanstore/leanstore.h"
#include "transaction/transaction.h"

#include <type_traits>

namespace leanstore::transaction::svcc::inpage {

auto HierarchicalLockManager::TryLockOrWait(const LockableTuple *key, pageid_t page_id,
                                            const LockAcquisitionParams &params, std::span<const u8> undo_payload,
                                            PageLockState &lock_state,
                                            const ValidatePageFn &validate_page) -> LockAcquisitionStatus {
  Ensure(params.scope.Count() == 1);

  return params.scope.CoversRange()
           ? TryLockPage(page_id, params.policy, lock_state, validate_page)
           : TryLockKey(key, page_id, params, undo_payload, lock_state, validate_page);
}

auto HierarchicalLockManager::TryLockPage(pageid_t page_id, const LockPolicyParams &policy, PageLockState &lock_state,
                                          const ValidatePageFn &validate_page) -> LockAcquisitionStatus {
  Ensure(!policy.exclusive);

  auto &held_page_locks = GetLocalState().held_page_locks;
  if (held_page_locks.contains(page_id)) {
    return LockAcquisitionStatus::ACQUIRED;
  }

  bool is_page_valid;
  LockAcquisitionStatus status;
  {
    auto page_lock_guard = lock_state.LockPageLock();
    is_page_valid = validate_page();
    if (is_page_valid) {
      status = page_lock_guard.TryLockPage({PageLockMode::SHARED, policy.worker_id, policy.txn_ts});
    }
  }

  if (!is_page_valid) {
    throw sync::RestartException();
  }

  if (status == LockAcquisitionStatus::ACQUIRED) {
    held_page_locks.insert(page_id);
  } else if (status == LockAcquisitionStatus::MUST_WAIT) {
    WaitUntilGranted(policy.worker_id);
  }

  return status;
}

auto HierarchicalLockManager::TryLockKey(const LockableTuple *key, pageid_t page_id,
                                         const LockAcquisitionParams &params, std::span<const u8> undo_payload,
                                         PageLockState &lock_state,
                                         const ValidatePageFn &validate_page) -> LockAcquisitionStatus {
  auto &state = GetLocalState();
  auto &read_locks = state.read_locks;
  auto &write_locks = state.write_locks;

  const bool exclusive = params.policy.exclusive;

  const auto hash = read_locks.hash(key);
  const auto write_lock_it = write_locks.find(key, hash);

  if (write_lock_it != write_locks.end()) {
    auto &write_lock = write_lock_it->second;
    write_lock.page_hint = page_id;

    // The lock was granted after a wait
    if (exclusive && !write_lock.undo_payload.has_value()) {
      const auto undo_payload_copy = state.arena.Copy(undo_payload);
      if (!validate_page()) {
        throw sync::RestartException();
      }
      write_lock.undo_payload = undo_payload_copy;
    }

    return LockAcquisitionStatus::ACQUIRED;
  }

  const auto read_lock_it = read_locks.find(key, hash);
  const bool holds_shared = (read_lock_it != read_locks.end());

  if (!exclusive && holds_shared) {
    read_lock_it->second = page_id;
    return LockAcquisitionStatus::ACQUIRED;
  }

  const bool holds_page_lock = state.held_page_locks.contains(page_id);
  if (!exclusive && holds_page_lock) {
    return LockAcquisitionStatus::ACQUIRED;
  }

  const auto undo_payload_copy = state.arena.Copy(undo_payload);

  bool is_page_valid;
  LockAcquisitionResult result;
  {
    auto table_guard = lock_state.LockTable({key->key, key->key_len});
    is_page_valid = validate_page();
    if (is_page_valid) {
      result = TryAcquireInPage(key, params, holds_shared, holds_page_lock, table_guard);
    }
  }

  if (!is_page_valid) {
    throw sync::RestartException();
  }

  if (result.status == LockAcquisitionStatus::MUST_WAIT) {
    WaitUntilGranted(params.policy.worker_id);
  }

  if (result.scope.IsEmpty()) {
    return result.status;
  }

  if (!exclusive) {
    read_locks.emplace_with_hash(hash, CopyTuple(*key, state.arena), page_id);
    return result.status;
  }

  const auto *owned_key = holds_shared ? read_lock_it->first : CopyTuple(*key, state.arena);
  if (holds_shared) {
    read_locks.erase(read_lock_it);
  }

  HeldWriteLock write_lock{std::nullopt, page_id};
  if (result.status == LockAcquisitionStatus::ACQUIRED) {
    write_lock.undo_payload = undo_payload_copy;
  }

  write_locks.emplace_with_hash(hash, owned_key, write_lock);
  return result.status;
}

auto HierarchicalLockManager::TryAcquireInPage(const LockableTuple *key, const LockAcquisitionParams &params,
                                               bool holds_shared, bool holds_page_lock,
                                               PageLockState::TableGuard &table_guard) -> LockAcquisitionResult {
  const auto &[worker_id, txn_ts, exclusive] = params.policy;

  if (exclusive) {
    const auto page_status =
      table_guard.TryLockPage({PageLockMode::INTENTION_EXCLUSIVE, worker_id, txn_ts, holds_page_lock});

    if (page_status != LockAcquisitionStatus::ACQUIRED) {
      return {page_status, LockScope()};
    }
  }

  const auto result =
    table_guard.lock_table.TryAcquire({key->key, key->key_len}, params, LockScope(holds_shared, false));

  if (result.status == LockAcquisitionStatus::ABORT && exclusive) {
    WakeWaiters(table_guard.UnlockPage({PageLockMode::INTENTION_EXCLUSIVE, worker_id, txn_ts}));
  }

  return result;
}

void HierarchicalLockManager::ReleaseAllLocks(timestamp_t txn_ts, wid_t worker_id, const UndoFn &undo_cb,
                                              const ReleaseLockFn &release_lock_cb) {
  auto &state = GetLocalState();
  auto &read_locks = state.read_locks;
  auto &write_locks = state.write_locks;

  for (const auto &[key, write_lock] : write_locks) {
    if (write_lock.undo_payload.has_value()) {
      undo_cb(key, *write_lock.undo_payload);
    }
  }

  for (const auto &[key, page_hint] : read_locks) {
    WakeWaiters(release_lock_cb(key, page_hint, {{worker_id, txn_ts, false}, LockScope(true, false)}));
  }

  for (const auto &[key, write_lock] : write_locks) {
    WakeWaiters(release_lock_cb(key, write_lock.page_hint, {{worker_id, txn_ts, true}, LockScope(true, false)}));
  }

  ReleaseAllPageLocks(state, txn_ts, worker_id);

  auto clear_container_cb = [](auto &container) {
    using Container = std::decay_t<decltype(container)>;
    if (container.capacity() > MAX_IDLE_CAPACITY) {
      Container().swap(container);
    } else {
      container.clear();
    }
  };

  clear_container_cb(read_locks);
  clear_container_cb(write_locks);

  state.held_page_locks.clear();
  state.arena.Reset();
}

void HierarchicalLockManager::ReleaseAllPageLocks(LocalState &state, timestamp_t txn_ts, wid_t worker_id) {
  auto *buffer = Transaction::active_txn.BufferPool();

  for (const auto page_id : state.held_page_locks) {
    auto *lock_state = buffer->BufferFramePage(page_id).lock_state.get();
    Ensure(lock_state != nullptr);

    std::vector<wid_t> workers_to_wake;
    {
      auto guard = lock_state->LockPageLock();
      workers_to_wake = guard.UnlockPage({PageLockMode::SHARED, worker_id, txn_ts});
    }

    WakeWaiters(workers_to_wake);
  }
}

auto HierarchicalLockManager::GetLocalState() -> LocalState & {
  return local_states_[LeanStore::worker_thread_id];
}

}  // namespace leanstore::transaction::svcc::inpage
