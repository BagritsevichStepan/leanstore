#include "transaction/svcc/inpage/manager/hierarchical_lock_manager.h"
#include "buffer/buffer_manager.h"
#include "common/exceptions.h"
#include "transaction/svcc/inpage/lockable_page.h"
#include "transaction/transaction.h"

#include <type_traits>

namespace leanstore::transaction::svcc::inpage {

auto HierarchicalLockManager::TryLock(const LockableTuple *key, const LockablePage &page,
                                      const LockAcquisitionParams &params,
                                      std::span<const u8> undo_payload) -> bool {
  Ensure(params.scope.Count() == 1);

  if (params.scope.CoversRange()) {
    return TryLockPage(page, params.policy);
  }

  return params.policy.exclusive ? TryLockKeyExclusive(key, page, params, undo_payload)
                                 : TryLockKeyShared(key, page, params);
}

auto HierarchicalLockManager::TryLockPage(const LockablePage &page, const LockPolicyParams &policy) -> bool {
  Ensure(!policy.exclusive);

  const auto page_id = page.GetPageId();

  auto &held_page_locks = GetWorkerLocalState().held_page_locks;
  if (held_page_locks.contains(page_id)) {
    return true;
  }

  if (!TryLockPageWithRetries(page, {PageLockMode::SHARED, policy.worker_id, policy.txn_ts}).has_value()) {
    return false;
  }

  held_page_locks.insert(page_id);
  return true;
}

auto HierarchicalLockManager::TryLockKeyShared(const LockableTuple *key, const LockablePage &page,
                                               const LockAcquisitionParams &params) -> bool {
  const auto page_id = page.GetPageId();

  auto &state = GetWorkerLocalState();
  auto &read_locks = state.read_locks;
  auto &write_locks = state.write_locks;

  const auto hash = read_locks.hash(key);

  const auto write_lock_it = write_locks.find(key, hash);
  if (write_lock_it != write_locks.end()) {
    write_lock_it->second.page_hint = page_id;
    return true;
  }

  const auto read_lock_it = read_locks.find(key, hash);
  if (read_lock_it != read_locks.end()) {
    read_lock_it->second = page_id;
    return true;
  }

  if (state.held_page_locks.contains(page_id)) {
    return true;
  }

  const auto status = page.TryLock().lock_table.TryAcquire({key->key, key->key_len}, params, LockScope()).status;

  if (status == LockAcquisitionStatus::ABORT) {
    return false;
  }

  if (status == LockAcquisitionStatus::MUST_WAIT) {
    WaitUntilGranted(params.policy.worker_id);
  }

  read_locks.emplace_with_hash(hash, CopyTuple(*key, state.arena), page_id);
  return true;
}

auto HierarchicalLockManager::TryLockKeyExclusive(const LockableTuple *key, const LockablePage &page,
                                                  const LockAcquisitionParams &params,
                                                  std::span<const u8> undo_payload) -> bool {
  const auto page_id = page.GetPageId();

  auto &state = GetWorkerLocalState();
  auto &read_locks = state.read_locks;
  auto &write_locks = state.write_locks;

  const auto hash = write_locks.hash(key);
  const auto write_lock_it = write_locks.find(key, hash);

  if (write_lock_it != write_locks.end()) {
    auto &write_lock = write_lock_it->second;
    write_lock.page_hint = page_id;

    // The page changed while the worker waited for the lock
    if (!write_lock.undo_payload.has_value()) {
      const auto undo_payload_copy = state.arena.Copy(undo_payload);
      page.ValidateOrRestart();
      write_lock.undo_payload = undo_payload_copy;
    }

    return true;
  }

  const auto read_lock_it = read_locks.find(key, hash);
  const bool holds_shared = (read_lock_it != read_locks.end());
  const bool holds_page_lock = state.held_page_locks.contains(page_id);

  const auto undo_payload_copy = state.arena.Copy(undo_payload);
  const auto worker_id = params.policy.worker_id;
  const auto txn_ts = params.policy.txn_ts;

  LockAcquisitionStatus status;
  std::vector<wid_t> workers_to_wake;
  {
    auto page_guard =
      TryLockPageWithRetries(page, {PageLockMode::INTENTION_EXCLUSIVE, worker_id, txn_ts, holds_page_lock});

    if (!page_guard.has_value()) {
      return false;
    }

    status = page_guard->lock_table.TryAcquire({key->key, key->key_len}, params, LockScope(holds_shared, false)).status;

    if (status == LockAcquisitionStatus::ABORT) {
      workers_to_wake = page_guard->UnlockPage({PageLockMode::INTENTION_EXCLUSIVE, worker_id, txn_ts});
    }
  }

  if (status == LockAcquisitionStatus::ABORT) {
    WakeWaiters(workers_to_wake);
    return false;
  }

  const auto *owned_key = holds_shared ? read_lock_it->first : CopyTuple(*key, state.arena);
  if (holds_shared) {
    read_locks.erase(read_lock_it);
  }

  auto &write_lock = write_locks.emplace_with_hash(hash, owned_key, HeldWriteLock{std::nullopt, page_id}).first->second;

  if (status == LockAcquisitionStatus::MUST_WAIT) {
    WaitUntilGranted(worker_id);
    page.ValidateOrRestart();
  }

  write_lock.undo_payload = undo_payload_copy;
  return true;
}

auto HierarchicalLockManager::TryLockPageWithRetries(const LockablePage &page, const PageLockAcquisitionParams &params)
  -> std::optional<PageLockState::Guard> {
  for (u32 attempt = 0; attempt < MAX_PAGE_LOCK_ATTEMPTS; attempt++) {
    {
      auto page_guard = page.TryLock();
      const auto status = page_guard.TryLockPage(params);

      if (status == LockAcquisitionStatus::ACQUIRED) {
        return page_guard;
      }

      if (status == LockAcquisitionStatus::ABORT) {
        return std::nullopt;
      }
    }

    WaitUntilGranted(params.worker_id);
  }

  return std::nullopt;
}

void HierarchicalLockManager::ReleaseAllLocks(timestamp_t txn_ts, wid_t worker_id, const UndoFn &undo_cb,
                                              const ReleaseLockFn &release_lock_cb) {
  auto &state = GetWorkerLocalState();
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

  auto *buffer = Transaction::active_txn.BufferPool();

  for (const auto page_id : state.held_page_locks) {
    auto *lock_state = buffer->BufferFramePage(page_id).lock_state.get();
    Ensure(lock_state != nullptr);

    std::vector<wid_t> workers_to_wake;
    {
      auto guard = lock_state->Lock();
      workers_to_wake = guard.UnlockPage({PageLockMode::SHARED, worker_id, txn_ts});
    }

    WakeWaiters(workers_to_wake);
  }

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

}  // namespace leanstore::transaction::svcc::inpage
