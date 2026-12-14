#include "transaction/svcc/inpage/manager/hierarchical_lock_manager.h"
#include "buffer/buffer_manager.h"
#include "transaction/transaction.h"

#include <type_traits>

namespace leanstore::transaction::svcc::inpage {

namespace {

auto CoversWantedPageLock(PageLockMode held_page_lock, PageLockMode wanted_page_lock) -> bool {
  return held_page_lock == PageLockMode::EXCLUSIVE || held_page_lock == wanted_page_lock;
}

auto BuildPageLockParams(PageLockMode wanted_page_lock, PageLockMode held_page_lock,
                        LockPolicyParams policy) -> PageLockParams {
  return {wanted_page_lock, policy.worker_id, policy.txn_ts, 0, 0,
          held_page_lock == PageLockMode::SHARED, held_page_lock == PageLockMode::EXCLUSIVE};
}

auto CoversEveryRead(PageLockMode page_mode) -> bool {
  return page_mode == PageLockMode::SHARED || page_mode == PageLockMode::EXCLUSIVE;
}

}  // namespace

auto HierarchicalLockManager::TryLock(const LockableTuple *key, pageid_t page_id, LockAcquisitionParams params,
                                      std::span<u8> undo_payload, PageLockState::Guard &page_guard)
  -> LockAcquisitionStatus {
  Ensure(params.scope.Count() == 1);

  const auto held_page_lock_it = held_page_locks.find(page_id);
  const auto held_page_lock =
    (held_page_lock_it != held_page_locks.end()) ? held_page_lock_it->second : PageLockMode::NONE;

  if (params.scope.CoversRange()) {
    return TryLockPage(key->tree_id, page_id, held_page_lock, params, page_guard);
  }

  const auto hash = read_locks.hash(key);
  auto write_lock_it = write_locks.find(key, hash);

  if (write_lock_it != write_locks.end()) {
    write_lock_it->second.page_hint = page_id;
    return LockAcquisitionStatus::ACQUIRED;
  }

  const bool exclusive = params.policy.exclusive;
  auto read_lock_it = read_locks.find(key, hash);

  if (!exclusive && read_lock_it != read_locks.end()) {
    read_lock_it->second = page_id;
    return LockAcquisitionStatus::ACQUIRED;
  }

  if (!exclusive && CoversEveryRead(held_page_lock)) {
    return LockAcquisitionStatus::ACQUIRED;
  }

  return TryLockKey(key, page_id, hash, held_page_lock, read_lock_it, params, undo_payload, page_guard);
}

auto HierarchicalLockManager::TryLockPage(leng_t tree_id, pageid_t page_id, PageLockMode held_page_lock,
                                          LockAcquisitionParams params, PageLockState::Guard &page_guard)
  -> LockAcquisitionStatus {
  const auto wanted_page_lock = params.policy.exclusive ? PageLockMode::EXCLUSIVE : PageLockMode::SHARED;

  if (CoversWantedPageLock(held_page_lock, wanted_page_lock)) {
    return LockAcquisitionStatus::ACQUIRED;
  }

  const auto page_params =
    MakeCoarsePageLockParams(tree_id, wanted_page_lock, held_page_lock, params.policy, page_guard);
  const auto status = page_guard.TryLockPage(page_params).first;

  if (status == LockAcquisitionStatus::ACQUIRED) {
    held_page_locks[page_id] = wanted_page_lock;
  }

  return status;
}

auto HierarchicalLockManager::TryLockKey(const LockableTuple *key, pageid_t page_id, size_t hash,
                                         PageLockMode held_page_lock, ReadLocks::iterator read_lock_it,
                                         LockAcquisitionParams params, std::span<u8> undo_payload,
                                         PageLockState::Guard &page_guard) -> LockAcquisitionStatus {
  const auto wanted_page_lock =
    params.policy.exclusive ? PageLockMode::INTENTION_EXCLUSIVE : PageLockMode::INTENTION_SHARED;

  const auto page_params = BuildPageLockParams(wanted_page_lock, held_page_lock, params.policy);

  const bool holds_shared = (read_lock_it != read_locks.end());
  PageLockTable *lock_table = nullptr;

  if (holds_pending_page_lock) {
    lock_table = page_guard.GetLockTableIfExists();
  } else {
    const auto [page_status, page_lock_table] = page_guard.TryLockPage(page_params, holds_shared);

    if (page_status != LockAcquisitionStatus::ACQUIRED) {
      if (page_status == LockAcquisitionStatus::MUST_WAIT) {
        holds_pending_page_lock = true;
      }
      return page_status;
    }

    lock_table = page_lock_table;
  }

  Ensure(lock_table != nullptr);

  const auto result = lock_table->TryAcquire({key->key, key->key_len}, params, LockScope(holds_shared, false));

  if (result.status == LockAcquisitionStatus::MUST_WAIT) {
    holds_pending_page_lock = true;
    return result.status;
  }

  holds_pending_page_lock = false;

  if (result.status != LockAcquisitionStatus::ACQUIRED) {
    WakeWaiters(page_guard.UnlockPage(wanted_page_lock, params.policy.txn_ts, holds_shared));
    return result.status;
  }

  AddGrantedLock(read_lock_it, key, hash, page_id, params.policy.exclusive, undo_payload);
  return LockAcquisitionStatus::ACQUIRED;
}

void HierarchicalLockManager::ReleaseAllLocks(timestamp_t txn_ts, [[maybe_unused]] wid_t worker_id,
                                              const UndoFn &undo_cb,
                                              const ReleaseLockFn &release_lock_cb) {
  for (const auto &[key, write_lock] : write_locks) {
    undo_cb(key, write_lock.undo_payload);
  }

  for (const auto &[key, page_hint] : read_locks) {
    WakeWaiters(release_lock_cb(txn_ts, key, page_hint, false, LockScope(true, false)));
  }

  for (const auto &[key, write_lock] : write_locks) {
    WakeWaiters(release_lock_cb(txn_ts, key, write_lock.page_hint, true, LockScope(true, false)));
  }

  ReleaseAllPageLocks(txn_ts);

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

  held_page_locks.clear();
  holds_pending_page_lock = false;
  arena.Reset();
}

void HierarchicalLockManager::ReleaseAllPageLocks(timestamp_t txn_ts) {
  auto *buffer = Transaction::active_txn.BufferPool();

  for (const auto &[page_id, page_mode] : held_page_locks) {
    auto *lock_state = buffer->BufferFramePage(page_id).lock_state.get();
    Ensure(lock_state != nullptr);

    std::vector<wid_t> workers_to_wake;
    {
      auto guard = lock_state->Lock();
      workers_to_wake = guard.UnlockPage(page_mode, txn_ts);
    }
    WakeWaiters(workers_to_wake);
  }
}

auto HierarchicalLockManager::MakeCoarsePageLockParams(leng_t tree_id, PageLockMode wanted_page_lock,
                                                       PageLockMode held_page_lock, LockPolicyParams policy,
                                                       PageLockState::Guard &page_guard) -> PageLockParams {
  auto params = BuildPageLockParams(wanted_page_lock, held_page_lock, policy);

  auto *lock_table = page_guard.GetLockTableIfExists();
  if (lock_table == nullptr) {
    return params;
  }

  auto count_own_key_locks_cb = [&](const auto &locks) {
    u16 count = 0;

    for (const auto &[held_key, held_lock] : locks) {
      if (held_key->tree_id == tree_id && lock_table->Contains({held_key->key, held_key->key_len})) {
        count++;
      }
    }

    return count;
  };

  params.own_intention_shared = count_own_key_locks_cb(read_locks);
  params.own_intention_exclusive = count_own_key_locks_cb(write_locks);

  return params;
}

void HierarchicalLockManager::AddGrantedLock(ReadLocks::iterator read_lock_it, const LockableTuple *key,
                                             size_t hash, pageid_t page_id, bool exclusive,
                                             std::span<u8> undo_payload) {
  if (!exclusive) {
    Ensure(read_lock_it == read_locks.end());
    read_locks.emplace_with_hash(hash, CopyTuple(*key), page_id);
    return;
  }

  const bool holds_shared = (read_lock_it != read_locks.end());
  const auto *owned_key = holds_shared ? read_lock_it->first : CopyTuple(*key);

  if (holds_shared) {
    read_locks.erase(read_lock_it);
  }

  write_locks.emplace_with_hash(hash, owned_key, HeldWriteLock{arena.Copy(undo_payload), page_id});
}

}  // namespace leanstore::transaction::svcc::inpage
