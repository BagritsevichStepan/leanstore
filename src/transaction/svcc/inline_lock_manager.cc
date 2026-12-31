#include "transaction/svcc/inline_lock_manager.h"
#include "common/exceptions.h"
#include "leanstore/kv_interface.h"
#include "leanstore/leanstore.h"
#include "storage/btree/tree.h"
#include "sync/page_guard/page_guard.h"

#include <cstring>

namespace leanstore::transaction::svcc {

namespace {

auto GetTree(const LockableTuple &tuple) -> storage::BTree & {
  return *static_cast<storage::BTree *>(catalog[tuple.tree_id]);
}

auto CopyTuple(const LockableTuple &tuple, inpage::detail::TxnArena &arena) -> LockableTuple * {
  auto *copy = reinterpret_cast<LockableTuple *>(
    arena.Allocate(sizeof(LockableTuple) + tuple.key_len, alignof(LockableTuple)));
  copy->tree_id = tuple.tree_id;
  copy->key_len = tuple.key_len;
  std::memcpy(copy->key, tuple.key, tuple.key_len);
  return copy;
}

}  // namespace

auto InlineLockManager::TryLockShared(leng_t tree_id, Leaf &leaf, leng_t pos, LockTarget target) -> bool {
  auto &held_locks = GetHeldLocks(tree_id, leaf, pos);
  auto *node = leaf.Ptr();

  if (pos == node->header.count) {
    return node->header.tail_range_lock.TryLockShared(held_locks.tail_range);
  }

  auto &tuple_header = node->GetTupleHeader(pos);

  if (target != LockTarget::KEY && !tuple_header.range_lock.TryLockShared(held_locks.range)) {
    return false;
  }

  return target == LockTarget::RANGE || tuple_header.key_lock.TryLockShared(held_locks.key);
}

auto InlineLockManager::TryLockExclusive(leng_t tree_id, Leaf &leaf, leng_t pos, LockTarget target) -> bool {
  auto &held_locks = GetHeldLocks(tree_id, leaf, pos);
  auto *node = leaf.Ptr();

  if (pos == node->header.count) {
    return node->header.tail_range_lock.TryLockExclusive(held_locks.tail_range);
  }

  auto &tuple_header = node->GetTupleHeader(pos);

  if (target != LockTarget::KEY && !tuple_header.range_lock.TryLockExclusive(held_locks.range)) {
    return false;
  }

  if (target == LockTarget::RANGE) {
    return true;
  }

  if (!tuple_header.key_lock.TryLockExclusive(held_locks.key)) {
    return false;
  }

  if (!held_locks.has_undo) {
    held_locks.undo_payload = GetWorkerLocalState().arena.Copy(node->GetPayload(pos));
    held_locks.has_undo = true;
  }

  return true;
}

void InlineLockManager::LockInserted(leng_t tree_id, Leaf &leaf, leng_t pos) {
  auto &held_locks = GetHeldLocks(tree_id, leaf, pos);
  auto &tuple_header = leaf->GetTupleHeader(pos);

  tuple_header.key_lock.TryLockExclusive(held_locks.key);
  tuple_header.range_lock.TryLockExclusive(held_locks.range);

  held_locks.has_undo = true;
  held_locks.is_inserted = true;
}

void InlineLockManager::UndoWrites() {
  for (auto &[key, held_locks] : GetWorkerLocalState().held_keys) {
    if (!held_locks.has_undo) {
      continue;
    }

    auto &tree = GetTree(*key);
    const std::span<u8> key_bytes{key->key, key->key_len};

    if (held_locks.is_inserted) {
      tree.EraseRecord(key_bytes);
      held_locks.ForgetRecord();
    } else {
      [[maybe_unused]] const auto result = tree.Upsert(key_bytes, held_locks.undo_payload);
      Ensure(result == OpResult::OK);
    }
  }
}

void InlineLockManager::ReleaseAllLocks() {
  auto &state = GetWorkerLocalState();

  for (auto &[key, held_locks] : state.held_keys) {
    if (!held_locks.IsEmpty()) {
      GetTree(*key).ReleaseLocks({key->key, key->key_len}, held_locks);
    }
  }

  if (state.held_keys.capacity() > MAX_IDLE_CAPACITY) {
    HeldKeys().swap(state.held_keys);
  } else {
    state.held_keys.clear();
  }

  state.arena.Reset();
}

auto InlineLockManager::EmptyLocalSet() -> bool {
  return GetWorkerLocalState().held_keys.empty();
}

auto InlineLockManager::GetWorkerLocalState() -> WorkerLocalState & {
  return local_states_[LeanStore::worker_thread_id];
}

auto InlineLockManager::GetHeldLocks(leng_t tree_id, Leaf &leaf, leng_t pos) -> HeldLocks & {
  auto *node = leaf.Ptr();
  const u32 key_len = node->GetFullKeyOrUpperFenceLength(pos);

  LOCKABLE_TUPLE_STACK_RESERVE(key, key_len, tree_id);
  node->GetFullKeyOrUpperFence(pos, key_len, key->key);

  auto &state = GetWorkerLocalState();
  auto held_key_it = state.held_keys.lazy_emplace(key, [&](const auto &constructor) {
    constructor(CopyTuple(*key, state.arena), HeldLocks());
  });

  held_key_it->second.page_hint = leaf.PageID();
  held_key_it->second.slot_hint = pos;
  return held_key_it->second;
}

}  // namespace leanstore::transaction::svcc
