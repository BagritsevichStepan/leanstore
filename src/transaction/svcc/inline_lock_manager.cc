#include "transaction/svcc/inline_lock_manager.h"
#include "buffer/buffer_manager.h"
#include "common/exceptions.h"
#include "leanstore/kv_interface.h"
#include "leanstore/leanstore.h"
#include "storage/btree/tree.h"
#include "sync/page_guard/page_guard.h"

#include <cstring>

namespace leanstore::transaction::svcc {

namespace {

constexpr size_t MAX_IDLE_CAPACITY = 3000;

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

template <class Held>
void ClearHeld(Held &held) {
  if (held.capacity() > MAX_IDLE_CAPACITY) {
    Held().swap(held);
  } else {
    held.clear();
  }
}

}  // namespace

InlineLockManager::InlineLockManager(buffer::BufferManager *buffer) : buffer_(buffer) {}

auto InlineLockManager::GetHeldLock(leng_t tree_id, std::span<const u8> key) -> HeldLock & {
  LOCKABLE_TUPLE_STACK(tuple, key, tree_id);

  auto &state = GetWorkerLocalState();
  auto held_key_it = state.held_keys.lazy_emplace(tuple, [&](const auto &constructor) {
    constructor(CopyTuple(*tuple, state.arena), HeldLock());
  });
  return held_key_it->second;
}

auto InlineLockManager::TryLockShared(HeldLock &held_lock, Leaf &leaf, leng_t pos) -> bool {
  held_lock.page_hint = leaf.PageID();
  held_lock.slot_hint = pos;
  return leaf->GetTupleHeader(pos).key_lock.TryLockShared(held_lock.mode);
}

void InlineLockManager::SaveUndoPayload(HeldLock &held_lock, std::span<const u8> payload) {
  held_lock.undo_payload = GetWorkerLocalState().arena.Copy(payload);
}

auto InlineLockManager::TryLockExclusive(HeldLock &held_lock, Leaf &leaf, leng_t pos) -> bool {
  held_lock.page_hint = leaf.PageID();
  held_lock.slot_hint = pos;

  if (held_lock.has_undo) {
    return true;
  }

  /* The key is locked first: a scan that locks the leaf after the check below sees the lock of the key */
  auto &key_lock = leaf->GetTupleHeader(pos).key_lock;
  const auto previous_mode = held_lock.mode;
  if (!key_lock.TryLockExclusive(held_lock.mode)) {
    return false;
  }

  if (IsLeafLockedByOther(leaf.PageID())) {
    key_lock.Downgrade(held_lock.mode, previous_mode);
    return false;
  }

  held_lock.has_undo = true;
  return true;
}

auto InlineLockManager::IsLockedByOther(leng_t tree_id, std::span<const u8> key) -> bool {
  LOCKABLE_TUPLE_STACK(tuple, key, tree_id);

  const auto &held_keys = GetWorkerLocalState().held_keys;
  const auto held_key_it = held_keys.find(tuple);
  return held_key_it == held_keys.end() || held_key_it->second.mode != InlineLock::Mode::EXCLUSIVE;
}

void InlineLockManager::LockAbsentKey(leng_t tree_id, std::span<const u8> key) {
  const u32 index = GetAbsentKeyIndex(tree_id, key);
  if (GetWorkerLocalState().held_absent_keys.insert(index).second) {
    absent_key_readers_[index].fetch_add(1);
  }
}

auto InlineLockManager::CanInsert(pageid_t leaf_id, u32 absent_key_index) -> bool {
  if (IsLeafLockedByOther(leaf_id)) {
    return false;
  }

  const u8 readers = absent_key_readers_[absent_key_index].load();
  return readers == 0 || (readers == 1 && GetWorkerLocalState().held_absent_keys.contains(absent_key_index));
}

void InlineLockManager::LockInserted(HeldLock &held_lock, Leaf &leaf, leng_t pos) {
  held_lock.page_hint = leaf.PageID();
  held_lock.slot_hint = pos;
  leaf->GetTupleHeader(pos).key_lock.TryLockExclusive(held_lock.mode);
  held_lock.has_undo = true;
  held_lock.is_inserted = true;
}

void InlineLockManager::LockLeaf(pageid_t leaf_id) {
  if (GetWorkerLocalState().held_leaves.insert(leaf_id).second) {
    buffer_->BufferFramePage(leaf_id).leaf_readers.fetch_add(1);
  }
}

auto InlineLockManager::IsLeafLockedByOther(pageid_t leaf_id) -> bool {
  const u8 readers = buffer_->BufferFramePage(leaf_id).leaf_readers.load();
  return readers > 1 || (readers == 1 && !GetWorkerLocalState().held_leaves.contains(leaf_id));
}

void InlineLockManager::CopyLeafLock(pageid_t from_leaf_id, pageid_t to_leaf_id) {
  if (GetWorkerLocalState().held_leaves.contains(from_leaf_id)) {
    LockLeaf(to_leaf_id);
  }
}

void InlineLockManager::UndoWrites() {
  /* An undo may wait for the scans of a leaf: it must not hold any leaf itself */
  ReleaseLeavesAndAbsentKeys();

  for (auto &[key, held_lock] : GetWorkerLocalState().held_keys) {
    if (held_lock.mode == InlineLock::Mode::NONE) {
      continue;
    }

    auto &tree = GetTree(*key);
    const std::span<u8> key_bytes{key->key, key->key_len};

    if (held_lock.is_inserted) {
      tree.EraseRecord(key_bytes);
      held_lock.mode = InlineLock::Mode::NONE;
    } else if (held_lock.has_undo) {
      tree.RestoreRecord(key_bytes, held_lock);
    } else {
      tree.ReleaseLock(key_bytes, held_lock);
    }
  }
}

void InlineLockManager::ReleaseAllLocks() {
  ReleaseLeavesAndAbsentKeys();

  auto &state = GetWorkerLocalState();
  for (auto &[key, held_lock] : state.held_keys) {
    if (held_lock.mode != InlineLock::Mode::NONE) {
      GetTree(*key).ReleaseLock({key->key, key->key_len}, held_lock);
    }
  }

  ClearHeld(state.held_keys);
  state.arena.Reset();
}

auto InlineLockManager::EmptyLocalSet() -> bool {
  const auto &state = GetWorkerLocalState();
  return state.held_keys.empty() && state.held_leaves.empty() && state.held_absent_keys.empty();
}

auto InlineLockManager::GetWorkerLocalState() -> WorkerLocalState & {
  return local_states_[LeanStore::worker_thread_id];
}

void InlineLockManager::ReleaseLeavesAndAbsentKeys() {
  auto &state = GetWorkerLocalState();

  for (const pageid_t leaf_id : state.held_leaves) {
    buffer_->BufferFramePage(leaf_id).leaf_readers.fetch_sub(1);
  }

  for (const u32 index : state.held_absent_keys) {
    absent_key_readers_[index].fetch_sub(1);
  }

  ClearHeld(state.held_leaves);
  ClearHeld(state.held_absent_keys);
}

}  // namespace leanstore::transaction::svcc
