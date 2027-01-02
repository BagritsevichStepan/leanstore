#include "storage/btree/tree.h"
#include "common/constants.h"
#include "common/exceptions.h"
#include "common/utils.h"
#include "leanstore/env.h"
#include "storage/blob/blob_manager.h"

#include <algorithm>
#include <cstring>
#include <memory>
#include <tuple>
#include <vector>

using leanstore::sync::DeferLog;
using leanstore::sync::ExclusiveGuard;
using leanstore::sync::OptimisticGuard;
using leanstore::sync::SharedGuard;
using leanstore::transaction::svcc::HeldLock;
using leanstore::transaction::svcc::InlineLock;

namespace leanstore::storage {

BTree::BTree(buffer::BufferManager *buffer_pool, u32 tree_slot) : buffer_(buffer_pool), metadata_slotid_(tree_slot) {
  if (FLAGS_wal_enable_recovery) {
    return;
  }

  ExclusiveGuard<MetadataPage> meta_page(buffer_, METADATA_PAGE_ID);
  ExclusiveGuard<BTreeNode> root_page(buffer_, buffer_->AllocPage());
  new (root_page.Ptr()) storage::BTreeNode(true);
  meta_page->roots[metadata_slotid_] = root_page.PageID();
  // -------------------------------------------------------------------------------------
  if (FLAGS_wal_enable) {
    GenerateWALNewRoot(meta_page, metadata_slotid_, root_page.PageID());
    GenerateWALFreshPage(root_page, true);
  }
}

void BTree::SetComparisonOperator(ComparisonLambda cmp_op) { cmp_lambda_ = cmp_op; }

auto BTree::IterateAllNodes(OptimisticGuard<BTreeNode> &node, const std::function<u64(BTreeNode &)> &inner_fn,
                            const std::function<u64(BTreeNode &)> &leaf_fn) -> u64 {
  if (!node->IsInner()) { return leaf_fn(*(node.Ptr())); }

  u64 res = inner_fn(*(node.Ptr()));
  for (auto idx = 0; idx < node->header.count; idx++) {
    auto child_pid = node->GetChild(idx);
    OptimisticGuard<BTreeNode> child(buffer_, child_pid);
    res += IterateAllNodes(child, inner_fn, leaf_fn);
  }
  OptimisticGuard<BTreeNode> child(buffer_, node->header.right_most_child);
  res += IterateAllNodes(child, inner_fn, leaf_fn);
  return res;
}

auto BTree::IterateUntils(OptimisticGuard<BTreeNode> &node, const std::function<bool(BTreeNode &)> &inner_fn,
                          const std::function<bool(BTreeNode &)> &leaf_fn) -> bool {
  if (!node->IsInner()) { return leaf_fn(*(node.Ptr())); }

  auto res = inner_fn(*(node.Ptr()));
  if (!res) {
    for (auto idx = 0; idx < node->header.count; idx++) {
      OptimisticGuard<BTreeNode> child(buffer_, node->GetChild(idx));
      res |= IterateAllNodes(child, inner_fn, leaf_fn);
      if (res) { break; }
    }
    if (!res) {
      OptimisticGuard<BTreeNode> child(buffer_, node->header.right_most_child);
      res |= IterateAllNodes(child, inner_fn, leaf_fn);
    }
  }

  return res;
}

// -------------------------------------------------------------------------------------
auto BTree::FindLeafOptimisticWithParent(std::span<u8> key)
  -> std::pair<sync::OptimisticGuard<BTreeNode>, sync::OptimisticGuard<BTreeNode>> {
  OptimisticGuard<BTreeNode> parent(buffer_, METADATA_PAGE_ID);
  OptimisticGuard<BTreeNode> node(buffer_, reinterpret_cast<MetadataPage *>(parent.Ptr())->GetRoot(metadata_slotid_),
                                  parent);

  while (node->IsInner()) {
    parent = std::move(node);
    node   = OptimisticGuard<BTreeNode>(buffer_, parent->FindChild(key, cmp_lambda_), parent);
  }

  parent.ValidateOrRestart(false);
  return {std::move(parent), std::move(node)};
}

auto BTree::FindLeafOptimistic(std::span<u8> key) -> OptimisticGuard<BTreeNode> {
  OptimisticGuard<MetadataPage> meta(buffer_, METADATA_PAGE_ID);
  auto root_pid = meta->GetRoot(metadata_slotid_);
  OptimisticGuard<BTreeNode> node(buffer_, root_pid, meta);

  while (node->IsInner()) {
    auto next_pid = node->FindChild(key, cmp_lambda_);
    node          = OptimisticGuard<BTreeNode>(buffer_, next_pid, node);
  }
  return node;
}

auto BTree::NeedsLocks() const -> bool {
  return TM::active_txn.iso_level > transaction::IsolationLevel::READ_UNCOMMITTED;
}

/* An absent key is only locked once the caller has validated the leaf, which the destructor of its guard does */
auto BTree::TryLockRead(OptimisticGuard<BTreeNode> &node, std::span<u8> key, leng_t pos, bool found,
                        HeldLock *held_lock) -> bool {
  if (held_lock == nullptr) {
    return true;
  }

  if (!found) {
    TM::active_txn.InlineLockManager()->LockAbsentKey(metadata_slotid_, key);
    return true;
  }

  if (held_lock->mode != InlineLock::Mode::NONE) {
    return true;
  }

  if (node->GetTupleHeader(pos).key_lock.HasConflict(held_lock->mode, false)) {
    return false;
  }

  SharedGuard<BTreeNode> node_latched(node);
  const bool is_locked = TM::active_txn.InlineLockManager()->TryLockShared(*held_lock, node_latched, pos);
  buffer_->MarkModified(node_latched.PageID());

  return is_locked;
}

auto BTree::GetHeldLock(std::span<u8> key) -> HeldLock * {
  return NeedsLocks() ? &TM::active_txn.InlineLockManager()->GetHeldLock(metadata_slotid_, key) : nullptr;
}

auto BTree::TryLockExclusive(ExclusiveGuard<BTreeNode> &node, leng_t pos, HeldLock *held_lock) -> bool {
  return held_lock == nullptr || TM::active_txn.InlineLockManager()->TryLockExclusive(*held_lock, node, pos);
}

auto BTree::TryLockExclusiveEarly(OptimisticGuard<BTreeNode> &node, leng_t pos, HeldLock *held_lock) -> bool {
  if (held_lock == nullptr || held_lock->mode == InlineLock::Mode::EXCLUSIVE) {
    return true;
  }

  if (node->GetTupleHeader(pos).key_lock.HasConflict(held_lock->mode, true)) {
    return false;
  }

  /* The latches below are only taken if the version of the page is still the same: then this copy is correct */
  const auto payload = node->GetPayload(pos);
  if (payload.size() > BTreeNode::MAX_RECORD_SIZE) {
    node.ValidateOrRestart(false);
    UnreachableCode();
  }
  TM::active_txn.InlineLockManager()->SaveUndoPayload(*held_lock, payload);

  const u64 page_state = buffer_->GetPageState(node.PageID()).StateAndVersion().load();
  const u64 readers = sync::PageState::LockState(page_state);
  const bool has_readers = readers > sync::PageState::UNLOCKED && readers <= sync::PageState::MAX_SHARED;
  if (!has_readers) {
    return true;
  }

  SharedGuard<BTreeNode> node_latched(node);
  const bool is_locked = TM::active_txn.InlineLockManager()->TryLockExclusive(*held_lock, node_latched, pos);
  buffer_->MarkModified(node_latched.PageID());

  return is_locked;
}

auto BTree::IsLockedByOther(OptimisticGuard<BTreeNode> &node, std::span<u8> key, leng_t pos) -> bool {
  if (!NeedsLocks() || !node->GetTupleHeader(pos).key_lock.IsExclusive()) {
    return false;
  }

  node.ValidateOrRestart(false);
  return TM::active_txn.InlineLockManager()->IsLockedByOther(metadata_slotid_, key);
}

void BTree::LockLeaf(pageid_t leaf_id) {
  if (NeedsLocks()) {
    TM::active_txn.InlineLockManager()->LockLeaf(leaf_id);
  }
}

auto BTree::IsLeafLockedByOther(pageid_t leaf_id) -> bool {
  return NeedsLocks() && TM::active_txn.InlineLockManager()->IsLeafLockedByOther(leaf_id);
}

void BTree::RestoreRecord(std::span<u8> key, HeldLock &held_lock) {
  const auto payload = held_lock.undo_payload;

  while (true) {
    try {
      auto [parent, node] = FindLeafOptimisticWithParent(key);

      bool found;
      const leng_t pos = node->LowerBound(key, found, cmp_lambda_);
      if (!found) {
        node.ValidateOrRestart(false);
        UnreachableCode();
      }

      const size_t current_size = node->GetPayload(pos).size();
      if (payload.size() > current_size && !node->HasSpaceForKV(key.size(), payload.size() - current_size)) {
        while (IsLeafLockedByOther(node.PageID())) {
          AsmYield();
        }

        ExclusiveGuard<BTreeNode> parent_locked(std::move(parent));
        ExclusiveGuard<BTreeNode> node_locked(std::move(node));
        if (!IsLeafLockedByOther(node_locked.PageID())) {
          TrySplit(std::move(parent_locked), std::move(node_locked));
        }
        continue;
      }

      ExclusiveGuard<BTreeNode> node_locked(std::move(node));
      parent.ValidateOrRestart();

      if (payload.size() == current_size) {
        std::memcpy(node_locked->GetPayload(pos).data(), payload.data(), payload.size());
        if (FLAGS_wal_enable) { GenerateWAL<ExclusiveGuard<BTreeNode>, WALAfterImage>(node_locked, key, payload); }
      } else {
        if (FLAGS_wal_enable) {
          auto &entry   = node_locked.PrepareWalEntry<WALRemove>(0);
          entry.slot_id = pos;
          node_locked.SubmitActiveWalEntry();
        }
        node_locked->RemoveSlot(pos);
        node_locked->InsertKeyValue(key, payload, cmp_lambda_);
        if (FLAGS_wal_enable) { GenerateWAL<ExclusiveGuard<BTreeNode>, WALInsert>(node_locked, key, payload); }
      }

      auto &tuple_header = node_locked->GetTupleHeader(pos);
      tuple_header.is_deleted = false;
      tuple_header.key_lock.Unlock(held_lock.mode);
      return;
    } catch (const sync::RestartException &) {}
  }
}

void BTree::ReleaseLock(std::span<u8> key, HeldLock &held_lock) {
  {
    SharedGuard<BTreeNode> leaf(buffer_, held_lock.page_hint);
    if (leaf->IsKeyEqual(held_lock.slot_hint, key)) {
      ReleaseLockInLeaf(leaf, key, held_lock.slot_hint, held_lock);
      return;
    }
  }

  bool use_page_hint = true;
  while (held_lock.mode != InlineLock::Mode::NONE) {
    try {
      auto leaf = use_page_hint ? OptimisticGuard<BTreeNode>(buffer_, held_lock.page_hint) : FindLeafOptimistic(key);

      bool found;
      const leng_t pos = leaf->LowerBound(key, found, cmp_lambda_);
      if (!found) {
        use_page_hint = false;
        continue;
      }

      /* Validated while latched: afterwards the destructor of the optimistic guard could throw */
      SharedGuard<BTreeNode> leaf_latched(leaf);
      leaf.ValidateOrRestart();
      ReleaseLockInLeaf(leaf_latched, key, pos, held_lock);
    } catch (const sync::RestartException &) {}
  }
}

void BTree::ReleaseLockInLeaf(SharedGuard<BTreeNode> &leaf, std::span<u8> key, leng_t pos, HeldLock &held_lock) {
  auto &tuple_header = leaf->GetTupleHeader(pos);
  if (!tuple_header.is_deleted) {
    tuple_header.key_lock.Unlock(held_lock.mode);
    buffer_->MarkModified(leaf.PageID());
    return;
  }

  leaf.Unlock();
  EraseRecord(key);
  held_lock.mode = InlineLock::Mode::NONE;
}

void BTree::TrySplit(ExclusiveGuard<BTreeNode> &&parent, ExclusiveGuard<BTreeNode> &&node) {
  // create new root if necessary
  if (parent.PageID() == METADATA_PAGE_ID) {
    auto meta_p = reinterpret_cast<MetadataPage *>(parent.Ptr());
    // Root node is full, alloc a new root
    ExclusiveGuard<BTreeNode> new_root(buffer_, buffer_->AllocPage());
    new (new_root.Ptr()) storage::BTreeNode(false);
    new_root->header.right_most_child = node.PageID();
    if (FLAGS_wal_enable) {
      GenerateWALNewRoot(parent, metadata_slotid_, new_root.PageID());
      GenerateWALFreshPage(new_root, false, node.PageID());
    }
    // Update root pid
    meta_p->roots[metadata_slotid_] = new_root.PageID();
    parent                          = std::move(new_root);
  }

  const bool node_is_inner = node->IsInner();

  // split & retrieve new separator
  assert(parent->IsInner());
  auto sep_info = node->FindSeparator(cmp_lambda_);

  u8 sep_key[sep_info.len];
  node->GetSeparatorKey(sep_key, sep_info);

  if (parent->HasSpaceForKV(sep_info.len, sizeof(pageid_t))) {
    // alloc a new child page
    ExclusiveGuard<BTreeNode> new_child(buffer_, buffer_->AllocPage());
    new (new_child.Ptr()) storage::BTreeNode(!node_is_inner);

    // now split the node
    node->SplitNode(parent.Ptr(), new_child.Ptr(), node.PageID(), new_child.PageID(), sep_info.slot,
                    {sep_key, sep_info.len}, cmp_lambda_);
    assert(node->IsInner() == new_child->IsInner());
    if (!node_is_inner && NeedsLocks()) {
      TM::active_txn.InlineLockManager()->CopyLeafLock(node.PageID(), new_child.PageID());
    }
    // -------------------------------------------------------------------------------------
    if (FLAGS_wal_enable) {
      // WAL new node
      GenerateWALNewPage(new_child);
      // WAL separator to parent
      {
        auto &entry      = parent.PrepareWalEntry<WALInsertSep>(sep_info.len);
        entry.left_pid   = node.PageID();
        entry.right_pid  = new_child.PageID();
        entry.sep_length = sep_info.len;
        std::memcpy(entry.sep_key, sep_key, sep_info.len);
        parent.SubmitActiveWalEntry();
      }
      // WAL logical split
      {
        auto &entry = node.PrepareWalEntry<WALLogicalSplit>(0);
        entry.sep   = sep_info;
        if (!node_is_inner) { entry.next_leaf_node = node->header.next_leaf_node; }
        node.SubmitActiveWalEntry();
      }
    }
    return;
  }

  // must split parent to make space for separator, restart from root to do this
  node.Unlock();
  EnsureSpaceForSplit(parent.UnlockAndGetPtr(), {sep_key, sep_info.len});
}

void BTree::EnsureSpaceForSplit(BTreeNode *to_split, std::span<u8> key) {
  assert(to_split->IsInner());
  while (true) {
    try {
      OptimisticGuard<BTreeNode> parent(buffer_, METADATA_PAGE_ID);
      OptimisticGuard<BTreeNode> node(
        buffer_, reinterpret_cast<MetadataPage *>(parent.Ptr())->GetRoot(metadata_slotid_), parent);

      while (node->IsInner() && (node.Ptr() != to_split)) {
        parent = std::move(node);
        node   = OptimisticGuard<BTreeNode>(buffer_, parent->FindChild(key, cmp_lambda_), parent);
      }

      if (node.Ptr() == to_split) {
        if (node->HasSpaceForKV(key.size(), sizeof(pageid_t))) {
          // someone else did split concurrently
          return;
        }

        ExclusiveGuard<BTreeNode> parent_locked(std::move(parent));
        ExclusiveGuard<BTreeNode> node_locked(std::move(node));
        TrySplit(std::move(parent_locked), std::move(node_locked));
      }

      // complete, get out of the optimistic loop
      return;
    } catch (const sync::RestartException &) {}
  }
}

/** Try merging `left` into `right` node */
void BTree::TryMerge(ExclusiveGuard<BTreeNode> &&parent, ExclusiveGuard<BTreeNode> &&left,
                     ExclusiveGuard<BTreeNode> &&right, leng_t left_pos) {
  if (buffer_->BufferFramePage(left.PageID()).leaf_readers != 0 ||
      buffer_->BufferFramePage(right.PageID()).leaf_readers != 0) {
    return;
  }

  if (left->MergeNodes(left_pos, parent.Ptr(), right.Ptr(), cmp_lambda_)) {
    left->header.count = 0;
    // TODO(XXX): Free page left.PageID()
    if (FLAGS_wal_enable) {
      // WAL parent remove slot
      {
        auto &entry   = parent.PrepareWalEntry<WALRemove>(0);
        entry.slot_id = left_pos;
        parent.SubmitActiveWalEntry();
      }
      // WAL new page -- it is simpler to implement, but probably slightly inefficient
      GenerateWALNewPage(right);
    }
    if (parent->FreeSpaceAfterCompaction() >= BTreeNodeHeader::SIZE_UNDER_FULL) {
      auto upper_fence = parent->GetUpperFence();
      Ensure(upper_fence.size() <= BTreeNode::MAX_RECORD_SIZE);
      u8 rep_key[BTreeNode::MAX_RECORD_SIZE];
      std::memcpy(rep_key, upper_fence.data(), upper_fence.size());

      left.Unlock();
      right.Unlock();
      // Parent node is underfull, try merge this inner node
      EnsureUnderfullInnersForMerge(parent.UnlockAndGetPtr(), {rep_key, upper_fence.size()});
    }
  }
}

void BTree::EnsureUnderfullInnersForMerge(BTreeNode *to_merge, std::span<u8> rep_key) {
  assert(to_merge->IsInner());

  while (true) {
    try {
      // TODO(XXX): Implement tree-level compression
      //  i.e. parent of parent is page 0 (i.e. metadata page) and we can compress the inner nodes
      OptimisticGuard<BTreeNode> parent(buffer_, METADATA_PAGE_ID);
      OptimisticGuard<BTreeNode> node(
        buffer_, reinterpret_cast<MetadataPage *>(parent.Ptr())->GetRoot(metadata_slotid_), parent);

      leng_t node_pos = 0;
      while (node->IsInner() && (node.Ptr() != to_merge)) {
        parent = std::move(node);
        node   = OptimisticGuard<BTreeNode>(buffer_, parent->FindChild(rep_key, node_pos, cmp_lambda_), parent);
      }

      if (parent.PageID() != METADATA_PAGE_ID &&  // Root node can't be merged
          node.Ptr() == to_merge &&               // Found the correct node to be merged
          node_pos < parent->header.count &&      // Current node is not the right most child
          parent->header.count >= 1 &&            // Parent has more than one children
          (node->FreeSpaceAfterCompaction() >= BTreeNodeHeader::SIZE_UNDER_FULL)  // Current node is underfull
      ) {
        // underfull
        auto right_pid =
          (node_pos < parent->header.count - 1) ? parent->GetChild(node_pos + 1) : parent->header.right_most_child;
        OptimisticGuard<BTreeNode> right(buffer_, right_pid, parent);
        if (right->FreeSpaceAfterCompaction() >= (PAGE_SIZE - BTreeNodeHeader::SIZE_UNDER_FULL)) {
          ExclusiveGuard<BTreeNode> parent_locked(std::move(parent));
          ExclusiveGuard<BTreeNode> node_locked(std::move(node));
          ExclusiveGuard<BTreeNode> right_locked(std::move(right));
          TryMerge(std::move(parent_locked), std::move(node_locked), std::move(right_locked), node_pos);
        }
      }
      // complete, get out of the optimistic loop
      return;
    } catch (const sync::RestartException &) {}
  }
}

auto BTree::InsertIntoLeaf(OptimisticGuard<BTreeNode> &parent, OptimisticGuard<BTreeNode> &node, std::span<u8> key,
                           std::span<const u8> payload, HeldLock *held_lock, u32 absent_key_index) -> OpResult {
  if (!node->HasSpaceForKV(key.size(), payload.size())) {
    return OpResult::NEED_SPLIT;
  }

  /* Check if current key exists or not */
  bool found;
  const leng_t pos = node->LowerBound(key, found, cmp_lambda_);
  if (found) {
    if (!TryLockRead(node, key, pos, found, held_lock)) {
      return OpResult::ABORT_TX;
    }

    if (node->GetTupleHeader(pos).is_deleted) {
      return UpdateLeafEntry(parent, node, pos, key, payload, {}, held_lock);
    }

    return OpResult::DUPLICATE;
  }

  auto *lock_manager = TM::active_txn.InlineLockManager();
  const bool needs_locks = held_lock != nullptr;
  if (needs_locks && !lock_manager->CanInsert(node.PageID(), absent_key_index)) {
    return OpResult::ABORT_TX;
  }

  /* Leaf node has enough space -> only latch leaf node */
  auto defer_log = DeferLog<BTreeNode>(); /* Alternative WAL cycle - automatically append log when the scope ends */
  {
    ExclusiveGuard<BTreeNode> node_locked(std::move(node));
    parent.ValidateOrRestart();

    if (needs_locks && !lock_manager->CanInsert(node_locked.PageID(), absent_key_index)) {
      return OpResult::ABORT_TX;
    }

    node_locked->InsertKeyValue(key, payload, cmp_lambda_);

    if (needs_locks) {
      lock_manager->LockInserted(*held_lock, node_locked, pos);
    }

    if (FLAGS_wal_enable) { defer_log.Construct<WALInsert>(node_locked, key, payload); }
  }

  return OpResult::OK;
}

auto BTree::UpdateLeafEntry(OptimisticGuard<BTreeNode> &parent, OptimisticGuard<BTreeNode> &node, u16 slot_id,
                            std::span<u8> key, std::span<const u8> payload, const AccessPayloadFunc &func,
                            HeldLock *held_lock) -> OpResult {
  auto curr_payload = node->GetPayload(slot_id);

  if (payload.size() > curr_payload.size() &&
      !node->HasSpaceForKV(key.size(), payload.size() - curr_payload.size())) {
    return OpResult::NEED_SPLIT;
  }

  if (!TryLockExclusiveEarly(node, slot_id, held_lock)) {
    return OpResult::ABORT_TX;
  }

  // only lock leaf
  ExclusiveGuard<BTreeNode> node_locked(std::move(node));
  parent.ValidateOrRestart();

  if (!TryLockExclusive(node_locked, slot_id, held_lock)) {
    return OpResult::ABORT_TX;
  }

  // Log previous payload, trigger func utility if provided, and remove the entry
  if (FLAGS_wal_enable) {
    auto &entry   = node_locked.PrepareWalEntry<WALRemove>(0);
    entry.slot_id = slot_id;
    node_locked.SubmitActiveWalEntry();
  }
  if (func) { func(curr_payload); }
  // Update key-value
  auto tuple_header = node_locked->GetTupleHeader(slot_id);
  tuple_header.is_deleted = false;
  node_locked->RemoveSlot(slot_id);
  node_locked->InsertKeyValue(key, payload, cmp_lambda_);
  node_locked->GetTupleHeader(slot_id) = tuple_header;

  if (FLAGS_wal_enable) { GenerateWAL<ExclusiveGuard<BTreeNode>, WALInsert>(node_locked, key, payload); }
  // --------------------------------------------------------------------------
  return OpResult::OK;  // success
}

// -------------------------------------------------------------------------------------
auto BTree::LookUp(std::span<u8> key, const AccessPayloadFunc &read_cb) -> OpResult {
  auto *held_lock = GetHeldLock(key);

  while (true) {
    try {
      OptimisticGuard<BTreeNode> node = FindLeafOptimistic(key);

      bool found;
      leng_t pos = node->LowerBound(key, found, cmp_lambda_);
      if (!TryLockRead(node, key, pos, found, held_lock)) {
        return OpResult::ABORT_TX;
      }

      if (!found || node->GetTupleHeader(pos).is_deleted) {
        return OpResult::NOT_FOUND;
      }

      auto payload = node->GetPayload(pos);
      node.ValidateOrRestart(false);
      read_cb(payload);
      return OpResult::OK;
    } catch (const sync::RestartException &) {}
  }
}

auto BTree::Insert(std::span<u8> key, std::span<const u8> payload) -> OpResult {
  assert((key.size() + payload.size()) <= BTreeNode::MAX_RECORD_SIZE);

  auto *held_lock = GetHeldLock(key);
  const u32 absent_key_index = TM::active_txn.InlineLockManager()->GetAbsentKeyIndex(metadata_slotid_, key);

  while (true) {
    try {
      auto [parent, node] = FindLeafOptimisticWithParent(key);

      // Found the leaf node to insert new data
      auto op_ret = InsertIntoLeaf(parent, node, key, payload, held_lock, absent_key_index);
      if (op_ret != OpResult::NEED_SPLIT) { return op_ret; }

      // The leaf node doesn't have enough space, we have to split it
      ExclusiveGuard<BTreeNode> parent_locked(std::move(parent));
      ExclusiveGuard<BTreeNode> node_locked(std::move(node));
      if (IsLeafLockedByOther(node_locked.PageID())) {
        return OpResult::ABORT_TX;
      }

      TrySplit(std::move(parent_locked), std::move(node_locked));

      // We haven't run the insertion yet, so we run the loop again to insert the record
    } catch (const sync::RestartException &) {}
  }
}

// It has many duplicated code with Insert/Update -- we should refactor it later
auto BTree::Upsert(std::span<u8> key, std::span<const u8> payload) -> OpResult {
  assert((key.size() + payload.size()) <= BTreeNode::MAX_RECORD_SIZE);

  auto *held_lock = GetHeldLock(key);
  const u32 absent_key_index = TM::active_txn.InlineLockManager()->GetAbsentKeyIndex(metadata_slotid_, key);

  while (true) {
    try {
      auto [parent, node] = FindLeafOptimisticWithParent(key);

      // Lookup key
      bool found;
      auto slot_id = node->LowerBound(key, found, cmp_lambda_);
      if (!found) {
        // Try to insert the key-value
        auto op_ret = InsertIntoLeaf(parent, node, key, payload, held_lock, absent_key_index);
        if (op_ret == OpResult::DUPLICATE) { continue; }
        if (op_ret != OpResult::NEED_SPLIT) { return op_ret; }
      } else {
        auto op_ret = UpdateLeafEntry(parent, node, slot_id, key, payload, {}, held_lock);
        if (op_ret != OpResult::NEED_SPLIT) { return op_ret; }
      }

      // The leaf node doesn't have enough space, we have to split it
      while (IsLeafLockedByOther(node.PageID())) {
        AsmYield();
      }

      ExclusiveGuard<BTreeNode> parent_locked(std::move(parent));
      ExclusiveGuard<BTreeNode> node_locked(std::move(node));
      if (IsLeafLockedByOther(node_locked.PageID())) {
        continue;
      }

      TrySplit(std::move(parent_locked), std::move(node_locked));

      // We haven't run the insertion yet, so we run the loop again to insert the record
    } catch (const sync::RestartException &) {}
  }
}

auto BTree::Remove(std::span<u8> key) -> OpResult {
  if (!NeedsLocks()) {
    return EraseRecord(key);
  }

  auto *held_lock = GetHeldLock(key);

  while (true) {
    try {
      auto node = FindLeafOptimistic(key);

      bool found;
      const leng_t slot_id = node->LowerBound(key, found, cmp_lambda_);
      if (!found || node->GetTupleHeader(slot_id).is_deleted) {
        return TryLockRead(node, key, slot_id, found, held_lock) ? OpResult::NOT_FOUND : OpResult::ABORT_TX;
      }

      if (node->GetTupleHeader(slot_id).key_lock.HasConflict(held_lock->mode, true)) {
        return OpResult::ABORT_TX;
      }

      /* Only marks the record, the commit removes it: the records of the page don't move */
      SharedGuard<BTreeNode> node_latched(node);
      node.ValidateOrRestart();

      auto *lock_manager = TM::active_txn.InlineLockManager();

      const bool has_undo = held_lock->has_undo;
      const bool is_locked = lock_manager->TryLockExclusive(*held_lock, node_latched, slot_id);
      if (is_locked) {
        if (!has_undo) {
          lock_manager->SaveUndoPayload(*held_lock, node_latched->GetPayload(slot_id));
        }
        std::atomic_ref<bool>(node_latched->GetTupleHeader(slot_id).is_deleted).store(true);
      }

      buffer_->MarkModified(node_latched.PageID());
      return is_locked ? OpResult::OK : OpResult::ABORT_TX;
    } catch (const sync::RestartException &) {}
  }
}

auto BTree::EraseRecord(std::span<u8> key) -> OpResult {
  while (true) {
    try {
      OptimisticGuard<BTreeNode> parent(buffer_, METADATA_PAGE_ID);
      OptimisticGuard<BTreeNode> node(
        buffer_, reinterpret_cast<MetadataPage *>(parent.Ptr())->GetRoot(metadata_slotid_), parent);

      leng_t node_pos = 0;
      while (node->IsInner()) {
        parent = std::move(node);
        node   = OptimisticGuard<BTreeNode>(buffer_, parent->FindChild(key, node_pos, cmp_lambda_), parent);
      }

      parent.ValidateOrRestart(false);

      // Lookup key
      bool found;
      auto slot_id = node->LowerBound(key, found, cmp_lambda_);
      if (!found) {
        return OpResult::NOT_FOUND;
      }

      // Removal
      leng_t entry_size = node->slots[slot_id].key_length + node->GetPayload(slot_id).size();
      if ((node->FreeSpaceAfterCompaction() + entry_size >=
           BTreeNodeHeader::SIZE_UNDER_FULL) &&     // new node is under full
          (parent.PageID() != METADATA_PAGE_ID) &&  // current node is not the root node
          (parent->header.count >= 2) &&            // parent has more than one children
          ((node_pos + 1) < parent->header.count)   // current node has a right sibling
      ) {
        // underfull
        ExclusiveGuard<BTreeNode> parent_locked(std::move(parent));
        ExclusiveGuard<BTreeNode> node_locked(std::move(node));
        ExclusiveGuard<BTreeNode> right_locked(buffer_, parent_locked->GetChild(node_pos + 1));

        node_locked->RemoveSlot(slot_id);
        // --------------------------------------------------------------------------
        // WAL Remove
        if (FLAGS_wal_enable) {
          auto &entry   = node_locked.PrepareWalEntry<WALRemove>(0);
          entry.slot_id = slot_id;
          node_locked.SubmitActiveWalEntry();
        }
        // --------------------------------------------------------------------------
        // right child is also under full
        if (right_locked->FreeSpaceAfterCompaction() >= (PAGE_SIZE - BTreeNodeHeader::SIZE_UNDER_FULL)) {
          TryMerge(std::move(parent_locked), std::move(node_locked), std::move(right_locked), node_pos);
        }
      } else {
        ExclusiveGuard<BTreeNode> node_locked(std::move(node));
        parent.ValidateOrRestart();
        node_locked->RemoveSlot(slot_id);
        // --------------------------------------------------------------------------
        // WAL Remove
        if (FLAGS_wal_enable) {
          auto &entry   = node_locked.PrepareWalEntry<WALRemove>(0);
          entry.slot_id = slot_id;
          node_locked.SubmitActiveWalEntry();
        }
        // --------------------------------------------------------------------------
      }
      return OpResult::OK;
    } catch (const sync::RestartException &) {}
  }
}

/**
 * @brief Atomically update the key-payload pair
 * Return true/false whether the key exists and is updated successfully
 *
 * If `func` is provided, then func(previous payload) is triggered
 */
auto BTree::Update(std::span<u8> key, std::span<const u8> payload, const AccessPayloadFunc &func) -> OpResult {
  assert((key.size() + payload.size()) <= BTreeNode::MAX_RECORD_SIZE);

  auto *held_lock = GetHeldLock(key);

  while (true) {
    try {
      auto [parent, node] = FindLeafOptimisticWithParent(key);

      // Lookup key
      bool found;
      auto slot_id = node->LowerBound(key, found, cmp_lambda_);
      if (!found || node->GetTupleHeader(slot_id).is_deleted) {
        return TryLockRead(node, key, slot_id, found, held_lock) ? OpResult::NOT_FOUND : OpResult::ABORT_TX;
      }

      // Try update
      auto op_ret = UpdateLeafEntry(parent, node, slot_id, key, payload, func, held_lock);
      if (op_ret != OpResult::NEED_SPLIT) { return op_ret; }

      // The leaf node doesn't have enough space, we have to split it
      ExclusiveGuard<BTreeNode> parent_locked(std::move(parent));
      ExclusiveGuard<BTreeNode> node_locked(std::move(node));
      if (IsLeafLockedByOther(node_locked.PageID())) {
        return OpResult::ABORT_TX;
      }

      TrySplit(std::move(parent_locked), std::move(node_locked));

      // We haven't run the insertion yet, so we run the loop again to insert the record
    } catch (const sync::RestartException &) {}
  }
}

auto BTree::UpdateInPlace(std::span<u8> key, const ModifyPayloadFunc &func, FixedSizeDelta *delta) -> OpResult {
  auto *held_lock = GetHeldLock(key);

  while (true) {
    try {
      auto node = FindLeafOptimistic(key);
      bool found;
      auto pos = node->LowerBound(key, found, cmp_lambda_);
      if (!found || node->GetTupleHeader(pos).is_deleted) {
        return TryLockRead(node, key, pos, found, held_lock) ? OpResult::NOT_FOUND : OpResult::ABORT_TX;
      }

      if (!TryLockExclusiveEarly(node, pos, held_lock)) {
        return OpResult::ABORT_TX;
      }

      /* Alternative WAL cycle - automatically append WAL entry when the scope ends */
      auto defer_log = DeferLog<BTreeNode>();
      {
        ExclusiveGuard<BTreeNode> node_locked(std::move(node));

        if (!TryLockExclusive(node_locked, pos, held_lock)) {
          return OpResult::ABORT_TX;
        }

        auto payload = node_locked->GetPayload(pos);

        /* Modify the record, and store the after-value */
        func(payload);
        if (FLAGS_wal_enable && delta != nullptr) { delta->UpdateDeltaPayload(payload); }

        /* Generate the delta record */
        if (FLAGS_wal_enable) {
          if (delta != nullptr) {
            defer_log.Construct<WALDeltaImage>(node_locked, key,
                                               std::span<u8>(reinterpret_cast<u8 *>(delta), delta->size));
          } else {
            defer_log.Construct<WALAfterImage>(node_locked, key, payload);
          }
        }
      }

      return OpResult::OK;
    } catch (const sync::RestartException &) {}
  }
}

auto BTree::AccessRecord(OptimisticGuard<BTreeNode> &node, u64 pos, const AccessRecordFunc &fn) -> OpResult {
  const auto prefix_len = node->header.prefix_len;
  const auto key_length = node->slots[pos].key_length;
  const u32 full_key_length = static_cast<u32>(prefix_len) + key_length;

  if (full_key_length > BTreeNode::MAX_RECORD_SIZE) {
    node.ValidateOrRestart(false);
    UnreachableCode();
  }

  u8 key[full_key_length];
  std::memcpy(key, node->GetPrefix(), prefix_len);
  std::memcpy(key + prefix_len, node->GetKey(pos), key_length);
  auto key_span = std::span<u8>{key, full_key_length};

  if (IsLockedByOther(node, key_span, pos)) {
    return OpResult::ABORT_TX;
  }

  if (node->GetTupleHeader(pos).is_deleted) {
    return OpResult::OK;
  }

  // Actual scan read
  auto payload = node->GetPayload(pos);
  node.ValidateOrRestart(false);

  auto ret = fn(key_span, payload);
  return (ret) ? OpResult::OK : OpResult::STOP_SCAN;
}

auto BTree::ScanAscending(std::span<u8> key, const AccessRecordFunc &fn) -> OpResult {
  while (true) {
    try {
      auto node = FindLeafOptimistic(key);
      LockLeaf(node.PageID());

      bool unused;
      auto pos = node->LowerBound(key, unused, cmp_lambda_);
      while (true) {
        if (pos < node->header.count) {
          auto op_ret = AccessRecord(node, pos, fn);
          if (op_ret == OpResult::ABORT_TX) { return op_ret; }
          if (op_ret == OpResult::STOP_SCAN) { return OpResult::OK; }
          pos++;
        } else {
          // The next leaf is found by a descent, not by next_leaf_node: a merge doesn't update the left neighbor
          // of the leaf merged away, which then still points to that dead leaf
          if (node->header.upper_fence.len == 0) {
            return OpResult::OK;
          }

          // The smallest key greater than the upper fence (inclusive) is in the next leaf
          auto upper_fence = node->GetUpperFence();

          if (upper_fence.size() > BTreeNode::MAX_RECORD_SIZE) {
            node.ValidateOrRestart(false);
            UnreachableCode();
          }

          std::vector<u8> next_key(upper_fence.begin(), upper_fence.end());
          next_key.push_back(0);
          node.ValidateOrRestart(false);

          node = FindLeafOptimistic(next_key);
          LockLeaf(node.PageID());
          pos = node->LowerBound(next_key, unused, cmp_lambda_);
        }
      }
    } catch (const sync::RestartException &) {}
  }
}

auto BTree::ScanDescending(std::span<u8> key, const AccessRecordFunc &fn) -> OpResult {
  while (true) {
    try {
      auto node = FindLeafOptimistic(key);
      LockLeaf(node.PageID());

      bool found;
      int pos = static_cast<int>(node->LowerBound(key, found, cmp_lambda_));
      // LowerBound search always return the first position whose key >= the search key
      // hence, if LowerBound doesn't give an exact match, the found key will > search key as we scan desc,
      // any key > search key should be overlooked, i.e. start from pos - 1
      if (!found) {
        pos--;
      }
      while (true) {
        while (pos >= 0) {
          if (pos < node->header.count) {
            auto op_ret = AccessRecord(node, pos, fn);
            if (op_ret == OpResult::ABORT_TX) { return op_ret; }
            if (op_ret == OpResult::STOP_SCAN) { return OpResult::OK; }
          }
          pos--;
        }
        if (node->header.IsLowerFenceInfinity()) { return OpResult::OK; }

        auto lower_fence = node->GetLowerFence();

        if (lower_fence.size() > BTreeNode::MAX_RECORD_SIZE) {
          node.ValidateOrRestart(false);
          UnreachableCode();
        }

        std::vector<u8> prev_key(lower_fence.begin(), lower_fence.end());
        node.ValidateOrRestart(false);

        node = FindLeafOptimistic(prev_key);
        LockLeaf(node.PageID());
        pos  = node->header.count - 1;
      }
    } catch (const sync::RestartException &) {}
  }
}

auto BTree::CountEntries() -> u64 {
  OptimisticGuard<MetadataPage> meta(buffer_, METADATA_PAGE_ID);
  auto root_pid = meta->GetRoot(metadata_slotid_);
  OptimisticGuard<BTreeNode> node(buffer_, root_pid, meta);

  return IterateAllNodes(
    node, [](BTreeNode &) { return 0; },
    [](BTreeNode &node) {
      auto ret = node.header.count;
      for (auto idx = 0; idx < node.header.count; idx++) {
        if (node.GetTupleHeader(idx).is_deleted) { ret--; }
      }
      return ret;
    });
}

// -------------------------------------------------------------------------------------

auto BTree::IsNotEmpty() -> bool {
  OptimisticGuard<MetadataPage> meta(buffer_, METADATA_PAGE_ID);
  OptimisticGuard<BTreeNode> node(buffer_, meta->GetRoot(metadata_slotid_), meta);

  return IterateUntils(
    node, [](BTreeNode &) { return false; }, [](BTreeNode &node) { return (node.header.count > 0); });
}

auto BTree::CountPages() -> u64 {
  OptimisticGuard<MetadataPage> meta(buffer_, METADATA_PAGE_ID);
  OptimisticGuard<BTreeNode> node(buffer_, meta->GetRoot(metadata_slotid_), meta);

  return IterateAllNodes(node, [](BTreeNode &) { return 1; }, [](BTreeNode &) { return 1; });
}

auto BTree::SizeInMB() -> float { return CountPages() * static_cast<float>(PAGE_SIZE) / MB; }

/**
 * @brief Only used for Blob Handler indexes.
 * Similar to LookUp operator, but for Byte String as key
 */
auto BTree::LookUpBlob(std::span<const u8> blob_key, const ComparisonLambda &cmp, const AccessPayloadFunc &read_cb)
  -> bool {
  Ensure(cmp_lambda_.op == ComparisonOperator::BLOB_HANDLER);
  Ensure(cmp.op == ComparisonOperator::BLOB_LOOKUP);
  leng_t unused;
  auto search_key = blob::BlobLookupKey(blob_key);

  while (true) {
    try {
      OptimisticGuard<MetadataPage> meta(buffer_, METADATA_PAGE_ID);
      OptimisticGuard<BTreeNode> node(buffer_, meta->GetRoot(metadata_slotid_), meta);
      while (node->IsInner()) {
        node = OptimisticGuard<BTreeNode>(buffer_, node->FindChildWithBlobKey(search_key, unused, cmp), node);
      }

      bool found;
      leng_t pos = node->LowerBoundWithBlobKey(search_key, found, cmp);
      if (!found) { return false; }

      auto payload = node->GetPayload(pos);
      read_cb(payload);
      return true;
    } catch (const sync::RestartException &) {}
  }
}

}  // namespace leanstore::storage
