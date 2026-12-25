#pragma once

#include "common/typedefs.h"
#include "storage/btree/tree.h"
#include "transaction/svcc/inpage/page_lock_table.h"

#include <functional>
#include <span>
#include <vector>

namespace leanstore::transaction::svcc::inpage {

/**
 * @brief Locks of evicted pages, one store for all trees of the database.
 */
class EvictedLockStore {
 public:
  using InsertLockFn = std::function<void(std::span<const u8> key, std::span<const u8> lock_raw_bytes)>;

  explicit EvictedLockStore(buffer::BufferManager *buffer);

  // Eviction of page
  void Spill(pageid_t pid, PageLockTable &table);
  // Restore of page
  void Restore(pageid_t pid, const InsertLockFn &insert_lock);

  /* Releases the lock of (pid, key) of the evicted page pid, which must be in the store; erases it once free.
   * Returns the waiters to wake up */
  auto Release(pageid_t pid, std::span<const u8> key, LockReleaseParams params) -> std::vector<wid_t>;

 private:
  storage::BTree tree_;
};

inline EvictedLockStore::EvictedLockStore(buffer::BufferManager *buffer) : tree_(buffer, 0, true) {}

}  // namespace leanstore::transaction::svcc::inpage
