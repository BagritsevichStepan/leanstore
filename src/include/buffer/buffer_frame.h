#pragma once

#include "common/typedefs.h"

#include <atomic>

namespace leanstore::buffer {

/**
 * @brief Run-time context of all DB pages
 */
struct BufferFrame {
  std::atomic<u8> leaf_readers;  // the number of transactions that hold a shared lock on this whole leaf
  wid_t last_writer;     // the id of last worker who modifies this page since its last flush
  std::atomic<u64> last_written_gsn;  // the last gsn that this extent/page was written to storage

  void Init();
};

/**
 * @brief Similar to Buffer Frame, but for Extent pages
 */
struct alignas(8) ExtentFrame {
  std::atomic<bool> prevent_evict;
  u64 extent_size : 48;

  void Init() {
    prevent_evict = false;
    extent_size   = 1;
  }
};

static_assert(sizeof(ExtentFrame) == 8);

// Implementation
inline void BufferFrame::Init() {
  leaf_readers = 0;
  last_writer = 0;
  last_written_gsn = 0;
}

}  // namespace leanstore::buffer