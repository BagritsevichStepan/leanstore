#pragma once

#include "common/typedefs.h"

namespace leanstore::transaction::svcc::inpage {

/**
 * @brief The mode a page is held in, or asked for.
 */
enum class PageLockMode : u8 {
  NONE = 0,
  INTENTION_EXCLUSIVE,
  SHARED,
};

struct PageLockAcquisitionParams {
  PageLockMode wanted_lock_mode;
  wid_t worker_id;
  timestamp_t txn_ts;
  bool own_shared{false};
};

struct PageLockReleaseParams {
  PageLockMode held_lock_mode;
  wid_t worker_id;
  timestamp_t txn_ts;
};

struct PageLockMergeParams {
  wid_t worker_id;
  timestamp_t txn_ts;
  bool own_left_shared;
  bool own_right_shared;
};

}  // namespace leanstore::transaction::svcc::inpage
