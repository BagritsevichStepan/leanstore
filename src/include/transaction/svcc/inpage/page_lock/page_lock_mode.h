#pragma once

#include "common/typedefs.h"

namespace leanstore::transaction::svcc::inpage {

/**
 * @brief The mode a page is held in, or asked for.
 */
enum class PageLockMode : u8 {
  NONE = 0,
  INTENTION_SHARED,
  INTENTION_EXCLUSIVE,
  SHARED,
  EXCLUSIVE,
};

inline auto IsIntentionMode(PageLockMode mode) -> bool {
  return mode == PageLockMode::INTENTION_SHARED || mode == PageLockMode::INTENTION_EXCLUSIVE;
}

struct PageLockParams {
  PageLockMode wanted_lock_mode;
  wid_t worker_id;
  timestamp_t txn_ts;
  u16 own_intention_shared{0};
  u16 own_intention_exclusive{0};
  bool own_shared{false};
  bool own_exclusive{false};
};

}  // namespace leanstore::transaction::svcc::inpage
