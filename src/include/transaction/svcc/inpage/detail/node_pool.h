#pragma once

#include "common/typedefs.h"

#include <cstddef>
#include <memory>
#include <mutex>
#include <new>
#include <utility>
#include <vector>

namespace leanstore::transaction::svcc::inpage::detail {

/**
 * @brief Allocates nodes of one type from chunks of NODES_PER_CHUNK nodes.
 *
 * Any thread may free a node. A thread keeps at most two batches of free nodes,
 * the others are shared by all threads.
 *
 * Chunks are reused, but never returned to the system.
 */
template <class Node, size_t NODES_PER_CHUNK>
class NodePool {
 public:
  template <class... Args>
  static auto New(Args &&...args) -> Node *;
  static void Delete(Node *node);

 private:
  struct FreeNode {
    FreeNode *next;
  };

  static_assert(sizeof(Node) >= sizeof(FreeNode) && alignof(Node) >= alignof(FreeNode));

  struct Batch {
    FreeNode *first{nullptr};
    size_t size{0};
  };

  struct Slot {
    alignas(Node) std::byte bytes[sizeof(Node)];
  };

  class SharedPool {
   public:
    auto TakeBatch() -> Batch;
    void PutBatch(Batch batch);

   private:
    auto AllocateChunk() -> Batch;

    std::mutex mutex_;
    std::vector<Batch> batches_;
    std::vector<std::unique_ptr<Slot[]>> chunks_;
  };

  struct LocalPool {
    ~LocalPool();

    Batch current;
    Batch spare;
  };

  static auto Allocate() -> void *;
  static void Free(void *node);

  static auto GetSharedPool() -> SharedPool &;
  static auto GetLocalPool() -> LocalPool &;
};

// Implementation
template <class Node, size_t NODES_PER_CHUNK>
template <class... Args>
auto NodePool<Node, NODES_PER_CHUNK>::New(Args &&...args) -> Node * {
  return new (Allocate()) Node{std::forward<Args>(args)...};
}

template <class Node, size_t NODES_PER_CHUNK>
void NodePool<Node, NODES_PER_CHUNK>::Delete(Node *node) {
  std::destroy_at(node);
  Free(node);
}

template <class Node, size_t NODES_PER_CHUNK>
auto NodePool<Node, NODES_PER_CHUNK>::Allocate() -> void * {
  auto &local = GetLocalPool();
  if (local.current.size == 0) {
    local.current = local.spare.size > 0 ? std::exchange(local.spare, Batch{}) : GetSharedPool().TakeBatch();
  }

  auto *node = local.current.first;
  local.current.first = node->next;
  local.current.size--;
  return node;
}

template <class Node, size_t NODES_PER_CHUNK>
void NodePool<Node, NODES_PER_CHUNK>::Free(void *node) {
  auto &local = GetLocalPool();
  if (local.current.size == NODES_PER_CHUNK) {
    if (local.spare.size > 0) {
      GetSharedPool().PutBatch(local.spare);
    }
    local.spare = std::exchange(local.current, Batch{});
  }

  local.current.first = new (node) FreeNode{local.current.first};
  local.current.size++;
}

template <class Node, size_t NODES_PER_CHUNK>
auto NodePool<Node, NODES_PER_CHUNK>::SharedPool::TakeBatch() -> Batch {
  std::lock_guard guard(mutex_);
  if (batches_.empty()) {
    return AllocateChunk();
  }

  auto batch = batches_.back();
  batches_.pop_back();
  return batch;
}

template <class Node, size_t NODES_PER_CHUNK>
void NodePool<Node, NODES_PER_CHUNK>::SharedPool::PutBatch(Batch batch) {
  std::lock_guard guard(mutex_);
  batches_.push_back(batch);
}

template <class Node, size_t NODES_PER_CHUNK>
auto NodePool<Node, NODES_PER_CHUNK>::SharedPool::AllocateChunk() -> Batch {
  auto &chunk = chunks_.emplace_back(std::make_unique_for_overwrite<Slot[]>(NODES_PER_CHUNK));

  FreeNode *first = nullptr;
  for (size_t i = NODES_PER_CHUNK; i > 0; i--) {
    first = new (chunk[i - 1].bytes) FreeNode{first};
  }

  return {first, NODES_PER_CHUNK};
}

template <class Node, size_t NODES_PER_CHUNK>
NodePool<Node, NODES_PER_CHUNK>::LocalPool::~LocalPool() {
  for (auto batch : {current, spare}) {
    if (batch.size > 0) {
      GetSharedPool().PutBatch(batch);
    }
  }
}

template <class Node, size_t NODES_PER_CHUNK>
auto NodePool<Node, NODES_PER_CHUNK>::GetSharedPool() -> SharedPool & {
  static auto *shared = new SharedPool();
  return *shared;
}

template <class Node, size_t NODES_PER_CHUNK>
auto NodePool<Node, NODES_PER_CHUNK>::GetLocalPool() -> LocalPool & {
  static thread_local LocalPool local;
  return local;
}

}  // namespace leanstore::transaction::svcc::inpage::detail
