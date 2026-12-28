#pragma once

#include "common/typedefs.h"
#include "sync/hybrid_guard.h"
#include "sync/hybrid_latch.h"

#include <cstddef>
#include <memory>
#include <new>
#include <utility>
#include <vector>

namespace leanstore::transaction::svcc::inpage::detail {

/**
 * @brief Allocates nodes of one type from chunks of NodesPerChunk nodes.
 *
 * Any thread may free a node. A thread keeps at most two batches of free nodes,
 * the others are shared by all threads.
 *
 * Chunks are reused, but never returned to the system.
 */
template <class Node, size_t NodesPerChunk>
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

    sync::HybridLatch latch_;
    std::vector<Batch> batches_;
    std::vector<std::unique_ptr<Slot[]>> chunks_;
  };

  struct LocalPool {
    ~LocalPool();

    Batch current_batch;
    Batch spare_batch;
  };

  static auto Allocate() -> void *;
  static void Free(void *node);

  static auto GetSharedPool() -> SharedPool &;
  static auto GetLocalPool() -> LocalPool &;
};

// Implementation
template <class Node, size_t NodesPerChunk>
template <class... Args>
auto NodePool<Node, NodesPerChunk>::New(Args &&...args) -> Node * {
  return new (Allocate()) Node{std::forward<Args>(args)...};
}

template <class Node, size_t NodesPerChunk>
void NodePool<Node, NodesPerChunk>::Delete(Node *node) {
  std::destroy_at(node);
  Free(node);
}

template <class Node, size_t NodesPerChunk>
auto NodePool<Node, NodesPerChunk>::Allocate() -> void * {
  auto &local = GetLocalPool();

  if (local.current_batch.size == 0) {
    local.current_batch = local.spare_batch.size > 0 ? std::exchange(local.spare_batch, Batch{}) : GetSharedPool().TakeBatch();
  }

  auto *node = local.current_batch.first;
  local.current_batch.first = node->next;
  local.current_batch.size--;
  return node;
}

template <class Node, size_t NodesPerChunk>
void NodePool<Node, NodesPerChunk>::Free(void *node) {
  auto &local = GetLocalPool();

  if (local.current_batch.size == NodesPerChunk) {
    if (local.spare_batch.size > 0) {
      GetSharedPool().PutBatch(local.spare_batch);
    }
    local.spare_batch = std::exchange(local.current_batch, Batch{});
  }

  local.current_batch.first = new (node) FreeNode{local.current_batch.first};
  local.current_batch.size++;
}

template <class Node, size_t NodesPerChunk>
auto NodePool<Node, NodesPerChunk>::SharedPool::TakeBatch() -> Batch {
  sync::HybridGuard guard(&latch_, sync::GuardMode::EXCLUSIVE);
  if (batches_.empty()) {
    return AllocateChunk();
  }

  auto batch = batches_.back();
  batches_.pop_back();
  return batch;
}

template <class Node, size_t NodesPerChunk>
void NodePool<Node, NodesPerChunk>::SharedPool::PutBatch(Batch batch) {
  sync::HybridGuard guard(&latch_, sync::GuardMode::EXCLUSIVE);
  batches_.push_back(batch);
}

template <class Node, size_t NodesPerChunk>
auto NodePool<Node, NodesPerChunk>::SharedPool::AllocateChunk() -> Batch {
  auto &chunk = chunks_.emplace_back(std::make_unique_for_overwrite<Slot[]>(NodesPerChunk));

  FreeNode *first = nullptr;
  for (size_t i = NodesPerChunk; i > 0; i--) {
    first = new (chunk[i - 1].bytes) FreeNode{first};
  }

  return {first, NodesPerChunk};
}

template <class Node, size_t NodesPerChunk>
NodePool<Node, NodesPerChunk>::LocalPool::~LocalPool() {
  for (auto batch : {current_batch, spare_batch}) {
    if (batch.size > 0) {
      GetSharedPool().PutBatch(batch);
    }
  }
}

template <class Node, size_t NodesPerChunk>
auto NodePool<Node, NodesPerChunk>::GetSharedPool() -> SharedPool & {
  static auto *shared_pool = new SharedPool();
  return *shared_pool;
}

template <class Node, size_t NodesPerChunk>
auto NodePool<Node, NodesPerChunk>::GetLocalPool() -> LocalPool & {
  static thread_local LocalPool local_pool;
  return local_pool;
}

}  // namespace leanstore::transaction::svcc::inpage::detail
