#pragma once

#include "common/exceptions.h"
#include "common/typedefs.h"

#include <cstddef>
#include <utility>

namespace leanstore::transaction::svcc::inpage::detail {

/**
 * @brief Nodes list from the youngest (biggest) Node::ts to the oldest (smallest) one
 */
template <class Node, class NodeAllocator>
class TimestampLinkedList {
 public:
  TimestampLinkedList() = default;
  template <class BuildNodeFn>
  TimestampLinkedList(size_t node_count, BuildNodeFn &&build_node);
  ~TimestampLinkedList();

  TimestampLinkedList(TimestampLinkedList &&other) noexcept;
  auto operator=(TimestampLinkedList &&other) noexcept -> TimestampLinkedList &;

  template <class... Args>
  auto Insert(timestamp_t ts, Args &&...args) -> Node &;
  auto GetOrInsert(timestamp_t ts) -> Node &;

  void PopYoungest();
  auto PopOldest() -> Node;
  void Remove(timestamp_t ts);

  auto GetYoungest() const -> const Node &;

  auto Find(timestamp_t ts) const -> Node *;

  template <class Fn>
  void ForEach(Fn &&fn) const;

  auto IsEmpty() const -> bool;
  auto Size() const -> size_t;

 private:
  Node *youngest_{nullptr};
};

// Implementation
template <class Node, class NodeAllocator>
template <class BuildNodeFn>
TimestampLinkedList<Node, NodeAllocator>::TimestampLinkedList(size_t node_count, BuildNodeFn &&build_node) {
  auto **node_link = &youngest_;
  for (size_t i = 0; i < node_count; i++) {
    *node_link = NodeAllocator::New(build_node());
    node_link = &(*node_link)->next;
  }

  *node_link = nullptr;
}

template <class Node, class NodeAllocator>
TimestampLinkedList<Node, NodeAllocator>::~TimestampLinkedList() {
  while (youngest_ != nullptr) {
    PopYoungest();
  }
}

template <class Node, class NodeAllocator>
TimestampLinkedList<Node, NodeAllocator>::TimestampLinkedList(TimestampLinkedList &&other) noexcept
    : youngest_(std::exchange(other.youngest_, nullptr)) {}

template <class Node, class NodeAllocator>
auto TimestampLinkedList<Node, NodeAllocator>::operator=(TimestampLinkedList &&other) noexcept
  -> TimestampLinkedList & {
  TimestampLinkedList moved(std::move(other));
  std::swap(youngest_, moved.youngest_);
  return *this;
}

template <class Node, class NodeAllocator>
template <class... Args>
auto TimestampLinkedList<Node, NodeAllocator>::Insert(timestamp_t ts, Args &&...args) -> Node & {
  auto **node_link = &youngest_;
  while (*node_link != nullptr && (*node_link)->ts > ts) {
    node_link = &(*node_link)->next;
  }

  Ensure(*node_link == nullptr || (*node_link)->ts != ts);
  auto *new_node = NodeAllocator::New(ts, std::forward<Args>(args)...);
  new_node->next = *node_link;
  *node_link = new_node;
  return *new_node;
}

template <class Node, class NodeAllocator>
auto TimestampLinkedList<Node, NodeAllocator>::GetOrInsert(timestamp_t ts) -> Node & {
  auto **node_link = &youngest_;
  while (*node_link != nullptr && (*node_link)->ts > ts) {
    node_link = &(*node_link)->next;
  }

  if (*node_link != nullptr && (*node_link)->ts == ts) {
    return **node_link;
  }

  auto *new_node = NodeAllocator::New(ts);
  new_node->next = *node_link;
  *node_link = new_node;
  return *new_node;
}

template <class Node, class NodeAllocator>
void TimestampLinkedList<Node, NodeAllocator>::PopYoungest() {
  Ensure(!IsEmpty());
  NodeAllocator::Delete(std::exchange(youngest_, youngest_->next));
}

template <class Node, class NodeAllocator>
auto TimestampLinkedList<Node, NodeAllocator>::PopOldest() -> Node {
  Ensure(!IsEmpty());

  auto **node_link = &youngest_;
  while ((*node_link)->next != nullptr) {
    node_link = &(*node_link)->next;
  }

  const auto oldest = **node_link;
  NodeAllocator::Delete(std::exchange(*node_link, nullptr));
  return oldest;
}

template <class Node, class NodeAllocator>
void TimestampLinkedList<Node, NodeAllocator>::Remove(timestamp_t ts) {
  auto **node_link = &youngest_;
  while (*node_link != nullptr && (*node_link)->ts != ts) {
    node_link = &(*node_link)->next;
  }

  Ensure(*node_link != nullptr);
  NodeAllocator::Delete(std::exchange(*node_link, (*node_link)->next));
}

template <class Node, class NodeAllocator>
auto TimestampLinkedList<Node, NodeAllocator>::GetYoungest() const -> const Node & {
  Ensure(!IsEmpty());
  return *youngest_;
}

template <class Node, class NodeAllocator>
auto TimestampLinkedList<Node, NodeAllocator>::Find(timestamp_t ts) const -> Node * {
  auto *node = youngest_;
  while (node != nullptr && node->ts > ts) {
    node = node->next;
  }

  return (node != nullptr && node->ts == ts) ? node : nullptr;
}

template <class Node, class NodeAllocator>
template <class Fn>
void TimestampLinkedList<Node, NodeAllocator>::ForEach(Fn &&fn) const {
  for (const auto *node = youngest_; node != nullptr; node = node->next) {
    fn(*node);
  }
}

template <class Node, class NodeAllocator>
auto TimestampLinkedList<Node, NodeAllocator>::IsEmpty() const -> bool {
  return youngest_ == nullptr;
}

template <class Node, class NodeAllocator>
auto TimestampLinkedList<Node, NodeAllocator>::Size() const -> size_t {
  size_t size = 0;
  ForEach([&](const Node &) { size++; });
  return size;
}

}  // namespace leanstore::transaction::svcc::inpage::detail
