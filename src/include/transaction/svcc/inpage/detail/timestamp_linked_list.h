#pragma once

#include "common/exceptions.h"
#include "common/typedefs.h"

#include <cstddef>
#include <utility>

namespace leanstore::transaction::svcc::inpage::detail {

/**
 * @brief Nodes linked by `Node::next` from the youngest `Node::ts` to the oldest one. Takes one pointer.
 *
 * NodeAllocator provides the static methods New() and Delete().
 */
template <class Node, class NodeAllocator>
class TimestampLinkedList {
 public:
  TimestampLinkedList() = default;
  ~TimestampLinkedList();

  TimestampLinkedList(TimestampLinkedList &&other) noexcept;
  auto operator=(TimestampLinkedList &&other) noexcept -> TimestampLinkedList &;

  /* args are the fields of the new node after its timestamp */
  template <class... Args>
  auto Insert(timestamp_t ts, Args &&...args) -> Node &;
  auto GetOrInsert(timestamp_t ts) -> Node &;
  void PopYoungest();
  void Remove(timestamp_t ts);

  auto GetYoungest() -> Node &;
  auto GetYoungest() const -> const Node &;
  auto GetOldest() const -> const Node &;

  auto Find(timestamp_t ts) -> Node *;
  auto Contains(timestamp_t ts) const -> bool;
  auto IsEmpty() const -> bool;
  auto Size() const -> size_t;

  template <class Fn>
  void ForEach(Fn &&fn) const;

 private:
  Node *youngest_{nullptr};
};

// Implementation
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
  auto **link = &youngest_;
  while (*link != nullptr && (*link)->ts > ts) {
    link = &(*link)->next;
  }

  auto *node = NodeAllocator::New(ts, std::forward<Args>(args)...);
  node->next = *link;
  *link = node;
  return *node;
}

template <class Node, class NodeAllocator>
auto TimestampLinkedList<Node, NodeAllocator>::GetOrInsert(timestamp_t ts) -> Node & {
  auto *node = Find(ts);
  return node != nullptr ? *node : Insert(ts);
}

template <class Node, class NodeAllocator>
void TimestampLinkedList<Node, NodeAllocator>::PopYoungest() {
  Ensure(!IsEmpty());
  NodeAllocator::Delete(std::exchange(youngest_, youngest_->next));
}

template <class Node, class NodeAllocator>
void TimestampLinkedList<Node, NodeAllocator>::Remove(timestamp_t ts) {
  auto **link = &youngest_;
  while (*link != nullptr && (*link)->ts != ts) {
    link = &(*link)->next;
  }

  Ensure(*link != nullptr);
  NodeAllocator::Delete(std::exchange(*link, (*link)->next));
}

template <class Node, class NodeAllocator>
auto TimestampLinkedList<Node, NodeAllocator>::GetYoungest() -> Node & {
  Ensure(!IsEmpty());
  return *youngest_;
}

template <class Node, class NodeAllocator>
auto TimestampLinkedList<Node, NodeAllocator>::GetYoungest() const -> const Node & {
  Ensure(!IsEmpty());
  return *youngest_;
}

template <class Node, class NodeAllocator>
auto TimestampLinkedList<Node, NodeAllocator>::GetOldest() const -> const Node & {
  Ensure(!IsEmpty());

  const auto *node = youngest_;
  while (node->next != nullptr) {
    node = node->next;
  }

  return *node;
}

template <class Node, class NodeAllocator>
auto TimestampLinkedList<Node, NodeAllocator>::Find(timestamp_t ts) -> Node * {
  auto *node = youngest_;
  while (node != nullptr && node->ts > ts) {
    node = node->next;
  }

  return (node != nullptr && node->ts == ts) ? node : nullptr;
}

template <class Node, class NodeAllocator>
auto TimestampLinkedList<Node, NodeAllocator>::Contains(timestamp_t ts) const -> bool {
  const auto *node = youngest_;
  while (node != nullptr && node->ts > ts) {
    node = node->next;
  }

  return node != nullptr && node->ts == ts;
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

template <class Node, class NodeAllocator>
template <class Fn>
void TimestampLinkedList<Node, NodeAllocator>::ForEach(Fn &&fn) const {
  for (const auto *node = youngest_; node != nullptr; node = node->next) {
    fn(*node);
  }
}

}  // namespace leanstore::transaction::svcc::inpage::detail
