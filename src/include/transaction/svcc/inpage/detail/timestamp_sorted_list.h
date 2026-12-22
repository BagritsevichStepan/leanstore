#pragma once

#include "common/exceptions.h"
#include "common/typedefs.h"

#include <algorithm>
#include <cstddef>
#include <type_traits>
#include <vector>

namespace leanstore::transaction::svcc::inpage::detail {

/**
 * @brief A list kept in the order of `Node::ts`.
 */
template <class Node>
class TimestampSortedList {
 public:
  auto Insert(Node node) -> Node &;
  auto GetOrInsert(Node node) -> Node &;

  void PopBack();
  void Remove(timestamp_t ts);

  auto Contains(timestamp_t ts) const -> bool;
  auto Find(timestamp_t ts) -> Node *;

  auto Front() const -> const Node &;
  auto Back() const -> const Node &;

  auto IsEmpty() const -> bool;
  auto Size() const -> size_t;

  template <class Fn>
  void ForEach(Fn &&fn) const;
  
  template <class Fn>
  auto FindIf(Fn &&predicate) const -> const Node *;

 private:
  static_assert(std::is_trivially_copyable_v<Node>);

  std::vector<Node> nodes_;
};

// Implementation
template <class Node>
auto TimestampSortedList<Node>::Insert(Node node) -> Node & {
  Ensure(node.ts != 0);

  if (IsEmpty() || node.ts > nodes_.back().ts) {
    nodes_.push_back(std::move(node));
    return nodes_.back();
  }

  const auto it = std::upper_bound(nodes_.begin(), nodes_.end(), node,
                             [](const Node &lhs, const Node &rhs) { return lhs.ts < rhs.ts; });
  return *nodes_.insert(it, std::move(node));
}

template <class Node>
auto TimestampSortedList<Node>::GetOrInsert(Node node) -> Node & {
  Ensure(node.ts != 0);

  const auto it = std::lower_bound(nodes_.begin(), nodes_.end(), node.ts,
                                   [](const Node &lhs, timestamp_t ts) { return lhs.ts < ts; });

  if (it != nodes_.end() && it->ts == node.ts) {
    return *it;
  }

  return *nodes_.insert(it, std::move(node));
}

template <class Node>
void TimestampSortedList<Node>::Remove(timestamp_t ts) {
  const auto it = std::lower_bound(nodes_.begin(), nodes_.end(), ts,
                                   [](const Node &node, timestamp_t ts) { return node.ts < ts; });
  Ensure(it != nodes_.end() && it->ts == ts);
  nodes_.erase(it);
}

template <class Node>
auto TimestampSortedList<Node>::Front() const -> const Node & {
  Ensure(!IsEmpty());
  return nodes_.front();
}

template <class Node>
auto TimestampSortedList<Node>::IsEmpty() const -> bool {
  return nodes_.empty();
}

template <class Node>
auto TimestampSortedList<Node>::Size() const -> size_t {
  return nodes_.size();
}

template <class Node>
auto TimestampSortedList<Node>::Contains(timestamp_t ts) const -> bool {
  const auto it = std::lower_bound(nodes_.begin(), nodes_.end(), ts,
                                   [](const Node &node, timestamp_t ts) { return node.ts < ts; });
  return it != nodes_.end() && it->ts == ts;
}

template <class Node>
auto TimestampSortedList<Node>::Find(timestamp_t ts) -> Node * {
  const auto it = std::lower_bound(nodes_.begin(), nodes_.end(), ts,
                                   [](const Node &node, timestamp_t ts) { return node.ts < ts; });
  return (it != nodes_.end() && it->ts == ts) ? &*it : nullptr;
}

template <class Node>
void TimestampSortedList<Node>::PopBack() {
  Ensure(!IsEmpty());
  nodes_.pop_back();
}

template <class Node>
auto TimestampSortedList<Node>::Back() const -> const Node & {
  Ensure(!IsEmpty());
  return nodes_.back();
}

template <class Node>
template <class Fn>
auto TimestampSortedList<Node>::FindIf(Fn &&predicate) const -> const Node * {
  for (const auto &node : nodes_) {
    if (predicate(node)) {
      return &node;
    }
  }

  return nullptr;
}

template <class Node>
template <class Fn>
void TimestampSortedList<Node>::ForEach(Fn &&fn) const {
  for (const auto &node : nodes_) {
    fn(node);
  }
}

}  // namespace leanstore::transaction::svcc::inpage::detail
