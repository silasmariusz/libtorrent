#include "config.h"

#ifdef USE_UTP

#include "net/utp_buffers.h"

#include <algorithm>
#include <cstring>

#include "data/mapped_copy.h"
#include "torrent/exceptions.h"

namespace torrent::net {

//
// UtpBlockPool:
//

UtpBlockPool::~UtpBlockPool() {
  while (m_free != nullptr)
    delete std::exchange(m_free, m_free->next);
}

UtpBlock*
UtpBlockPool::get() {
  if (m_free == nullptr)
    return new UtpBlock;

  auto* block = std::exchange(m_free, m_free->next);

  block->next  = nullptr;
  block->begin = 0;
  block->end   = 0;

  m_free_count--;
  return block;
}

void
UtpBlockPool::put(UtpBlock* block) {
  if (m_free_count == max_free) {
    delete block;
    return;
  }

  block->next = m_free;
  m_free      = block;
  m_free_count++;
}

//
// UtpReceiveQueue:
//

UtpReceiveQueue::~UtpReceiveQueue() {
  while (m_first != nullptr)
    m_pool->put(std::exchange(m_first, m_first->next));
}

void
UtpReceiveQueue::append(const uint8_t* data, size_t length) {
  m_size += length;

  while (length != 0) {
    if (m_last == nullptr || m_last->end == UtpBlock::size) {
      auto* block = m_pool->get();

      (m_last != nullptr ? m_last->next : m_first) = block;
      m_last = block;
    }

    auto size = std::min<size_t>(length, UtpBlock::size - m_last->end);

    std::memcpy(m_last->data + m_last->end, data, size);

    m_last->end += size;
    data        += size;
    length      -= size;
  }
}

size_t
UtpReceiveQueue::read(void* buffer, size_t length) {
  auto*  output = static_cast<uint8_t*>(buffer);
  size_t copied = 0;

  while (copied != length && m_first != nullptr) {
    auto size = std::min<size_t>(length - copied, m_first->end - m_first->begin);

    if (!copy_mapped_memory(output + copied, m_first->data + m_first->begin, size))
      break;

    copied         += size;
    m_first->begin += size;

    if (m_first->begin == m_first->end)
      m_pool->put(std::exchange(m_first, m_first->next));
  }

  if (m_first == nullptr)
    m_last = nullptr;

  m_size -= copied;
  return copied;
}

//
// UtpSendQueue:
//

bool
UtpSendQueue::continues_last(const uint8_t* data, const owner_type& owner) const {
  return !m_parts.empty() && m_parts.back().owner == owner && m_parts.back().data + m_parts.back().length == data;
}

void
UtpSendQueue::add_part(const uint8_t* data, size_t length, const owner_type& owner) {
  if (continues_last(data, owner))
    m_parts.back().length += length;
  else
    m_parts.push_back(Part{ m_end_offset, data, length, owner });

  m_end_offset += length;
}

size_t
UtpSendQueue::append(const uint8_t* data, size_t length, const owner_type& owner) {
  if (length == 0)
    return 0;

  if (owner != nullptr && (length >= shared_min || continues_last(data, owner))) {
    add_part(data, length, owner);
    return length;
  }

  if (m_last == nullptr || m_last->end == UtpBlock::size) {
    auto* block = m_pool->get();

    (m_last != nullptr ? m_last->next : m_first) = block;
    m_last = block;
  }

  auto  size   = std::min<size_t>(length, UtpBlock::size - m_last->end);
  auto* output = m_last->data + m_last->end;

  // What has an owner is torrent data, most often in a mapped file.
  if (owner == nullptr)
    std::memcpy(output, data, size);
  else if (!copy_mapped_memory(output, data, size))
    return 0;

  add_part(output, size, nullptr);

  m_last->end += size;
  return size;
}

void
UtpSendQueue::remove_last(size_t length) {
  if (length == 0)
    return;

  if (m_parts.empty() || m_parts.back().length < length)
    throw internal_error("UtpSendQueue::remove_last() more than the last append.");

  auto& last = m_parts.back();

  if (last.owner == nullptr)
    m_last->end -= length;

  last.length  -= length;
  m_end_offset -= length;

  if (last.length == 0)
    m_parts.pop_back();
}

void
UtpSendQueue::release_before(uint64_t offset) {
  while (!m_parts.empty() && m_parts.front().offset < offset) {
    auto& first = m_parts.front();
    auto  size  = std::min<uint64_t>(first.length, offset - first.offset);

    if (first.owner == nullptr) {
      m_first->begin += size;

      if (m_first->begin == m_first->end) {
        m_pool->put(std::exchange(m_first, m_first->next));

        if (m_first == nullptr)
          m_last = nullptr;
      }
    }

    first.offset += size;
    first.data   += size;
    first.length -= size;

    if (first.length == 0)
      m_parts.pop_front();
  }
}

void
UtpSendQueue::clear() {
  m_parts.clear();

  while (m_first != nullptr)
    m_pool->put(std::exchange(m_first, m_first->next));

  m_last = nullptr;
}

void
UtpSendQueue::find(uint64_t offset, size_t length, std::vector<iovec>& parts) const {
  if (offset < begin_offset() || offset + length > m_end_offset)
    throw internal_error("UtpSendQueue::find() bytes that are not in the queue.");

  if (length == 0)
    return;

  auto itr = std::upper_bound(m_parts.begin(), m_parts.end(), offset, [](uint64_t value, const Part& part) { return value < part.offset; });

  for (--itr; length != 0; ++itr) {
    auto skip = offset - itr->offset;
    auto size = std::min<uint64_t>(length, itr->length - skip);

    parts.push_back(iovec{ const_cast<uint8_t*>(itr->data) + skip, size });

    offset += size;
    length -= size;
  }
}

bool
UtpSendQueue::copy(std::vector<uint8_t>& bytes) const {
  bytes.resize(m_end_offset - begin_offset());

  for (const auto& part : m_parts)
    if (!copy_mapped_memory(bytes.data() + (part.offset - begin_offset()), part.data, part.length))
      return false;

  return true;
}

} // namespace torrent::net

#endif
