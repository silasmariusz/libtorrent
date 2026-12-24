// The bytes of a uTP stream on their way in and out.

#ifndef LIBTORRENT_NET_UTP_BUFFERS_H
#define LIBTORRENT_NET_UTP_BUFFERS_H

#include <cinttypes>
#include <cstddef>
#include <deque>
#include <memory>
#include <utility>
#include <vector>
#include <sys/uio.h>

namespace torrent::net {

struct UtpBlock {
  static constexpr size_t size = (16 << 10) - 16;

  UtpBlock* next{};
  uint32_t  begin{};
  uint32_t  end{};
  uint8_t   data[size];
};

class UtpBlockPool {
public:
  static constexpr size_t max_free = 256;

  UtpBlockPool() = default;
  ~UtpBlockPool();

  UtpBlock*           get();
  void                put(UtpBlock* block);

private:
  UtpBlockPool(const UtpBlockPool&) = delete;
  UtpBlockPool& operator=(const UtpBlockPool&) = delete;

  UtpBlock*           m_free{};
  size_t              m_free_count{};
};

// What arrived in a stream and was not read yet.
class UtpReceiveQueue {
public:
  UtpReceiveQueue(UtpBlockPool* pool);
  ~UtpReceiveQueue();

  bool                empty() const;
  size_t              size() const;

  void                append(const uint8_t* data, size_t length);

  // Moves up to 'length' bytes to 'buffer', most often a piece in a mapped file, and returns how many. Fewer than there
  // are, or none, when the buffer cannot be written as the disk is full.
  size_t              read(void* buffer, size_t length);

private:
  UtpReceiveQueue(const UtpReceiveQueue&) = delete;
  UtpReceiveQueue& operator=(const UtpReceiveQueue&) = delete;

  UtpBlockPool*       m_pool;
  UtpBlock*           m_first{};
  UtpBlock*           m_last{};
  size_t              m_size{};
};

// Everything that was written to a stream and that the peer has not acknowledged. libutp keeps only the headers of its
// packets and asks for the payload by its place in the stream each time it sends one.
//
// Torrent data is not copied: the queue refers to it and holds its owner. The rest goes into blocks.
class UtpSendQueue {
public:
  using owner_type = std::shared_ptr<const void>;

  // Less than this is copied, so that a packet never consists of many small parts.
  static constexpr size_t shared_min = 2048;

  UtpSendQueue(UtpBlockPool* pool);
  ~UtpSendQueue();

  bool                empty() const;

  // Places in the stream.
  uint64_t            begin_offset() const;
  uint64_t            end_offset() const;

  // Returns how many bytes were added, which may be less than 'length', and is 0 when the file they are in cannot be read.
  // Without an owner they are copied.
  size_t              append(const uint8_t* data, size_t length, const owner_type& owner);

  // Takes back the last bytes of the latest append().
  void                remove_last(size_t length);

  void                release_before(uint64_t offset);
  void                clear();

  // Adds the parts that make up the given range.
  void                find(uint64_t offset, size_t length, std::vector<iovec>& parts) const;

  // Copies everything. Returns false when a file that holds some of it cannot be read.
  bool                copy(std::vector<uint8_t>& bytes) const;

private:
  UtpSendQueue(const UtpSendQueue&) = delete;
  UtpSendQueue& operator=(const UtpSendQueue&) = delete;

  struct Part {
    uint64_t          offset;
    const uint8_t*    data;
    size_t            length;
    owner_type        owner;        // Null when the bytes are in a block.
  };

  bool                continues_last(const uint8_t* data, const owner_type& owner) const;
  void                add_part(const uint8_t* data, size_t length, const owner_type& owner);

  UtpBlockPool*       m_pool;
  std::deque<Part>    m_parts;
  uint64_t            m_end_offset{};

  UtpBlock*           m_first{};
  UtpBlock*           m_last{};
};

inline UtpReceiveQueue::UtpReceiveQueue(UtpBlockPool* pool) : m_pool(pool) {}

inline bool   UtpReceiveQueue::empty() const { return m_size == 0; }
inline size_t UtpReceiveQueue::size() const  { return m_size; }

inline UtpSendQueue::UtpSendQueue(UtpBlockPool* pool) : m_pool(pool) {}
inline UtpSendQueue::~UtpSendQueue() { clear(); }

inline bool     UtpSendQueue::empty() const      { return m_parts.empty(); }
inline uint64_t UtpSendQueue::end_offset() const { return m_end_offset; }

inline uint64_t
UtpSendQueue::begin_offset() const {
  if (m_parts.empty())
    return m_end_offset;

  return m_parts.front().offset;
}

} // namespace torrent::net

#endif
