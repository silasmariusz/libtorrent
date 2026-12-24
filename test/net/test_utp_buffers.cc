#include "config.h"

#ifdef USE_UTP

#include "test/net/test_utp_buffers.h"

#include <random>
#include <string>

#include "net/utp_buffers.h"
#include "torrent/exceptions.h"

CPPUNIT_TEST_SUITE_NAMED_REGISTRATION(test_utp_buffers, "net");

using torrent::net::UtpBlockPool;
using torrent::net::UtpSendQueue;

namespace {

std::string
random_bytes(std::mt19937& random, size_t length) {
  std::string bytes(length, '\0');

  for (auto& byte : bytes)
    byte = random();

  return bytes;
}

const uint8_t*
data_of(const std::string& bytes) {
  return reinterpret_cast<const uint8_t*>(bytes.data());
}

// Writes everything, as UtpStream::send() does.
void
append_all(UtpSendQueue& queue, const uint8_t* data, size_t length, const UtpSendQueue::owner_type& owner) {
  while (length != 0) {
    auto added = queue.append(data, length, owner);

    CPPUNIT_ASSERT(added != 0 && added <= length);

    data   += added;
    length -= added;
  }
}

std::string
read(const UtpSendQueue& queue, uint64_t offset, size_t length) {
  std::vector<iovec> parts;
  std::string        bytes;

  queue.find(offset, length, parts);

  for (const auto& part : parts)
    bytes.append(static_cast<const char*>(part.iov_base), part.iov_len);

  return bytes;
}

} // namespace

void
test_utp_buffers::test_shared_bytes_stay_in_place() {
  std::mt19937 random(1);
  UtpBlockPool pool;
  UtpSendQueue queue(&pool);

  auto chunk = std::make_shared<const std::string>(random_bytes(random, 65536));

  append_all(queue, data_of(*chunk), 16384, chunk);
  append_all(queue, data_of(*chunk) + 16384, 16384, chunk);

  // Two pieces that follow each other in the chunk are one part.
  std::vector<iovec> parts;
  queue.find(16000, 1400, parts);

  CPPUNIT_ASSERT_EQUAL(size_t{1}, parts.size());
  CPPUNIT_ASSERT(parts.front().iov_base == chunk->data() + 16000);
  CPPUNIT_ASSERT_EQUAL(size_t{1400}, parts.front().iov_len);
}

void
test_utp_buffers::test_owner_is_held_until_acknowledged() {
  std::mt19937 random(2);
  UtpBlockPool pool;
  UtpSendQueue queue(&pool);

  auto chunk = std::make_shared<const std::string>(random_bytes(random, 16384));
  auto watch = std::weak_ptr<const std::string>(chunk);

  append_all(queue, data_of(*chunk), chunk->size(), chunk);
  chunk.reset();

  queue.release_before(16383);
  CPPUNIT_ASSERT(!watch.expired());
  CPPUNIT_ASSERT_EQUAL(uint64_t{16383}, queue.begin_offset());

  queue.release_before(16384);
  CPPUNIT_ASSERT(watch.expired());
  CPPUNIT_ASSERT(queue.empty());
}

void
test_utp_buffers::test_bytes_without_owner_are_copied() {
  std::mt19937 random(3);
  UtpBlockPool pool;
  UtpSendQueue queue(&pool);

  auto bytes    = random_bytes(random, 50000);
  auto original = bytes;

  append_all(queue, data_of(bytes), bytes.size(), nullptr);
  bytes.assign(bytes.size(), '\0');

  CPPUNIT_ASSERT(read(queue, 0, original.size()) == original);
}

void
test_utp_buffers::test_missing_range_throws() {
  UtpBlockPool pool;
  UtpSendQueue queue(&pool);

  std::string bytes(100, 'x');
  append_all(queue, data_of(bytes), bytes.size(), nullptr);
  queue.release_before(10);

  CPPUNIT_ASSERT_THROW(read(queue, 9, 1), torrent::internal_error);
  CPPUNIT_ASSERT_THROW(read(queue, 99, 2), torrent::internal_error);
  CPPUNIT_ASSERT(read(queue, 10, 90) == std::string(90, 'x'));
}

// Any order of writes, partly taken writes, acknowledgements and resent packets gives back the bytes of the stream.
void
test_utp_buffers::test_random_operations() {
  std::mt19937 random(4);
  UtpBlockPool pool;
  UtpSendQueue queue(&pool);

  std::string stream;
  uint64_t    acknowledged = 0;

  for (int i = 0; i != 20000; ++i) {
    auto below = [&random](size_t limit) { return static_cast<size_t>(random() % limit); };

    switch (below(4)) {
    case 0:
    case 1: {
      auto bytes = std::make_shared<const std::string>(random_bytes(random, 1 + below(below(2) ? 100 : 20000)));
      auto added = queue.append(data_of(*bytes), bytes->size(), below(2) ? bytes : nullptr);
      auto taken = below(3) ? added : below(added + 1);

      queue.remove_last(added - taken);
      stream.append(*bytes, 0, taken);
      break;
    }
    case 2:
      acknowledged += below(stream.size() - acknowledged + 1);
      queue.release_before(acknowledged);
      break;

    default:
      if (acknowledged != stream.size()) {
        auto offset = acknowledged + below(stream.size() - acknowledged);
        auto length = std::min<size_t>(1400, stream.size() - offset);

        CPPUNIT_ASSERT(read(queue, offset, length) == stream.substr(offset, length));
      }
    }

    CPPUNIT_ASSERT_EQUAL(uint64_t{stream.size()}, queue.end_offset());
    CPPUNIT_ASSERT_EQUAL(acknowledged, queue.begin_offset());
  }
}

#endif
