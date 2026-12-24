#include "config.h"

#ifdef USE_UTP

#include "test/net/test_utp_buffers.h"

#include <cstdio>
#include <cstring>
#include <random>
#include <string>
#include <sys/mman.h>
#include <unistd.h>

#include "net/utp_buffers.h"
#include "torrent/exceptions.h"

CPPUNIT_TEST_SUITE_NAMED_REGISTRATION(test_utp_buffers, "net");

using torrent::net::UtpBlockPool;
using torrent::net::UtpReceiveQueue;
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
test_utp_buffers::test_received_bytes_keep_their_order() {
  std::mt19937    random(1);
  UtpBlockPool    pool;
  UtpReceiveQueue queue(&pool);

  std::string written, read_back;

  for (int i = 0; i != 2000; ++i) {
    auto bytes = random_bytes(random, random() % 3000);

    queue.append(data_of(bytes), bytes.size());
    written += bytes;

    std::string buffer(random() % 20000, '\0');
    auto        size = queue.read(buffer.data(), buffer.size());

    CPPUNIT_ASSERT(size == buffer.size() || queue.empty());

    read_back.append(buffer, 0, size);
    CPPUNIT_ASSERT_EQUAL(written.size() - read_back.size(), queue.size());
  }

  std::string rest(queue.size(), '\0');

  CPPUNIT_ASSERT_EQUAL(rest.size(), queue.read(rest.data(), rest.size()));
  CPPUNIT_ASSERT(queue.empty());
  CPPUNIT_ASSERT(written == read_back + rest);
}

// The second page of the mapping has no room in its file, as on a full disk: a plain copy into it raises SIGBUS.
void
test_utp_buffers::test_read_into_a_full_disk() {
  const size_t page_size = sysconf(_SC_PAGESIZE);
  auto*        file      = std::tmpfile();

  CPPUNIT_ASSERT(file != nullptr);
  CPPUNIT_ASSERT_EQUAL(0, ftruncate(fileno(file), page_size));

  auto* memory = mmap(nullptr, 2 * page_size, PROT_READ | PROT_WRITE, MAP_SHARED, fileno(file), 0);
  std::fclose(file);

  CPPUNIT_ASSERT(memory != MAP_FAILED);

  UtpBlockPool    pool;
  UtpReceiveQueue queue(&pool);
  std::string     bytes(page_size, 'x');

  queue.append(data_of(bytes), bytes.size());

  CPPUNIT_ASSERT_EQUAL(size_t{0}, queue.read(static_cast<char*>(memory) + page_size, page_size));
  CPPUNIT_ASSERT_EQUAL(page_size, queue.size());

  CPPUNIT_ASSERT_EQUAL(page_size, queue.read(memory, page_size));
  CPPUNIT_ASSERT(queue.empty());
  CPPUNIT_ASSERT_EQUAL(0, std::memcmp(memory, bytes.data(), page_size));

  munmap(memory, 2 * page_size);
}

// The file of the bytes was truncated after it was mapped.
void
test_utp_buffers::test_send_from_a_truncated_file() {
  const size_t page_size = sysconf(_SC_PAGESIZE);
  auto*        file      = std::tmpfile();

  CPPUNIT_ASSERT(file != nullptr);
  CPPUNIT_ASSERT_EQUAL(0, ftruncate(fileno(file), page_size));

  auto* memory = static_cast<uint8_t*>(mmap(nullptr, page_size, PROT_READ, MAP_SHARED, fileno(file), 0));
  auto  owner  = std::make_shared<int>();

  CPPUNIT_ASSERT(memory != MAP_FAILED);

  UtpBlockPool         pool;
  UtpSendQueue         queue(&pool);
  std::vector<uint8_t> bytes;

  CPPUNIT_ASSERT_EQUAL(size_t{100}, queue.append(memory, 100, owner));
  CPPUNIT_ASSERT_EQUAL(size_t{3000}, queue.append(memory + 100, 3000, owner));
  CPPUNIT_ASSERT(queue.copy(bytes));
  CPPUNIT_ASSERT_EQUAL(size_t{3100}, bytes.size());

  CPPUNIT_ASSERT_EQUAL(0, ftruncate(fileno(file), 0));

  CPPUNIT_ASSERT_EQUAL(size_t{}, queue.append(memory, 100, owner));
  CPPUNIT_ASSERT_EQUAL(uint64_t{3100}, queue.end_offset());
  CPPUNIT_ASSERT(!queue.copy(bytes));

  std::fclose(file);
  munmap(memory, page_size);
}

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
test_utp_buffers::test_nothing_is_found_in_an_empty_queue() {
  UtpBlockPool pool;
  UtpSendQueue queue(&pool);

  std::vector<iovec> parts;
  queue.find(0, 0, parts);

  CPPUNIT_ASSERT(parts.empty());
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
