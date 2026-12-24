#include "config.h"

#include "test_merkle.h"

#include <algorithm>
#include <string>

#include "torrent/utils/string_manip.h"
#include "utils/merkle.h"

CPPUNIT_TEST_SUITE_NAMED_REGISTRATION(test_merkle, "data");

using torrent::utils::transform_to_hex_str;

namespace {

constexpr uint32_t piece_length = 1 << 16;
constexpr uint32_t piece_height = 2;

std::string
create_data(uint32_t size) {
  std::string data(size, '\0');

  for (uint32_t i = 0; i < size; i++)
    data[i] = static_cast<char>(i * 7 + (i >> 14));

  return data;
}

torrent::Sha256Digest
hash_data(const char* data, uint32_t length, uint32_t height) {
  torrent::MerkleHash hash(height);

  hash.init();
  hash.update(data, length);
  return hash.final();
}

std::string
file_root(uint32_t size) {
  auto data = create_data(size);

  if (size <= piece_length) {
    auto height = torrent::merkle_height((size + torrent::merkle_block_size - 1) / torrent::merkle_block_size);
    return transform_to_hex_str(hash_data(data.data(), size, height));
  }

  torrent::MerkleRoot root(piece_height);

  for (uint32_t position = 0; position < size; position += piece_length)
    root.insert(hash_data(data.data() + position, std::min(piece_length, size - position), piece_height));

  return transform_to_hex_str(root.root(torrent::merkle_height(root.size())));
}

} // namespace

void
test_merkle::test_height() {
  CPPUNIT_ASSERT_EQUAL(uint32_t{0}, torrent::merkle_height(0));
  CPPUNIT_ASSERT_EQUAL(uint32_t{0}, torrent::merkle_height(1));
  CPPUNIT_ASSERT_EQUAL(uint32_t{1}, torrent::merkle_height(2));
  CPPUNIT_ASSERT_EQUAL(uint32_t{2}, torrent::merkle_height(3));
  CPPUNIT_ASSERT_EQUAL(uint32_t{2}, torrent::merkle_height(4));
  CPPUNIT_ASSERT_EQUAL(uint32_t{3}, torrent::merkle_height(5));
}

void
test_merkle::test_padding() {
  CPPUNIT_ASSERT_EQUAL(std::string(64, '0'), transform_to_hex_str(torrent::merkle_padding(0)));
  CPPUNIT_ASSERT(torrent::merkle_padding(1) == torrent::merkle_parent(torrent::merkle_padding(0), torrent::merkle_padding(0)));
  CPPUNIT_ASSERT(torrent::merkle_padding(5) == torrent::MerkleRoot().root(5));
  CPPUNIT_ASSERT(torrent::merkle_padding(5) == torrent::MerkleRoot(2).root(3));
}

// The roots are from the reference torrent creator of BEP 52.
void
test_merkle::test_file_smaller_than_piece() {
  CPPUNIT_ASSERT_EQUAL(std::string("6e340b9cffb37a989ca544e6bb780a2c78901d3fb33738768511a30617afa01d"), file_root(1));
  CPPUNIT_ASSERT_EQUAL(std::string("582bf46c154f087f3ba98b298fbe978c18f8b60cae2d67d7cb5c233396744125"), file_root(16384));
  CPPUNIT_ASSERT_EQUAL(std::string("9ca50d170fb77fee536d8a214f872ba216bdf9b438be43526da85832e223d2b8"), file_root(16385));
  CPPUNIT_ASSERT_EQUAL(std::string("dd2e226c1ab9f1ac3eac501a76bc4d15d401bec4132d107d386b6a4252263222"), file_root(40000));
  CPPUNIT_ASSERT_EQUAL(std::string("df06bec3003673be00225c45a1491ef2fa1ca7d4023fd6af29eaae4afb3abc6c"), file_root(65536));
}

void
test_merkle::test_file_with_piece_layer() {
  CPPUNIT_ASSERT_EQUAL(std::string("4110e80079907dfb5b14c20ad73eb519a8dbd1bf91575d344d10c309bad1ca31"), file_root(65537));
  CPPUNIT_ASSERT_EQUAL(std::string("5fa9e71e3a888c7c13325613618e3f11de4d8944ed7cf5bc956721aa582aeb64"), file_root(5 * 65536 + 20000));
}

// The data of a chunk is mapped in parts of any size.
void
test_merkle::test_update_in_parts() {
  auto data = create_data(piece_length);
  auto root = hash_data(data.data(), data.size(), piece_height);

  for (uint32_t part : {1000, 16383, 16385, 40000}) {
    torrent::MerkleHash hash(piece_height);
    hash.init();

    for (uint32_t position = 0; position < piece_length; position += part)
      hash.update(data.data() + position, std::min(part, piece_length - position));

    CPPUNIT_ASSERT(hash.final() == root);
  }
}

void
test_merkle::test_too_many_nodes() {
  torrent::MerkleRoot root;

  for (int i = 0; i < 5; i++)
    root.insert(torrent::Sha256Digest{});

  CPPUNIT_ASSERT_THROW(root.root(2), torrent::internal_error);
  CPPUNIT_ASSERT_THROW(root.root(torrent::merkle_max_layers), torrent::internal_error);
  CPPUNIT_ASSERT(root.root(3) == torrent::merkle_padding(3));
}
