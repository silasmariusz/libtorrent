#include "config.h"

#include "test/protocol/test_fast_extension.h"

#include <string>

#include "protocol/protocol_base.h"
#include "test/helpers/network.h"
#include "torrent/peer/peer_info.h"

CPPUNIT_TEST_SUITE_REGISTRATION(test_fast_extension);

namespace {

using torrent::Piece;
using torrent::ProtocolBase;

// Handshake sets a peer's reserved bytes; a test reaches them through a subclass.
class remote_peer : public torrent::PeerInfo {
public:
  remote_peer() : PeerInfo(wrap_ai_get_first_sa("1.2.3.4", "5000").get()) {}

  using PeerInfo::set_options;
};

std::string
written_bytes(ProtocolBase& protocol) {
  return std::string(reinterpret_cast<const char*>(protocol.buffer()->position()), protocol.buffer()->remaining());
}

template <size_t Size>
std::string
bytes(const char (&literal)[Size]) {
  return std::string(literal, Size - 1);
}

} // namespace

void
test_fast_extension::test_peer_support() {
  remote_peer peer;

  CPPUNIT_ASSERT(!peer.supports_fast());

  peer.set_options()[7] = 0x01; // DHT only
  CPPUNIT_ASSERT(!peer.supports_fast());

  peer.set_options()[7] = 0x05;
  CPPUNIT_ASSERT(peer.supports_fast());
  CPPUNIT_ASSERT(peer.supports_dht());
}

void
test_fast_extension::test_write_have_all_and_have_none() {
  ProtocolBase protocol;

  protocol.write_have_all();
  CPPUNIT_ASSERT(protocol.last_command() == ProtocolBase::HAVE_ALL);

  protocol.write_have_none();
  CPPUNIT_ASSERT(protocol.last_command() == ProtocolBase::HAVE_NONE);

  CPPUNIT_ASSERT(written_bytes(protocol) == bytes("\0\0\0\x01\x0e" "\0\0\0\x01\x0f"));
}

void
test_fast_extension::test_write_and_read_reject_request() {
  ProtocolBase protocol;
  protocol.write_reject_request(Piece(0x01020304, 0x4000, 0x2000));

  CPPUNIT_ASSERT(protocol.last_command() == ProtocolBase::REJECT_REQUEST);
  CPPUNIT_ASSERT(written_bytes(protocol) == bytes("\0\0\0\x0d\x10" "\x01\x02\x03\x04" "\0\0\x40\0" "\0\0\x20\0"));

  CPPUNIT_ASSERT(protocol.buffer()->read_32() == 13);
  CPPUNIT_ASSERT(protocol.buffer()->read_8() == ProtocolBase::REJECT_REQUEST);
  CPPUNIT_ASSERT(protocol.can_read_reject_request_body());
  CPPUNIT_ASSERT(protocol.read_request() == Piece(0x01020304, 0x4000, 0x2000));
  CPPUNIT_ASSERT(!protocol.can_read_reject_request_body());
}
