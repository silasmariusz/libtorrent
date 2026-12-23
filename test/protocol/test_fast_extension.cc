#include "config.h"

#include "test/protocol/test_fast_extension.h"

#include <fcntl.h>
#include <string>
#include <sys/socket.h>
#include <unistd.h>

#include "download/chunk_selector.h"
#include "download/download_context.h"
#include "download/download_protocol.h"
#include "net/throttle_list.h"
#include "protocol/extensions.h"
#include "protocol/handshake.h"
#include "protocol/peer_connection_leech.h"
#include "protocol/protocol_base.h"
#include "test/helpers/network.h"
#include "torrent/data/block_list.h"
#include "torrent/exceptions.h"
#include "torrent/peer/peer_info.h"

CPPUNIT_TEST_SUITE_REGISTRATION(test_fast_extension);

namespace {

using torrent::Piece;
using torrent::ProtocolBase;

// Handshake sets a peer's reserved bytes; a test reaches them through a subclass.
class remote_peer : public torrent::PeerInfo {
public:
  remote_peer() : PeerInfo(wrap_ai_get_first_sa("1.2.3.4", "5000").get()) {}

  explicit remote_peer(bool fast) : remote_peer() { set_options()[7] = fast ? 0x04 : 0x00; }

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

constexpr uint32_t chunk_count = 12;
constexpr uint32_t block_size  = 1 << 14;
constexpr uint32_t chunk_size  = 4 * block_size;

const std::string have_all_message  = bytes("\0\0\0\x01\x0e");
const std::string have_none_message = bytes("\0\0\0\x01\x0f");

// A download with twelve chunks and no files, and the socket pair its one peer is connected with.
struct download_with_peer {
  download_with_peer() : download(&context) {
    auto* completed = const_cast<torrent::Bitfield*>(download.file_list()->bitfield());

    completed->set_size_bits(chunk_count);
    completed->allocate();
    completed->unset_all();

    download.delegator()->slot_chunk_find() = [](auto*) { return torrent::ChunkSelector::find_result{0, false}; };
    download.delegator()->slot_chunk_size() = [](uint32_t) { return chunk_size; };

    download.delegator()->transfer_list()->slot_queued()   = [](uint32_t) {};
    download.delegator()->transfer_list()->slot_canceled() = [](uint32_t) {};

    CPPUNIT_ASSERT(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
    CPPUNIT_ASSERT(::fcntl(fds[0], F_SETFL, ::fcntl(fds[0], F_GETFL) | O_NONBLOCK) == 0);
  }

  ~download_with_peer() {
    ::close(fds[0]);
    ::close(fds[1]);
  }

  void peer_sends(const std::string& message) {
    CPPUNIT_ASSERT_EQUAL(ssize_t(message.size()), ::send(fds[1], message.data(), message.size(), 0));
  }

  torrent::download::DownloadContext context;
  torrent::DownloadProtocol          download;
  int                                fds[2];
};

// A handshake that has read the peer's reserved bytes and is still sending its own bitfield.
class handshake : public torrent::Handshake {
public:
  handshake(download_with_peer& rig, remote_peer& peer) {
    m_download          = &rig.download;
    m_peerInfo          = &peer;
    m_upload_throttle   = &m_throttle;
    m_download_throttle = &m_throttle;
    m_writePos          = 0;
    m_state             = READ_MESSAGE;

    set_file_descriptor(rig.fds[0]);
    torrent::this_thread::poll()->open(this);
    torrent::this_thread::poll()->insert_read(this);
  }

  ~handshake() override {
    torrent::this_thread::poll()->remove_and_close(this);
    reset_file_descriptor();
  }

  bool is_read_done() const { return m_readDone; }

  void read_have_message(const std::string& message) {
    m_readBuffer.write_range(message.begin(), message.end());
    read_have_all_or_none();
  }

private:
  torrent::ThrottleList m_throttle;
};

class leech_connection : public torrent::PeerConnection<torrent::download::Download::CONNECTION_LEECH> {
public:
  leech_connection(download_with_peer& rig, remote_peer& peer) {
    m_download   = &rig.download;
    m_peerInfo   = &peer;
    m_extensions = new torrent::ProtocolExtension;

    m_up.protocol->set_throttle(&m_throttle);
    m_down.protocol->set_throttle(&m_throttle);
    m_peer_chunks.upload_throttle()->set_list_iterator(m_throttle.end());
    m_peer_chunks.download_throttle()->set_list_iterator(m_throttle.end());

    m_peer_chunks.set_peer_info(&peer);
    m_peer_chunks.bitfield()->set_size_bits(chunk_count);
    m_peer_chunks.bitfield()->allocate();
    m_peer_chunks.bitfield()->unset_all();

    request_list()->set_delegator(m_download->delegator());
    request_list()->set_peer_chunks(&m_peer_chunks);

    set_file_descriptor(rig.fds[0]);
    torrent::this_thread::poll()->open(this);
  }

  ~leech_connection() override {
    request_list()->clear();
    m_download->delegator()->transfer_list()->clear();

    torrent::this_thread::poll()->remove_and_close(this);
    reset_file_descriptor();
  }

  using PeerConnectionBase::read_fast_message;

  ProtocolBase* down_protocol() { return m_down.protocol.get(); }

private:
  torrent::ThrottleList m_throttle;
};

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

void
test_fast_extension::test_handshake_reads_have_all() {
  download_with_peer rig;
  remote_peer        peer(true);
  handshake          incoming(rig, peer);

  rig.peer_sends(have_all_message);
  incoming.event_read();

  CPPUNIT_ASSERT(incoming.is_read_done());
  CPPUNIT_ASSERT_EQUAL(chunk_count, uint32_t(incoming.bitfield()->size_bits()));
  CPPUNIT_ASSERT(incoming.bitfield()->is_all_set());
  CPPUNIT_ASSERT_EQUAL(uint32_t{0}, incoming.unread_size());
}

void
test_fast_extension::test_handshake_reads_have_none() {
  download_with_peer rig;
  remote_peer        peer(true);
  handshake          incoming(rig, peer);

  rig.peer_sends(have_none_message);
  incoming.event_read();

  CPPUNIT_ASSERT(incoming.is_read_done());
  CPPUNIT_ASSERT_EQUAL(chunk_count, uint32_t(incoming.bitfield()->size_bits()));
  CPPUNIT_ASSERT(incoming.bitfield()->is_all_unset());
  CPPUNIT_ASSERT_EQUAL(uint32_t{0}, incoming.unread_size());
}

void
test_fast_extension::test_handshake_refuses_wrong_length_and_second_bitfield() {
  download_with_peer rig;
  remote_peer        peer(true);

  {
    handshake incoming(rig, peer);
    CPPUNIT_ASSERT_THROW(incoming.read_have_message(bytes("\0\0\0\x02\x0e")), torrent::network_error);
  }

  handshake incoming(rig, peer);
  incoming.read_have_message(have_none_message);
  CPPUNIT_ASSERT_THROW(incoming.read_have_message(have_all_message), torrent::network_error);
}

void
test_fast_extension::test_handshake_leaves_have_all_without_support() {
  download_with_peer rig;
  remote_peer        peer(false);
  handshake          incoming(rig, peer);

  // Left in the buffer for the connection, which closes on it.
  rig.peer_sends(have_all_message);
  incoming.event_read();

  CPPUNIT_ASSERT(incoming.is_read_done());
  CPPUNIT_ASSERT(incoming.bitfield()->is_all_unset());
  CPPUNIT_ASSERT_EQUAL(uint32_t{5}, incoming.unread_size());
}

void
test_fast_extension::test_rejected_request_frees_block() {
  download_with_peer rig;
  remote_peer        peer(true);
  leech_connection   connection(rig, peer);

  auto requested = connection.request_list()->delegate(2);
  CPPUNIT_ASSERT_EQUAL(size_t{2}, requested.size());
  CPPUNIT_ASSERT_EQUAL(size_t{2}, connection.request_list()->queued_size());

  auto& blocks = **rig.download.delegator()->transfer_list()->find(0);
  CPPUNIT_ASSERT(!blocks[0].is_stalled() && !blocks[1].is_stalled());

  rig.peer_sends(bytes("\0\0\0\x0d\x10" "\0\0\0\0" "\0\0\0\0" "\0\0\x40\0"));
  connection.event_read();

  CPPUNIT_ASSERT_EQUAL(size_t{1}, connection.request_list()->queued_size());
  CPPUNIT_ASSERT(blocks[0].is_stalled() && !blocks[1].is_stalled());

  // The peer had already answered this one: nothing to do.
  rig.peer_sends(bytes("\0\0\0\x0d\x10" "\0\0\0\0" "\0\0\0\0" "\0\0\x40\0"));
  connection.event_read();

  CPPUNIT_ASSERT_EQUAL(size_t{1}, connection.request_list()->queued_size());
}

void
test_fast_extension::test_suggest_and_allowed_fast_are_read() {
  download_with_peer rig;
  remote_peer        peer(true);
  leech_connection   connection(rig, peer);

  // The second message comes in two parts.
  rig.peer_sends(bytes("\0\0\0\x05\x0d" "\0\0\0\x03" "\0\0\0\x05\x11" "\0\0"));
  connection.event_read();
  CPPUNIT_ASSERT(connection.down_protocol()->buffer()->remaining() != 0);

  rig.peer_sends(bytes("\0\x04"));
  connection.event_read();
  CPPUNIT_ASSERT(connection.down_protocol()->last_command() == ProtocolBase::ALLOWED_FAST);
  CPPUNIT_ASSERT(connection.down_protocol()->buffer()->remaining() == 0);
}

void
test_fast_extension::test_late_have_none() {
  download_with_peer rig;
  remote_peer        peer(true);
  leech_connection   connection(rig, peer);

  // Sent by a peer that just got the metadata of a magnet link.
  CPPUNIT_ASSERT(connection.read_fast_message(ProtocolBase::HAVE_NONE));

  connection.peer_chunks()->bitfield()->set(3);
  CPPUNIT_ASSERT_THROW(connection.read_fast_message(ProtocolBase::HAVE_NONE), torrent::communication_error);
  CPPUNIT_ASSERT_THROW(connection.read_fast_message(ProtocolBase::HAVE_ALL), torrent::communication_error);
}

void
test_fast_extension::test_message_without_support_closes() {
  download_with_peer rig;
  remote_peer        peer(false);
  leech_connection   connection(rig, peer);

  for (auto command : {ProtocolBase::SUGGEST_PIECE, ProtocolBase::HAVE_ALL, ProtocolBase::HAVE_NONE,
                       ProtocolBase::REJECT_REQUEST, ProtocolBase::ALLOWED_FAST})
    CPPUNIT_ASSERT_THROW(connection.read_fast_message(command), torrent::communication_error);
}
