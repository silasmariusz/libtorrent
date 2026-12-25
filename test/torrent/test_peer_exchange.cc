#include "config.h"

#include "test_peer_exchange.h"

#include <algorithm>
#include <arpa/inet.h>
#include <memory>
#include <string>
#include <sys/socket.h>
#include <unistd.h>
#include <vector>

#include "manager.h"
#include "download/available_list.h"
#include "download/download_core.h"
#include "download/download_protocol.h"
#include "download/peer_exchange.h"
#include "helpers/test_main_thread.h"
#include "protocol/handshake.h"
#include "protocol/handshake_manager.h"
#include "protocol/peer_connection_base.h"
#include "torrent/download/download.h"
#include "torrent/download_info.h"
#include "torrent/net/address_info.h"
#include "torrent/object.h"
#include "torrent/peer/connection_list.h"
#include "torrent/peer/peer_list.h"
#include "torrent/runtime/client_config.h"
#include "torrent/runtime/download_manager.h"
#include "torrent/runtime/network_config.h"
#include "torrent/runtime/socket_manager.h"
#include "torrent/system/thread.h"
#include "torrent/torrent.h"

CPPUNIT_TEST_SUITE_NAMED_REGISTRATION(test_peer_exchange, "torrent");

namespace {

// A torrent of one piece, open and active.
struct active_download {
  active_download(bool is_private) {
    auto  object = std::make_unique<torrent::Object>(torrent::Object::create_map());
    auto& keys   = object->insert_key("info", torrent::Object::create_map());
    keys.insert_key("name", std::string("lists"));
    keys.insert_key("length", int64_t{1});
    keys.insert_key("piece length", int64_t{16384});
    keys.insert_key("pieces", std::string(20, '\x01'));

    if (is_private)
      keys.insert_key("private", int64_t{1});

    download = torrent::runtime::download_manager()->add_new(std::move(object), 0);
    core     = download.ptr();

    download.open();
    core->info()->set_flags(torrent::DownloadInfo::flag_active);
  }

  ~active_download() {
    auto* connections = core->main()->connection_list();

    torrent::manager->handshake_manager()->clear();
    connections->erase_remaining(connections->begin(), torrent::ConnectionList::disconnect_quick);
    core->info()->unset_flags(torrent::DownloadInfo::flag_active);
    download.close();
    torrent::runtime::download_manager()->remove(download);
  }

  void     tick()       { core->main()->peer_exchange()->receive_tick(); }

  uint32_t known_peers() { return core->main()->peer_list()->available_list()->size(); }

  torrent::download::Download      download;
  torrent::download::DownloadCore* core{};
};

// The address with port 6881 as it stands in a list.
std::string
compact_address(const std::string& ip) {
  char addr[16];
  bool is_v6 = ip.find(':') != std::string::npos;
  CPPUNIT_ASSERT_EQUAL(1, ::inet_pton(is_v6 ? AF_INET6 : AF_INET, ip.c_str(), addr));

  return std::string(addr, is_v6 ? 16 : 4) + "\x1a\xe1";
}

// A peer on the other end of a socket pair. It calls in, sends the handshakes and says it listens on port 6881.
struct wire_peer {
  wire_peer(torrent::download::DownloadCore* core, const std::string& ip) : address(ip) {
    int sockets[2];
    CPPUNIT_ASSERT_EQUAL(0, ::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, sockets));
    fd = sockets[1];

    auto sa = torrent::ai_get_first_sa(ip.c_str(), "40104");

    auto  handshake = std::make_unique<torrent::Handshake>();
    auto* ptr       = handshake.get();
    CPPUNIT_ASSERT(torrent::runtime::socket_manager()->open_event_or_cleanup(ptr, torrent::runtime::category_generic, [&] {
        torrent::manager->handshake_manager()->add_incoming(handshake, sockets[0], sa.get());
      }, {}));

    std::string message = "\x13" "BitTorrent protocol" + std::string("\0\0\0\0\0\x10\0\0", 8) + core->info()->hash().str();
    message += "-XX0001-" + std::string(12 - ip.size(), '.') + ip;

    const std::string extensions = "d1:md6:ut_pexi1ee1:pi6881ee";
    message += std::string("\0\0\0", 3) + static_cast<char>(extensions.size() + 2) + std::string("\x14\0", 2) + extensions;
    message += std::string("\0\0\0\x02\x05\0", 6);
    CPPUNIT_ASSERT_EQUAL(static_cast<ssize_t>(message.size()), ::write(fd, message.data(), message.size()));

    auto* connections = core->main()->connection_list();
    auto  size        = connections->size();

    for (int i = 0; i < 4 && connections->size() == size; i++) {
      ptr->event_read();

      if (connections->size() == size)
        ptr->event_write();
    }

    CPPUNIT_ASSERT_EQUAL(size + 1, connections->size());
    connection = (*(connections->end() - 1))->m_ptr();
    connection->event_write();
  }

  ~wire_peer() { ::close(fd); }

  // Sends a list of peers and lets the connection read it.
  void send_list(const std::string& list) {
    uint32_t length = htonl(list.size() + 2);
    auto     message = std::string(reinterpret_cast<char*>(&length), 4) + "\x14\x01" + list;

    CPPUNIT_ASSERT_EQUAL(static_cast<ssize_t>(message.size()), ::write(fd, message.data(), message.size()));
    connection->event_read();
  }

  // Lets the connection write and looks for the address of the other peer in what it wrote.
  bool is_told_about(const wire_peer& other) {
    connection->event_write();

    char        buffer[4096];
    auto        length = ::read(fd, buffer, sizeof(buffer));
    std::string message(buffer, std::max<ssize_t>(length, 0));
    received += message;

    return message.find(compact_address(other.address)) != std::string::npos;
  }

  std::string                  address;
  std::string                  received;
  int                          fd{-1};
  torrent::PeerConnectionBase* connection{};
};

struct main_thread_clock : public torrent::system::Thread {
  static void add(std::chrono::microseconds t) {
    auto* thread = torrent::main_thread::thread();
    (thread->*&main_thread_clock::set_cached_time)(thread->cached_time() + t);
  }
};

// The key and the addresses as they stand in a list.
std::string
make_list(const std::string& key, const std::vector<std::string>& addresses) {
  std::string value;

  for (const auto& address : addresses)
    value += compact_address(address);

  return std::to_string(key.size()) + ":" + key + std::to_string(value.size()) + ":" + value;
}

} // namespace

void
test_peer_exchange::setUp() {
  test_fixture::setUp();
  mock_redirect_defaults();
  mock_redirect(torrent::fd__setsockopt_int, std::function<int(int, int, int, int)>(
      [](int, int, int, int) { return 0; }));

  torrent::initialize_main_thread();
  torrent::initialize();
  torrent::runtime::network_config()->set_encryption_modes(torrent::ENCRYPTION_MODE_DENY, torrent::ENCRYPTION_MODE_DENY);
}

void
test_peer_exchange::tearDown() {
  torrent::cleanup();

  test_fixture::tearDown();
}

void
test_peer_exchange::test_lists() {
  active_download download(false);
  download.tick();

  std::vector<std::unique_ptr<wire_peer>> peers;

  for (int i = 1; i <= 10; i++)
    peers.push_back(std::make_unique<wire_peer>(download.core, (i == 2 ? "2001:db8::" : "10.0.0.") + std::to_string(i)));

  auto& first = *peers.front();
  auto& ipv6  = *peers[1];
  auto& last  = *peers.back();

  // The last peer hears about the others without a tick. The first peer was alone and waits for the next tick.
  CPPUNIT_ASSERT(last.is_told_about(first));
  CPPUNIT_ASSERT(!first.is_told_about(last));
  CPPUNIT_ASSERT(peers[2]->is_told_about(ipv6));

  // The next tick may come at once, and a peer gets at most one list a minute.
  download.tick();
  CPPUNIT_ASSERT(first.is_told_about(last));
  CPPUNIT_ASSERT(!last.is_told_about(first));

  download.tick();
  CPPUNIT_ASSERT(last.is_told_about(first));
  CPPUNIT_ASSERT(peers[2]->is_told_about(ipv6));
}

void
test_peer_exchange::test_private() {
  active_download download(true);

  // What a client does that has the peer exchange turned on.
  download.core->info()->set_pex_enabled();
  download.tick();

  wire_peer first(download.core, "10.0.0.1");
  wire_peer last(download.core, "10.0.0.2");

  for (int i = 0; i < 3; i++) {
    CPPUNIT_ASSERT(!first.is_told_about(last));
    CPPUNIT_ASSERT(!last.is_told_about(first));
    download.tick();
  }

  // The handshake says that no lists are taken either, and one that comes is not read.
  CPPUNIT_ASSERT(last.received.find("6:ut_pexi0e") != std::string::npos);

  last.send_list("d" + make_list("added", {"10.1.0.1"}) + "e");
  CPPUNIT_ASSERT_EQUAL(uint32_t{0}, download.known_peers());
  CPPUNIT_ASSERT_EQUAL(uint32_t{2}, download.core->main()->connection_list()->size());
}

void
test_peer_exchange::test_received() {
  active_download download(false);
  download.tick();

  wire_peer peer(download.core, "10.0.0.1");

  peer.send_list("d" + make_list("added", {"10.1.0.1", "10.1.0.2"}) + make_list("added6", {"2001:db8::1"}) + "e");
  CPPUNIT_ASSERT_EQUAL(uint32_t{3}, download.known_peers());

  // A list that follows at once is skipped.
  peer.send_list("d" + make_list("added", {"10.1.0.3"}) + "e");
  CPPUNIT_ASSERT_EQUAL(uint32_t{3}, download.known_peers());

  main_thread_clock::add(10s);
  peer.send_list("d" + make_list("added", {"10.1.0.3"}) + "e");
  CPPUNIT_ASSERT_EQUAL(uint32_t{4}, download.known_peers());
}

void
test_peer_exchange::test_received_malformed() {
  active_download download(false);
  download.tick();

  wire_peer peer(download.core, "10.0.0.1");
  auto*     connections = download.core->main()->connection_list();

  const std::vector<std::string> lists = {
    "",
    "d",
    "i6881e",
    "d5:addedi6881ee",
    "d5:added600:" "\x0a\x01" "e",
    "d5:added99999999999999999999:e",
    "d5:added5:" "\x0a\x01\x01\x01\x1a" "e",
    "d6:added617:" + std::string(17, '\x20') + "e",
    "d" + make_list("added", {"0.0.0.0", "127.0.0.1", "169.254.1.1", "255.255.255.255"}) + "e",
    "d" + make_list("added6", {"::", "::1", "fe80::1"}) + "e",
    "d5:added6:" + std::string("\x0a\x01\x01\x01\0\0", 6) + "e",
    std::string(1000, 'l'),
  };

  for (const auto& list : lists) {
    peer.send_list(list);
    CPPUNIT_ASSERT_EQUAL(uint32_t{0}, download.known_peers());
    CPPUNIT_ASSERT_EQUAL(uint32_t{1}, connections->size());

    main_thread_clock::add(10s);
  }

  // The whole addresses in front of a cut one are taken.
  peer.send_list("d5:added8:" "\x0a\x01\x01\x01\x1a\xe1\x0a\x01" "e");
  CPPUNIT_ASSERT_EQUAL(uint32_t{1}, download.known_peers());
}

void
test_peer_exchange::test_received_oversized() {
  active_download download(false);
  download.tick();

  wire_peer peer(download.core, "10.0.0.1");
  auto*     connections = download.core->main()->connection_list();

  std::vector<std::string> addresses;

  for (int i = 0; i < 5000; i++)
    addresses.push_back("10.1." + std::to_string(i / 250) + "." + std::to_string(i % 250 + 1));

  peer.send_list("d" + make_list("added", addresses) + "e");
  CPPUNIT_ASSERT_EQUAL(uint32_t{1000}, download.known_peers());
  CPPUNIT_ASSERT_EQUAL(uint32_t{1}, connections->size());

  // A message of more than 32 KiB ends the connection.
  peer.send_list(std::string((1 << 15) + 1, 'l'));
  CPPUNIT_ASSERT(connections->empty());
}

void
test_peer_exchange::test_stopped() {
  active_download download(false);
  auto*           connections = download.core->main()->connection_list();

  for (int i = 0; i < 2; i++) {
    download.core->info()->set_flags(torrent::DownloadInfo::flag_active);
    download.tick();

    wire_peer first(download.core, "10.0.0.1");
    wire_peer last(download.core, "10.0.0.2");

    // Every peer has a list waiting when the download stops, and once it is closed too.
    download.tick();
    download.download.stop(0);
    CPPUNIT_ASSERT(connections->empty());

    download.core->receive_tick(0);
    download.core->receive_tick(1);

    if (i == 1)
      download.download.close();

    download.core->receive_tick(2);
    download.core->receive_tick(3);
  }

  // The peers of before the stop are in no list after it.
  download.download.open();
  download.core->info()->set_flags(torrent::DownloadInfo::flag_active);

  wire_peer third(download.core, "10.0.0.3");
  wire_peer fourth(download.core, "10.0.0.4");
  download.tick();

  CPPUNIT_ASSERT(fourth.is_told_about(third));
  CPPUNIT_ASSERT(third.is_told_about(fourth));
  CPPUNIT_ASSERT(third.received.find(compact_address("10.0.0.1")) == std::string::npos);
  CPPUNIT_ASSERT(fourth.received.find(compact_address("10.0.0.1")) == std::string::npos);
}
