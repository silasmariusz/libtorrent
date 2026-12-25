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
#include "torrent/runtime/client_config.h"
#include "torrent/runtime/download_manager.h"
#include "torrent/runtime/network_config.h"
#include "torrent/runtime/socket_manager.h"
#include "torrent/torrent.h"
#include "torrent/utils/functional.h"

CPPUNIT_TEST_SUITE_NAMED_REGISTRATION(test_peer_exchange, "torrent");

namespace {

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

  // Lets the connection write and looks for the address of the other peer in what it wrote.
  bool is_told_about(const wire_peer& other) {
    connection->event_write();

    char        buffer[4096];
    auto        length = ::read(fd, buffer, sizeof(buffer));
    std::string received(buffer, std::max<ssize_t>(length, 0));

    char addr[16];
    bool is_v6 = other.address.find(':') != std::string::npos;
    ::inet_pton(is_v6 ? AF_INET6 : AF_INET, other.address.c_str(), addr);

    return received.find(std::string(addr, is_v6 ? 16 : 4) + "\x1a\xe1") != std::string::npos;
  }

  std::string                  address;
  int                          fd{-1};
  torrent::PeerConnectionBase* connection{};
};

} // namespace

void
test_peer_exchange::setUp() {
  test_fixture::setUp();
  mock_redirect_defaults();
  mock_redirect(torrent::fd__setsockopt_int, std::function<int(int, int, int, int)>(
      [](int, int, int, int) { return 0; }));

  torrent::initialize_main_thread();
  torrent::initialize();
}

void
test_peer_exchange::tearDown() {
  torrent::cleanup();

  test_fixture::tearDown();
}

void
test_peer_exchange::test_lists() {
  auto  object = std::make_unique<torrent::Object>(torrent::Object::create_map());
  auto& keys   = object->insert_key("info", torrent::Object::create_map());
  keys.insert_key("name", std::string("lists"));
  keys.insert_key("length", int64_t{1});
  keys.insert_key("piece length", int64_t{16384});
  keys.insert_key("pieces", std::string(20, '\x01'));

  auto  download = torrent::runtime::download_manager()->add_new(std::move(object), 0);
  auto* core     = download.ptr();
  auto  cleanup  = torrent::utils::scope_guard([&] {
      torrent::manager->handshake_manager()->clear();
      core->main()->connection_list()->erase_remaining(core->main()->connection_list()->begin(), torrent::ConnectionList::disconnect_quick);
      core->info()->unset_flags(torrent::DownloadInfo::flag_active);
      download.close();
      torrent::runtime::download_manager()->remove(download);
    });

  download.open();
  core->info()->set_flags(torrent::DownloadInfo::flag_active | torrent::DownloadInfo::flag_pex_enabled | torrent::DownloadInfo::flag_pex_active);
  torrent::runtime::network_config()->set_encryption_modes(torrent::ENCRYPTION_MODE_DENY, torrent::ENCRYPTION_MODE_DENY);

  std::vector<std::unique_ptr<wire_peer>> peers;

  for (int i = 1; i <= 10; i++)
    peers.push_back(std::make_unique<wire_peer>(core, (i == 2 ? "2001:db8::" : "10.0.0.") + std::to_string(i)));

  auto& first = *peers.front();
  auto& ipv6  = *peers[1];
  auto& last  = *peers.back();

  // The last peer hears about the others without a tick. The first peer was alone and waits for the next tick.
  CPPUNIT_ASSERT(last.is_told_about(first));
  CPPUNIT_ASSERT(!first.is_told_about(last));
  CPPUNIT_ASSERT(peers[2]->is_told_about(ipv6));

  // The next tick may come at once, and a peer gets at most one list a minute.
  core->main()->peer_exchange()->receive_tick();
  CPPUNIT_ASSERT(first.is_told_about(last));
  CPPUNIT_ASSERT(!last.is_told_about(first));

  core->main()->peer_exchange()->receive_tick();
  CPPUNIT_ASSERT(last.is_told_about(first));
  CPPUNIT_ASSERT(peers[2]->is_told_about(ipv6));
}
