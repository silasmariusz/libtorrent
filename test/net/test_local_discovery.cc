#include "config.h"

#include "test_local_discovery.h"

#include <algorithm>
#include <arpa/inet.h>
#include <cerrno>
#include <net/if.h>
#include <netinet/in.h>
#include <string>
#include <sys/resource.h>
#include <vector>

#include "download/download_core.h"
#include "net/local_discovery.h"
#include "net/local_discovery_message.h"
#include "runtime_manager.h"
#include "torrent/download/download.h"
#include "torrent/download_info.h"
#include "torrent/net/fd.h"
#include "torrent/net/socket_address.h"
#include "torrent/object.h"
#include "torrent/runtime/download_manager.h"
#include "torrent/runtime/network_manager.h"
#include "torrent/torrent.h"
#include "torrent/utils/string_manip.h"

CPPUNIT_TEST_SUITE_NAMED_REGISTRATION(test_local_discovery_message, "net");
CPPUNIT_TEST_SUITE_NAMED_REGISTRATION(test_local_discovery, "net");
CPPUNIT_TEST_SUITE_NAMED_REGISTRATION(test_local_discovery_downloads, "net");

using namespace std::chrono_literals;

using torrent::HashString;
using torrent::net::LocalDiscovery;
using torrent::net::LocalDiscoveryMessage;
using torrent::net::LocalDiscoveryQueue;

namespace {

constexpr unsigned int lan_flags = IFF_UP | IFF_RUNNING | IFF_MULTICAST | IFF_BROADCAST;

const std::string hash_a(40, 'a');

HashString
hash_of(unsigned int number) {
  auto hash = HashString::new_zero();
  hash[0] = 1;
  hash[18] = static_cast<char>(number >> 8);
  hash[19] = static_cast<char>(number);
  return hash;
}

std::string
message(const std::string& headers) {
  return "BT-SEARCH * HTTP/1.1\r\nHost: 239.192.152.143:6771\r\n" + headers + "\r\n\r\n";
}

torrent::sa_unique_ptr
address(const std::string& text, uint16_t port = 0) {
  if (text.find(':') == std::string::npos) {
    auto sa = torrent::sin_make();
    CPPUNIT_ASSERT(::inet_pton(AF_INET, text.c_str(), &sa->sin_addr) == 1);
    sa->sin_port = htons(port);
    return torrent::sa_from_in(std::move(sa));
  }

  auto sa = torrent::sin6_make();
  CPPUNIT_ASSERT(::inet_pton(AF_INET6, text.c_str(), &sa->sin6_addr) == 1);
  sa->sin6_port = htons(port);
  return torrent::sa_from_in6(std::move(sa));
}

LocalDiscovery::interface
interface(unsigned int index, const std::string& name, const std::string& ip, const std::string& mask, unsigned int flags = lan_flags) {
  LocalDiscovery::interface result;
  result.index = index;
  result.name  = name;
  result.flags = flags;
  torrent::sa_copy_to_inet_union(address(ip).get(), result.address);
  torrent::sa_copy_to_inet_union(address(mask).get(), result.netmask);
  return result;
}

LocalDiscovery::settings
listen_everywhere() {
  LocalDiscovery::settings settings;
  settings.active        = true;
  settings.port          = 50000;
  settings.inet_address  = torrent::sa_make_inet_any();
  settings.inet6_address = torrent::sa_make_inet6_any();
  return settings;
}

std::string
names(const std::vector<LocalDiscovery::interface>& interfaces) {
  std::string result;

  for (const auto& entry : interfaces)
    result += entry.name + " " + torrent::sa_addr_str(&entry.address.sa) + "\n";

  return result;
}

// A discovery that has one network, and hands its messages to the test instead of sending them.
struct discovery {
  discovery() {
    local.slot_settings()   = [this]() { return settings; };
    local.slot_interfaces() = []() { return std::vector<LocalDiscovery::interface>{interface(9999, "lan0", "198.18.1.1", "255.255.255.0")}; };
    local.slot_send()       = [this](const auto&, std::string_view data) { sent.emplace_back(data); return true; };
  }

  ~discovery() { local.disable(); }

  void receive(const std::string& data, const std::string& from = "198.18.1.2") { local.receive(data, address(from, 6771).get()); }

  LocalDiscovery::settings settings{listen_everywhere()};
  std::vector<std::string> sent;
  LocalDiscovery           local;
};

struct scoped_download {
  scoped_download(const std::string& name, bool is_private, bool is_active) {
    auto object = std::make_unique<torrent::Object>(torrent::Object::create_map());
    auto& info = object->insert_key("info", torrent::Object::create_map());
    info.insert_key("name", name);
    info.insert_key("length", int64_t{4});
    info.insert_key("piece length", int64_t{16384});
    info.insert_key("pieces", std::string(20, '\x01'));

    if (is_private)
      info.insert_key("private", int64_t{1});

    add(std::move(object), is_active);
  }

  scoped_download(const std::string& magnet) {
    auto object = std::make_unique<torrent::Object>(torrent::Object::create_map());
    object->insert_key("magnet-uri", magnet);
    add(std::move(object), true);
  }

  ~scoped_download() {
    set_active(false);
    torrent::runtime::download_manager()->remove(download);
  }

  void add(std::unique_ptr<torrent::Object> object, bool is_active) {
    download = torrent::runtime::download_manager()->add_new(std::move(object), 0);
    set_active(is_active);
  }

  void set_active(bool state) {
    download.ptr()->info()->change_flags(torrent::DownloadInfo::flag_active | torrent::DownloadInfo::flag_accepting_new_peers, state);
  }

  std::string hash() const { return torrent::utils::transform_to_hex_str(download.info()->hash()); }

  torrent::download::Download download;
};

} // namespace

//
// Messages:
//

void
test_local_discovery_message::test_write_and_parse() {
  LocalDiscoveryMessage written;
  written.port   = 50000;
  written.cookie = "1f2e3d4c";
  written.hashes = {hash_of(1), hash_of(2)};

  auto data = written.write("239.192.152.143:6771");

  CPPUNIT_ASSERT_EQUAL(std::string("BT-SEARCH * HTTP/1.1\r\n"
                                   "Host: 239.192.152.143:6771\r\n"
                                   "Port: 50000\r\n"
                                   "Infohash: 0100000000000000000000000000000000000001\r\n"
                                   "Infohash: 0100000000000000000000000000000000000002\r\n"
                                   "cookie: 1f2e3d4c\r\n"
                                   "\r\n"
                                   "\r\n"), data);

  auto parsed = LocalDiscoveryMessage::parse(data);

  CPPUNIT_ASSERT(parsed.has_value());
  CPPUNIT_ASSERT_EQUAL(uint16_t{50000}, parsed->port);
  CPPUNIT_ASSERT_EQUAL(std::string("1f2e3d4c"), parsed->cookie);
  CPPUNIT_ASSERT(parsed->hashes == written.hashes);
}

void
test_local_discovery_message::test_full_message_fits() {
  LocalDiscoveryMessage full;
  full.port   = 65535;
  full.cookie = std::string(16, 'f');

  for (unsigned int i = 0; i < LocalDiscoveryMessage::max_hashes; ++i)
    full.hashes.push_back(hash_of(i));

  auto data = full.write("239.192.152.143:6771");

  CPPUNIT_ASSERT(data.size() <= LocalDiscoveryMessage::max_size);
  CPPUNIT_ASSERT_EQUAL(LocalDiscoveryMessage::max_hashes, LocalDiscoveryMessage::parse(data)->hashes.size());
}

void
test_local_discovery_message::test_other_clients() {
  // No cookie, one empty line, upper case, headers of a later version, and no space after the colon.
  auto parsed = LocalDiscoveryMessage::parse("BT-SEARCH * HTTP/1.1\r\n"
                                             "HOST:[ff15::efc0:988f]:6771\r\n"
                                             "port:6881\r\n"
                                             "X-Later: value: 1\r\n"
                                             "INFOHASH:" + std::string(40, 'A') + "\r\n"
                                             "\r\n");

  CPPUNIT_ASSERT(parsed.has_value());
  CPPUNIT_ASSERT_EQUAL(uint16_t{6881}, parsed->port);
  CPPUNIT_ASSERT(parsed->cookie.empty());
  CPPUNIT_ASSERT(parsed->hashes.size() == 1 && parsed->hashes[0].str() == std::string(20, '\xaa'));
}

void
test_local_discovery_message::test_broken() {
  const std::string hash = "Infohash: " + hash_a + "\r\n";
  const std::string good = message("Port: 6881\r\n" + hash);

  CPPUNIT_ASSERT(LocalDiscoveryMessage::parse(good).has_value());

  const std::string broken[] = {
    "",
    "\r\n\r\n",
    std::string(1500, 'A'),
    "GET / HTTP/1.1\r\nPort: 6881\r\n" + hash + "\r\n\r\n",
    "M-SEARCH * HTTP/1.1\r\nPort: 6881\r\n" + hash + "\r\n\r\n",
    " " + good,
    good + "more",
    good + good,
    message(hash),
    message("Port: 6881\r\n"),
    message("Port: \r\n" + hash),
    message("Port: 0\r\n" + hash),
    message("Port: 65536\r\n" + hash),
    message("Port: 4294974177\r\n" + hash),
    message("Port: -1\r\n" + hash),
    message("Port: 0x1ae1\r\n" + hash),
    message("Port: 68 81\r\n" + hash),
    message("Port: 6881\r\nPort: 6882\r\n" + hash),
    message("Port: 6881\r\n" + hash + "Infohash: " + std::string(39, 'a') + "\r\n"),
    message("Port: 6881\r\nInfohash: " + std::string(41, 'a') + "\r\n"),
    message("Port: 6881\r\nInfohash: " + std::string(39, 'a') + "g\r\n"),
    message("Port: 6881\r\nInfohash:\r\n"),
    message("Port: 6881\r\n" + hash + "no colon\r\n"),
    message("Port: 6881\r\n" + hash + ": no name\r\n"),
    message("Port: 6881\r\n" + hash + "X-Name: \x01\r\n"),
    message("Port: 6881\r\n" + hash + "X-Name: \xff\r\n"),
    message("Port: 6881\r\n" + hash + std::string("X-Name: \0\r\n", 11)),
    message("Port: 6881\r\n" + hash + "X-Name: a\nPort: 6882\r\n"),
    message("Port: 6881\r\n" + hash + "cookie: " + std::string(65, 'c') + "\r\n"),
    message("Port: 6881\r\n" + hash + "cookie: a\r\ncookie: b\r\n"),
    message("Port: 6881\r\n" + hash + "X-Fill: " + std::string(1500, 'x') + "\r\n"),
  };

  for (const auto& data : broken)
    CPPUNIT_ASSERT_MESSAGE(data, !LocalDiscoveryMessage::parse(data).has_value());
}

void
test_local_discovery_message::test_every_cut_and_changed_byte() {
  const std::string good = message("Port: 6881\r\nInfohash: " + hash_a + "\r\ncookie: 1f\r\n");

  // The message is whole once the first empty line is.
  for (size_t length = 0; length < good.size() - 2; ++length)
    CPPUNIT_ASSERT(!LocalDiscoveryMessage::parse(std::string_view(good).substr(0, length)).has_value());

  for (size_t position = 0; position < good.size(); ++position) {
    for (unsigned int byte = 0; byte < 256; ++byte) {
      auto data = good;
      data[position] = static_cast<char>(byte);

      auto parsed = LocalDiscoveryMessage::parse(data);

      if (parsed)
        CPPUNIT_ASSERT(parsed->port != 0 && parsed->hashes.size() == 1 && parsed->cookie.size() <= 3);
    }
  }
}

//
// What is announced where, and who is listened to:
//

void
test_local_discovery::setUp() {
  TestFixtureWithMainThread::setUp();
  mock_redirect_defaults();
  m_main_thread->test_set_cached_time(1h);
}

void
test_local_discovery::tearDown() {
  TestFixtureWithMainThread::tearDown();
  torrent::RuntimeManager::destroy();
}

void
test_local_discovery::test_queue_interval() {
  LocalDiscoveryQueue queue;
  std::vector<LocalDiscoveryQueue::candidate> candidates{{hash_of(1), false}, {hash_of(2), false}, {hash_of(3), false}};

  CPPUNIT_ASSERT((queue.next(candidates, 1h, 2) == std::vector<HashString>{hash_of(1), hash_of(2)}));
  CPPUNIT_ASSERT((queue.next(candidates, 1h + 1min, 2) == std::vector<HashString>{hash_of(3)}));
  CPPUNIT_ASSERT(queue.next(candidates, 1h + 2min, 2).empty());
  CPPUNIT_ASSERT(queue.next(candidates, 1h + 5min - 1us, 2).empty());
  CPPUNIT_ASSERT((queue.next(candidates, 1h + 5min, 2) == std::vector<HashString>{hash_of(1), hash_of(2)}));

  // Stopped, and started again before it is due.
  CPPUNIT_ASSERT(queue.next({}, 1h + 7min, 2).size() == 0);
  CPPUNIT_ASSERT((queue.next(candidates, 1h + 8min, 2) == std::vector<HashString>{hash_of(3)}));
}

void
test_local_discovery::test_queue_shares() {
  auto number = [](const HashString& hash) { return hash.at_uchar(18) * 256u + hash.at_uchar(19); };

  auto make_candidates = [](unsigned int size, unsigned int downloading) {
      std::vector<LocalDiscoveryQueue::candidate> result;

      for (unsigned int i = 0; i < size; ++i)
        result.push_back({hash_of(i), i >= downloading});

      return result;
    };

  auto first = LocalDiscoveryQueue().next(make_candidates(200, 100), 1h, 24);

  CPPUNIT_ASSERT_EQUAL(size_t{24}, first.size());
  CPPUNIT_ASSERT_EQUAL(std::ptrdiff_t{18}, std::count_if(first.begin(), first.end(), [&](const auto& hash) { return number(hash) < 100; }));

  // Many torrents: every one has its turn, and none of the complete ones comes a third time before all did.
  LocalDiscoveryQueue       queue;
  auto                      candidates = make_candidates(5000, 10);
  std::vector<unsigned int> count(5000);
  auto                      now = LocalDiscoveryQueue::time_type(1h);

  while (*std::min_element(count.begin(), count.end()) == 0) {
    CPPUNIT_ASSERT(now < 5h);

    for (const auto& hash : queue.next(candidates, now, 24))
      count[number(hash)]++;

    now += 1min;
  }

  CPPUNIT_ASSERT(*std::max_element(count.begin() + 10, count.end()) <= 2);
}

void
test_local_discovery::test_select_interfaces() {
  const std::vector<LocalDiscovery::interface> all{
    interface(1, "lo", "127.0.0.1", "255.0.0.0", lan_flags | IFF_LOOPBACK),
    interface(2, "eth0", "198.18.1.1", "255.255.255.0"),
    interface(2, "eth0", "2001:db8::1", "ffff:ffff:ffff:ffff::"),
    interface(2, "eth0", "fe80::1", "ffff:ffff:ffff:ffff::"),
    interface(3, "eth1", "198.18.2.1", "255.255.255.0"),
    interface(4, "eth2", "198.18.3.1", "255.255.255.0", IFF_UP | IFF_MULTICAST),
    interface(5, "tun0", "198.18.4.1", "255.255.255.0", lan_flags | IFF_POINTOPOINT),
    interface(6, "wg0", "198.18.5.1", "255.255.255.0", IFF_UP | IFF_RUNNING),
  };

  auto settings = listen_everywhere();
  CPPUNIT_ASSERT_EQUAL(std::string("eth0 198.18.1.1\neth0 2001:db8::1\neth1 198.18.2.1\n"), names(LocalDiscovery::select_interfaces(all, settings)));

  settings.inet6_address = nullptr;
  CPPUNIT_ASSERT_EQUAL(std::string("eth0 198.18.1.1\neth1 198.18.2.1\n"), names(LocalDiscovery::select_interfaces(all, settings)));

  settings.inet_address = address("198.18.2.1");
  CPPUNIT_ASSERT_EQUAL(std::string("eth1 198.18.2.1\n"), names(LocalDiscovery::select_interfaces(all, settings)));

  settings.inet_address     = torrent::sa_make_inet_any();
  settings.inet_device_name = "eth0";
  CPPUNIT_ASSERT_EQUAL(std::string("eth0 198.18.1.1\n"), names(LocalDiscovery::select_interfaces(all, settings)));

  settings.active = false;
  CPPUNIT_ASSERT(LocalDiscovery::select_interfaces(all, settings).empty());
}

void
test_local_discovery::test_neighbours() {
  auto inet  = interface(2, "eth0", "198.18.1.130", "255.255.255.128");
  auto inet6 = interface(2, "eth0", "2001:db8:0:1::1", "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff");

  CPPUNIT_ASSERT(LocalDiscovery::is_neighbour(inet, address("198.18.1.200").get()));
  CPPUNIT_ASSERT(!LocalDiscovery::is_neighbour(inet, address("198.18.1.2").get()));
  CPPUNIT_ASSERT(!LocalDiscovery::is_neighbour(inet, address("8.8.8.8").get()));
  CPPUNIT_ASSERT(!LocalDiscovery::is_neighbour(inet, address("2001:db8:0:1::2").get()));

  CPPUNIT_ASSERT(LocalDiscovery::is_neighbour(inet6, address("2001:db8:0:1:ffff::2").get()));
  CPPUNIT_ASSERT(!LocalDiscovery::is_neighbour(inet6, address("2001:db8:0:2::1").get()));
  CPPUNIT_ASSERT(!LocalDiscovery::is_neighbour(inet6, address("198.18.1.200").get()));
}

void
test_local_discovery::test_receive_limits() {
  discovery test;
  const auto good   = message("Port: 6881\r\nInfohash: " + hash_a + "\r\n");
  const auto& stats = test.local.stats();

  test.receive(good);
  CPPUNIT_ASSERT_EQUAL(uint64_t{0}, stats.received_packets);

  test.local.enable();

  test.receive(good, "8.8.8.8");
  CPPUNIT_ASSERT_EQUAL(uint64_t{1}, stats.dropped_foreign);

  test.receive("broken");
  CPPUNIT_ASSERT_EQUAL(uint64_t{1}, stats.dropped_malformed);

  // The address and port that we listen on ourselves.
  test.receive(message("Port: 50000\r\nInfohash: " + hash_a + "\r\n"), "198.18.1.1");
  CPPUNIT_ASSERT_EQUAL(uint64_t{1}, stats.received_own);

  // In one second, from everybody. Two of them were counted already.
  for (unsigned int i = 0; i < LocalDiscovery::max_packets_per_second; ++i)
    test.receive(good, "198.18.1." + std::to_string(3 + i));

  CPPUNIT_ASSERT_EQUAL(uint64_t{2}, stats.dropped_too_many);

  // In one minute, from one address. The others are still heard.
  m_main_thread->test_add_cached_time(1min);

  for (unsigned int i = 0; i < LocalDiscovery::max_packets_per_minute + 10; ++i) {
    if (i % 32 == 0)
      m_main_thread->test_add_cached_time(1s);

    test.receive(good);
  }

  CPPUNIT_ASSERT_EQUAL(uint64_t{12}, stats.dropped_too_many);
  test.receive(good, "198.18.1.3");
  CPPUNIT_ASSERT_EQUAL(uint64_t{12}, stats.dropped_too_many);

  m_main_thread->test_add_cached_time(1min);
  test.receive(good);
  CPPUNIT_ASSERT_EQUAL(uint64_t{12}, stats.dropped_too_many);
}

//
// With torrents:
//

void
test_local_discovery_downloads::setUp() {
  test_fixture::setUp();
  mock_redirect_defaults();

  // torrent::initialize() needs an open file limit of at least 512.
  rlimit limit{};
  if (getrlimit(RLIMIT_NOFILE, &limit) == 0 && limit.rlim_cur < 1024 && limit.rlim_max >= 1024) {
    limit.rlim_cur = 1024;
    setrlimit(RLIMIT_NOFILE, &limit);
  }

  torrent::initialize_main_thread();
  torrent::initialize();
}

void
test_local_discovery_downloads::tearDown() {
  torrent::cleanup();

  test_fixture::tearDown();
}

void
test_local_discovery_downloads::test_announced() {
  scoped_download open_a("open_a", false, true);
  scoped_download open_b("open_b", false, true);
  scoped_download hidden("hidden", true, true);
  scoped_download stopped("stopped", false, false);
  scoped_download magnet("magnet:?xt=urn:btih:" + std::string(40, '1'));

  CPPUNIT_ASSERT(hidden.download.info()->is_private());
  CPPUNIT_ASSERT(magnet.download.info()->is_meta_download());

  discovery test;
  test.local.enable();

  CPPUNIT_ASSERT_EQUAL(size_t{1}, test.sent.size());

  auto parsed = LocalDiscoveryMessage::parse(test.sent[0]);

  CPPUNIT_ASSERT(parsed.has_value());
  CPPUNIT_ASSERT_EQUAL(uint16_t{50000}, parsed->port);
  CPPUNIT_ASSERT_EQUAL(size_t{2}, parsed->hashes.size());
  CPPUNIT_ASSERT(test.sent[0].find(open_a.hash()) != std::string::npos);
  CPPUNIT_ASSERT(test.sent[0].find(open_b.hash()) != std::string::npos);

  // Its own message comes back, and the switch does not get around the minute between two messages.
  test.receive(test.sent[0], "198.18.1.7");
  CPPUNIT_ASSERT_EQUAL(uint64_t{1}, test.local.stats().received_own);

  scoped_download open_c("open_c", false, true);
  test.local.disable();
  test.local.enable();
  CPPUNIT_ASSERT_EQUAL(size_t{1}, test.sent.size());

  // Only private ones, or no port to connect to.
  open_a.set_active(false);
  open_b.set_active(false);
  open_c.set_active(false);

  discovery only_private;
  only_private.local.enable();
  CPPUNIT_ASSERT(only_private.sent.empty());

  open_a.set_active(true);

  discovery no_port;
  no_port.settings.port = 0;
  no_port.local.enable();
  CPPUNIT_ASSERT(no_port.sent.empty());
}

void
test_local_discovery_downloads::test_peers() {
  std::vector<std::string> dialled;

  mock_redirect(torrent::fd__connect, std::function<int(int, const sockaddr*, socklen_t)>([&dialled](int, const sockaddr* sa, socklen_t) {
      dialled.push_back(torrent::sa_pretty_str(sa));
      errno = ECONNREFUSED;
      return -1;
    }));

  scoped_download open("open", false, true);
  scoped_download hidden("hidden", true, true);
  scoped_download stopped("stopped", false, false);
  scoped_download magnet("magnet:?xt=urn:btih:" + std::string(40, '1'));

  discovery test;
  test.local.enable();

  auto announce = [&](const std::string& hash, const std::string& from) {
      test.receive(message("Port: 6881\r\nInfohash: " + hash + "\r\n"), from);
    };

  announce(hidden.hash(), "198.18.1.2");
  announce(stopped.hash(), "198.18.1.2");
  announce(magnet.hash(), "198.18.1.2");
  announce(hash_a, "198.18.1.2");
  announce(open.hash(), "8.8.8.8");

  CPPUNIT_ASSERT_EQUAL(uint64_t{0}, test.local.stats().peers);
  CPPUNIT_ASSERT(dialled.empty());

  // The private one stays out when it stands beside one that is not.
  test.receive(message("Port: 6881\r\nInfohash: " + hidden.hash() + "\r\nInfohash: " + open.hash() + "\r\n"), "198.18.1.3");

  CPPUNIT_ASSERT_EQUAL(uint64_t{1}, test.local.stats().peers);
  CPPUNIT_ASSERT_EQUAL(size_t{1}, dialled.size());
  CPPUNIT_ASSERT_EQUAL(std::string("198.18.1.3:6881"), dialled[0]);

  test.settings.block_outgoing = true;
  test.local.disable();
  test.local.enable();
  announce(open.hash(), "198.18.1.4");
  CPPUNIT_ASSERT_EQUAL(size_t{1}, dialled.size());
}

void
test_local_discovery_downloads::test_port_taken() {
  mock_redirect(torrent::fd__bind, std::function<int(int, const sockaddr*, socklen_t)>([](int, const sockaddr*, socklen_t) {
      errno = EADDRINUSE;
      return -1;
    }));

  scoped_download open("open", false, true);
  discovery       test;

  CPPUNIT_ASSERT_NO_THROW(test.local.enable());
  CPPUNIT_ASSERT(test.local.is_enabled());
  CPPUNIT_ASSERT(!test.local.is_open());
  CPPUNIT_ASSERT_EQUAL(size_t{1}, test.sent.size());
}

void
test_local_discovery_downloads::test_off() {
  scoped_download open("open", false, true);

  CPPUNIT_ASSERT(!torrent::runtime::network_manager()->is_local_discovery());

  for (const auto& [name, value] : torrent::runtime::network_manager()->local_discovery_statistics())
    CPPUNIT_ASSERT_EQUAL_MESSAGE(name, uint64_t{0}, value);

  discovery test;
  test.receive(message("Port: 6881\r\nInfohash: " + open.hash() + "\r\n"));

  CPPUNIT_ASSERT(test.sent.empty());
  CPPUNIT_ASSERT(!test.local.is_open());
  CPPUNIT_ASSERT_EQUAL(uint64_t{0}, test.local.stats().received_packets);
}
