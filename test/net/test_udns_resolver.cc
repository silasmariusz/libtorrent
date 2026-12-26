#include "config.h"

#include "test/net/test_udns_resolver.h"

#include <arpa/inet.h>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <net/if.h>
#include <netdb.h>
#include <netinet/in.h>
#include <optional>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
#include <vector>

#include "net/udns_library.h"
#include "net/udns_resolver.h"
#include "torrent/runtime/network_config.h"

CPPUNIT_TEST_SUITE_NAMED_REGISTRATION(test_udns_resolver, "net");
CPPUNIT_TEST_SUITE_NAMED_REGISTRATION(test_udns_resolver_binding, "net");

namespace {

// A UDP socket on the loopback interface standing in for the configured
// nameserver, so that no query leaves the host.
class scratch_server {
public:
  scratch_server() {
    m_fd = ::socket(AF_INET, SOCK_DGRAM, 0);
    CPPUNIT_ASSERT(m_fd >= 0);

    sockaddr_in sa = {};
    sa.sin_family      = AF_INET;
    sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);

    CPPUNIT_ASSERT(::bind(m_fd, reinterpret_cast<sockaddr*>(&sa), sizeof(sa)) == 0);

    socklen_t sa_length = sizeof(sa);
    CPPUNIT_ASSERT(::getsockname(m_fd, reinterpret_cast<sockaddr*>(&sa), &sa_length) == 0);

    m_port = ntohs(sa.sin_port);
  }

  ~scratch_server() {
    if (m_fd >= 0)
      ::close(m_fd);
  }

  scratch_server(const scratch_server&) = delete;
  scratch_server& operator=(const scratch_server&) = delete;

  int      fd() const   { return m_fd; }
  uint16_t port() const { return m_port; }

private:
  int      m_fd{-1};
  uint16_t m_port{0};
};

struct callback_state {
  int      call_count{0};
  int      record_count{0};
  uint32_t address{0};
};

void
callback_a4(struct dns_ctx*, struct dns_rr_a4* result, void* data) {
  auto state = static_cast<callback_state*>(data);

  state->call_count++;

  if (result == nullptr)
    return;

  state->record_count = result->dnsa4_nrr;

  if (result->dnsa4_nrr > 0)
    state->address = result->dnsa4_addr[0].s_addr;

  std::free(result);
}

struct dns_ctx*
open_context(uint16_t port) {
  // Reset the default context rather than calling dns_init(), which would read
  // the host resolver configuration and add real nameservers.
  dns_reset(nullptr);

  auto ctx = dns_new(nullptr);
  CPPUNIT_ASSERT(ctx != nullptr);

  CPPUNIT_ASSERT(dns_add_serv(ctx, "127.0.0.1") == 1);
  CPPUNIT_ASSERT(dns_set_opt(ctx, DNS_OPT_PORT, port) >= 0);
  CPPUNIT_ASSERT(dns_open(ctx) >= 0);

  return ctx;
}

// dns_submit_a4() only queues the query; dns_timeouts() writes it to the socket.
void
submit_query(struct dns_ctx* ctx, const char* name, callback_state* state) {
  CPPUNIT_ASSERT(dns_submit_a4(ctx, name, DNS_NOSRCH, callback_a4, state) != nullptr);
  CPPUNIT_ASSERT(dns_timeouts(ctx, 0, 0) >= 0);
}

bool
wait_readable(int fd) {
  pollfd descriptor = {fd, POLLIN, 0};

  return ::poll(&descriptor, 1, 5000) == 1;
}

std::vector<uint8_t>
receive_query(const scratch_server& server, sockaddr_in* from) {
  CPPUNIT_ASSERT(wait_readable(server.fd()));

  std::vector<uint8_t> buffer(512);
  socklen_t            from_length = sizeof(*from);

  auto size = ::recvfrom(server.fd(), buffer.data(), buffer.size(), 0,
                         reinterpret_cast<sockaddr*>(from), &from_length);

  CPPUNIT_ASSERT(size > DNS_HSIZE);
  buffer.resize(size);

  return buffer;
}

// Rebuild the packet as the queried nameserver would answer it: the question
// section, then a single A record. The EDNS0 record the query carries in its
// additional section is dropped. Only the QR flag is under test.
std::vector<uint8_t>
build_answer(const std::vector<uint8_t>& query, bool set_qr_flag) {
  size_t offset = DNS_HSIZE;

  while (offset < query.size() && query[offset] != 0)
    offset += query[offset] + 1;

  offset += 1 + 4;
  CPPUNIT_ASSERT(offset <= query.size());

  std::vector<uint8_t> answer(query.begin(), query.begin() + offset);

  if (set_qr_flag)
    answer[DNS_H_F1] |= DNS_HF1_QR;

  answer[DNS_H_ANCNT1] = 0;
  answer[DNS_H_ANCNT2] = 1;
  answer[DNS_H_NSCNT1] = 0;
  answer[DNS_H_NSCNT2] = 0;
  answer[DNS_H_ARCNT1] = 0;
  answer[DNS_H_ARCNT2] = 0;

  const uint8_t record[] = {
    0xc0, DNS_HSIZE,          // name: pointer to the question name
    0x00, 0x01,               // type: A
    0x00, 0x01,               // class: IN
    0x00, 0x00, 0x00, 0x3c,   // ttl: 60
    0x00, 0x04,               // rdlength
    10, 1, 2, 3               // rdata
  };

  answer.insert(answer.end(), record, record + sizeof(record));

  return answer;
}

void
send_answer(const scratch_server& server, const sockaddr_in& to, const std::vector<uint8_t>& answer) {
  auto size = ::sendto(server.fd(), answer.data(), answer.size(), 0,
                       reinterpret_cast<const sockaddr*>(&to), sizeof(to));

  CPPUNIT_ASSERT(size == static_cast<ssize_t>(answer.size()));
}

bool
nothing_arrives(const scratch_server& server) {
  pollfd descriptor = {server.fd(), POLLIN, 0};

  return ::poll(&descriptor, 1, 200) == 0;
}

// The resolver as net_thread has it, with the scratch server's port in place of 53. A new resolver copies the default
// context, which reads the environment here as it does at the start of a client.
class bound_resolver {
public:
  bound_resolver(torrent::system::Thread* thread, uint16_t port) {
    dns_reset(nullptr);
    CPPUNIT_ASSERT(dns_init(nullptr, 0) >= 0);

    if (std::getenv("NAMESERVERS") == nullptr) {
      dns_add_serv(nullptr, nullptr);
      CPPUNIT_ASSERT(dns_add_serv(nullptr, "127.0.0.1") == 1);
    }

    CPPUNIT_ASSERT(dns_set_opt(nullptr, DNS_OPT_PORT, port) >= 0);
    m_resolver.initialize(thread);
  }

  ~bound_resolver() {
    m_resolver.cancel(this);
    m_resolver.cleanup();
  }

  int                fd() const    { return m_resolver.file_descriptor(); }
  std::optional<int> error() const { return m_error; }

  void lookup(const char* name) {
    m_resolver.resolve(this, name, AF_INET, [this](auto, int error, auto, int) { m_error = error; });
  }

  void flush() { m_resolver.flush(); }

private:
  torrent::net::UdnsResolver m_resolver;
  std::optional<int>         m_error;
};

std::string
source_of_query(const scratch_server& server) {
  sockaddr_in from{};
  receive_query(server, &from);

  return ::inet_ntoa(from.sin_addr);
}

} // namespace

void
test_udns_resolver::test_random32_exceeds_microsecond_range() {
  // A clock-derived value cannot exceed the largest tv_usec, so a single value
  // above that range shows the query id seed does not come from the clock.
  bool above_microsecond_range = false;

  for (int i = 0; i < 64 && !above_microsecond_range; i++)
    above_microsecond_range = udns_random32() > 999999;

  CPPUNIT_ASSERT(above_microsecond_range);
}

void
test_udns_resolver::test_reply_without_qr_flag_is_rejected() {
  scratch_server server;
  callback_state state;

  auto ctx = open_context(server.port());

  submit_query(ctx, "spoofed.test.invalid", &state);

  sockaddr_in from  = {};
  auto        query = receive_query(server, &from);

  send_answer(server, from, build_answer(query, false));

  CPPUNIT_ASSERT(wait_readable(dns_sock(ctx)));
  dns_ioevent(ctx, 0);

  CPPUNIT_ASSERT_EQUAL(0, state.call_count);
  CPPUNIT_ASSERT_EQUAL(1, dns_active(ctx));

  dns_free(ctx);
}

void
test_udns_resolver::test_reply_with_qr_flag_is_accepted() {
  scratch_server server;
  callback_state state;

  auto ctx = open_context(server.port());

  submit_query(ctx, "answered.test.invalid", &state);

  sockaddr_in from  = {};
  auto        query = receive_query(server, &from);

  send_answer(server, from, build_answer(query, true));

  CPPUNIT_ASSERT(wait_readable(dns_sock(ctx)));
  dns_ioevent(ctx, 0);

  CPPUNIT_ASSERT_EQUAL(1, state.call_count);
  CPPUNIT_ASSERT_EQUAL(1, state.record_count);
  CPPUNIT_ASSERT_EQUAL(inet_addr("10.1.2.3"), state.address);
  CPPUNIT_ASSERT_EQUAL(0, dns_active(ctx));

  dns_free(ctx);
}

void
test_udns_resolver_binding::setUp() {
  TestFixtureWithMainThread::setUp();

  ::unsetenv("NSCACHEIP");
  ::setenv("NAMESERVERS", "127.0.0.1", 1);
}

void
test_udns_resolver_binding::tearDown() {
  ::unsetenv("NAMESERVERS");
  dns_reset(nullptr);

  TestFixtureWithMainThread::tearDown();
}

void
test_udns_resolver_binding::test_environment_name_servers() {
  CPPUNIT_ASSERT_EQUAL(std::string("127.0.0.1"), torrent::net::UdnsResolver::environment_name_servers());

  ::setenv("NAMESERVERS", " 192.0.2.1  192.0.2.2,2001:db8::1 ", 1);
  CPPUNIT_ASSERT_EQUAL(std::string("192.0.2.1,192.0.2.2,2001:db8::1"), torrent::net::UdnsResolver::environment_name_servers());

  ::setenv("NSCACHEIP", "192.0.2.3", 1);
  CPPUNIT_ASSERT_EQUAL(std::string("192.0.2.3"), torrent::net::UdnsResolver::environment_name_servers());

  ::unsetenv("NSCACHEIP");
  ::unsetenv("NAMESERVERS");
  CPPUNIT_ASSERT_EQUAL(std::string(), torrent::net::UdnsResolver::environment_name_servers());
}

void
test_udns_resolver_binding::test_lookup_leaves_from_bind_address() {
  scratch_server server;
  bound_resolver resolver(m_main_thread.get(), server.port());

  torrent::runtime::network_config()->set_bind_inet_address("127.0.0.2");
  resolver.lookup("bound.test.invalid");

  CPPUNIT_ASSERT_EQUAL(std::string("127.0.0.2"), source_of_query(server));
}

// A socket that has sent cannot be bound to another address.
void
test_udns_resolver_binding::test_lookup_follows_bind_address() {
  scratch_server server;
  bound_resolver resolver(m_main_thread.get(), server.port());

  resolver.lookup("first.test.invalid");
  CPPUNIT_ASSERT_EQUAL(std::string("127.0.0.1"), source_of_query(server));

  torrent::runtime::network_config()->set_bind_inet_address("127.0.0.2");
  resolver.lookup("second.test.invalid");
  CPPUNIT_ASSERT_EQUAL(std::string("127.0.0.2"), source_of_query(server));

  torrent::runtime::network_config()->set_bind_inet_address("127.0.0.3");
  resolver.lookup("third.test.invalid");
  CPPUNIT_ASSERT_EQUAL(std::string("127.0.0.3"), source_of_query(server));

  torrent::runtime::network_config()->set_bind_inet_address("");
  resolver.lookup("fourth.test.invalid");
  CPPUNIT_ASSERT_EQUAL(std::string("127.0.0.1"), source_of_query(server));
}

void
test_udns_resolver_binding::test_lookup_leaves_through_bind_device() {
  scratch_server server;
  bound_resolver resolver(m_main_thread.get(), server.port());

  torrent::runtime::network_config()->set_bind_inet_device_name("lo");
  resolver.lookup("device.test.invalid");
  CPPUNIT_ASSERT_EQUAL(std::string("127.0.0.1"), source_of_query(server));

#ifdef SO_BINDTODEVICE
  char      device[IFNAMSIZ]{};
  socklen_t length = sizeof(device);

  CPPUNIT_ASSERT(::getsockopt(resolver.fd(), SOL_SOCKET, SO_BINDTODEVICE, device, &length) == 0);
  CPPUNIT_ASSERT_EQUAL(std::string("lo"), std::string(device));
#endif
}

// Without the address or the device nothing may be sent, as it would leave another way.
void
test_udns_resolver_binding::test_lookup_fails_without_bind_address() {
  scratch_server server;
  bound_resolver resolver(m_main_thread.get(), server.port());

  torrent::runtime::network_config()->set_bind_inet_address("192.0.2.1");
  resolver.lookup("gone.test.invalid");

  CPPUNIT_ASSERT(nothing_arrives(server));
  CPPUNIT_ASSERT(!resolver.error());

  resolver.flush();
  CPPUNIT_ASSERT(resolver.error() == EAI_AGAIN);

  // The next lookup works again as soon as there is an address.
  torrent::runtime::network_config()->set_bind_inet_address("127.0.0.2");
  resolver.lookup("back.test.invalid");
  CPPUNIT_ASSERT_EQUAL(std::string("127.0.0.2"), source_of_query(server));
}

void
test_udns_resolver_binding::test_lookup_fails_without_bind_device() {
  scratch_server server;
  bound_resolver resolver(m_main_thread.get(), server.port());

  torrent::runtime::network_config()->set_bind_inet_device_name("lt-no-such-dev");
  resolver.lookup("gone.test.invalid");

  CPPUNIT_ASSERT(nothing_arrives(server));

  resolver.flush();
  CPPUNIT_ASSERT(resolver.error() == EAI_AGAIN);
}

// A name server of the system's configuration is often on the loopback interface, which the bind address cannot reach.
void
test_udns_resolver_binding::test_system_name_servers_are_not_bound() {
  ::unsetenv("NAMESERVERS");

  scratch_server server;
  bound_resolver resolver(m_main_thread.get(), server.port());

  torrent::runtime::network_config()->set_bind_inet_address("127.0.0.2");
  resolver.lookup("system.test.invalid");

  CPPUNIT_ASSERT_EQUAL(std::string("127.0.0.1"), source_of_query(server));
}
