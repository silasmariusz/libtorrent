#include "config.h"

#ifdef USE_UTP

#include "test/net/test_utp_accept_policy.h"

#include "net/utp_accept_policy.h"
#include "torrent/net/socket_address.h"

CPPUNIT_TEST_SUITE_NAMED_REGISTRATION(test_utp_accept_policy, "net");

using namespace std::chrono_literals;

using policy_type = torrent::net::UtpAcceptPolicy;
using answer      = policy_type::answer;

namespace {

constexpr uint8_t request_packet[]       = { 0x41, 0, 1, 2, 0, 0 };
constexpr uint8_t other_request_packet[] = { 0x41, 0, 1, 3, 0, 0 };

torrent::c_sa_shared_ptr
address(const char* str, uint16_t port) {
  auto [sa, is_valid] = torrent::sa_lookup_numeric(str, AF_UNSPEC);

  CPPUNIT_ASSERT(is_valid);

  torrent::sap_set_port(sa, port);
  return torrent::c_sa_shared_ptr{std::move(sa)};
}

torrent::c_sa_shared_ptr
address(uint32_t number) {
  return address((std::to_string(1 + number / 65536) + "." + std::to_string(number / 256 % 256) + "." + std::to_string(number % 256) + ".1").c_str(), 6881);
}

// Somebody has come over TCP, so refused peers are expected to do the same.
policy_type
policy_with_open_port() {
  policy_type policy;
  policy.tcp_connection_from(address("5.5.5.5", 40000).get());

  return policy;
}

} // namespace

void
test_utp_accept_policy::test_port_is_not_known_to_be_open() {
  policy_type policy;

  for (unsigned int i = 0; i != 100; ++i)
    CPPUNIT_ASSERT(policy.answer_request(address(i).get(), 1s) == answer::accept);

  CPPUNIT_ASSERT_EQUAL(size_t{0}, policy.remembered_count());
  CPPUNIT_ASSERT(!policy.next_absent_time());
}

void
test_utp_accept_policy::test_port_is_open_to_some() {
  policy_type policy;

  auto is_refused = [&](const char* str) { return policy.answer_request(address(str, 6881).get(), 1s) == answer::refuse; };

  policy.tcp_connection_from(address("192.168.1.2", 40000).get());

  CPPUNIT_ASSERT(is_refused("10.0.0.1"));
  CPPUNIT_ASSERT(is_refused("172.31.0.1"));
  CPPUNIT_ASSERT(is_refused("100.64.0.1"));
  CPPUNIT_ASSERT(is_refused("127.0.0.1"));
  CPPUNIT_ASSERT(is_refused("::ffff:169.254.0.1"));
  CPPUNIT_ASSERT(is_refused("::1"));
  CPPUNIT_ASSERT(is_refused("fe80::1"));
  CPPUNIT_ASSERT(is_refused("fd00::1"));

  CPPUNIT_ASSERT(!is_refused("172.32.0.1"));
  CPPUNIT_ASSERT(!is_refused("100.128.0.1"));
  CPPUNIT_ASSERT(!is_refused("2a00::1"));
  CPPUNIT_ASSERT(!policy.is_tcp_port_open(AF_INET));

  policy.tcp_connection_from(address("2a00::2", 40000).get());

  CPPUNIT_ASSERT(is_refused("2a00::1"));
  CPPUNIT_ASSERT(!is_refused("5.5.5.5"));
  CPPUNIT_ASSERT(!policy.is_tcp_port_open(AF_INET));

  policy.tcp_connection_from(address("::ffff:6.6.6.6", 40000).get());

  CPPUNIT_ASSERT(is_refused("5.5.5.5"));
  CPPUNIT_ASSERT(policy.is_tcp_port_open(AF_INET));
}

void
test_utp_accept_policy::test_local_peers_are_expected_over_tcp() {
  policy_type policy;
  policy.expect_tcp_from_local();

  CPPUNIT_ASSERT(policy.answer_request(address("5.5.5.5", 6881).get(), 1s) == answer::accept);

  for (unsigned int i = 0; i != policy_type::tcp_is_closed_count; ++i)
    CPPUNIT_ASSERT(policy.answer_request(address(("192.168.1." + std::to_string(i + 1)).c_str(), 6881).get(), 1s) == answer::refuse);

  // None of them can reach the port.
  CPPUNIT_ASSERT_EQUAL(size_t{policy_type::tcp_is_closed_count}, policy.take_absent(4s).size());
  CPPUNIT_ASSERT(policy.answer_request(address("192.168.1.100", 6881).get(), 5s) == answer::accept);
}

void
test_utp_accept_policy::test_peer_comes_over_tcp() {
  auto policy = policy_with_open_port();

  CPPUNIT_ASSERT(policy.answer_request(address("1.2.3.4", 6881).get(), 1s) == answer::refuse);

  // The TCP connection has another source port, and an IPv6 socket maps the address.
  CPPUNIT_ASSERT(policy.tcp_connection_from(address("::ffff:1.2.3.4", 40000).get()).empty());

  CPPUNIT_ASSERT(policy.take_absent(1min).empty());
  CPPUNIT_ASSERT(!policy.next_absent_time());

  CPPUNIT_ASSERT_EQUAL(uint64_t{1}, policy.came_over_tcp_count());
  CPPUNIT_ASSERT_EQUAL(uint64_t{0}, policy.absent_count());
}

void
test_utp_accept_policy::test_peer_stays_away() {
  auto policy = policy_with_open_port();

  CPPUNIT_ASSERT(!policy.next_absent_time());
  CPPUNIT_ASSERT(policy.answer_request(address("1.2.3.4", 6881).get(), 1s) == answer::refuse);
  CPPUNIT_ASSERT(policy.next_absent_time() == 1s + policy_type::wait_for_tcp);

  CPPUNIT_ASSERT(policy.take_absent(1s + policy_type::wait_for_tcp - 1us).empty());

  auto absent = policy.take_absent(1s + policy_type::wait_for_tcp);

  CPPUNIT_ASSERT_EQUAL(size_t{1}, absent.size());
  CPPUNIT_ASSERT(absent.front().requests.empty());
  CPPUNIT_ASSERT(torrent::sa_equal(absent.front().address.get(), address("1.2.3.4", 6881).get()));

  CPPUNIT_ASSERT(!policy.next_absent_time());
  CPPUNIT_ASSERT(policy.take_absent(1min).empty());
  CPPUNIT_ASSERT(policy.answer_request(address("1.2.3.4", 7000).get(), 1min) == answer::accept);

  // Transmission set to uTP only asks again that late.
  CPPUNIT_ASSERT(policy.answer_request(address("1.2.3.4", 6881).get(), 16min) == answer::accept);
  CPPUNIT_ASSERT(policy.answer_request(address("1.2.3.4", 6881).get(), 47min) == answer::accept);
}

void
test_utp_accept_policy::test_two_clients_behind_one_address() {
  auto policy = policy_with_open_port();

  policy.answer_request(address("1.2.3.4", 6881).get(), 1s);
  policy.tcp_connection_from(address("1.2.3.4", 40000).get());

  // The other one has no TCP. The refusal of the first is not its own.
  CPPUNIT_ASSERT(policy.answer_request(address("1.2.3.4", 7000).get(), 2s) == answer::refuse);
  CPPUNIT_ASSERT(policy.take_absent(1s + policy_type::wait_for_tcp).empty());

  CPPUNIT_ASSERT_EQUAL(size_t{1}, policy.take_absent(2s + policy_type::wait_for_tcp).size());
  CPPUNIT_ASSERT(policy.answer_request(address("1.2.3.4", 7000).get(), 5s) == answer::accept);

  // It stays remembered for its own time, not for that of the first.
  CPPUNIT_ASSERT(policy.answer_request(address("1.2.3.4", 7000).get(), 1s + policy_type::remember_time) == answer::accept);
  CPPUNIT_ASSERT(policy.answer_request(address("1.2.3.4", 7000).get(), 2s + policy_type::remember_time) == answer::refuse);
}

void
test_utp_accept_policy::test_held_request_is_accepted() {
  auto policy = policy_with_open_port();
  auto peer   = address("1.2.3.4", 6881);

  CPPUNIT_ASSERT(policy.answer_request(peer.get(), 1s) == answer::refuse);

  // The same request twice counts once.
  for (int i = 0; i != 2; ++i) {
    CPPUNIT_ASSERT(policy.answer_request(peer.get(), 1100ms) == answer::hold);
    policy.hold(peer.get(), request_packet, sizeof(request_packet), 77);
  }

  CPPUNIT_ASSERT_EQUAL(size_t{1}, policy.held_count());

  auto absent = policy.take_absent(1s + policy_type::wait_for_tcp);

  CPPUNIT_ASSERT_EQUAL(size_t{1}, absent.size());
  CPPUNIT_ASSERT_EQUAL(size_t{1}, absent.front().requests.size());

  const auto& request = absent.front().requests.front();

  CPPUNIT_ASSERT(request.packet == std::vector<uint8_t>(std::begin(request_packet), std::end(request_packet)));
  CPPUNIT_ASSERT_EQUAL(uint64_t{77}, request.received);
  CPPUNIT_ASSERT_EQUAL(size_t{0}, policy.held_count());

  // The held packet is processed again right away.
  CPPUNIT_ASSERT(policy.answer_request(request.address.get(), 1s + policy_type::wait_for_tcp) == answer::accept);
}

void
test_utp_accept_policy::test_held_request_is_refused_after_tcp() {
  auto policy = policy_with_open_port();
  auto peer   = address("1.2.3.4", 6881);

  policy.answer_request(peer.get(), 1s);
  policy.answer_request(peer.get(), 1100ms);
  policy.hold(peer.get(), request_packet, sizeof(request_packet), 0);

  CPPUNIT_ASSERT_EQUAL(size_t{1}, policy.tcp_connection_from(address("1.2.3.4", 40000).get()).size());
  CPPUNIT_ASSERT_EQUAL(size_t{0}, policy.held_count());

  CPPUNIT_ASSERT(policy.take_absent(1min).empty());
}

void
test_utp_accept_policy::test_each_connection_is_held() {
  auto policy = policy_with_open_port();
  auto peer   = address("1.2.3.4", 6881);

  policy.answer_request(peer.get(), 1s);

  // From the same port for two torrents.
  policy.hold(peer.get(), request_packet, sizeof(request_packet), 0);
  policy.hold(peer.get(), other_request_packet, sizeof(other_request_packet), 0);

  CPPUNIT_ASSERT_EQUAL(size_t{2}, policy.take_absent(1s + policy_type::wait_for_tcp).front().requests.size());
}

void
test_utp_accept_policy::test_tcp_is_closed() {
  auto policy = policy_with_open_port();

  for (unsigned int i = 0; i != policy_type::tcp_is_closed_count; ++i)
    CPPUNIT_ASSERT(policy.answer_request(address(i).get(), 1s) == answer::refuse);

  CPPUNIT_ASSERT_EQUAL(size_t{policy_type::tcp_is_closed_count}, policy.take_absent(4s).size());
  CPPUNIT_ASSERT(policy.answer_request(address(100).get(), 5s) == answer::accept);

  // One connection shows that the port is open after all.
  policy.tcp_connection_from(address(200).get());
  CPPUNIT_ASSERT(policy.answer_request(address(101).get(), 6s) == answer::refuse);
}

void
test_utp_accept_policy::test_peer_is_forgotten() {
  auto policy = policy_with_open_port();
  auto peer   = address("1.2.3.4", 6881);

  policy.answer_request(peer.get(), 1s);
  policy.take_absent(4s);

  CPPUNIT_ASSERT(policy.answer_request(peer.get(), policy_type::remember_time) == answer::accept);
  CPPUNIT_ASSERT(policy.answer_request(peer.get(), 1s + policy_type::remember_time) == answer::refuse);
  CPPUNIT_ASSERT_EQUAL(size_t{1}, policy.remembered_count());
}

void
test_utp_accept_policy::test_flood_is_bounded() {
  auto policy = policy_with_open_port();

  for (unsigned int i = 0; i != 2 * policy_type::max_remembered; ++i) {
    auto peer = address(i);

    CPPUNIT_ASSERT(policy.answer_request(peer.get(), 1s) == answer::refuse);

    if (policy.answer_request(peer.get(), 1s) == answer::hold)
      policy.hold(peer.get(), request_packet, sizeof(request_packet), 0);
  }

  CPPUNIT_ASSERT_EQUAL(size_t{policy_type::max_remembered}, policy.remembered_count());
  CPPUNIT_ASSERT_EQUAL(size_t{policy_type::max_held}, policy.held_count());

  // A real peer still gets its turn.
  auto peer = address("200.1.2.3", 6881);

  CPPUNIT_ASSERT(policy.answer_request(peer.get(), 2s) == answer::refuse);
  CPPUNIT_ASSERT(policy.answer_request(peer.get(), 2s) == answer::hold);

  CPPUNIT_ASSERT_EQUAL(size_t{policy_type::max_remembered}, policy.remembered_count());
  CPPUNIT_ASSERT_EQUAL(size_t{policy_type::max_remembered}, policy.take_absent(2s + policy_type::wait_for_tcp).size());
  CPPUNIT_ASSERT_EQUAL(size_t{0}, policy.held_count());

  CPPUNIT_ASSERT(policy.answer_request(peer.get(), 5s) == answer::accept);
}

void
test_utp_accept_policy::test_clear() {
  auto policy = policy_with_open_port();
  auto peer   = address("1.2.3.4", 6881);

  policy.answer_request(peer.get(), 1s);
  policy.hold(peer.get(), request_packet, sizeof(request_packet), 0);
  policy.clear();

  CPPUNIT_ASSERT_EQUAL(size_t{0}, policy.remembered_count());
  CPPUNIT_ASSERT_EQUAL(size_t{0}, policy.held_count());
  CPPUNIT_ASSERT(!policy.next_absent_time());
  CPPUNIT_ASSERT(policy.answer_request(peer.get(), 1s) == answer::accept);
}

#endif
