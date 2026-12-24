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

constexpr uint8_t request_packet[] = { 0x41, 1, 2, 3 };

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

} // namespace

void
test_utp_accept_policy::test_peer_comes_over_tcp() {
  policy_type policy;

  CPPUNIT_ASSERT(policy.answer_request(address("10.0.0.1", 6881).get(), 1s) == answer::refuse);

  // The TCP connection has another source port, and an IPv6 socket maps the address.
  CPPUNIT_ASSERT(policy.tcp_connection_from(address("::ffff:10.0.0.1", 40000).get()).empty());

  CPPUNIT_ASSERT(policy.take_absent(1min).empty());
  CPPUNIT_ASSERT(policy.answer_request(address("10.0.0.1", 6881).get(), 1min) == answer::refuse);

  CPPUNIT_ASSERT_EQUAL(uint64_t{1}, policy.came_over_tcp_count());
  CPPUNIT_ASSERT_EQUAL(uint64_t{0}, policy.absent_count());
}

void
test_utp_accept_policy::test_peer_stays_away() {
  policy_type policy;

  CPPUNIT_ASSERT(!policy.next_absent_time());
  CPPUNIT_ASSERT(policy.answer_request(address("10.0.0.1", 6881).get(), 1s) == answer::refuse);
  CPPUNIT_ASSERT(policy.next_absent_time() == 1s + policy_type::wait_for_tcp);

  CPPUNIT_ASSERT(policy.take_absent(1s + policy_type::wait_for_tcp - 1us).empty());

  auto absent = policy.take_absent(1s + policy_type::wait_for_tcp);

  CPPUNIT_ASSERT_EQUAL(size_t{1}, absent.size());
  CPPUNIT_ASSERT(absent.front().requests.empty());
  CPPUNIT_ASSERT(torrent::sa_equal(absent.front().address.get(), address("10.0.0.1", 6881).get()));

  CPPUNIT_ASSERT(!policy.next_absent_time());
  CPPUNIT_ASSERT(policy.take_absent(1min).empty());
  CPPUNIT_ASSERT(policy.answer_request(address("10.0.0.1", 7000).get(), 1min) == answer::accept);
}

void
test_utp_accept_policy::test_held_request_is_accepted() {
  policy_type policy;
  auto        peer = address("10.0.0.1", 6881);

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
  policy_type policy;
  auto        peer = address("10.0.0.1", 6881);

  policy.answer_request(peer.get(), 1s);
  policy.answer_request(peer.get(), 1100ms);
  policy.hold(peer.get(), request_packet, sizeof(request_packet), 0);

  CPPUNIT_ASSERT_EQUAL(size_t{1}, policy.tcp_connection_from(address("10.0.0.1", 40000).get()).size());
  CPPUNIT_ASSERT_EQUAL(size_t{0}, policy.held_count());

  CPPUNIT_ASSERT(policy.take_absent(1min).empty());
  CPPUNIT_ASSERT(policy.answer_request(peer.get(), 1min) == answer::refuse);
}

void
test_utp_accept_policy::test_tcp_is_closed() {
  policy_type policy;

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
  policy_type policy;
  auto        peer = address("10.0.0.1", 6881);

  policy.answer_request(peer.get(), 1s);
  policy.take_absent(4s);

  CPPUNIT_ASSERT(policy.answer_request(peer.get(), policy_type::remember_time) == answer::accept);
  CPPUNIT_ASSERT(policy.answer_request(peer.get(), 1s + policy_type::remember_time) == answer::refuse);
  CPPUNIT_ASSERT_EQUAL(size_t{1}, policy.remembered_count());
}

void
test_utp_accept_policy::test_flood_is_bounded() {
  policy_type policy;

  for (unsigned int i = 0; i != 2 * policy_type::max_remembered; ++i) {
    auto peer = address(i);

    CPPUNIT_ASSERT(policy.answer_request(peer.get(), 1s) == answer::refuse);

    if (policy.answer_request(peer.get(), 1s) == answer::hold)
      policy.hold(peer.get(), request_packet, sizeof(request_packet), 0);
  }

  CPPUNIT_ASSERT_EQUAL(size_t{policy_type::max_remembered}, policy.remembered_count());
  CPPUNIT_ASSERT_EQUAL(size_t{policy_type::max_held}, policy.held_count());

  // A forged address does not open the door: only silence over the whole wait does.
  policy.answer_request(address(0).get(), 1s + policy_type::remember_time);

  CPPUNIT_ASSERT_EQUAL(size_t{1}, policy.remembered_count());
  CPPUNIT_ASSERT_EQUAL(size_t{0}, policy.held_count());
}

void
test_utp_accept_policy::test_expected_peer_is_accepted() {
  policy_type policy;

  // A router may have given the peer another port than the one it was announced with.
  policy.expect(address("10.0.0.1", 6881).get(), 1s);
  CPPUNIT_ASSERT(policy.answer_request(address("10.0.0.1", 7000).get(), 2s) == answer::accept);
  CPPUNIT_ASSERT(policy.answer_request(address("10.0.0.2", 6881).get(), 2s) == answer::refuse);

  // The refusal before it does not count, and the one after it is a first one.
  policy.expect(address("10.0.0.2", 6881).get(), 2s);
  CPPUNIT_ASSERT(policy.answer_request(address("10.0.0.2", 6881).get(), 2s) == answer::accept);
  CPPUNIT_ASSERT(policy.answer_request(address("10.0.0.1", 6881).get(), 1s + policy_type::expect_time) == answer::refuse);

  // The places are free again when their time is over.
  for (unsigned int i = 0; i != 2 * policy_type::max_expected; ++i)
    policy.expect(address(i).get(), 1min);

  auto last = address(2 * policy_type::max_expected - 1);

  CPPUNIT_ASSERT(policy.answer_request(address(0).get(), 1min) == answer::accept);
  CPPUNIT_ASSERT(policy.answer_request(last.get(), 1min) == answer::refuse);

  policy.expect(last.get(), 1min + policy_type::expect_time);
  CPPUNIT_ASSERT(policy.answer_request(last.get(), 1min + policy_type::expect_time) == answer::accept);
}

#endif
