#include "config.h"

#include "test/protocol/test_hole_punch_targets.h"

#include <arpa/inet.h>

#include "download/hole_punch_targets.h"
#include "torrent/net/socket_address.h"

CPPUNIT_TEST_SUITE_REGISTRATION(TestHolePunchTargets);

using torrent::HashString;
using torrent::download::HolePunchTargets;

namespace {

torrent::sa_inet_union
make_target(uint32_t host) {
  torrent::sa_inet_union address{};
  address.inet.sin_family      = AF_INET;
  address.inet.sin_addr.s_addr = htonl(0xc6336400 + host);
  address.inet.sin_port        = htons(6881);
  return address;
}

HashString
make_relay(char id) {
  HashString relay;
  relay.clear(id);
  return relay;
}

bool
any_relay(const HashString&) {
  return true;
}

} // namespace

void
TestHolePunchTargets::test_relay_before_target() {
  HolePunchTargets targets;
  auto target = make_target(1);

  // Nobody waits for the relay yet, so it is not asked.
  CPPUNIT_ASSERT(!targets.introduce(&target.sa, make_relay('a')));

  targets.wait_for_relay(&target.sa);
  CPPUNIT_ASSERT(targets.next_relay(&target.sa, any_relay) == make_relay('a'));
}

void
TestHolePunchTargets::test_target_before_relay() {
  HolePunchTargets targets;
  auto target = make_target(1);

  targets.wait_for_relay(&target.sa);
  CPPUNIT_ASSERT(!targets.next_relay(&target.sa, any_relay));

  CPPUNIT_ASSERT(targets.introduce(&target.sa, make_relay('a')));
  CPPUNIT_ASSERT(targets.next_relay(&target.sa, any_relay) == make_relay('a'));

  // One relay is asked at a time.
  targets.asked(&target.sa, make_relay('a'));
  CPPUNIT_ASSERT(!targets.introduce(&target.sa, make_relay('b')));
}

void
TestHolePunchTargets::test_refusal_moves_to_next_relay() {
  HolePunchTargets targets;
  auto target = make_target(1);

  targets.introduce(&target.sa, make_relay('a'));
  targets.introduce(&target.sa, make_relay('b'));
  targets.wait_for_relay(&target.sa);

  CPPUNIT_ASSERT(targets.next_relay(&target.sa, any_relay) == make_relay('b'));
  targets.asked(&target.sa, make_relay('b'));

  // Only the relay that was asked can refuse.
  CPPUNIT_ASSERT(!targets.remove_relay(&target.sa, make_relay('c')));
  CPPUNIT_ASSERT(targets.remove_relay(&target.sa, make_relay('b')));
  CPPUNIT_ASSERT(!targets.remove_relay(&target.sa, make_relay('b')));

  CPPUNIT_ASSERT(targets.next_relay(&target.sa, any_relay) == make_relay('a'));
  targets.asked(&target.sa, make_relay('a'));
  CPPUNIT_ASSERT(targets.remove_relay(&target.sa, make_relay('a')));

  // The target waits for another relay again.
  CPPUNIT_ASSERT(!targets.next_relay(&target.sa, any_relay));
  CPPUNIT_ASSERT(targets.introduce(&target.sa, make_relay('d')));
}

void
TestHolePunchTargets::test_preferred_relay_comes_first() {
  HolePunchTargets targets;
  auto target = make_target(1);

  for (char id : { 'a', 'b', 'c' })
    targets.introduce(&target.sa, make_relay(id));

  auto prefer = [](char id) {
      return [id](const HashString& relay) { return relay == make_relay(id); };
    };

  CPPUNIT_ASSERT(targets.next_relay(&target.sa, prefer('a')) == make_relay('a'));
  CPPUNIT_ASSERT(targets.next_relay(&target.sa, prefer('b')) == make_relay('b'));

  // None of them is preferred.
  CPPUNIT_ASSERT(targets.next_relay(&target.sa, prefer('d')) == make_relay('c'));
}

void
TestHolePunchTargets::test_waiting_targets() {
  HolePunchTargets targets;
  auto introduced = make_target(1);
  auto without    = make_target(2);
  auto target     = make_target(3);

  targets.introduce(&introduced.sa, make_relay('a'));
  targets.wait_for_relay(&without.sa);
  CPPUNIT_ASSERT(targets.waiting().empty());

  targets.introduce(&target.sa, make_relay('a'));
  targets.wait_for_relay(&target.sa);
  CPPUNIT_ASSERT_EQUAL(size_t{1}, targets.waiting().size());
  CPPUNIT_ASSERT(torrent::sa_equal(&target.sa, &targets.waiting().front().sa));

  targets.asked(&target.sa, make_relay('a'));
  CPPUNIT_ASSERT(targets.waiting().empty());
}

void
TestHolePunchTargets::test_relays_are_limited() {
  HolePunchTargets targets;
  auto target = make_target(1);

  targets.wait_for_relay(&target.sa);

  // The same relay lists the target again and again.
  for (int i = 0; i < 100; ++i)
    targets.introduce(&target.sa, make_relay('a'));

  for (char id = 'b'; id < 'z'; ++id)
    targets.introduce(&target.sa, make_relay(id));

  size_t count = 0;

  while (auto relay = targets.next_relay(&target.sa, any_relay)) {
    targets.remove_relay(&target.sa, *relay);
    count++;
  }

  CPPUNIT_ASSERT_EQUAL(HolePunchTargets::max_relays, count);
}

void
TestHolePunchTargets::test_oldest_target_makes_room() {
  HolePunchTargets targets;
  auto first  = make_target(0);
  auto second = make_target(1);

  for (uint32_t i = 0; i < HolePunchTargets::max_targets; ++i) {
    auto target = make_target(i);
    targets.introduce(&target.sa, make_relay('a'));
  }

  targets.wait_for_relay(&first.sa);

  auto last = make_target(HolePunchTargets::max_targets);
  targets.introduce(&last.sa, make_relay('a'));

  CPPUNIT_ASSERT_EQUAL(HolePunchTargets::max_targets, targets.size());
  CPPUNIT_ASSERT(targets.next_relay(&first.sa, any_relay));
  CPPUNIT_ASSERT(!targets.next_relay(&second.sa, any_relay));
  CPPUNIT_ASSERT(targets.next_relay(&last.sa, any_relay));
}

void
TestHolePunchTargets::test_relay_address() {
  auto is_relay_address = [](const char* address) {
      return HolePunchTargets::is_relay_address(torrent::sa_lookup_address(address, AF_UNSPEC).get());
    };

  CPPUNIT_ASSERT(is_relay_address("198.51.100.1"));

  // Peers in our own network, which see our address there.
  CPPUNIT_ASSERT(!is_relay_address("192.168.1.2"));
  CPPUNIT_ASSERT(!is_relay_address("10.0.0.2"));
  CPPUNIT_ASSERT(!is_relay_address("169.254.1.2"));
  CPPUNIT_ASSERT(!is_relay_address("127.0.0.1"));

  CPPUNIT_ASSERT(!is_relay_address("2001:db8::1"));
}
