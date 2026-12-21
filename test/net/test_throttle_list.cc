#include "config.h"

#include "test/net/test_throttle_list.h"

#include "net/throttle_list.h"
#include "torrent/throttle.h"

CPPUNIT_TEST_SUITE_NAMED_REGISTRATION(test_throttle_list, "net");

// update_quota() first sets the new quota aside for unthrottled traffic and makes the previous one allocatable, so
// unallocated quota appears from the second update on.

void
test_throttle_list::test_unused_quota_kept_one_update() {
  torrent::ThrottleList list;
  list.enable();

  for (int i = 0; i < 5; i++)
    list.update_quota(100000);

  CPPUNIT_ASSERT_EQUAL(uint32_t{100000}, list.unallocated_quota());
}

void
test_throttle_list::test_unused_quota_carries() {
  torrent::ThrottleList list;
  list.set_max_carry(1000000);
  list.enable();

  list.update_quota(100000);
  list.update_quota(100000);
  CPPUNIT_ASSERT_EQUAL(uint32_t{100000}, list.unallocated_quota());

  CPPUNIT_ASSERT_EQUAL(int32_t{100000}, list.update_quota(100000));
  CPPUNIT_ASSERT_EQUAL(uint32_t{200000}, list.unallocated_quota());
}

void
test_throttle_list::test_carry_is_bounded() {
  torrent::ThrottleList list;
  list.set_max_carry(250000);
  list.enable();

  int32_t used = 0;

  for (int i = 0; i < 10; i++)
    used += list.update_quota(100000);

  // Quota past the bound is handed back as unused, so the throttle above counts only what the list kept.
  CPPUNIT_ASSERT_EQUAL(uint32_t{250000}, list.unallocated_quota());
  CPPUNIT_ASSERT_EQUAL(int32_t{250000 + 100000}, used);
}

void
test_throttle_list::test_throttle_sets_carry_from_rate() {
  auto throttle = torrent::Throttle::create_throttle();

  throttle->set_max_rate(80 << 20);
  CPPUNIT_ASSERT_EQUAL(uint32_t{80 << 20}, throttle->throttle_list()->max_carry());

  throttle->set_max_rate(0);
  CPPUNIT_ASSERT_EQUAL(uint32_t{0}, throttle->throttle_list()->max_carry());

  torrent::Throttle::destroy_throttle(throttle);
}
