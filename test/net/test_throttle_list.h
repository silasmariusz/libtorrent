#ifndef LIBTORRENT_TEST_NET_TEST_THROTTLE_LIST_H
#define LIBTORRENT_TEST_NET_TEST_THROTTLE_LIST_H

#include "helpers/test_main_thread.h"

class test_throttle_list : public TestFixtureWithMainThread {
  CPPUNIT_TEST_SUITE(test_throttle_list);

  CPPUNIT_TEST(test_unused_quota_kept_one_update);
  CPPUNIT_TEST(test_unused_quota_carries);
  CPPUNIT_TEST(test_carry_is_bounded);
  CPPUNIT_TEST(test_throttle_sets_carry_from_rate);

  CPPUNIT_TEST_SUITE_END();

public:
  void test_unused_quota_kept_one_update();
  void test_unused_quota_carries();
  void test_carry_is_bounded();
  void test_throttle_sets_carry_from_rate();
};

#endif
