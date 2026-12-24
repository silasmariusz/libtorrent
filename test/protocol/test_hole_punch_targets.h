#include "test/helpers/test_main_thread.h"

class TestHolePunchTargets : public TestFixtureWithMainThread {
  CPPUNIT_TEST_SUITE(TestHolePunchTargets);

  CPPUNIT_TEST(test_relay_before_target);
  CPPUNIT_TEST(test_target_before_relay);
  CPPUNIT_TEST(test_refusal_moves_to_next_relay);
  CPPUNIT_TEST(test_preferred_relay_comes_first);
  CPPUNIT_TEST(test_waiting_targets);
  CPPUNIT_TEST(test_relays_are_limited);
  CPPUNIT_TEST(test_oldest_target_makes_room);
  CPPUNIT_TEST(test_relay_address);

  CPPUNIT_TEST_SUITE_END();

public:
  void test_relay_before_target();
  void test_target_before_relay();
  void test_refusal_moves_to_next_relay();
  void test_preferred_relay_comes_first();
  void test_waiting_targets();
  void test_relays_are_limited();
  void test_oldest_target_makes_room();
  void test_relay_address();
};
