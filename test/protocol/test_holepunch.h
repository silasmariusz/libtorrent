#include "test/helpers/test_main_thread.h"

class TestHolepunch : public TestFixtureWithMainThread {
  CPPUNIT_TEST_SUITE(TestHolepunch);

  CPPUNIT_TEST(test_message_bytes);
  CPPUNIT_TEST(test_message_round_trip);
  CPPUNIT_TEST(test_message_without_error_code);
  CPPUNIT_TEST(test_message_malformed);
  CPPUNIT_TEST(test_limit);
  CPPUNIT_TEST(test_limit_saves_no_more_than_a_burst);
  CPPUNIT_TEST(test_limit_when_the_clock_is_set_back);

  CPPUNIT_TEST_SUITE_END();

public:
  void test_message_bytes();
  void test_message_round_trip();
  void test_message_without_error_code();
  void test_message_malformed();
  void test_limit();
  void test_limit_saves_no_more_than_a_burst();
  void test_limit_when_the_clock_is_set_back();
};
