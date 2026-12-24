#include "test/helpers/test_main_thread.h"

class TestHolepunch : public TestFixtureWithMainThread {
  CPPUNIT_TEST_SUITE(TestHolepunch);

  CPPUNIT_TEST(test_message_bytes);
  CPPUNIT_TEST(test_message_round_trip);
  CPPUNIT_TEST(test_message_without_error_code);
  CPPUNIT_TEST(test_message_malformed);

  CPPUNIT_TEST_SUITE_END();

public:
  void test_message_bytes();
  void test_message_round_trip();
  void test_message_without_error_code();
  void test_message_malformed();
};
