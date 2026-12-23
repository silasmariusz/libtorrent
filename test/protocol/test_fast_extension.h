#include "test/helpers/test_main_thread.h"

class test_fast_extension : public TestFixtureWithMainThread {
  CPPUNIT_TEST_SUITE(test_fast_extension);

  CPPUNIT_TEST(test_peer_support);
  CPPUNIT_TEST(test_write_have_all_and_have_none);
  CPPUNIT_TEST(test_write_and_read_reject_request);

  CPPUNIT_TEST_SUITE_END();

public:
  void test_peer_support();
  void test_write_have_all_and_have_none();
  void test_write_and_read_reject_request();
};
