#include "test/helpers/test_main_thread.h"

class test_fast_extension : public TestFixtureWithMainThread {
  CPPUNIT_TEST_SUITE(test_fast_extension);

  CPPUNIT_TEST(test_peer_support);
  CPPUNIT_TEST(test_write_have_all_and_have_none);
  CPPUNIT_TEST(test_write_and_read_reject_request);

  CPPUNIT_TEST(test_handshake_reads_have_all);
  CPPUNIT_TEST(test_handshake_reads_have_none);
  CPPUNIT_TEST(test_handshake_refuses_wrong_length_and_second_bitfield);
  CPPUNIT_TEST(test_handshake_leaves_have_all_without_support);

  CPPUNIT_TEST(test_rejected_request_frees_block);
  CPPUNIT_TEST(test_suggest_and_allowed_fast_are_read);
  CPPUNIT_TEST(test_late_have_none);
  CPPUNIT_TEST(test_message_without_support_closes);

  CPPUNIT_TEST_SUITE_END();

public:
  void test_peer_support();
  void test_write_have_all_and_have_none();
  void test_write_and_read_reject_request();

  void test_handshake_reads_have_all();
  void test_handshake_reads_have_none();
  void test_handshake_refuses_wrong_length_and_second_bitfield();
  void test_handshake_leaves_have_all_without_support();

  void test_rejected_request_frees_block();
  void test_suggest_and_allowed_fast_are_read();
  void test_late_have_none();
  void test_message_without_support_closes();
};
