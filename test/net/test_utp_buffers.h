#ifndef LIBTORRENT_TEST_NET_TEST_UTP_BUFFERS_H
#define LIBTORRENT_TEST_NET_TEST_UTP_BUFFERS_H

#include "helpers/test_fixture.h"

class test_utp_buffers : public test_fixture {
  CPPUNIT_TEST_SUITE(test_utp_buffers);

  CPPUNIT_TEST(test_received_bytes_keep_their_order);
  CPPUNIT_TEST(test_read_into_a_full_disk);
  CPPUNIT_TEST(test_send_from_a_truncated_file);
  CPPUNIT_TEST(test_shared_bytes_stay_in_place);
  CPPUNIT_TEST(test_owner_is_held_until_acknowledged);
  CPPUNIT_TEST(test_bytes_without_owner_are_copied);
  CPPUNIT_TEST(test_nothing_is_found_in_an_empty_queue);
  CPPUNIT_TEST(test_missing_range_throws);
  CPPUNIT_TEST(test_random_operations);

  CPPUNIT_TEST_SUITE_END();

public:
  static void test_received_bytes_keep_their_order();
  static void test_read_into_a_full_disk();
  static void test_send_from_a_truncated_file();
  static void test_shared_bytes_stay_in_place();
  static void test_owner_is_held_until_acknowledged();
  static void test_bytes_without_owner_are_copied();
  static void test_nothing_is_found_in_an_empty_queue();
  static void test_missing_range_throws();
  static void test_random_operations();
};

#endif
