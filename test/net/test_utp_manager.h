#ifndef LIBTORRENT_TEST_NET_TEST_UTP_MANAGER_H
#define LIBTORRENT_TEST_NET_TEST_UTP_MANAGER_H

#include "helpers/test_main_thread.h"

class test_utp_manager : public TestFixtureWithMainThread {
  CPPUNIT_TEST_SUITE(test_utp_manager);

  CPPUNIT_TEST(test_flood_of_requests_leaves_room);
  CPPUNIT_TEST(test_silent_request_is_given_up);
  CPPUNIT_TEST(test_timers_run_when_the_scheduler_stands_still);
  CPPUNIT_TEST(test_safe_mode_leaves_local_peers_to_tcp);
  CPPUNIT_TEST(test_open_again_keeps_the_socket);
  CPPUNIT_TEST(test_packet_from_port_zero_is_dropped);

  CPPUNIT_TEST_SUITE_END();

public:
  void test_flood_of_requests_leaves_room();
  void test_silent_request_is_given_up();
  void test_timers_run_when_the_scheduler_stands_still();
  void test_safe_mode_leaves_local_peers_to_tcp();
  void test_open_again_keeps_the_socket();
  void test_packet_from_port_zero_is_dropped();
};

#endif
