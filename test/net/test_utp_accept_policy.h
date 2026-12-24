#ifndef LIBTORRENT_TEST_NET_TEST_UTP_ACCEPT_POLICY_H
#define LIBTORRENT_TEST_NET_TEST_UTP_ACCEPT_POLICY_H

#include "helpers/test_fixture.h"

class test_utp_accept_policy : public test_fixture {
  CPPUNIT_TEST_SUITE(test_utp_accept_policy);

  CPPUNIT_TEST(test_port_is_not_known_to_be_open);
  CPPUNIT_TEST(test_port_is_open_to_some);
  CPPUNIT_TEST(test_local_peers_are_expected_over_tcp);
  CPPUNIT_TEST(test_peer_comes_over_tcp);
  CPPUNIT_TEST(test_peer_stays_away);
  CPPUNIT_TEST(test_two_clients_behind_one_address);
  CPPUNIT_TEST(test_held_request_is_accepted);
  CPPUNIT_TEST(test_held_request_is_refused_after_tcp);
  CPPUNIT_TEST(test_each_connection_is_held);
  CPPUNIT_TEST(test_tcp_is_closed);
  CPPUNIT_TEST(test_peer_is_forgotten);
  CPPUNIT_TEST(test_flood_is_bounded);
  CPPUNIT_TEST(test_clear);

  CPPUNIT_TEST_SUITE_END();

public:
  static void test_port_is_not_known_to_be_open();
  static void test_port_is_open_to_some();
  static void test_local_peers_are_expected_over_tcp();
  static void test_peer_comes_over_tcp();
  static void test_peer_stays_away();
  static void test_two_clients_behind_one_address();
  static void test_held_request_is_accepted();
  static void test_held_request_is_refused_after_tcp();
  static void test_each_connection_is_held();
  static void test_tcp_is_closed();
  static void test_peer_is_forgotten();
  static void test_flood_is_bounded();
  static void test_clear();
};

#endif
