#ifndef LIBTORRENT_TEST_NET_TEST_UDNS_RESOLVER_H
#define LIBTORRENT_TEST_NET_TEST_UDNS_RESOLVER_H

#include "helpers/test_fixture.h"
#include "helpers/test_main_thread.h"

class test_udns_resolver : public test_fixture {
  CPPUNIT_TEST_SUITE(test_udns_resolver);

  CPPUNIT_TEST(test_random32_exceeds_microsecond_range);
  CPPUNIT_TEST(test_reply_without_qr_flag_is_rejected);
  CPPUNIT_TEST(test_reply_with_qr_flag_is_accepted);

  CPPUNIT_TEST_SUITE_END();

public:
  void test_random32_exceeds_microsecond_range();
  void test_reply_without_qr_flag_is_rejected();
  void test_reply_with_qr_flag_is_accepted();
};

// Lookups of a whole resolver, with the name servers taken from the environment or from the system's configuration.
class test_udns_resolver_binding : public TestFixtureWithMainThread {
  CPPUNIT_TEST_SUITE(test_udns_resolver_binding);

  CPPUNIT_TEST(test_environment_name_servers);
  CPPUNIT_TEST(test_lookup_leaves_from_bind_address);
  CPPUNIT_TEST(test_lookup_follows_bind_address);
  CPPUNIT_TEST(test_lookup_leaves_through_bind_device);
  CPPUNIT_TEST(test_lookup_fails_without_bind_address);
  CPPUNIT_TEST(test_lookup_fails_without_bind_device);
  CPPUNIT_TEST(test_system_name_servers_are_not_bound);

  CPPUNIT_TEST_SUITE_END();

public:
  void setUp() override;
  void tearDown() override;

  void test_environment_name_servers();
  void test_lookup_leaves_from_bind_address();
  void test_lookup_follows_bind_address();
  void test_lookup_leaves_through_bind_device();
  void test_lookup_fails_without_bind_address();
  void test_lookup_fails_without_bind_device();
  void test_system_name_servers_are_not_bound();
};

#endif
