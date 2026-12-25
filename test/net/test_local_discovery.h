#include "helpers/test_main_thread.h"

class test_local_discovery_message : public test_fixture {
  CPPUNIT_TEST_SUITE(test_local_discovery_message);

  CPPUNIT_TEST(test_write_and_parse);
  CPPUNIT_TEST(test_full_message_fits);
  CPPUNIT_TEST(test_other_clients);
  CPPUNIT_TEST(test_broken);
  CPPUNIT_TEST(test_every_cut_and_changed_byte);

  CPPUNIT_TEST_SUITE_END();

public:
  void test_write_and_parse();
  void test_full_message_fits();
  void test_other_clients();
  void test_broken();
  void test_every_cut_and_changed_byte();
};

class test_local_discovery : public TestFixtureWithMainThread {
  CPPUNIT_TEST_SUITE(test_local_discovery);

  CPPUNIT_TEST(test_queue_interval);
  CPPUNIT_TEST(test_queue_shares);
  CPPUNIT_TEST(test_select_interfaces);
  CPPUNIT_TEST(test_neighbours);
  CPPUNIT_TEST(test_receive_limits);

  CPPUNIT_TEST_SUITE_END();

public:
  void setUp() override;
  void tearDown() override;

  void test_queue_interval();
  void test_queue_shares();
  void test_select_interfaces();
  void test_neighbours();
  void test_receive_limits();
};

class test_local_discovery_downloads : public test_fixture {
  CPPUNIT_TEST_SUITE(test_local_discovery_downloads);

  CPPUNIT_TEST(test_announced);
  CPPUNIT_TEST(test_peers);
  CPPUNIT_TEST(test_port_taken);
  CPPUNIT_TEST(test_off);

  CPPUNIT_TEST_SUITE_END();

public:
  void setUp() override;
  void tearDown() override;

  void test_announced();
  void test_peers();
  void test_port_taken();
  void test_off();
};
