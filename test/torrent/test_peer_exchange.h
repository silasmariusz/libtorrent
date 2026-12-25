#include "helpers/test_fixture.h"

class test_peer_exchange : public test_fixture {
  CPPUNIT_TEST_SUITE(test_peer_exchange);

  CPPUNIT_TEST(test_lists);
  CPPUNIT_TEST(test_private);
  CPPUNIT_TEST(test_received);
  CPPUNIT_TEST(test_received_malformed);
  CPPUNIT_TEST(test_received_oversized);
  CPPUNIT_TEST(test_stopped);

  CPPUNIT_TEST_SUITE_END();

public:
  void setUp() override;
  void tearDown() override;

  void test_lists();
  void test_private();
  void test_received();
  void test_received_malformed();
  void test_received_oversized();
  void test_stopped();
};
