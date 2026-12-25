#include "helpers/test_fixture.h"

class test_peer_exchange : public test_fixture {
  CPPUNIT_TEST_SUITE(test_peer_exchange);

  CPPUNIT_TEST(test_lists);

  CPPUNIT_TEST_SUITE_END();

public:
  void setUp() override;
  void tearDown() override;

  void test_lists();
};
