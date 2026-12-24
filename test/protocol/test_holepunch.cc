#include "config.h"

#include "test/protocol/test_holepunch.h"

#include <arpa/inet.h>
#include <string>

#include "protocol/holepunch_message.h"
#include "torrent/net/socket_address.h"

CPPUNIT_TEST_SUITE_REGISTRATION(TestHolepunch);

using torrent::protocol::HolepunchLimit;
using torrent::protocol::HolepunchMessage;

namespace {

HolepunchMessage
make_message(HolepunchMessage::type_t type, const char* address, uint16_t port, uint32_t error_code = 0) {
  HolepunchMessage message;
  message.type       = type;
  message.error_code = error_code;

  if (inet_pton(AF_INET, address, &message.address.inet.sin_addr) == 1) {
    message.address.inet.sin_family = AF_INET;
    message.address.inet.sin_port   = htons(port);
    return message;
  }

  if (inet_pton(AF_INET6, address, &message.address.inet6.sin6_addr) != 1)
    throw std::runtime_error("bad test address");

  message.address.inet6.sin6_family = AF_INET6;
  message.address.inet6.sin6_port   = htons(port);
  return message;
}

auto
parse(const std::string& data) {
  return HolepunchMessage::parse(data.data(), data.size());
}

constexpr int  max_burst = 10;
constexpr auto start     = HolepunchLimit::time_type(std::chrono::hours(1000));

int
take_all(HolepunchLimit& limit, HolepunchLimit::time_type now) {
  int count = 0;

  while (limit.take(now))
    count++;

  return count;
}

} // namespace

// The layout of BEP 55: type, address type, address, port, error code, all in network byte order.
void
TestHolepunch::test_message_bytes() {
  CPPUNIT_ASSERT_EQUAL(std::string("\x00\x00" "\x01\x02\x03\x04" "\x1a\xe1" "\x00\x00\x00\x00", 12),
                       make_message(HolepunchMessage::rendezvous, "1.2.3.4", 6881).str());

  CPPUNIT_ASSERT_EQUAL(std::string("\x02\x00" "\x01\x02\x03\x04" "\x1a\xe1" "\x00\x00\x00\x03", 12),
                       make_message(HolepunchMessage::error, "1.2.3.4", 6881, HolepunchMessage::no_support).str());

  CPPUNIT_ASSERT_EQUAL(std::string("\x01\x01" "\x2a\x01\0\0\0\0\0\0\0\0\0\0\0\0\0\x05" "\x1a\xe1" "\x00\x00\x00\x00", 24),
                       make_message(HolepunchMessage::connect, "2a01::5", 6881).str());

  CPPUNIT_ASSERT(HolepunchMessage{}.str().empty());
}

void
TestHolepunch::test_message_round_trip() {
  for (auto type : { HolepunchMessage::rendezvous, HolepunchMessage::connect, HolepunchMessage::error }) {
    for (auto address : { "203.0.113.7", "2a01:e34:ec02::1" }) {
      auto sent     = make_message(type, address, 51413, type == HolepunchMessage::error ? HolepunchMessage::not_connected : 0);
      auto received = parse(sent.str());

      CPPUNIT_ASSERT(received);
      CPPUNIT_ASSERT_EQUAL(static_cast<int>(sent.type), static_cast<int>(received->type));
      CPPUNIT_ASSERT_EQUAL(sent.error_code, received->error_code);
      CPPUNIT_ASSERT(torrent::sa_equal(&sent.address.sa, &received->address.sa));
    }
  }
}

void
TestHolepunch::test_message_without_error_code() {
  for (auto address : { "203.0.113.7", "2a01:e34:ec02::1" }) {
    auto connect = make_message(HolepunchMessage::connect, address, 51413).str();
    auto error   = make_message(HolepunchMessage::error, address, 51413, HolepunchMessage::no_self).str();

    connect.resize(connect.size() - 4);
    error.resize(error.size() - 4);

    auto received = parse(connect);

    CPPUNIT_ASSERT(received);
    CPPUNIT_ASSERT_EQUAL(uint16_t{51413}, torrent::sa_port(&received->address.sa));

    CPPUNIT_ASSERT(!parse(error));
  }
}

void
TestHolepunch::test_message_malformed() {
  auto inet  = make_message(HolepunchMessage::connect, "203.0.113.7", 51413).str();
  auto inet6 = make_message(HolepunchMessage::connect, "2a01::1", 51413).str();

  for (size_t length = 0; length <= inet.size(); ++length)
    CPPUNIT_ASSERT_EQUAL(length == 8 || length == 12, parse(inet.substr(0, length)).has_value());

  for (size_t length = 0; length <= inet6.size(); ++length)
    CPPUNIT_ASSERT_EQUAL(length == 20 || length == 24, parse(inet6.substr(0, length)).has_value());

  CPPUNIT_ASSERT(!parse(inet + '\0'));
  CPPUNIT_ASSERT(!parse(inet6 + '\0'));

  auto unknown_type = inet;
  unknown_type[0] = 3;
  CPPUNIT_ASSERT(!parse(unknown_type));

  auto unknown_address_type = inet;
  unknown_address_type[1] = 2;
  CPPUNIT_ASSERT(!parse(unknown_address_type));
}

void
TestHolepunch::test_limit() {
  HolepunchLimit limit(max_burst);

  CPPUNIT_ASSERT_EQUAL(max_burst, take_all(limit, start));
  CPPUNIT_ASSERT_EQUAL(0, take_all(limit, start + HolepunchLimit::interval / 2));

  CPPUNIT_ASSERT_EQUAL(1, take_all(limit, start + HolepunchLimit::interval));
  CPPUNIT_ASSERT_EQUAL(0, take_all(limit, start + HolepunchLimit::interval));
  CPPUNIT_ASSERT_EQUAL(3, take_all(limit, start + 4 * HolepunchLimit::interval));
}

void
TestHolepunch::test_limit_saves_no_more_than_a_burst() {
  HolepunchLimit limit(max_burst);

  CPPUNIT_ASSERT_EQUAL(max_burst, take_all(limit, start));
  CPPUNIT_ASSERT_EQUAL(max_burst, take_all(limit, start + std::chrono::hours(24)));
}

void
TestHolepunch::test_limit_when_the_clock_is_set_back() {
  HolepunchLimit limit(max_burst);

  CPPUNIT_ASSERT_EQUAL(max_burst, take_all(limit, start));

  auto earlier = start - std::chrono::hours(24);

  CPPUNIT_ASSERT_EQUAL(0, take_all(limit, earlier));
  CPPUNIT_ASSERT_EQUAL(1, take_all(limit, earlier + HolepunchLimit::interval));
}
