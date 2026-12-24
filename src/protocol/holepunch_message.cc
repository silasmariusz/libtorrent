#include "config.h"

#include "protocol/holepunch_message.h"

#include <algorithm>
#include <arpa/inet.h>
#include <cstring>

namespace torrent::protocol {

namespace {

constexpr uint8_t address_inet    = 0;
constexpr uint8_t address_inet6   = 1;
constexpr size_t  header_size     = 2;
constexpr size_t  error_code_size = 4;

template <typename Type>
void
append(std::string& message, const Type& value) {
  message.append(reinterpret_cast<const char*>(&value), sizeof(value));
}

template <typename Type>
void
take(const char*& data, Type& value) {
  std::memcpy(&value, data, sizeof(value));
  data += sizeof(value);
}

} // namespace

std::optional<HolepunchMessage>
HolepunchMessage::parse(const char* data, size_t length) {
  if (length < header_size)
    return std::nullopt;

  auto type         = static_cast<uint8_t>(data[0]);
  auto address_type = static_cast<uint8_t>(data[1]);

  if (type > error || address_type > address_inet6)
    return std::nullopt;

  size_t full_size = address_type == address_inet ? size_inet : size_inet6;

  if (length != full_size && (type == error || length != full_size - error_code_size))
    return std::nullopt;

  HolepunchMessage message;
  message.type = static_cast<type_t>(type);

  data += header_size;

  if (address_type == address_inet) {
    message.address.inet.sin_family = AF_INET;
    take(data, message.address.inet.sin_addr);
    take(data, message.address.inet.sin_port);
  } else {
    message.address.inet6.sin6_family = AF_INET6;
    take(data, message.address.inet6.sin6_addr);
    take(data, message.address.inet6.sin6_port);
  }

  if (type == error) {
    take(data, message.error_code);
    message.error_code = ntohl(message.error_code);
  }

  return message;
}

std::string
HolepunchMessage::str() const {
  std::string message;
  message += static_cast<char>(type);

  switch (address.sa.sa_family) {
  case AF_INET:
    message += static_cast<char>(address_inet);
    append(message, address.inet.sin_addr);
    append(message, address.inet.sin_port);
    break;

  case AF_INET6:
    message += static_cast<char>(address_inet6);
    append(message, address.inet6.sin6_addr);
    append(message, address.inet6.sin6_port);
    break;

  default:
    return {};
  }

  append(message, htonl(error_code));
  return message;
}

const char*
holepunch_strerror(uint32_t error_code) {
  switch (error_code) {
  case HolepunchMessage::no_error:      return "no error";
  case HolepunchMessage::no_such_peer:  return "no such peer";
  case HolepunchMessage::not_connected: return "not connected to the peer";
  case HolepunchMessage::no_support:    return "the peer does not support it";
  case HolepunchMessage::no_self:       return "the peer is the one that asked";
  default:                              return "unknown error";
  }
}

bool
HolepunchLimit::take(time_type now) {
  // The clock may have been set back.
  m_due = std::clamp<time_type>(m_due, now - (m_max_burst - 1) * interval, now + interval);

  if (m_due > now)
    return false;

  m_due += interval;
  return true;
}

} // namespace torrent::protocol
