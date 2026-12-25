#include "config.h"

#include "net/local_discovery_message.h"

#include <algorithm>
#include <cstdint>
#include <strings.h>

#include "torrent/exceptions.h"
#include "torrent/utils/string_manip.h"

namespace torrent::net {

namespace {

constexpr std::string_view request_line = "BT-SEARCH * HTTP/1.1";
constexpr std::string_view line_end     = "\r\n";

bool
is_name(std::string_view text, std::string_view name) {
  return text.size() == name.size() && ::strncasecmp(text.data(), name.data(), name.size()) == 0;
}

std::string_view
trim(std::string_view text) {
  while (!text.empty() && text.front() == ' ')
    text.remove_prefix(1);
  while (!text.empty() && text.back() == ' ')
    text.remove_suffix(1);

  return text;
}

int
hex_value(char c) {
  if (c >= '0' && c <= '9')
    return c - '0';
  if (c >= 'a' && c <= 'f')
    return c - 'a' + 10;
  if (c >= 'A' && c <= 'F')
    return c - 'A' + 10;

  return -1;
}

std::optional<uint16_t>
parse_port(std::string_view text) {
  if (text.empty() || text.size() > 5)
    return {};

  uint32_t port{};

  for (char c : text) {
    if (c < '0' || c > '9')
      return {};

    port = port * 10 + (c - '0');
  }

  if (port == 0 || port > UINT16_MAX)
    return {};

  return static_cast<uint16_t>(port);
}

std::optional<HashString>
parse_hash(std::string_view text) {
  if (text.size() != 2 * HashString::size_data)
    return {};

  HashString hash;

  for (size_t i = 0; i < HashString::size_data; ++i) {
    int high = hex_value(text[2 * i]);
    int low  = hex_value(text[2 * i + 1]);

    if (high < 0 || low < 0)
      return {};

    hash[i] = static_cast<char>(high << 4 | low);
  }

  return hash;
}

} // namespace

std::string
LocalDiscoveryMessage::write(std::string_view host) const {
  std::string result;
  result.reserve(max_size);

  result.append(request_line).append(line_end);
  result.append("Host: ").append(host).append(line_end);
  result.append("Port: ").append(std::to_string(port)).append(line_end);

  for (const auto& hash : hashes)
    result.append("Infohash: ").append(utils::transform_to_hex_str(hash)).append(line_end);

  result.append("cookie: ").append(cookie).append(line_end);
  result.append(line_end).append(line_end);

  if (result.size() > max_size)
    throw internal_error("LocalDiscoveryMessage::write() message too long.");

  return result;
}

std::optional<LocalDiscoveryMessage>
LocalDiscoveryMessage::parse(std::string_view data) {
  if (data.size() > max_received_size)
    return {};

  // The next line without its end, and nothing when the data ends before the line does.
  auto next_line = [&data]() -> std::optional<std::string_view> {
      auto length = data.find(line_end);

      if (length == std::string_view::npos)
        return {};

      auto line = data.substr(0, length);
      data.remove_prefix(length + line_end.size());
      return line;
    };

  if (next_line() != request_line)
    return {};

  LocalDiscoveryMessage message;

  while (true) {
    auto line = next_line();

    if (!line)
      return {};

    if (line->empty())
      break;

    if (!std::all_of(line->begin(), line->end(), [](char c) { return c >= 0x20 && c < 0x7f; }))
      return {};

    auto colon = line->find(':');

    if (colon == 0 || colon == std::string_view::npos)
      return {};

    auto name  = line->substr(0, colon);
    auto value = trim(line->substr(colon + 1));

    if (is_name(name, "Port")) {
      auto port = parse_port(value);

      if (!port || message.port != 0)
        return {};

      message.port = *port;

    } else if (is_name(name, "Infohash")) {
      auto hash = parse_hash(value);

      if (!hash)
        return {};

      message.hashes.push_back(*hash);

    } else if (is_name(name, "cookie")) {
      if (value.size() > max_cookie_size || !message.cookie.empty())
        return {};

      message.cookie = value;
    }
  }

  // BEP 14 ends a message with two empty lines, some clients send one.
  if (data.find_first_not_of(line_end) != std::string_view::npos)
    return {};

  if (message.port == 0 || message.hashes.empty())
    return {};

  return message;
}

} // namespace torrent::net
