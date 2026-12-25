#ifndef LIBTORRENT_NET_LOCAL_DISCOVERY_MESSAGE_H
#define LIBTORRENT_NET_LOCAL_DISCOVERY_MESSAGE_H

#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "torrent/hash_string.h"

namespace torrent::net {

// One message of BEP 14: the port a client listens on, and the info hashes of some of its torrents.
struct LocalDiscoveryMessage {
  static constexpr size_t max_size          = 1400;  // What BEP 14 allows to send.
  static constexpr size_t max_hashes        = 24;
  static constexpr size_t max_received_size = 1500;
  static constexpr size_t max_cookie_size   = 64;

  // The host is the multicast group with its port. No more than max_hashes.
  std::string         write(std::string_view host) const;

  // Nothing unless the whole message is well-formed. Headers it does not know are left out.
  static std::optional<LocalDiscoveryMessage> parse(std::string_view data);

  uint16_t                port{};
  std::vector<HashString> hashes;
  std::string             cookie;
};

} // namespace torrent::net

#endif
