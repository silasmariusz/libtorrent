// The ut_holepunch message of BEP 55.
//
// Two peers behind routers cannot reach each other, but both can reach a third one, the relay. One of them asks the
// relay for a 'rendezvous' with the other, the relay sends a 'connect' to both, and both dial at the same moment, so
// each router sees the request of the other side as an answer to its own.

#ifndef LIBTORRENT_PROTOCOL_HOLEPUNCH_MESSAGE_H
#define LIBTORRENT_PROTOCOL_HOLEPUNCH_MESSAGE_H

#include <chrono>
#include <cinttypes>
#include <optional>
#include <string>

#include "torrent/net/types.h"

namespace torrent::protocol {

struct HolepunchMessage {
  enum type_t : uint8_t {
    rendezvous,
    connect,
    error,
  };

  enum error_t : uint32_t {
    no_error,
    no_such_peer,     // The address is not one that can be dialled.
    not_connected,    // The relay has no connection to the target.
    no_support,       // The target does not take part in hole punching.
    no_self,          // The target is the peer that asked.
  };

  // Always with an error code, as the specification has it.
  static constexpr size_t size_inet  = 2 + 4 + 2 + 4;
  static constexpr size_t size_inet6 = 2 + 16 + 2 + 4;

  // Returns nothing for a message of an unknown type or of a wrong size. The error code may be left out of a message
  // that is not an error: libtorrent-rasterbar does so.
  static std::optional<HolepunchMessage> parse(const char* data, size_t length);

  // Empty when the address is neither IPv4 nor IPv6.
  std::string         str() const;

  type_t              type{rendezvous};
  sa_inet_union       address{};
  uint32_t            error_code{no_error};
};

const char* holepunch_strerror(uint32_t error_code);

// How many messages one peer may send to another. A message makes the receiver dial an address or write to another peer,
// so a peer sends a few of them at once and one more every few seconds.
class HolepunchLimit {
public:
  using time_type = std::chrono::microseconds;

  static constexpr time_type interval = std::chrono::seconds(3);

  explicit HolepunchLimit(int max_burst) : m_max_burst(max_burst) {}

  // False when the message is one too many.
  bool                take(time_type now);

private:
  int                 m_max_burst;

  // When the next message is due. One that is overdue leaves room for a few at once.
  time_type           m_due{};
};

} // namespace torrent::protocol

#endif
