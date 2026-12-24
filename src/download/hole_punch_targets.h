// The peers that a download cannot connect to, and the connected peers that can introduce them.
//
// A peer that lists another one in ut_pex with the hole punching flag is connected to it, so it can act as the relay.
// The peer that cannot be reached and its relay become known in any order: a tracker may return the address minutes
// before ut_pex names the relay.

#ifndef LIBTORRENT_DOWNLOAD_HOLE_PUNCH_TARGETS_H
#define LIBTORRENT_DOWNLOAD_HOLE_PUNCH_TARGETS_H

#include <cinttypes>
#include <functional>
#include <map>
#include <optional>
#include <vector>

#include "torrent/hash_string.h"
#include "torrent/net/types.h"

namespace torrent::download {

class HolePunchTargets {
public:
  // The target used the longest time ago makes room for a new one.
  static constexpr size_t   max_targets = 512;
  static constexpr size_t   max_relays  = 4;

  // The relay is the id of a connected peer. True when the target is waiting for a relay.
  bool                      introduce(const sockaddr* target, const HashString& relay);

  // Whether a peer at this address can introduce us to others. One in our own network sees only our address there, which
  // helps nobody outside, and ut_pex tells us of no IPv6 peers that take part.
  static bool               is_relay_address(const sockaddr* address);

  // The target could not be reached directly.
  void                      wait_for_relay(const sockaddr* target);

  // Those that wait although there is a relay to ask.
  std::vector<sa_inet_union> waiting() const;

  // The one that introduced the target last comes first, but after the preferred ones.
  std::optional<HashString> next_relay(const sockaddr* target, const std::function<bool(const HashString&)>& is_preferred) const;

  void                      asked(const sockaddr* target, const HashString& relay);

  // The relay is of no use for this target. True when it is the one that was asked, so it is the turn of the next one.
  bool                      remove_relay(const sockaddr* target, const HashString& relay);

  size_t                    size() const { return m_targets.size(); }

private:
  struct Target {
    std::vector<HashString>   relays;
    std::optional<HashString> asked;
    bool                      is_waiting{};
    uint64_t                  last_used{};
  };

  struct less {
    bool operator()(const sa_inet_union& lhs, const sa_inet_union& rhs) const;
  };

  using target_map = std::map<sa_inet_union, Target, less>;

  Target&                   use(const sockaddr* target);
  void                      remove_oldest();

  target_map                m_targets;
  uint64_t                  m_use_count{};
};

} // namespace torrent::download

#endif
