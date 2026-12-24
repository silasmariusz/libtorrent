// Hole punching (BEP 55): a connection between two peers that are both behind a router that lets nothing in.
//
// A router lets packets in from an address it has sent one to. So when both ends dial each other over uTP at the same
// moment, each opens its own router for the other. A relay, which is a peer that both are connected to, tells them when:
//
//   initiator -- rendezvous (target) --> relay
//   initiator <-- connect (target) ----- relay ----- connect (initiator) --> target
//   initiator <=================== uTP, dialled by both ====================> target
//
// The relay is known from its ut_pex message, which lists the peers it is connected to and says which of them take part.
// An initiator asks only after dialling the target over TCP and uTP has failed.
//
// Many clients that act as a relay know a peer only by the address its connection comes from, and introduce it by that
// one. Over TCP that is a port nobody can dial, over uTP it is the listen port. So a client that no TCP connection
// reaches dials its first few peers over uTP.
//
// Every download takes all three parts. Private downloads have no peer exchange, so they take none, and neither does a
// client with a proxy, which is there to keep the address of the client from peers.

#ifndef LIBTORRENT_DOWNLOAD_HOLE_PUNCH_H
#define LIBTORRENT_DOWNLOAD_HOLE_PUNCH_H

#include <chrono>
#include <optional>
#include <vector>

#include "download/hole_punch_targets.h"
#include "torrent/common.h"
#include "torrent/hash_string.h"
#include "torrent/net/types.h"
#include "torrent/object_raw_bencode.h"

namespace torrent {

class PeerConnectionBase;

namespace protocol { struct HolepunchMessage; }

namespace download {

struct DownloadContext;

class HolePunch {
public:
  HolePunch(DownloadContext* context, DownloadProtocol* download);

  // Whether to tell a peer that this download takes part.
  bool                is_enabled() const;

  // The peers that are connected to the relay, with the flags of "added.f".
  void                receive_pex(const PeerInfo* relay, raw_string added, raw_string flags);
  void                receive_message(PeerConnectionBase* sender, const protocol::HolepunchMessage& message);

  // A direct connection failed. True when a relay was asked for help.
  bool                dial_failed(const sockaddr* target);

  void                connected(const PeerInfo* peer_info);

  // Whether to dial the next peer over uTP first, given the number of peers that are being dialled over uTP now. Only
  // IPv4 peers count, as ut_pex tells us of no others that take part.
  bool                wants_utp_relay(size_t dialled) const;

private:
  static constexpr size_t               max_utp_relays   = 3;
  static constexpr size_t               max_punched      = 64;
  static constexpr std::chrono::seconds remember_punched = std::chrono::minutes(2);

  // An address that was dialled because a relay said so, and the peer that answered.
  struct Punched {
    sa_inet_union             address;
    std::chrono::microseconds time;
    std::optional<HashString> peer_id;
  };

  bool                is_done() const;
  bool                can_connect(int family) const;
  bool                ask_relay(const sockaddr* target);
  PeerConnectionBase* find_connection(const sockaddr* address) const;

  void                receive_rendezvous(PeerConnectionBase* initiator, const protocol::HolepunchMessage& message);
  void                receive_connect(const PeerConnectionBase* relay, const sockaddr* address);
  void                receive_error(const PeerConnectionBase* relay, const protocol::HolepunchMessage& message);

  void                receive_tick();
  void                close_duplicates(const HashString& peer_id);

  DownloadContext*    m_context;
  DownloadProtocol*   m_download;

  HolePunchTargets    m_targets;
  sa_inet_union       m_own_address{};
  std::vector<Punched> m_punched;
};

} // namespace download

} // namespace torrent

#endif
