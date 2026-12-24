// Which incoming uTP connections to take.
//
// Most clients dial over uTP first and over TCP as soon as uTP is refused. The same bytes cost several times the
// processor time over uTP, so the first request of a peer is refused and it has a moment to come back over TCP. One that
// does not come is a peer that TCP cannot reach, and it is served over uTP from then on.
//
// That is right only while our TCP port can be reached. Behind a router that lets nothing but UDP in, a refused peer has
// no other way to us, and most clients do not try uTP with us again. So every request is accepted until a TCP connection
// has shown that the port is open. The port may be open to the local network and closed to the internet, or open over IPv6
// and closed over IPv4, so that is known for each of them alone. In safe mode the port is taken for open to the local
// network from the start: the queues there are too short for uTP to make room for others.
//
// A client without TCP asks again as soon as it is refused. A request that arrives during that moment is held: it is
// refused once the TCP connection is there, and accepted when the moment is over. Waiting for the client to repeat it
// would not do, because qBittorrent and Deluge send a request only once and give up after three seconds.
//
// Addresses are compared without the port: a TCP connection comes from another port than the uTP requests. An IPv4
// address inside IPv6 is the same as the plain one.

#ifndef LIBTORRENT_NET_UTP_ACCEPT_POLICY_H
#define LIBTORRENT_NET_UTP_ACCEPT_POLICY_H

#include <chrono>
#include <cinttypes>
#include <deque>
#include <map>
#include <optional>
#include <vector>
#include <sys/socket.h>

#include "torrent/net/socket_address_key.h"
#include "torrent/net/types.h"

namespace torrent::net {

class UtpAcceptPolicy {
public:
  using time_type = std::chrono::microseconds;

  // A refused peer needs a round trip to hear of it and one and a half to connect over TCP. The answer to a held request
  // has to reach the peer within three seconds.
  static constexpr time_type    wait_for_tcp         = std::chrono::milliseconds(2000);

  // Transmission set to uTP only waits 15 minutes before it asks a peer that refused it again, then 30.
  static constexpr time_type    remember_time        = std::chrono::hours(1);
  static constexpr size_t       max_remembered       = 4096;
  static constexpr size_t       max_held             = 1024;

  // When this many refused peers in a row stay away and no TCP connection arrives at all, the TCP port is not open any
  // more.
  static constexpr unsigned int tcp_is_closed_count  = 8;

  enum class answer {
    accept,
    refuse,
    hold,           // No answer for now, see hold().
  };

  struct HeldRequest {
    c_sa_shared_ptr      address;
    std::vector<uint8_t> packet;
    uint64_t             received{};
  };

  // A refused peer that did not come over TCP in time.
  struct AbsentPeer {
    c_sa_shared_ptr          address;
    std::vector<HeldRequest> requests;    // To be accepted now.
  };

  // Loopback, link-local and private addresses.
  static bool              is_local_peer(const sockaddr* address);

  answer                   answer_request(const sockaddr* address, time_type now);

  // Keeps a whole uTP request until a TCP connection comes from the address or the wait is over. 'received' is handed
  // back as it is.
  void                     hold(const sockaddr* address, const uint8_t* packet, size_t length, uint64_t received);

  // Returns the requests that are to be refused now.
  std::vector<HeldRequest> tcp_connection_from(const sockaddr* address);

  // Whether TCP connections from the internet arrive. The local network tells nothing about that.
  bool                     is_tcp_port_open(int family) const;

  // Takes the TCP port for open to the local network before a connection has shown it.
  void                     expect_tcp_from_local();

  // Each absent peer is returned once.
  std::vector<AbsentPeer>  take_absent(time_type now);

  // When take_absent() has something to do.
  std::optional<time_type> next_absent_time() const;

  // Forgets everything but the counters: the next port may be open to others than this one.
  void                     clear();

  size_t                   held_count() const;
  size_t                   remembered_count() const;
  uint64_t                 came_over_tcp_count() const;
  uint64_t                 absent_count() const;

private:
  struct RefusedPeer {
    c_sa_shared_ptr          address;
    time_type                refused{};
    bool                     is_absent{};
    std::vector<HeldRequest> held;
  };

  struct Refusal {
    time_type                time;
    socket_address_key       key;
  };

  struct TcpPort {
    bool                     is_open{};
    unsigned int             absent_in_a_row{};
  };

  // What the TCP port is for the peers of one part of the network.
  TcpPort&                 port_for(const sockaddr* unmapped);

  void                     remember(const sockaddr* address, const socket_address_key& key, time_type now);
  void                     forget_old(time_type now);
  void                     forget_oldest();

  std::vector<HeldRequest> take_held(RefusedPeer& peer);

  std::map<socket_address_key, RefusedPeer> m_peers;

  // In the order of time. The wait of the last m_waiting_count is not over. A peer that came over TCP leaves its refusal
  // behind: one that names no peer, or a peer with another time, is passed over.
  std::deque<Refusal>      m_refusals;
  size_t                   m_waiting_count{};

  TcpPort                  m_port_for_local;
  TcpPort                  m_port_for_ipv4;
  TcpPort                  m_port_for_ipv6;

  size_t                   m_held_count{};

  uint64_t                 m_came_over_tcp_count{};
  uint64_t                 m_absent_count{};
};

inline bool     UtpAcceptPolicy::is_tcp_port_open(int family) const { return (family == AF_INET ? m_port_for_ipv4 : m_port_for_ipv6).is_open; }

inline void     UtpAcceptPolicy::expect_tcp_from_local()     { m_port_for_local = TcpPort{true}; }

inline size_t   UtpAcceptPolicy::held_count() const          { return m_held_count; }
inline size_t   UtpAcceptPolicy::remembered_count() const    { return m_peers.size(); }
inline uint64_t UtpAcceptPolicy::came_over_tcp_count() const { return m_came_over_tcp_count; }
inline uint64_t UtpAcceptPolicy::absent_count() const        { return m_absent_count; }

} // namespace torrent::net

#endif
