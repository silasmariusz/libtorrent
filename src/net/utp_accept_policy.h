// Which incoming uTP connections to take.
//
// Most clients dial over uTP first and over TCP as soon as uTP is refused. The same bytes cost several times the
// processor time over uTP, so the first request of a peer is refused and it has a moment to come back over TCP. One that
// does not come is a peer that TCP cannot reach, and it is served over uTP from then on.
//
// A client without TCP asks again as soon as it is refused. A request that arrives during that moment is held: it is
// refused once the TCP connection is there, and accepted when the moment is over. Waiting for the client to repeat it
// would not do, because qBittorrent and Deluge send a request only once and give up after three seconds.
//
// A peer that is dialling us at this moment because a third one told both ends to (BEP 55) is accepted at once: its
// router lets nothing in but the answer.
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

#include "torrent/net/socket_address_key.h"
#include "torrent/net/types.h"

namespace torrent::net {

class UtpAcceptPolicy {
public:
  using time_type = std::chrono::microseconds;

  // A refused peer needs a round trip to hear of it and one and a half to connect over TCP. The answer to a held request
  // has to reach the peer within three seconds.
  static constexpr time_type    wait_for_tcp         = std::chrono::milliseconds(2000);

  static constexpr time_type    remember_time        = std::chrono::minutes(10);
  static constexpr size_t       max_remembered       = 4096;
  static constexpr size_t       max_held             = 1024;

  // The message to the other end takes the way over the third peer, and a request is repeated after three seconds.
  static constexpr time_type    expect_time          = std::chrono::seconds(20);
  static constexpr size_t       max_expected         = 256;

  // When this many refused peers in a row stay away and no TCP connection arrives at all, the TCP port is closed from
  // the outside and there is nothing to wait for.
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

  answer                   answer_request(const sockaddr* address, time_type now);

  // The peer is about to connect over uTP and has no other way.
  void                     expect(const sockaddr* address, time_type now);

  // Keeps a request until a TCP connection comes from the address or the wait is over. 'received' is handed back as it is.
  void                     hold(const sockaddr* address, const uint8_t* packet, size_t length, uint64_t received);

  // Returns the requests that are to be refused now.
  std::vector<HeldRequest> tcp_connection_from(const sockaddr* address);

  // Each absent peer is returned once.
  std::vector<AbsentPeer>  take_absent(time_type now);

  // When take_absent() has something to do.
  std::optional<time_type> next_absent_time() const;

  size_t                   held_count() const;
  size_t                   remembered_count() const;
  uint64_t                 came_over_tcp_count() const;
  uint64_t                 absent_count() const;

private:
  enum class state {
    waiting,
    absent,
    uses_tcp,
  };

  struct RefusedPeer {
    c_sa_shared_ptr          address;
    state                    is{state::waiting};
    std::vector<HeldRequest> held;
  };

  struct Refusal {
    time_type                time;
    socket_address_key       key;
  };

  void                     forget_old(time_type now);
  std::vector<HeldRequest> take_held(RefusedPeer& peer);

  std::map<socket_address_key, RefusedPeer> m_peers;

  // In the order of time. Every peer is in m_refusals until it is forgotten, and in m_waiting until its wait is over.
  std::deque<Refusal>      m_refusals;
  std::deque<Refusal>      m_waiting;

  // Until when a request is expected.
  std::map<socket_address_key, time_type> m_expected;

  size_t                   m_held_count{};
  unsigned int             m_absent_in_a_row{};

  uint64_t                 m_came_over_tcp_count{};
  uint64_t                 m_absent_count{};
};

inline size_t   UtpAcceptPolicy::held_count() const          { return m_held_count; }
inline size_t   UtpAcceptPolicy::remembered_count() const    { return m_peers.size(); }
inline uint64_t UtpAcceptPolicy::came_over_tcp_count() const { return m_came_over_tcp_count; }
inline uint64_t UtpAcceptPolicy::absent_count() const        { return m_absent_count; }

} // namespace torrent::net

#endif
