// uTP (BEP 29): BitTorrent streams over UDP with delay-based congestion control.
//
// libutp keeps the protocol; this class gives it the UDP sockets on the listen port, the clock and the callbacks, and
// hands every connection to the rest of the library as a net::VirtualSocket. Reads and writes of the UDP sockets are
// batched: recvmmsg() with UDP_GRO in, sendmmsg() with UDP_SEGMENT out, once per turn of the main thread's loop.
//
// Main thread only. Without USE_UTP it never opens.

#ifndef LIBTORRENT_NET_UTP_MANAGER_H
#define LIBTORRENT_NET_UTP_MANAGER_H

#include <cinttypes>
#include <functional>
#include <memory>
#include <string>

#include "torrent/common.h"

struct sockaddr;

namespace torrent {
class Handshake;
}

namespace torrent::net {

class UtpManager {
public:
  using slot_accepted_type = std::function<void(std::unique_ptr<Handshake>&, int fd, const sockaddr* sa)>;
  using slot_absent_type   = std::function<void(const sockaddr* sa)>;
  using slot_foreign_type  = std::function<void(const sockaddr* sa, const uint8_t* data, size_t length)>;

  struct open_options {
    const sockaddr*   inet_address{};
    std::string       inet_device_name;
    const sockaddr*   inet6_address{};
    std::string       inet6_device_name;
    bool              block_ipv4in6{};
    uint16_t          port{};
  };

  struct statistics {
    uint64_t          accepted{};
    uint64_t          connected{};
    uint64_t          refused{};
    uint64_t          refused_no_room{};
    uint64_t          recv_packets{};
    uint64_t          recv_calls{};
    uint64_t          recv_dropped{};
    uint64_t          sent_packets{};
    uint64_t          sent_messages{};
    uint64_t          sent_calls{};
    uint64_t          sent_dropped{};
  };

  // See download::HolePunch.
  struct hole_punch_statistics {
    uint64_t          asked{};
    uint64_t          refused{};
    uint64_t          relayed{};
    uint64_t          dialled{};
    uint64_t          connected{};
  };

  struct Internal;

  UtpManager();
  ~UtpManager();

  static bool         is_supported();

  bool                is_open() const;
  bool                is_open_family(int family) const;

  // Opens the UDP sockets. Called again while open it moves the live streams to the new sockets.
  bool                open(const open_options& options);

  // The DHT speaks UDP on the listen port too, unless it has a port of its own, and one port has one socket. So the
  // packets that are not uTP go to the slot, and the returned descriptor sends through the same socket. It belongs to
  // the caller, who closes it before the sockets here are opened again. Returns -1 if no socket has that address.
  int                 share_socket(const sockaddr* bind_address, const std::string& device_name, slot_foreign_type slot);
  void                stop_sharing(int family);

  // Closes the UDP sockets only, the streams wait for the next open().
  void                close_sockets();

  // Ends every stream with ECONNABORTED and closes the sockets.
  void                close();

  // Returns a virtual file descriptor that becomes writable when connected or failed, or -1 with errno set.
  int                 connect(const sockaddr* sa);

  // A TCP connection came in: see UtpAcceptPolicy.
  void                tcp_connection_from(const sockaddr* sa);

  // Whether one has come in over IPv4 from outside of the local network since the listen port was opened.
  bool                is_reached_over_tcp() const;

  // The peer is about to dial us because a third one told it to: see UtpAcceptPolicy.
  void                expect_peer(const sockaddr* sa);

  slot_accepted_type& slot_accepted();

  // A refused peer did not come over TCP. The address is the one its uTP attempt came from, so it is the way back
  // through a router that translates addresses.
  slot_absent_type&   slot_absent();

  const statistics&   stats() const;
  uint64_t            came_over_tcp_count() const;
  uint64_t            absent_count() const;
  size_t              stream_count() const;

  hole_punch_statistics& hole_punch_stats();

private:
  UtpManager(const UtpManager&) = delete;
  UtpManager& operator=(const UtpManager&) = delete;

  std::shared_ptr<Internal> m_internal;
  slot_accepted_type        m_slot_accepted;
  slot_absent_type          m_slot_absent;

  hole_punch_statistics     m_hole_punch_stats;
  bool                      m_is_reached_over_tcp{};
};

inline UtpManager::slot_accepted_type& UtpManager::slot_accepted() { return m_slot_accepted; }
inline UtpManager::slot_absent_type&   UtpManager::slot_absent()   { return m_slot_absent; }

inline UtpManager::hole_punch_statistics& UtpManager::hole_punch_stats() { return m_hole_punch_stats; }

inline bool UtpManager::is_reached_over_tcp() const { return m_is_reached_over_tcp; }

} // namespace torrent::net

#endif
