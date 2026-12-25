#ifndef LIBTORRENT_NET_LOCAL_DISCOVERY_H
#define LIBTORRENT_NET_LOCAL_DISCOVERY_H

#include <chrono>
#include <cstdint>
#include <cstring>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "torrent/common.h"
#include "torrent/hash_string.h"
#include "torrent/net/socket_address_key.h"
#include "torrent/net/types.h"
#include "torrent/system/scheduler.h"

namespace torrent::net {

// Picks the torrents of the next message.
class LocalDiscoveryQueue {
public:
  using time_type = std::chrono::microseconds;

  // The least time between two announcements of a torrent.
  static constexpr time_type interval = std::chrono::minutes(5);

  struct candidate {
    HashString hash;
    bool       complete{};
  };

  // Up to 'max' torrents that are due, the one that waited longest first. While both kinds wait, three of four places go
  // to the torrents that still download.
  std::vector<HashString> next(const std::vector<candidate>& candidates, time_type now, size_t max);

private:
  struct hash_less {
    bool operator()(const HashString& lhs, const HashString& rhs) const { return std::memcmp(lhs.data(), rhs.data(), HashString::size_data) < 0; }
  };

  std::map<HashString, time_type, hash_less> m_announced;
};

// Local peer discovery (BEP 14): tells the local network the info hashes of the torrents that run, by multicast, and
// connects to the clients that tell the same. A torrent that is private, stopped, or a magnet link without its metadata,
// which could turn out private, is not announced and takes no peer from here.
//
// Off, it holds no socket and no timer. Main thread only.
class LocalDiscovery {
public:
  using time_type = std::chrono::microseconds;

  static constexpr uint16_t     multicast_port = 6771;

  static constexpr time_type    announce_interval = std::chrono::minutes(1);
  static constexpr time_type    check_interval    = std::chrono::seconds(10);

  // For each address family. The kernel lets one IPv4 socket join 20 groups.
  static constexpr size_t       max_interfaces = 20;

  static constexpr unsigned int max_read_datagrams     = 32;
  static constexpr unsigned int max_packets_per_second = 64;
  static constexpr unsigned int max_packets_per_minute = 128;  // From one address.
  static constexpr unsigned int max_senders_per_minute = 256;
  static constexpr unsigned int max_peers_per_minute   = 128;

  // What the client listens on. A family without an address is not used.
  struct settings {
    bool            active{};
    bool            block_outgoing{};
    uint16_t        port{};            // Zero when no peer can connect: nothing is announced then.
    c_sa_shared_ptr inet_address;
    c_sa_shared_ptr inet6_address;
    std::string     inet_device_name;
    std::string     inet6_device_name;
  };

  struct interface {
    unsigned int    index{};
    unsigned int    flags{};
    std::string     name;
    sa_inet_union   address{};
    sa_inet_union   netmask{};
  };

  struct statistics {
    uint64_t        sent_packets{};
    uint64_t        sent_torrents{};
    uint64_t        send_failed{};
    uint64_t        received_packets{};
    uint64_t        received_own{};
    uint64_t        dropped_malformed{};
    uint64_t        dropped_foreign{};   // The sender is not in the network of any of our interfaces.
    uint64_t        dropped_too_many{};
    uint64_t        peers{};
  };

  using slot_settings_type   = std::function<settings()>;
  using slot_interfaces_type = std::function<std::vector<interface>()>;
  using slot_send_type       = std::function<bool(const interface&, std::string_view)>;

  LocalDiscovery();
  ~LocalDiscovery();

  LocalDiscovery(const LocalDiscovery&) = delete;
  LocalDiscovery& operator=(const LocalDiscovery&) = delete;

  bool                is_enabled() const                { return m_enabled; }
  bool                is_open() const;

  void                enable();
  void                disable();

  const statistics&   stats() const                     { return m_statistics; }

  slot_settings_type&   slot_settings()                 { return m_slot_settings; }
  slot_interfaces_type& slot_interfaces()               { return m_slot_interfaces; }
  slot_send_type&       slot_send()                     { return m_slot_send; }

  // Whether a torrent may be announced, and get a peer that was found here.
  static bool         can_use(const DownloadInfo* info);

  // The addresses to use. Leaves out loopback, tunnels, and what 'settings' does not listen on.
  static std::vector<interface> select_interfaces(const std::vector<interface>& interfaces, const settings& settings);

  // Whether the address is in the network of the interface. An IPv6 network is never taken for less than a /64, as a
  // DHCPv6 address has a /128 mask.
  static bool         is_neighbour(const interface& interface, const sockaddr* sa);

  static std::vector<interface> read_interfaces();

  // One datagram from the network.
  void                receive(std::string_view data, const sockaddr* from);

private:
  class Socket;

  void                tick();

  void                update_interfaces();
  void                open_sockets();
  void                close_sockets();

  void                announce(const std::vector<LocalDiscoveryQueue::candidate>& candidates);
  static bool         send(const interface& interface, std::string_view message);

  std::vector<LocalDiscoveryQueue::candidate> find_candidates();

  bool                count_packet(const sockaddr* from);
  void                add_peer(const HashString& hash, const sockaddr* sa);

  bool                m_enabled{};
  std::string         m_cookie;

  settings               m_settings;
  std::vector<interface> m_interfaces;

  std::unique_ptr<Socket> m_socket_inet;
  std::unique_ptr<Socket> m_socket_inet6;

  LocalDiscoveryQueue m_queue;
  bool                m_has_announced{};
  time_type           m_last_announce{};

  std::map<socket_address_key, unsigned int> m_senders;
  unsigned int        m_peers{};
  time_type           m_minute{};
  unsigned int        m_packets{};
  time_type           m_second{};

  statistics          m_statistics;

  slot_settings_type   m_slot_settings;
  slot_interfaces_type m_slot_interfaces;
  slot_send_type       m_slot_send;

  system::SchedulerEntry m_task;
};

} // namespace torrent::net

#endif
