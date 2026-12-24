#ifndef LIBTORRENT_PEER_LIST_H
#define LIBTORRENT_PEER_LIST_H

#include <map>
#include <memory>
#include <torrent/common.h>
#include <torrent/ext/extents.h>
#include <torrent/net/socket_address_key.h>

namespace torrent {

class DownloadInfo;
namespace download { struct DownloadContext; }
class ProtocolExtension;
class raw_string;

using ipv4_table = ext::extents<uint32_t, int>;

// The idle-peer rule's numbers (DownloadProtocol::update_idle_peers, StallWatch, PeerList::connected), one set for the
// whole client, read on every tick so a change takes effect at the next one. The defaults are the rule's own; a
// setter throws input_error on a value out of its range. Times are in seconds; the intervals are whole download
// ticks (30 s each).
class LIBTORRENT_EXPORT idle_peer_rules {
public:
  static constexpr uint32_t tick = 30;

  static constexpr bool     default_enabled          = true;
  static constexpr uint32_t default_timeout          = 300;   // closed after this long idle
  static constexpr uint32_t default_pass_interval    = 120;   // the connections are looked at this often
  static constexpr uint32_t default_refuse_time      = 1800;  // a closed peer is refused this long (0: not at all)
  static constexpr bool     default_starved          = true;
  static constexpr uint32_t default_starved_timeout  = 90;    // closed after this long idle while the download starves
  static constexpr uint32_t default_starved_interval = 30;    // the starvation check and its look run this often
  static constexpr uint32_t default_starved_ratio    = 10;    // starved: under this percent of the 10-minute average (0: off)
  static constexpr uint32_t default_starved_floor    = 2048;  // or under this many bytes a second (0: off)

  static bool         enabled()                   { return s_enabled; }
  static uint32_t     timeout()                   { return s_timeout; }
  static uint32_t     pass_interval()             { return s_pass_interval; }
  static uint32_t     refuse_time()               { return s_refuse_time; }
  static bool         starved()                   { return s_starved; }
  static uint32_t     starved_timeout()           { return s_starved_timeout; }
  static uint32_t     starved_interval()          { return s_starved_interval; }
  static uint32_t     starved_ratio()             { return s_starved_ratio; }
  static uint32_t     starved_floor()             { return s_starved_floor; }

  static void         set_enabled(bool v)         { s_enabled = v; }
  static void         set_timeout(uint32_t v);           // 30 to 86400
  static void         set_pass_interval(uint32_t v);     // a multiple of 30, 30 to 3600
  static void         set_refuse_time(uint32_t v);       // 0 to 86400
  static void         set_starved(bool v)         { s_starved = v; }
  static void         set_starved_timeout(uint32_t v);   // 30 to 3600
  static void         set_starved_interval(uint32_t v);  // a multiple of 30, 30 to 600
  static void         set_starved_ratio(uint32_t v);     // 0 to 100
  static void         set_starved_floor(uint32_t v);     // 0 to 1073741824

  // Every number back to its default (the tests).
  static void         reset();

private:
  static inline bool     s_enabled{default_enabled};
  static inline uint32_t s_timeout{default_timeout};
  static inline uint32_t s_pass_interval{default_pass_interval};
  static inline uint32_t s_refuse_time{default_refuse_time};
  static inline bool     s_starved{default_starved};
  static inline uint32_t s_starved_timeout{default_starved_timeout};
  static inline uint32_t s_starved_interval{default_starved_interval};
  static inline uint32_t s_starved_ratio{default_starved_ratio};
  static inline uint32_t s_starved_floor{default_starved_floor};
};

class LIBTORRENT_EXPORT PeerList : private std::multimap<socket_address_key, std::unique_ptr<PeerInfo>> {
public:
  friend class download::DownloadCore;
  friend class Handshake;
  friend class HandshakeManager;
  friend class ConnectionList;

  using base_type  = std::multimap<socket_address_key, std::unique_ptr<PeerInfo>>;
  using range_type = std::pair<base_type::iterator, base_type::iterator>;

  using base_type::value_type;
  using base_type::reference;
  using base_type::difference_type;

  using base_type::iterator;
  using base_type::reverse_iterator;
  using base_type::const_iterator;
  using base_type::const_reverse_iterator;

  using base_type::size;
  using base_type::empty;

  static constexpr int address_available       = (1 << 0);

  static constexpr int connect_incoming        = (1 << 0);
  static constexpr int connect_keep_handshakes = (1 << 1);
  static constexpr int connect_filter_recent   = (1 << 2);

  // Make sure any change here match ConnectionList's flags.
  static constexpr int disconnect_available    = (1 << 0);
  static constexpr int disconnect_quick        = (1 << 1);
  static constexpr int disconnect_unwanted     = (1 << 2);
  static constexpr int disconnect_set_time     = (1 << 3);
  static constexpr int disconnect_idle         = (1 << 4);

  // A peer whose connection closed as idle (DownloadInfo::peer_idle_timeout) is refused, incoming and outgoing, for
  // idle_peer_rules::refuse_time() after the drop (30 minutes by default), so it cannot take the freed slot straight
  // back. Upstream's window is the setting's default (idle_peer_rules::default_refuse_time).
  static constexpr uint32_t idle_refuse_seconds = 30 * 60;

  // disconnect_available puts the peer's address, on its listen port, back on the list to dial (ConnectionList::erase
  // asks for it only when a connection that worked closed while the download downloads). Not for a peer that sent
  // a bad piece or is banned, an unwanted or idle-dropped one, nor one without a listen port, and at most once every
  // redial_interval seconds for a peer.
  static constexpr uint32_t redial_interval    = 300;

  static constexpr int cull_old                = (1 << 0);
  static constexpr int cull_keep_interesting   = (1 << 1);

  PeerList();
  PeerList(download::DownloadContext* context, DownloadInfo* info);
  ~PeerList();

  PeerInfo*           insert_address(const sockaddr* address, int flags);

  // This will be used internally only for the moment.
  uint32_t            insert_available(const void* al) LIBTORRENT_NO_EXPORT;

  static ipv4_table*  ipv4_filter()     { return &m_ipv4_table; }

  const auto&         available_list()  { return m_available_list; }
  uint32_t            available_list_size() const;

  uint32_t            cull_peers(int flags);

  const_iterator         begin() const  { return base_type::begin(); }
  const_iterator         end() const    { return base_type::end(); }
  const_reverse_iterator rbegin() const { return base_type::rbegin(); }
  const_reverse_iterator rend() const   { return base_type::rend(); }

protected:
  friend class torrent::ProtocolExtension;

  void                set_info(DownloadInfo* info) LIBTORRENT_NO_EXPORT;

  // Insert, or find a PeerInfo with socket address 'sa'. Returns end
  // if no more connections are allowed from that host.
  PeerInfo*           connected(const sockaddr* sa, int flags) LIBTORRENT_NO_EXPORT;

  void                disconnected(PeerInfo* p, int flags) LIBTORRENT_NO_EXPORT;
  iterator            disconnected(iterator itr, int flags) LIBTORRENT_NO_EXPORT;

  uint32_t            insert_pex_list(const raw_string& pex_list) LIBTORRENT_NO_EXPORT;
  uint32_t            insert_pex_list6(const raw_string& pex_list) LIBTORRENT_NO_EXPORT;

private:
  PeerList(const PeerList&) = delete;
  PeerList& operator=(const PeerList&) = delete;

  void                queue_redial(PeerInfo* peer_info) LIBTORRENT_NO_EXPORT;

  static ipv4_table   m_ipv4_table;

  DownloadInfo*                  m_info;
  std::unique_ptr<AvailableList> m_available_list;
};

} // namespace torrent

#endif
