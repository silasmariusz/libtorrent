#ifndef LIBTORRENT_DOWNLOAD_PEER_EXCHANGE_H
#define LIBTORRENT_DOWNLOAD_PEER_EXCHANGE_H

#include <vector>

#include "net/address_list.h"
#include "net/data_buffer.h"

namespace torrent {

class ConnectionList;
class DownloadInfo;
class PeerList;

namespace download {

struct DownloadContext;

// The peers of one address family: those of the last full list, and what has changed since the list before it.
template <typename Address>
struct PeerExchangeList {
  void update(std::vector<Address> current);

  std::vector<Address> peers;
  std::vector<Address> added;
  std::vector<Address> removed;
};

class PeerExchange {
public:
  PeerExchange(DownloadContext* context, DownloadInfo* info, ConnectionList* connection_list, PeerList* peer_list);
  ~PeerExchange();

  PeerExchange(const PeerExchange&) = delete;
  PeerExchange& operator=(const PeerExchange&) = delete;

  DataBuffer          message(bool initial) const;

  // The peers connected at this moment without the receiver, for a peer that has just connected.
  DataBuffer          first_message(const PeerConnectionBase* receiver) const;

  bool                want_message() const;
  void                receive_tick();

private:
  void                exchange();
  int                 update_state();
  void                update_messages();

  DownloadInfo*       m_info;
  ConnectionList*     m_connection_list;
  PeerList*           m_peer_list;

  PeerExchangeList<SocketAddressCompact>  m_peers;
  PeerExchangeList<SocketAddressCompact6> m_peers6;

  DataBuffer          m_delta;
  DataBuffer          m_initial;
};

inline DataBuffer PeerExchange::message(bool initial) const { return (initial ? m_initial : m_delta).clone(); }

} // namespace download

} // namespace torrent

#endif
