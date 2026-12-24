#ifndef LIBTORRENT_NET_HANDSHAKE_MANAGER_H
#define LIBTORRENT_NET_HANDSHAKE_MANAGER_H

#include <functional>
#include <string>

#include "torrent/common.h"
#include "torrent/ext/unordered_vector.h"

namespace torrent {

class EncryptionPolicy;

class HandshakeManager : private ext::unordered_vector<std::unique_ptr<Handshake>> {
public:
  using base_type = ext::unordered_vector<std::unique_ptr<Handshake>>;
  using base_type::size;

  using slot_download = std::function<DownloadProtocol*(const char*)>;

  // Do not connect to peers with this many or more failed chunks.
  static constexpr unsigned int max_failed = 3;

  using base_type::empty;

  HandshakeManager();
  ~HandshakeManager();

  void                clear();

  bool                find(const sockaddr* sa);

  void                erase_download(DownloadProtocol* info);

  void                add_incoming(std::unique_ptr<Handshake>& handshake, int fd, const sockaddr* sa);
  void                add_outgoing(const sockaddr* sa, DownloadProtocol* info);

  // Dials a peer that asked for a uTP connection, was sent to TCP and did not come. False when the download does not
  // know the address or has a connection to it.
  bool                add_outgoing_utp(const sockaddr* sa, DownloadProtocol* info);

  // Dials over uTP a peer that dials us at the same moment. A direct connection to it that has had no answer yet is given
  // up. False when there is one that has, or nothing can be dialled.
  bool                add_hole_punch(const sockaddr* sa, DownloadProtocol* info);

  slot_download&      slot_download_id()         { return m_slot_download_id; }
  slot_download&      slot_download_obfuscated() { return m_slot_download_obfuscated; }

  // This needs to be filterable slot.
  DownloadProtocol*   download_info(const char* hash)                   { return m_slot_download_id(hash); }
  DownloadProtocol*   download_info_obfuscated(const char* hash)        { return m_slot_download_obfuscated(hash); }

  void                receive_succeeded(Handshake* h);
  void                receive_failed(Handshake* h, int message, int error);
  void                receive_timeout(Handshake* h);

  static ProtocolExtension*  default_extensions()                       { return &DefaultExtensions; }

private:
  HandshakeManager(const HandshakeManager&) = delete;
  HandshakeManager& operator=(const HandshakeManager&) = delete;

  enum class transport {
    any,                  // The one that suits the peer, and the other one if that fails.
    tcp_only,
    tcp_then_utp,
    utp_only,
    utp_again,            // The peer refused the first request over uTP.
    hole_punch,           // Over uTP, and the peer dials us too.
    hole_punch_then_tcp,  // The same, in place of a dial that had TCP left to try.
  };

  void                create_outgoing(const sockaddr* sa, DownloadProtocol* info, const EncryptionPolicy& policy, transport allowed);

  void                retry_silent_peer(Handshake* handshake, bool is_utp);

  bool                wants_utp_relay(const sockaddr* sa, DownloadProtocol* download) const;

  value_type          find_and_erase(Handshake* handshake);

  static ProtocolExtension DefaultExtensions;

  slot_download       m_slot_download_id;
  slot_download       m_slot_download_obfuscated;
};

} // namespace torrent

#endif
