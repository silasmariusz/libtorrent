#include "config.h"

#include "handshake_manager.h"

#include "handshake.h"
#include "manager.h"
#include "peer_connection_base.h"
#include "download/download_protocol.h"
#include "download/hole_punch.h"
#include "net/utp_manager.h"
#include "net/virtual_socket.h"
#include "net/proxy/proxy.h"
#include "protocol/extensions.h"
#include "protocol/encryption_policy.h"
#include "torrent/download_info.h"
#include "torrent/exceptions.h"
#include "torrent/net/fd.h"
#include "torrent/net/socket_address.h"
#include "torrent/runtime/network_config.h"
#include "torrent/runtime/network_manager.h"
#include "torrent/runtime/socket_manager.h"
#include "torrent/runtime/proxy_manager.h"
#include "torrent/peer/peer_info.h"
#include "torrent/peer/client_list.h"
#include "torrent/peer/connection_list.h"
#include "torrent/utils/log.h"
#include "torrent/utils/string_manip.h"

#define LT_LOG_SA(sa, log_fmt, ...)                                     \
  lt_log_print(LOG_CONNECTION_HANDSHAKE, "handshake_manager->%s: " log_fmt, sa_addr_str(sa).c_str(), __VA_ARGS__);
#define LT_LOG_SAP(sa, log_fmt, ...)                                 \
  lt_log_print(LOG_CONNECTION_HANDSHAKE, "handshake_manager->%s: " log_fmt, sap_addr_str(sa).c_str(), __VA_ARGS__);

namespace torrent {

namespace {

EncryptionPolicy outgoing_encryption_policy(DownloadProtocol* download);

int  open_and_connect_socket(const sockaddr* connect_address);
int  connect_utp(const sockaddr* sa);
bool setup_socket(int fd, int family);
bool filter_sockaddr(const sockaddr* sa);

} // namespace anonymous

ProtocolExtension HandshakeManager::DefaultExtensions = ProtocolExtension::make_default();

HandshakeManager::HandshakeManager() = default;

HandshakeManager::~HandshakeManager() {
  clear();
}

void
HandshakeManager::clear() {
  for (auto& h : *this) {
    h->uncount_download();
    h->destroy_connection();
    h.reset();
  }

  base_type::clear();
}

HandshakeManager::value_type
HandshakeManager::find_and_erase(Handshake* handshake) {
  auto itr = std::find_if(base_type::begin(), base_type::end(), [handshake](auto& h) { return h.get() == handshake; });

  if (itr == base_type::end())
    throw internal_error("HandshakeManager::erase(...) could not find handshake.");

  auto tmp = std::move(*itr);
  base_type::erase(itr);

  tmp->uncount_download();
  return tmp;
}

bool
HandshakeManager::find(const sockaddr* sa) {
  return std::any_of(base_type::begin(), base_type::end(), [sa](auto& p2) {
      return p2->peer_info() != nullptr && sa_equal(sa, p2->peer_info()->socket_address());
    });
}

void
HandshakeManager::erase_download(DownloadProtocol* info) {
  auto split = std::partition(base_type::begin(), base_type::end(), [info](auto& h) { return info != h->download(); });

  std::for_each(split, base_type::end(), [](auto& h) {
      h->uncount_download();
      h->destroy_connection();
      h.reset();
    });

  base_type::erase(split, base_type::end());
}

// TODO: Replace by Handshake::prepare_incoming(fd), and close here.

void
HandshakeManager::add_incoming(std::unique_ptr<Handshake>& handshake, int fd, const sockaddr* sa) {
  if (!net::VirtualSocket::is_virtual(fd))
    runtime::network_manager()->utp_manager()->tcp_connection_from(sa);

  if (!filter_sockaddr(sa)) {
    LT_LOG_SA(sa, "rejected incoming connection: fd:%i : filtered", fd);
    fd_close(fd);
    return;
  }

  if (!fd_set_nonblock(fd))
    throw internal_error("HandshakeManager::add_incoming() fd_set_nonblocking failed : " + std::string(std::strerror(errno)));

  if (!setup_socket(fd, sa->sa_family)) {
    LT_LOG_SA(sa, "rejected incoming connection: fd:%i : setup socket failed : %s", fd, std::strerror(errno));
    fd_close(fd);
    return;
  }

  LT_LOG_SA(sa, "accepted incoming connection: fd:%i", fd);

  auto encryption_policy = EncryptionPolicy(runtime::network_config()->encryption_modes());

  if (sa_is_v4mapped(sa))
    handshake->initialize_incoming(this, fd, sa_from_v4mapped(sa).get(), encryption_policy);
  else
    handshake->initialize_incoming(this, fd, sa, encryption_policy);

  base_type::push_back(std::move(handshake));
}

void
HandshakeManager::add_outgoing(const sockaddr* sa, DownloadProtocol* download) {
  if (!runtime::socket_manager()->can_open_socket(runtime::category_generic) ||
      !filter_sockaddr(sa))
    return;

  if (sa_is_v4mapped(sa))
    create_outgoing(sa_from_v4mapped(sa).get(), download, outgoing_encryption_policy(download), transport::any);
  else
    create_outgoing(sa, download, outgoing_encryption_policy(download), transport::any);
}

bool
HandshakeManager::add_outgoing_utp(const sockaddr* sa, DownloadProtocol* download) {
  auto [first, last] = download->peer_list()->equal_range(socket_address_key::from_sockaddr(sa));

  if (first == last || std::any_of(first, last, [](auto& entry) { return entry.second->is_connected(); }))
    return false;

  if (!runtime::socket_manager()->can_open_socket(runtime::category_generic) ||
      !filter_sockaddr(sa))
    return false;

  create_outgoing(sa, download, outgoing_encryption_policy(download), transport::utp_only);
  return true;
}

bool
HandshakeManager::add_hole_punch(const sockaddr* sa, DownloadProtocol* download) {
  if (!runtime::socket_manager()->can_open_socket(runtime::category_generic) ||
      !filter_sockaddr(sa))
    return false;

  auto allowed = transport::hole_punch;
  auto itr     = std::find_if(base_type::begin(), base_type::end(), [sa, download](auto& h) {
      return h->download() == download && sa_equal(sa, h->socket_address());
    });

  if (itr != base_type::end()) {
    if ((*itr)->is_incoming() || (*itr)->is_hole_punch() || (*itr)->state() != Handshake::CONNECTING)
      return false;

    // The peer may still take a TCP connection.
    if ((*itr)->has_other_transport() || !net::VirtualSocket::is_virtual((*itr)->file_descriptor()))
      allowed = transport::hole_punch_then_tcp;

    find_and_erase(itr->get())->destroy_connection();
  }

  create_outgoing(sa, download, outgoing_encryption_policy(download), allowed);

  return !base_type::empty() && base_type::back()->download() == download && sa_equal(sa, base_type::back()->socket_address());
}

void
HandshakeManager::create_outgoing(const sockaddr* sa, DownloadProtocol* download, const EncryptionPolicy& policy, transport allowed) {
  int connection_options = PeerList::connect_keep_handshakes;

  if (!policy.is_retrying() && allowed == transport::any)
    connection_options |= PeerList::connect_filter_recent;

  PeerInfo* peer_info = download->peer_list()->connected(sa, connection_options);

  if (peer_info == NULL || peer_info->failed_counter() > max_failed) {
    LT_LOG_SA(sa, "rejected outgoing connection: no peer info or too many failures", 0);
    return;
  }

  auto handshake = std::make_unique<Handshake>();

  auto connect_address = [sa, handshake = handshake.get()]() {
    auto proxy = runtime::proxy_manager()->create_proxy(sa);

    if (proxy != nullptr) {
      handshake->set_proxy(std::move(proxy));
      return sa_copy(handshake->proxy()->proxy_address());
    }

    return sa_copy(sa);
  }();

  // A proxy carries TCP only.
  bool can_use_utp   = !handshake->proxy() && runtime::network_manager()->utp_manager()->is_open_family(sa->sa_family);
  bool is_hole_punch = allowed == transport::hole_punch || allowed == transport::hole_punch_then_tcp;
  bool is_utp        = allowed == transport::utp_only || allowed == transport::utp_again || is_hole_punch ||
                       (allowed == transport::any && can_use_utp && (peer_info->is_utp_first() || wants_utp_relay(sa, download)));

  handshake->set_other_transport((allowed == transport::any || allowed == transport::tcp_then_utp || allowed == transport::hole_punch_then_tcp) &&
                                 can_use_utp);
  handshake->set_last_attempt(allowed == transport::utp_again);
  handshake->set_hole_punch(is_hole_punch);

  auto connect_func = [&]() {
      if (is_utp)
        return can_use_utp ? connect_utp(sa) : -1;

      return open_and_connect_socket(connect_address.get());
    };

  auto open_func = [&]() {
      int fd = connect_func();

      if (fd == -1 && handshake->has_other_transport()) {
        handshake->set_other_transport(false);

        is_utp = !is_utp;
        fd     = connect_func();
      }

      if (fd == -1)
        return;

      if (handshake->proxy()) {
        LT_LOG_SA(handshake->proxy()->proxy_address(), "created outgoing connection : %i : proxy : %s/%s", fd, policy.handshake_c_str(), policy.stream_c_str());
      } else {
        LT_LOG_SA(sa, "created outgoing connection : %i : %s/%s", fd, policy.handshake_c_str(), policy.stream_c_str());
      }

      handshake->initialize_outgoing(this, fd, sa, policy, download, peer_info);
    };

  auto cleanup_func = [&](bool) {
      if (!handshake->is_open()) {
        LT_LOG_SA(sa, "failed to create outgoing connection: open failed", 0);
        download->peer_list()->disconnected(peer_info, 0);
        return;
      }

      LT_LOG_SA(sa, "failed to create outgoing connection : socket manager triggered cleanup", 0);

      handshake->destroy_connection(false);
    };

  runtime::socket_manager()->open_event_or_cleanup(handshake.get(), runtime::category_generic, open_func, cleanup_func);

  if (!handshake->is_open())
    return;

  base_type::push_back(std::move(handshake));
  base_type::back()->count_download();
}

bool
HandshakeManager::wants_utp_relay(const sockaddr* sa, DownloadProtocol* download) const {
  if (!download::HolePunchTargets::is_relay_address(sa))
    return false;

  auto dialled = std::count_if(base_type::begin(), base_type::end(), [download](auto& h) {
      return h->download() == download && !h->is_incoming() && net::VirtualSocket::is_virtual(h->file_descriptor()) &&
             download::HolePunchTargets::is_relay_address(h->socket_address());
    });

  return download->hole_punch()->wants_utp_relay(dialled);
}

void
HandshakeManager::receive_succeeded(Handshake* ptr) {
  if (!ptr->is_active())
    throw internal_error("HandshakeManager::receive_succeeded(...) called on an inactive handshake.");

  auto handshake = find_and_erase(ptr);
  auto download  = handshake->download();
  auto peer_type = handshake->bitfield()->is_all_set() ? "seed" : "leech";
  auto hash_str  = utils::copy_escape_html_str(handshake->peer_info()->id());

  auto error_func = [&](uint32_t reason) {
      LT_LOG_SA(handshake->peer_info()->socket_address(), "handshake dropped: type:%s id:%s reason:'%s'",
                peer_type, hash_str.c_str(), handshake_strerror(reason));
      handshake->destroy_connection();
    };

  if (!download->info()->is_active()) {
    // Fix race: inactive drop must not arm connect_filter_recent for 600s.
    if (handshake->peer_info() != nullptr)
      handshake->peer_info()->set_last_handshake(0);

    return error_func(Handshake::e_handshake_inactive_download);
  }

  if (!download->connection_list()->want_connection(handshake->peer_info(), handshake->bitfield()))
    return error_func(Handshake::e_handshake_unwanted_connection);

  auto fd        = handshake->file_descriptor();
  auto peer_info = handshake->peer_info();

  auto new_event = runtime::socket_manager()->transfer_event(handshake.get(), [&]() {
      LT_LOG_SA(peer_info->socket_address(), "transfering handshake: type:%s id:%s", peer_type, hash_str.c_str());

      handshake->release_connection();

      return download->connection_list()->insert(peer_info, fd,
                                                 handshake->bitfield(),
                                                 handshake->encryption()->info(),
                                                 handshake->extensions());
    });

  if (new_event == nullptr) {
    fd_close(fd);

    download->peer_list()->disconnected(peer_info, 0);

    lt_log_print(LOG_CONNECTION_HANDSHAKE, "handshake_manager: duplicate peer: type:%s id:%s", peer_type, hash_str.c_str());

    // insert() rejected the connection, so ownership of the extensions was
    // never transferred. Clean up and free them here, mirroring
    // Handshake::destroy_connection().
    if (!handshake->extensions()->is_default()) {
      handshake->extensions()->cleanup();
      delete handshake->extensions();
    }

    return;
  }

  auto pcb = static_cast<PeerConnectionBase*>(new_event);

  manager->client_list()->retrieve_id(&peer_info->mutable_client_info(), peer_info->id());
  pcb->peer_chunks()->set_have_timer(handshake->initialized_time());

  LT_LOG_SA(peer_info->socket_address(), "handshake success: type:%s id:%s", peer_type, hash_str.c_str());

  if (net::VirtualSocket::is_virtual(fd))
    download->hole_punch()->connected(peer_info);

  if (handshake->unread_size() != 0) {
    if (handshake->unread_size() > PeerConnectionBase::ProtocolRead::buffer_size)
      throw internal_error("HandshakeManager::receive_succeeded(...) Unread data won't fit PCB's read buffer.");

    pcb->down().push_unread(handshake->unread_data(), handshake->unread_size());
    pcb->event_read();
  }
}

void
HandshakeManager::receive_failed(Handshake* ptr, int message, int error) {
  if (!ptr->is_active())
    throw internal_error("HandshakeManager::receive_failed(...) called on an inactive handshake.");

  auto handshake = find_and_erase(ptr);
  auto sa        = handshake->socket_address();

  // Fix race: same as receive_succeeded.
  if (error == Handshake::e_handshake_inactive_download && handshake->peer_info() != nullptr)
    handshake->peer_info()->set_last_handshake(0);

  bool is_utp            = net::VirtualSocket::is_virtual(handshake->file_descriptor());
  bool is_connect_failed = !handshake->is_incoming() && handshake->state() == Handshake::CONNECTING;

  if (is_utp && is_connect_failed)
    handshake->peer_info()->unset_flags(PeerInfo::flag_utp_first);

  handshake->destroy_connection();

  LT_LOG_SA(sa, "received error: message:%x %s.", message, handshake_strerror(error));

  auto policy = handshake->encryption()->policy();

  if (handshake->is_incoming())
    return;

  if (is_connect_failed && handshake->has_other_transport()) {
    if (!runtime::socket_manager()->can_open_socket(runtime::category_generic))
      return;

    LT_LOG_SA(sa, "no answer over %s, connecting over %s", is_utp ? "utp" : "tcp", is_utp ? "tcp" : "utp");

    if (!is_utp)
      return create_outgoing(sa, handshake->download(), policy, transport::utp_only);

    return create_outgoing(sa, handshake->download(), policy, handshake->is_refused() ? transport::tcp_then_utp : transport::tcp_only);
  }

  // A peer that prefers TCP refuses the first request over uTP and waits for a TCP connection. The second request tells
  // it that there is not going to be one, see net::UtpAcceptPolicy.
  bool is_refused_over_utp = is_connect_failed && is_utp && handshake->is_refused();

  if (is_connect_failed && handshake->is_hole_punch())
    return;

  if (is_refused_over_utp && !handshake->is_last_attempt()) {
    if (!runtime::socket_manager()->can_open_socket(runtime::category_generic))
      return;

    LT_LOG_SA(sa, "refused over utp and tcp has failed, asking again", 0);
    return create_outgoing(sa, handshake->download(), policy, transport::utp_again);
  }

  // Many routers refuse what they do not let in, so a refusal says as little as no answer.
  if (is_connect_failed && handshake->download()->hole_punch()->dial_failed(sa))
    return;

  if (policy.retry_plaintext_handshake())
    policy = EncryptionPolicy(ENCRYPTION_MODE_DENY, policy.stream_mode());
  else if (policy.retry_encrypted_handshake())
    policy = EncryptionPolicy(ENCRYPTION_MODE_REQUIRE, policy.stream_mode());
  else
    return retry_silent_peer(handshake.get(), is_utp);

  policy.set_retrying();

  LT_LOG_SA(sa, "retrying handshake: %s/%s", policy.handshake_c_str(), policy.stream_c_str());

  create_outgoing(sa, handshake->download(), policy, handshake->is_hole_punch() ? transport::hole_punch : transport::any);
}

// A client that is set to use uTP only still takes TCP connections, and closes them at once.
void
HandshakeManager::retry_silent_peer(Handshake* handshake, bool is_utp) {
  if (is_utp || handshake->has_received() || !handshake->has_other_transport())
    return;

  if (!runtime::socket_manager()->can_open_socket(runtime::category_generic))
    return;

  auto policy = outgoing_encryption_policy(handshake->download());
  policy.set_retrying();

  LT_LOG_SA(handshake->socket_address(), "closed over tcp without an answer, connecting over utp", 0);
  create_outgoing(handshake->socket_address(), handshake->download(), policy, transport::utp_only);
}

void
HandshakeManager::receive_timeout(Handshake* h) {
  receive_failed(h, Handshake::handshake_failed,
                 h->state() == Handshake::CONNECTING ?
                 Handshake::e_handshake_network_unreachable :
                 Handshake::e_handshake_network_timeout);
}

namespace {

EncryptionPolicy
outgoing_encryption_policy(DownloadProtocol* download) {
  if (download->info()->is_meta_download())
    return EncryptionPolicy(ENCRYPTION_MODE_DENY, ENCRYPTION_MODE_DENY);

  return EncryptionPolicy(runtime::network_config()->encryption_modes());
}

int
open_and_connect_socket(const sockaddr* connect_address) {
  auto [bind_address, device_name] = runtime::network_config()->bind_address_for_tcp_connect(connect_address->sa_family);

  if (bind_address == nullptr) {
    LT_LOG_SA(connect_address, "could not create outgoing connection: blocked or invalid bind address", 0);
    return -1;
  }

  int fd = fd_open_family(fd_flag_stream | fd_flag_nonblock, connect_address->sa_family);

  if (fd == -1) {
    LT_LOG_SA(connect_address, "could not create outgoing connection: open stream failed : fd:%i : %s", fd, std::strerror(errno));
    return -1;
  }

  auto close_fn = [fd]() { fd_close(fd); return -1; };

  if (!setup_socket(fd, connect_address->sa_family)) {
    LT_LOG_SA(connect_address, "could not create outgoing connection: setup socket failed : fd:%i : %s", fd, std::strerror(errno));
    return close_fn();
  }

  if (!device_name.empty() && !fd_bind_to_device(fd, device_name.c_str(), connect_address->sa_family)) {
    LT_LOG_SA(connect_address, "could not create outgoing connection: bind to device failed : fd:%i device:%s : %s", fd, device_name.c_str(), std::strerror(errno));
    return close_fn();
  }

  if (!sa_is_any(bind_address.get()) && !fd_bind(fd, bind_address.get())) {
    LT_LOG_SA(connect_address, "could not create outgoing connection: bind failed : fd:%i : %s", fd, std::strerror(errno));
    return close_fn();
  }

  if (!fd_connect_with_family(fd, connect_address, bind_address->sa_family)) {
    LT_LOG_SA(connect_address, "could not create outgoing connection: connect failed : fd:%i : %s", fd, std::strerror(errno));
    return close_fn();
  }

  return fd;
}

int
connect_utp(const sockaddr* sa) {
  auto [bind_address, device_name] = runtime::network_config()->bind_address_for_udp_connect(sa->sa_family);

  if (bind_address == nullptr)
    return -1;

  return runtime::network_manager()->utp_manager()->connect(sa);
}

bool
setup_socket(int fd, int family) {
  auto priority         = runtime::network_config()->priority();
  auto send_buffer_size = runtime::network_config()->send_buffer_size();
  auto recv_buffer_size = runtime::network_config()->receive_buffer_size();

  errno = 0;

  if (priority != runtime::NetworkConfig::iptos_default && !fd_set_priority(fd, family, priority))
    return false;

  if (send_buffer_size != 0 && !fd_set_send_buffer_size(fd, send_buffer_size))
    return false;

  if (recv_buffer_size != 0 && !fd_set_receive_buffer_size(fd, recv_buffer_size))
    return false;

  return true;
}

bool
filter_sockaddr(const sockaddr* sa) {
  if (runtime::network_config()->is_block_ipv4() && sa_is_inet(sa))
    return false;

  if (runtime::network_config()->is_block_ipv6() && sa_is_inet6(sa))
    return false;

  if (sa_is_v4mapped(sa)) {
    if (runtime::network_config()->is_block_ipv4in6())
      return false;
  }

  return true;
}

} // namespace anonymous

} // namespace torrent
