#include "config.h"

#include "download/hole_punch.h"

#include <algorithm>
#include <iterator>

#include "download/download_context.h"
#include "download/download_protocol.h"
#include "net/address_list.h"
#include "net/utp_manager.h"
#include "net/virtual_socket.h"
#include "protocol/extensions.h"
#include "protocol/holepunch_message.h"
#include "protocol/peer_connection_base.h"
#include "torrent/download_info.h"
#include "torrent/net/socket_address.h"
#include "torrent/peer/connection_list.h"
#include "torrent/peer/peer_info.h"
#include "torrent/runtime/network_config.h"
#include "torrent/runtime/network_manager.h"
#include "torrent/runtime/proxy_manager.h"
#include "torrent/utils/log.h"

#define LT_LOG(sa, log_fmt, ...)                                        \
  lt_log_print(LOG_CONNECTION_HANDSHAKE, "hole_punch->%s: " log_fmt, sa_pretty_str(sa).c_str(), __VA_ARGS__);

namespace torrent::download {

namespace {

using protocol::HolepunchMessage;

net::UtpManager*
utp_manager() {
  return runtime::network_manager()->utp_manager();
}

bool
is_dialable(const sockaddr* sa) {
  return sa_port(sa) != 0 && !sa_is_any(sa) && !sa_is_broadcast(sa) && !sa_is_multicast(sa) && !sa_is_loopback(sa) &&
         !sa_is_link_local(sa) && !sa_is_v4mapped(sa);
}

bool
is_taking_part(PeerConnectionBase* pcb) {
  return !pcb->extensions()->is_default() && pcb->extensions()->id(ProtocolExtension::UT_HOLEPUNCH) != 0;
}

bool
is_utp(const PeerConnectionBase* pcb) {
  return net::VirtualSocket::is_virtual(pcb->file_descriptor());
}

// Where the peer takes uTP packets. A uTP connection shows the very address its router uses. Over TCP only the port that
// the peer listens on is known, which is the same one unless its router changes it.
std::optional<sa_inet_union>
utp_address(const PeerConnectionBase* pcb) {
  auto address = sa_inet_union_from_sa(pcb->peer_info()->socket_address());

  if (!is_utp(pcb))
    sa_set_port(&address.sa, pcb->peer_info()->listen_port());

  if (!is_dialable(&address.sa))
    return std::nullopt;

  return address;
}

HolepunchMessage
make_message(HolepunchMessage::type_t type, const sa_inet_union& address, uint32_t error_code = HolepunchMessage::no_error) {
  HolepunchMessage message;

  message.type       = type;
  message.address    = address;
  message.error_code = error_code;
  return message;
}

} // namespace

HolePunch::HolePunch(DownloadContext* context, DownloadProtocol* download)
  : m_context(context),
    m_download(download) {
  context->do_tick.emplace_back([this](uint32_t) { receive_tick(); });
}

bool
HolePunch::is_enabled() const {
  auto* info = m_download->info();

  return info->is_pex_enabled() && !info->is_private() && utp_manager()->is_open() && !runtime::proxy_manager()->has_proxy();
}

bool
HolePunch::is_done() const {
  return !m_download->info()->is_meta_download() && m_download->file_list()->is_done();
}

bool
HolePunch::can_connect(int family) const {
  return is_enabled() &&
         m_download->info()->is_active() &&
         !runtime::network_config()->is_block_outgoing() &&
         utp_manager()->is_open_family(family) &&
         m_download->connection_list()->size() + m_download->info()->size_handshakes() < m_download->connection_list()->max_size();
}

void
HolePunch::receive_pex(const PeerInfo* relay, raw_string added, raw_string flags) {
  if (!is_enabled() || flags.size() != added.size() / sizeof(SocketAddressCompact))
    return;

  AddressList addresses;
  addresses.parse_address_compact(added);

  for (size_t i = 0; i != addresses.size(); ++i) {
    auto* sa = &addresses[i].sa;

    if (!(flags.data()[i] & ProtocolExtension::pex_flag_holepunch) || !is_dialable(sa))
      continue;

    if (is_done() && (flags.data()[i] & ProtocolExtension::pex_flag_seed))
      continue;

    if (m_targets.introduce(sa, relay->id()))
      ask_relay(sa);
  }
}

bool
HolePunch::dial_failed(const sockaddr* target) {
  if (!is_enabled())
    return false;

  m_targets.wait_for_relay(target);
  return ask_relay(target);
}

bool
HolePunch::wants_utp_relay(size_t dialled) const {
  if (!is_enabled() || utp_manager()->is_reached_over_tcp())
    return false;

  auto* connection_list = m_download->connection_list();

  size_t connected = std::count_if(connection_list->begin(), connection_list->end(), [](Peer* peer) {
      return is_utp(peer->m_ptr()) && peer->peer_info()->socket_address()->sa_family == AF_INET;
    });

  return dialled + connected < max_utp_relays;
}

bool
HolePunch::ask_relay(const sockaddr* target) {
  auto* connection_list = m_download->connection_list();

  auto is_connected_over_utp = [connection_list](const HashString& relay) {
      auto itr = connection_list->find(relay.data());

      return itr != connection_list->end() && is_utp((*itr)->m_ptr());
    };

  if (sa_equal(target, &m_own_address.sa))
    return false;

  if (!can_connect(target->sa_family) || connection_list->size() >= connection_list->min_size() || find_connection(target) != nullptr)
    return false;

  while (auto relay = m_targets.next_relay(target, is_connected_over_utp)) {
    auto itr = connection_list->find(relay->data());

    // The relay knows us by the address of this connection.
    if (itr == connection_list->end() ||
        !is_taking_part((*itr)->m_ptr()) ||
        (*itr)->peer_info()->socket_address()->sa_family != target->sa_family) {
      m_targets.remove_relay(target, *relay);
      continue;
    }

    // It has been asked too often, so the target waits for the next tick.
    if (!(*itr)->m_ptr()->send_holepunch(make_message(HolepunchMessage::rendezvous, sa_inet_union_from_sa(target))))
      return false;

    LT_LOG(target, "asked a relay : %s", sa_pretty_str((*itr)->peer_info()->socket_address()).c_str());

    m_targets.asked(target, *relay);
    utp_manager()->expect_peer(target);
    utp_manager()->hole_punch_stats().asked++;
    return true;
  }

  return false;
}

// The port of a TCP connection that the peer opened is not the one it listens on.
PeerConnectionBase*
HolePunch::find_connection(const sockaddr* address) const {
  auto* connection_list = m_download->connection_list();
  auto  itr             = connection_list->find(address);

  if (itr == connection_list->end())
    itr = std::find_if(connection_list->begin(), connection_list->end(), [address](Peer* peer) {
        return peer->peer_info()->listen_port() == sa_port(address) && sa_equal_addr(peer->peer_info()->socket_address(), address);
      });

  return itr != connection_list->end() ? (*itr)->m_ptr() : nullptr;
}

void
HolePunch::receive_message(PeerConnectionBase* sender, const HolepunchMessage& message) {
  switch (message.type) {
  case HolepunchMessage::rendezvous: return receive_rendezvous(sender, message);
  case HolepunchMessage::connect:    return receive_connect(sender, &message.address.sa);
  case HolepunchMessage::error:      return receive_error(sender, message);
  }
}

// This is the relay.
void
HolePunch::receive_rendezvous(PeerConnectionBase* initiator, const HolepunchMessage& message) {
  auto* address = &message.address.sa;

  auto refuse = [&](HolepunchMessage::error_t error_code) {
      LT_LOG(address, "not introduced to %s : %s",
             sa_pretty_str(initiator->peer_info()->socket_address()).c_str(), protocol::holepunch_strerror(error_code));

      initiator->send_holepunch(make_message(HolepunchMessage::error, message.address, error_code));
    };

  if (!is_enabled() || !is_taking_part(initiator))
    return;

  if (!is_dialable(address))
    return refuse(HolepunchMessage::no_such_peer);

  auto* target = find_connection(address);

  if (target == nullptr)
    return refuse(HolepunchMessage::not_connected);

  if (target == initiator)
    return refuse(HolepunchMessage::no_self);

  if (!is_taking_part(target))
    return refuse(HolepunchMessage::no_support);

  auto initiator_address = utp_address(initiator);
  auto target_address    = utp_address(target);

  if (!initiator_address)
    return;

  // Two ends that cannot reach each other's address.
  if (!target_address ||
      target_address->sa.sa_family != initiator_address->sa.sa_family ||
      sa_is_private(&target_address->sa) != sa_is_private(&initiator_address->sa))
    return refuse(HolepunchMessage::not_connected);

  if (!target->send_holepunch(make_message(HolepunchMessage::connect, *initiator_address)) ||
      !initiator->send_holepunch(make_message(HolepunchMessage::connect, *target_address)))
    return refuse(HolepunchMessage::not_connected);

  LT_LOG(address, "introduced to %s", sa_pretty_str(&initiator_address->sa).c_str());
  utp_manager()->hole_punch_stats().relayed++;
}

// This is one of the two ends, and the other one dials at the same moment.
void
HolePunch::receive_connect(const PeerConnectionBase* relay, const sockaddr* address) {
  if (!can_connect(address->sa_family) || !is_dialable(address) || find_connection(address) != nullptr)
    return;

  // Nobody outside of a private network knows of an address in it.
  if (sa_is_private(address) && !sa_is_private(relay->peer_info()->socket_address()))
    return;

  LT_LOG(address, "dialling, told by %s", sa_pretty_str(relay->peer_info()->socket_address()).c_str());

  utp_manager()->expect_peer(address);

  // Both ends may ask, and then the relay sends the address twice.
  std::erase_if(m_punched, [address](const Punched& punched) {
      return !punched.peer_id && sa_equal(&punched.address.sa, address);
    });

  if (m_punched.size() == max_punched)
    m_punched.erase(m_punched.begin());

  m_punched.push_back(Punched{ sa_inet_union_from_sa(address), this_thread::cached_time(), std::nullopt });

  if (m_context->do_hole_punch(address, m_download))
    utp_manager()->hole_punch_stats().dialled++;
}

void
HolePunch::receive_error(const PeerConnectionBase* relay, const HolepunchMessage& message) {
  auto* target = &message.address.sa;

  LT_LOG(target, "refused by %s : %s",
         sa_pretty_str(relay->peer_info()->socket_address()).c_str(), protocol::holepunch_strerror(message.error_code));

  if (!m_targets.remove_relay(target, relay->peer_info()->id()))
    return;

  utp_manager()->hole_punch_stats().refused++;

  // Trackers and peers list this client too, by an address that only a peer outside can tell is ours.
  if (message.error_code == HolepunchMessage::no_self)
    m_own_address = message.address;

  ask_relay(target);
}

void
HolePunch::connected(const PeerInfo* peer_info) {
  auto itr = std::find_if(m_punched.begin(), m_punched.end(), [peer_info](const Punched& punched) {
      return !punched.peer_id && sa_equal_addr(&punched.address.sa, peer_info->socket_address());
    });

  if (itr == m_punched.end())
    return;

  itr->peer_id = peer_info->id();
  utp_manager()->hole_punch_stats().connected++;
}

void
HolePunch::receive_tick() {
  // Closing a connection may change the list.
  for (const auto& punched : std::vector<Punched>(m_punched))
    if (punched.peer_id)
      close_duplicates(*punched.peer_id);

  std::erase_if(m_punched, [](const auto& punched) {
      return this_thread::cached_time() - punched.time >= remember_punched;
    });

  // There was no room for another peer, or the relay had been asked too often. A finished download leaves it to the
  // peers that need pieces.
  if (is_enabled() && !is_done())
    for (const auto& target : m_targets.waiting())
      ask_relay(&target.sa);
}

// Both ends dialled, so there may be two connections to the same peer. The end with the lower id closes one of them, as
// each end closing one could leave none.
void
HolePunch::close_duplicates(const HashString& peer_id) {
  if (!(m_download->info()->local_id() < peer_id))
    return;

  auto* connection_list = m_download->connection_list();

  std::vector<Peer*> connections;
  std::copy_if(connection_list->begin(), connection_list->end(), std::back_inserter(connections), [&](Peer* peer) {
      return peer->peer_info()->id() == peer_id;
    });

  if (connections.size() < 2)
    return;

  auto transferred = [](Peer* peer) {
      return peer->m_ptr()->peer_chunks()->download_throttle()->rate()->total() + peer->m_ptr()->peer_chunks()->upload_throttle()->rate()->total();
    };

  auto keep = std::max_element(connections.begin(), connections.end(), [&](Peer* lhs, Peer* rhs) {
      return transferred(lhs) < transferred(rhs);
    });

  connections.erase(keep);

  for (auto* peer : connections)
    connection_list->erase(peer, ConnectionList::disconnect_quick);
}

} // namespace torrent::download
