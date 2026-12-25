#include "config.h"

#include "download/peer_exchange.h"

#include <algorithm>
#include <cstring>
#include <iterator>
#include <utility>

#include "download/available_list.h"
#include "download/download_context.h"
#include "protocol/extensions.h"
#include "protocol/peer_connection_base.h"
#include "torrent/download_info.h"
#include "torrent/exceptions.h"
#include "torrent/peer/connection_list.h"
#include "torrent/peer/peer.h"
#include "torrent/peer/peer_info.h"
#include "torrent/peer/peer_list.h"

namespace torrent::download {

namespace {

void
add_peer(ProtocolExtension::PEXList& peers, ProtocolExtension::PEXList6& peers6, PeerConnectionBase* pcb) {
  auto* sa          = pcb->peer_info()->socket_address();
  auto  listen_port = pcb->peer_info()->listen_port();

  if (listen_port == 0)
    return;

  if (sa->sa_family == AF_INET)
    peers.emplace_back(reinterpret_cast<const sockaddr_in*>(sa)->sin_addr.s_addr, htons(listen_port));
  else if (sa->sa_family == AF_INET6)
    peers6.emplace_back(reinterpret_cast<const sockaddr_in6*>(sa)->sin6_addr, htons(listen_port));
}

} // namespace

PeerExchange::PeerExchange(DownloadContext* context, DownloadInfo* info, ConnectionList* connection_list, PeerList* peer_list)
  : m_info(info),
    m_connection_list(connection_list),
    m_peer_list(peer_list) {
  context->do_tick.emplace_back([this](uint32_t ticks) {
      if (ticks % 2 == 0 && m_info->is_active())
        receive_tick();
    });
}

PeerExchange::~PeerExchange() {
  m_delta.clear();
  m_initial.clear();
}

DataBuffer
PeerExchange::first_message(const PeerConnectionBase* receiver) const {
  ProtocolExtension::PEXList  peers;
  ProtocolExtension::PEXList6 peers6;

  for (auto& connection : *m_connection_list)
    if (connection->m_ptr() != receiver && peers.size() + peers6.size() < DownloadInfo::max_size_pex_list())
      add_peer(peers, peers6, connection->m_ptr());

  return ProtocolExtension::generate_ut_pex_message(peers, {}, peers6, {});
}

bool
PeerExchange::want_message() const {
  return m_info->is_pex_active() && m_peer_list->available_list()->want_more();
}

void
PeerExchange::receive_tick() {
  if (m_info->is_pex_enabled()) {
    exchange();
    return;
  }

  if (!m_info->is_pex_active())
    return;

  m_info->unset_flags(DownloadInfo::flag_pex_active);

  for (auto& connection : *m_connection_list)
    connection->m_ptr()->set_peer_exchange(false);
}

int
PeerExchange::update_state() {
  if (!m_info->is_pex_active() &&
      m_connection_list->size() < m_connection_list->min_size() / 2 &&
      m_peer_list->available_list()->size() < m_peer_list->available_list()->max_size() / 4) {
    m_info->set_flags(DownloadInfo::flag_pex_active);

    if (m_info->size_pex() < m_info->max_size_pex())
      return protocol::StateUp::PEX_ENABLE;

    return 0;
  }

  if (m_info->is_pex_active() && m_connection_list->size() >= m_connection_list->min_size()) {
    m_info->unset_flags(DownloadInfo::flag_pex_active);
    return protocol::StateUp::PEX_DISABLE;
  }

  return 0;
}

void
PeerExchange::exchange() {
  if (!m_info->is_active())
    throw internal_error("PeerExchange::exchange called on inactive download.");

  int toggle_pex = update_state();

  ProtocolExtension::PEXList  current;
  ProtocolExtension::PEXList6 current6;

  for (auto& connection : *m_connection_list) {
    auto* pcb     = connection->m_ptr();
    auto* message = pcb->extension_message();

    if (!message->empty() && (message->data() == m_initial.data() || message->data() == m_delta.data())) {
      auto* buffer = new char[message->length()];
      std::memcpy(buffer, message->data(), message->length());
      message->set(buffer, buffer + message->length(), true);
    }

    add_peer(current, current6, pcb);

    if (!pcb->extensions()->is_remote_supported(ProtocolExtension::UT_PEX))
      continue;

    if (toggle_pex == protocol::StateUp::PEX_ENABLE) {
      pcb->set_peer_exchange(true);

      if (m_info->size_pex() >= m_info->max_size_pex())
        toggle_pex = 0;

    } else {
      if (!pcb->extensions()->is_local_enabled(ProtocolExtension::UT_PEX))
        continue;

      if (toggle_pex == protocol::StateUp::PEX_DISABLE) {
        pcb->set_peer_exchange(false);
        continue;
      }
    }

    pcb->do_peer_exchange();
  }

  m_peers.update(std::move(current));
  m_peers6.update(std::move(current6));

  update_messages();
}

template <typename Address>
void
PeerExchangeList<Address>::update(std::vector<Address> current) {
  auto address_less = [](const auto& lhs, const auto& rhs) {
    return std::memcmp(&lhs, &rhs, sizeof(Address)) < 0;
  };

  std::sort(current.begin(), current.end(), address_less);

  added.clear();
  std::set_difference(current.begin(), current.end(), peers.begin(), peers.end(), std::back_inserter(added), address_less);

  removed.clear();
  std::set_difference(peers.begin(), peers.end(), current.begin(), current.end(), std::back_inserter(removed), address_less);

  if (current.size() <= DownloadInfo::max_size_pex_list()) {
    peers = std::move(current);
    return;
  }

  if (added.size() < current.size() - DownloadInfo::max_size_pex_list())
    throw internal_error("PeerExchangeList::update: too few added peers.");

  added.erase(added.end() - (current.size() - DownloadInfo::max_size_pex_list()), added.end());

  auto erase_itr = std::set_difference(peers.begin(), peers.end(), removed.begin(), removed.end(), peers.begin(), address_less);
  peers.erase(erase_itr, peers.end());
  peers.insert(peers.end(), added.begin(), added.end());
  std::sort(peers.begin(), peers.end(), address_less);
}

void
PeerExchange::update_messages() {
  m_delta.clear();

  if (m_peers.peers.empty() && m_peers6.peers.empty())
    return;

  m_delta = ProtocolExtension::generate_ut_pex_message(m_peers.added, m_peers.removed, m_peers6.added, m_peers6.removed);
  m_initial.clear();
  m_initial = ProtocolExtension::generate_ut_pex_message(m_peers.peers, {}, m_peers6.peers, {});
}

} // namespace torrent::download
