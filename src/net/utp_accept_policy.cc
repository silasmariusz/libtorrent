#include "config.h"

#ifdef USE_UTP

#include "net/utp_accept_policy.h"

#include <algorithm>
#include <netinet/in.h>
#include <utility>

#include "torrent/net/socket_address.h"

namespace torrent::net {

namespace {

// Loopback, link-local and private addresses, and 100.64.0.0/10, which providers and private networks over the internet
// give out.
bool
is_local(const sockaddr* unmapped) {
  if (sa_is_inet(unmapped)) {
    auto address = ntohl(reinterpret_cast<const sockaddr_in*>(unmapped)->sin_addr.s_addr);

    auto is_in = [address](uint32_t network, unsigned int length) {
        return (address ^ network) >> (32 - length) == 0;
      };

    return is_in(0x7f000000, 8) || is_in(0xa9fe0000, 16) || is_in(0x0a000000, 8) || is_in(0xac100000, 12) ||
           is_in(0xc0a80000, 16) || is_in(0x64400000, 10);
  }

  const auto& address = reinterpret_cast<const sockaddr_in6*>(unmapped)->sin6_addr;

  return IN6_IS_ADDR_LOOPBACK(&address) || IN6_IS_ADDR_LINKLOCAL(&address) || (address.s6_addr[0] & 0xfe) == 0xfc;
}

bool
is_same_request(const UtpAcceptPolicy::HeldRequest& request, const sockaddr* address, const uint8_t* packet) {
  // The connection id: a client asks from the same port for each of its torrents.
  return sa_equal(request.address.get(), address) && std::equal(packet + 2, packet + 4, request.packet.begin() + 2);
}

} // namespace

UtpAcceptPolicy::answer
UtpAcceptPolicy::answer_request(const sockaddr* address, time_type now) {
  forget_old(now);

  auto unmapped = sa_copy_unmapped(address);
  auto key      = socket_address_key::from_sockaddr(unmapped.get());

  if (auto itr = m_peers.find(key); itr != m_peers.end()) {
    if (itr->second.is_absent)
      return answer::accept;

    return m_held_count < max_held ? answer::hold : answer::refuse;
  }

  if (!port_for(unmapped.get()).is_open)
    return answer::accept;

  remember(address, key, now);
  return answer::refuse;
}

void
UtpAcceptPolicy::hold(const sockaddr* address, const uint8_t* packet, size_t length, uint64_t received) {
  auto itr = m_peers.find(socket_address_key::from_sockaddr(sa_copy_unmapped(address).get()));

  if (itr == m_peers.end() || itr->second.is_absent)
    return;

  auto& held = itr->second.held;

  // The peer sent its request again.
  if (std::any_of(held.begin(), held.end(), [&](auto& request) { return is_same_request(request, address, packet); }))
    return;

  held.push_back(HeldRequest{ sa_copy(address), std::vector<uint8_t>(packet, packet + length), received });
  m_held_count++;
}

std::vector<UtpAcceptPolicy::HeldRequest>
UtpAcceptPolicy::tcp_connection_from(const sockaddr* address) {
  auto unmapped = sa_copy_unmapped(address);

  port_for(unmapped.get()) = TcpPort{ true };

  auto itr = m_peers.find(socket_address_key::from_sockaddr(unmapped.get()));

  if (itr == m_peers.end())
    return {};

  m_came_over_tcp_count++;

  auto held = take_held(itr->second);

  // Its next request is a new question: another client behind the same address may have no TCP.
  m_peers.erase(itr);
  return held;
}

std::vector<UtpAcceptPolicy::AbsentPeer>
UtpAcceptPolicy::take_absent(time_type now) {
  std::vector<AbsentPeer> absent;

  while (m_waiting_count != 0) {
    const auto& refusal = m_refusals[m_refusals.size() - m_waiting_count];

    if (now - refusal.time < wait_for_tcp)
      break;

    m_waiting_count--;

    auto itr = m_peers.find(refusal.key);

    if (itr == m_peers.end() || itr->second.refused != refusal.time || itr->second.is_absent)
      continue;

    auto& peer = itr->second;
    auto& port = port_for(sa_copy_unmapped(peer.address.get()).get());

    peer.is_absent = true;
    absent.push_back(AbsentPeer{ peer.address, take_held(peer) });

    m_absent_count++;

    if (++port.absent_in_a_row >= tcp_is_closed_count)
      port = TcpPort{};
  }

  return absent;
}

std::optional<UtpAcceptPolicy::time_type>
UtpAcceptPolicy::next_absent_time() const {
  if (m_waiting_count == 0)
    return std::nullopt;

  return m_refusals[m_refusals.size() - m_waiting_count].time + wait_for_tcp;
}

void
UtpAcceptPolicy::clear() {
  m_peers.clear();
  m_refusals.clear();

  m_waiting_count = 0;
  m_held_count    = 0;

  m_port_for_local = TcpPort{};
  m_port_for_ipv4  = TcpPort{};
  m_port_for_ipv6  = TcpPort{};
}

UtpAcceptPolicy::TcpPort&
UtpAcceptPolicy::port_for(const sockaddr* unmapped) {
  if (is_local(unmapped))
    return m_port_for_local;

  return sa_is_inet(unmapped) ? m_port_for_ipv4 : m_port_for_ipv6;
}

void
UtpAcceptPolicy::remember(const sockaddr* address, const socket_address_key& key, time_type now) {
  // A flood of forged addresses must not take memory, nor keep real peers out for as long as it is remembered.
  if (m_refusals.size() >= max_remembered)
    forget_oldest();

  m_peers.emplace(key, RefusedPeer{ sa_copy(address), now });
  m_refusals.push_back(Refusal{ now, key });
  m_waiting_count++;
}

void
UtpAcceptPolicy::forget_old(time_type now) {
  while (!m_refusals.empty() && now - m_refusals.front().time >= remember_time)
    forget_oldest();
}

void
UtpAcceptPolicy::forget_oldest() {
  const auto& refusal = m_refusals.front();
  auto        itr     = m_peers.find(refusal.key);

  if (itr != m_peers.end() && itr->second.refused == refusal.time) {
    take_held(itr->second);
    m_peers.erase(itr);
  }

  m_refusals.pop_front();
  m_waiting_count = std::min(m_waiting_count, m_refusals.size());
}

std::vector<UtpAcceptPolicy::HeldRequest>
UtpAcceptPolicy::take_held(RefusedPeer& peer) {
  m_held_count -= peer.held.size();

  return std::exchange(peer.held, {});
}

} // namespace torrent::net

#endif
