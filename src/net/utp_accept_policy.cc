#include "config.h"

#ifdef USE_UTP

#include "net/utp_accept_policy.h"

#include <algorithm>
#include <utility>

#include "torrent/net/socket_address.h"

namespace torrent::net {

namespace {

socket_address_key
peer_key(const sockaddr* address) {
  return socket_address_key::from_sockaddr(sa_copy_unmapped(address).get());
}

} // namespace

UtpAcceptPolicy::answer
UtpAcceptPolicy::answer_request(const sockaddr* address, time_type now) {
  forget_old(now);

  auto key = peer_key(address);

  if (auto expected = m_expected.find(key); expected != m_expected.end() && now < expected->second)
    return answer::accept;

  auto itr = m_peers.find(key);

  if (itr != m_peers.end()) {
    switch (itr->second.is) {
    case state::uses_tcp: return answer::refuse;
    case state::absent:   return answer::accept;
    case state::waiting:  return m_held_count < max_held ? answer::hold : answer::refuse;
    }
  }

  if (m_absent_in_a_row >= tcp_is_closed_count)
    return answer::accept;

  // A flood of forged addresses must not take memory. A peer that is not remembered is only refused once more.
  if (m_peers.size() < max_remembered) {
    m_peers.emplace(key, RefusedPeer{ sa_copy(address) });

    m_refusals.push_back(Refusal{ now, key });
    m_waiting.push_back(Refusal{ now, key });
  }

  return answer::refuse;
}

void
UtpAcceptPolicy::expect(const sockaddr* address, time_type now) {
  std::erase_if(m_expected, [now](const auto& expected) { return now >= expected.second; });

  if (m_expected.size() < max_expected)
    m_expected[peer_key(address)] = now + expect_time;
}

void
UtpAcceptPolicy::hold(const sockaddr* address, const uint8_t* packet, size_t length, uint64_t received) {
  auto itr = m_peers.find(peer_key(address));

  if (itr == m_peers.end() || itr->second.is != state::waiting)
    return;

  auto& held = itr->second.held;

  // The peer sent its request again.
  if (std::any_of(held.begin(), held.end(), [&](auto& request) { return sa_equal(request.address.get(), address); }))
    return;

  held.push_back(HeldRequest{ sa_copy(address), std::vector<uint8_t>(packet, packet + length), received });
  m_held_count++;
}

std::vector<UtpAcceptPolicy::HeldRequest>
UtpAcceptPolicy::tcp_connection_from(const sockaddr* address) {
  m_absent_in_a_row = 0;

  auto itr = m_peers.find(peer_key(address));

  if (itr == m_peers.end() || itr->second.is == state::uses_tcp)
    return {};

  m_came_over_tcp_count++;

  itr->second.is = state::uses_tcp;
  return take_held(itr->second);
}

std::vector<UtpAcceptPolicy::AbsentPeer>
UtpAcceptPolicy::take_absent(time_type now) {
  std::vector<AbsentPeer> absent;

  while (!m_waiting.empty() && now - m_waiting.front().time >= wait_for_tcp) {
    auto itr = m_peers.find(m_waiting.front().key);

    m_waiting.pop_front();

    if (itr == m_peers.end() || itr->second.is != state::waiting)
      continue;

    itr->second.is = state::absent;
    absent.push_back(AbsentPeer{ itr->second.address, take_held(itr->second) });

    m_absent_count++;
    m_absent_in_a_row++;
  }

  return absent;
}

std::optional<UtpAcceptPolicy::time_type>
UtpAcceptPolicy::next_absent_time() const {
  if (m_waiting.empty())
    return std::nullopt;

  return m_waiting.front().time + wait_for_tcp;
}

void
UtpAcceptPolicy::forget_old(time_type now) {
  while (!m_refusals.empty() && now - m_refusals.front().time >= remember_time) {
    auto itr = m_peers.find(m_refusals.front().key);

    take_held(itr->second);

    m_peers.erase(itr);
    m_refusals.pop_front();
  }
}

std::vector<UtpAcceptPolicy::HeldRequest>
UtpAcceptPolicy::take_held(RefusedPeer& peer) {
  m_held_count -= peer.held.size();

  return std::exchange(peer.held, {});
}

} // namespace torrent::net

#endif
