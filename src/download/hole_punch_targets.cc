#include "config.h"

#include "download/hole_punch_targets.h"

#include <algorithm>

#include "torrent/net/socket_address.h"

namespace torrent::download {

bool
HolePunchTargets::less::operator()(const sa_inet_union& lhs, const sa_inet_union& rhs) const {
  return sa_less(&lhs.sa, &rhs.sa);
}

bool
HolePunchTargets::introduce(const sockaddr* target, const HashString& relay) {
  auto& entry  = use(target);
  auto& relays = entry.relays;

  relays.erase(std::remove(relays.begin(), relays.end(), relay), relays.end());

  if (relays.size() == max_relays)
    relays.pop_back();

  relays.insert(relays.begin(), relay);
  return entry.is_waiting;
}

bool
HolePunchTargets::is_relay_address(const sockaddr* address) {
  return address->sa_family == AF_INET && !sa_is_private(address) && !sa_is_link_local(address) && !sa_is_loopback(address);
}

void
HolePunchTargets::wait_for_relay(const sockaddr* target) {
  auto& entry = use(target);

  entry.is_waiting = true;
  entry.asked.reset();
}

std::vector<sa_inet_union>
HolePunchTargets::waiting() const {
  std::vector<sa_inet_union> targets;

  for (const auto& [address, entry] : m_targets)
    if (entry.is_waiting && !entry.relays.empty())
      targets.push_back(address);

  return targets;
}

std::optional<HashString>
HolePunchTargets::next_relay(const sockaddr* target, const std::function<bool(const HashString&)>& is_preferred) const {
  auto itr = m_targets.find(sa_inet_union_from_sa(target));

  if (itr == m_targets.end() || itr->second.relays.empty())
    return std::nullopt;

  auto& relays    = itr->second.relays;
  auto  preferred = std::find_if(relays.begin(), relays.end(), is_preferred);

  return preferred != relays.end() ? *preferred : relays.front();
}

void
HolePunchTargets::asked(const sockaddr* target, const HashString& relay) {
  auto& entry = use(target);

  entry.is_waiting = false;
  entry.asked      = relay;
}

bool
HolePunchTargets::remove_relay(const sockaddr* target, const HashString& relay) {
  auto itr = m_targets.find(sa_inet_union_from_sa(target));

  if (itr == m_targets.end())
    return false;

  auto& entry  = itr->second;
  auto& relays = entry.relays;

  relays.erase(std::remove(relays.begin(), relays.end(), relay), relays.end());

  if (entry.asked != relay)
    return false;

  entry.asked.reset();
  entry.is_waiting = true;
  return true;
}

HolePunchTargets::Target&
HolePunchTargets::use(const sockaddr* target) {
  auto key = sa_inet_union_from_sa(target);
  auto itr = m_targets.find(key);

  if (itr == m_targets.end()) {
    if (m_targets.size() >= max_targets)
      remove_oldest();

    itr = m_targets.emplace(key, Target{}).first;
  }

  itr->second.last_used = ++m_use_count;
  return itr->second;
}

void
HolePunchTargets::remove_oldest() {
  auto itr = std::min_element(m_targets.begin(), m_targets.end(), [](const auto& lhs, const auto& rhs) {
      return lhs.second.last_used < rhs.second.last_used;
    });

  m_targets.erase(itr);
}

} // namespace torrent::download
