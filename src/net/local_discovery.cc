#include "config.h"

#include "net/local_discovery.h"

#include <algorithm>
#include <arpa/inet.h>
#include <cassert>
#include <cerrno>
#include <cinttypes>
#include <cstdio>
#include <ifaddrs.h>
#include <net/if.h>
#include <netinet/in.h>
#include <random>
#include <sys/socket.h>
#include <tuple>

#include "download/download_core.h"
#include "download/download_protocol.h"
#include "manager.h"
#include "net/local_discovery_message.h"
#include "net/socket_datagram.h"
#include "protocol/handshake_manager.h"
#include "torrent/data/file_list.h"
#include "torrent/download/download.h"
#include "torrent/download_info.h"
#include "torrent/exceptions.h"
#include "torrent/net/fd.h"
#include "torrent/net/socket_address.h"
#include "torrent/peer/connection_list.h"
#include "torrent/peer/peer.h"
#include "torrent/peer/peer_info.h"
#include "torrent/runtime/download_manager.h"
#include "torrent/runtime/socket_manager.h"
#include "torrent/system/poll.h"
#include "torrent/system/types.h"
#include "torrent/utils/log.h"

#define LT_LOG(log_fmt, ...)                                            \
  lt_log_print(LOG_CONNECTION_LISTEN, "local_discovery: " log_fmt, __VA_ARGS__);

namespace torrent::net {

namespace {

constexpr uint32_t    group_inet      = 0xefc0988f;  // 239.192.152.143
constexpr const char* host_inet       = "239.192.152.143:6771";
constexpr const char* group_inet6     = "ff15::efc0:988f";
constexpr const char* host_inet6      = "[ff15::efc0:988f]:6771";

sa_unique_ptr
make_group(int family, unsigned int index) {
  if (family == AF_INET)
    return sa_make_inet_h(group_inet, LocalDiscovery::multicast_port);

  auto sa = sin6_make();

  if (::inet_pton(AF_INET6, group_inet6, &sa->sin6_addr) != 1)
    throw internal_error("LocalDiscovery could not make the IPv6 group address.");

  sa->sin6_port     = htons(LocalDiscovery::multicast_port);
  sa->sin6_scope_id = index;

  return sa_from_in6(std::move(sa));
}

bool
join_group(int fd, const LocalDiscovery::interface& interface) {
  if (interface.address.sa.sa_family == AF_INET) {
    ip_mreqn request{};
    request.imr_multiaddr.s_addr = htonl(group_inet);
    request.imr_address          = interface.address.inet.sin_addr;
    request.imr_ifindex          = static_cast<int>(interface.index);

    return ::setsockopt(fd, IPPROTO_IP, IP_ADD_MEMBERSHIP, &request, sizeof(request)) == 0;
  }

  auto      group = make_group(AF_INET6, interface.index);
  ipv6_mreq request{};
  request.ipv6mr_multiaddr = reinterpret_cast<const sockaddr_in6*>(group.get())->sin6_addr;
  request.ipv6mr_interface = interface.index;

  return ::setsockopt(fd, IPPROTO_IPV6, IPV6_JOIN_GROUP, &request, sizeof(request)) == 0;
}

// The local group must not leave the network, and has to reach the other clients of this computer.
bool
set_send_options(int fd, const LocalDiscovery::interface& interface) {
  if (interface.address.sa.sa_family == AF_INET) {
    ip_mreqn request{};
    request.imr_address = interface.address.inet.sin_addr;
    request.imr_ifindex = static_cast<int>(interface.index);

    return
      ::setsockopt(fd, IPPROTO_IP, IP_MULTICAST_IF, &request, sizeof(request)) == 0 &&
      fd__setsockopt_int(fd, IPPROTO_IP, IP_MULTICAST_TTL, 1) == 0 &&
      fd__setsockopt_int(fd, IPPROTO_IP, IP_MULTICAST_LOOP, 1) == 0;
  }

  return
    fd__setsockopt_int(fd, IPPROTO_IPV6, IPV6_MULTICAST_IF, static_cast<int>(interface.index)) == 0 &&
    fd__setsockopt_int(fd, IPPROTO_IPV6, IPV6_MULTICAST_HOPS, 1) == 0 &&
    fd__setsockopt_int(fd, IPPROTO_IPV6, IPV6_MULTICAST_LOOP, 1) == 0;
}

fd_flags
socket_flags(int family) {
  return fd_flag_datagram | fd_flag_nonblock | (family == AF_INET ? fd_flag_v4only : fd_flag_v6only);
}

// The interface of the default route. Connecting a datagram socket sends nothing.
sa_unique_ptr
default_route_address() {
  int fd = fd_open(socket_flags(AF_INET));

  if (fd == -1)
    return nullptr;

  sa_inet_union address{};
  socklen_t     length      = sizeof(address);
  auto          destination = sa_make_inet_h(0xc0000201, 9);  // 192.0.2.1, reserved for documentation

  bool found =
    ::connect(fd, destination.get(), sa_length(destination.get())) == 0 &&
    ::getsockname(fd, &address.sa, &length) == 0;

  fd_close(fd);
  return found ? sa_copy(&address.sa) : nullptr;
}

bool
same_interfaces(const std::vector<LocalDiscovery::interface>& lhs, const std::vector<LocalDiscovery::interface>& rhs) {
  return std::equal(lhs.begin(), lhs.end(), rhs.begin(), rhs.end(), [](const auto& a, const auto& b) {
      return a.index == b.index && a.name == b.name &&
        sa_equal_addr(&a.address.sa, &b.address.sa) && sa_equal_addr(&a.netmask.sa, &b.netmask.sa);
    });
}

bool
in_prefix(const uint8_t* lhs, const uint8_t* rhs, const uint8_t* mask, size_t length) {
  for (size_t i = 0; i < length; ++i)
    if ((lhs[i] ^ rhs[i]) & mask[i])
      return false;

  return true;
}

} // namespace

//
// LocalDiscoveryQueue:
//

std::vector<HashString>
LocalDiscoveryQueue::next(const std::vector<candidate>& candidates, time_type now, size_t max) {
  using entry = std::pair<time_type, const HashString*>;

  std::vector<entry> downloading;
  std::vector<entry> complete;

  decltype(m_announced) announced;

  for (const auto& candidate : candidates) {
    auto last = time_type::min();

    if (auto node = m_announced.extract(candidate.hash); !node.empty()) {
      last = node.mapped();
      announced.insert(std::move(node));

      if (now - last < interval)
        continue;
    }

    (candidate.complete ? complete : downloading).emplace_back(last, &candidate.hash);
  }

  // What is left does not run any more. It is forgotten once it is due, so that a torrent that is stopped and started
  // again is not announced sooner.
  std::erase_if(m_announced, [now](const auto& entry) { return now - entry.second >= interval; });

  m_announced.merge(announced);

  auto oldest_first = [](const auto& lhs, const auto& rhs) { return lhs.first < rhs.first; };

  std::stable_sort(downloading.begin(), downloading.end(), oldest_first);
  std::stable_sort(complete.begin(), complete.end(), oldest_first);

  auto complete_count    = std::min(complete.size(), std::max(max / 4, max - std::min(max, downloading.size())));
  auto downloading_count = std::min(downloading.size(), max - complete_count);

  std::vector<HashString> result;
  result.reserve(downloading_count + complete_count);

  for (size_t i = 0; i < downloading_count; ++i)
    result.push_back(*downloading[i].second);
  for (size_t i = 0; i < complete_count; ++i)
    result.push_back(*complete[i].second);

  for (const auto& hash : result)
    m_announced[hash] = now;

  return result;
}

//
// LocalDiscovery::Socket:
//

// Bound to the group and not to any address, so nothing that was sent to this computer alone gets in.
class LocalDiscovery::Socket : public SocketDatagram {
public:
  Socket(LocalDiscovery* discovery) : m_discovery(discovery) {}
  ~Socket() override { close(); }

  const char*         type_name() const override { return "local_discovery"; }

  bool                open(int family, const std::vector<interface>& interfaces, const std::string& device_name);
  void                close();

  void                event_read() override;
  void                event_write() override {}
  void                event_error() override {}

private:
  LocalDiscovery*     m_discovery;
};

bool
LocalDiscovery::Socket::open(int family, const std::vector<interface>& interfaces, const std::string& device_name) {
  int fd = fd_open(socket_flags(family) | fd_flag_reuse_address);

  if (fd == -1) {
    LT_LOG("could not open datagram socket : %s", system::errno_enum_str(errno).c_str());
    return false;
  }

#ifdef SO_REUSEPORT
  // Other clients on this computer use the port too. Each socket gets its own copy of a multicast packet.
  fd__setsockopt_int(fd, SOL_SOCKET, SO_REUSEPORT, 1);
#endif

  // Linux hands out the packets of the groups that any program joined, on every interface.
#ifdef IP_MULTICAST_ALL
  if (family == AF_INET)
    fd__setsockopt_int(fd, IPPROTO_IP, IP_MULTICAST_ALL, 0);
#endif
#ifdef IPV6_MULTICAST_ALL
  if (family == AF_INET6)
    fd__setsockopt_int(fd, IPPROTO_IPV6, IPV6_MULTICAST_ALL, 0);
#endif

  auto group = make_group(family, 0);

  if ((!device_name.empty() && !fd_bind_to_device(fd, device_name.c_str(), family)) || !fd_bind(fd, group.get())) {
    LT_LOG("could not bind : %s : %s", sa_pretty_str(group.get()).c_str(), system::errno_enum_str(errno).c_str());
    fd_close(fd);
    return false;
  }

  unsigned int joined{};

  for (const auto& interface : interfaces) {
    if (interface.address.sa.sa_family != family)
      continue;

    // An interface with several addresses is joined by the first.
    if (join_group(fd, interface))
      ++joined;
    else if (errno != EADDRINUSE)
      LT_LOG("could not join : %s : %s", interface.name.c_str(), system::errno_enum_str(errno).c_str());
  }

  if (joined == 0) {
    fd_close(fd);
    return false;
  }

  set_file_descriptor(fd);

  runtime::socket_manager()->register_event_or_throw(this, runtime::category_internal, [this]() {
      this_thread::poll()->open(this);
      this_thread::poll()->insert_read(this);
    });

  LT_LOG("opened : %s : interfaces:%u", sa_pretty_str(group.get()).c_str(), joined);
  return true;
}

void
LocalDiscovery::Socket::close() {
  if (!is_open())
    return;

  runtime::socket_manager()->close_event_or_throw(this, [this]() {
      this_thread::poll()->remove_and_close(this);
      fd_close_and_clear(file_descriptor_ref());
    });

  LT_LOG("closed : port:%" PRIu16, multicast_port);
}

void
LocalDiscovery::Socket::event_read() {
  for (unsigned int count = 0; count < max_read_datagrams; ++count) {
    char          buffer[LocalDiscoveryMessage::max_received_size + 1];
    sa_inet_union from{};

    int length = read_datagram_sa(buffer, sizeof(buffer), &from.sa, sizeof(from));

    if (length < 0)
      break;

    m_discovery->receive(std::string_view(buffer, length), &from.sa);
  }
}

//
// LocalDiscovery:
//

LocalDiscovery::LocalDiscovery()
  : m_socket_inet(new Socket(this)),
    m_socket_inet6(new Socket(this)),
    m_slot_interfaces(&LocalDiscovery::read_interfaces),
    m_slot_send(&LocalDiscovery::send) {

  std::random_device random;
  char               cookie[17];

  std::snprintf(cookie, sizeof(cookie), "%08x%08x", static_cast<unsigned int>(random()), static_cast<unsigned int>(random()));

  m_cookie      = cookie;
  m_task.slot() = [this]() { tick(); };
}

LocalDiscovery::~LocalDiscovery() = default;

bool
LocalDiscovery::is_open() const {
  return m_socket_inet->is_open() || m_socket_inet6->is_open();
}

void
LocalDiscovery::enable() {
  if (m_enabled)
    return;

  m_enabled = true;
  tick();
}

void
LocalDiscovery::disable() {
  if (!m_enabled)
    return;

  m_enabled = false;

  this_thread::scheduler()->erase(&m_task);
  close_sockets();

  m_settings = settings{};
  m_interfaces.clear();
  m_senders.clear();
}

bool
LocalDiscovery::can_use(const DownloadInfo* info) {
  return info->is_active() && !info->is_private() && !info->is_meta_download();
}

std::vector<LocalDiscovery::interface>
LocalDiscovery::select_interfaces(const std::vector<interface>& interfaces, const settings& settings) {
  constexpr unsigned int needed = IFF_UP | IFF_RUNNING | IFF_MULTICAST;

  std::vector<interface> result;
  size_t                 count_inet{};
  size_t                 count_inet6{};

  if (!settings.active)
    return result;

  for (const auto& interface : interfaces) {
    const auto* sa = &interface.address.sa;

    if ((interface.flags & needed) != needed || (interface.flags & (IFF_LOOPBACK | IFF_POINTOPOINT)))
      continue;

    if (!sa_is_inet_inet6(sa) || interface.netmask.sa.sa_family != sa->sa_family)
      continue;

    if (sa_is_any(sa) || sa_is_loopback(sa) || sa_is_link_local(sa))
      continue;

    const auto& listen_address = sa_is_inet(sa) ? settings.inet_address : settings.inet6_address;
    const auto& device_name    = sa_is_inet(sa) ? settings.inet_device_name : settings.inet6_device_name;

    if (listen_address == nullptr || (!sa_is_any(listen_address.get()) && !sa_equal_addr(listen_address.get(), sa)))
      continue;

    if (!device_name.empty() && device_name != interface.name)
      continue;

    if ((sa_is_inet(sa) ? count_inet : count_inet6)++ >= max_interfaces)
      continue;

    result.push_back(interface);
  }

  return result;
}

bool
LocalDiscovery::is_neighbour(const interface& interface, const sockaddr* sa) {
  if (sa->sa_family != interface.address.sa.sa_family)
    return false;

  if (sa_is_inet(sa))
    return in_prefix(reinterpret_cast<const uint8_t*>(&reinterpret_cast<const sockaddr_in*>(sa)->sin_addr),
                     reinterpret_cast<const uint8_t*>(&interface.address.inet.sin_addr),
                     reinterpret_cast<const uint8_t*>(&interface.netmask.inet.sin_addr), sizeof(in_addr));

  return in_prefix(reinterpret_cast<const sockaddr_in6*>(sa)->sin6_addr.s6_addr,
                   interface.address.inet6.sin6_addr.s6_addr,
                   interface.netmask.inet6.sin6_addr.s6_addr, sizeof(in6_addr) / 2);
}

std::vector<LocalDiscovery::interface>
LocalDiscovery::read_interfaces() {
  std::vector<interface> result;
  ifaddrs*               first{};

  if (::getifaddrs(&first) != 0) {
    LT_LOG("could not read the interfaces : %s", system::errno_enum_str(errno).c_str());
    return result;
  }

  for (auto* itr = first; itr != nullptr; itr = itr->ifa_next) {
    if (itr->ifa_addr == nullptr || itr->ifa_netmask == nullptr || !sa_is_inet_inet6(itr->ifa_addr))
      continue;

    interface entry;
    entry.index = ::if_nametoindex(itr->ifa_name);
    entry.flags = itr->ifa_flags;
    entry.name  = itr->ifa_name;

    sa_copy_to_inet_union(itr->ifa_addr, entry.address);

    // Some systems leave the family of the mask out.
    auto length = sa_length(itr->ifa_addr);
    std::memcpy(&entry.netmask, itr->ifa_netmask, length);
    entry.netmask.sa.sa_family = itr->ifa_addr->sa_family;

    if (entry.index != 0)
      result.push_back(std::move(entry));
  }

  ::freeifaddrs(first);

  // A computer with many container networks: the one that leads out has to be among those that are used.
  if (result.size() > max_interfaces) {
    if (auto address = default_route_address(); address != nullptr) {
      auto itr = std::find_if(result.begin(), result.end(), [&](const auto& entry) { return sa_equal_addr(&entry.address.sa, address.get()); });

      if (itr != result.end())
        std::stable_partition(result.begin(), result.end(), [index = itr->index](const auto& entry) { return entry.index == index; });
    }
  }

  return result;
}

void
LocalDiscovery::tick() {
  auto now        = this_thread::cached_time();
  auto candidates = find_candidates();

  update_interfaces();

  bool can_announce = m_settings.port != 0 && !m_interfaces.empty();
  auto next         = check_interval;

  // The time stays when the switch goes off and on, so that cannot send more than one message a minute either.
  if (can_announce && (!m_has_announced || now - m_last_announce >= announce_interval))
    announce(candidates);

  if (can_announce && m_has_announced)
    next = std::max(next, m_last_announce + announce_interval - now);

  this_thread::scheduler()->update_wait_for(&m_task, next);
}

void
LocalDiscovery::update_interfaces() {
  auto settings   = m_slot_settings();
  auto interfaces = settings.active ? select_interfaces(m_slot_interfaces(), settings) : std::vector<interface>();

  bool same_devices =
    settings.inet_device_name == m_settings.inet_device_name &&
    settings.inet6_device_name == m_settings.inet6_device_name;

  bool changed = !same_devices || !same_interfaces(interfaces, m_interfaces);

  m_settings = std::move(settings);

  if (changed) {
    close_sockets();
    m_interfaces = std::move(interfaces);
  }

  open_sockets();
}

// A port that another program holds for itself is tried again with the next check.
void
LocalDiscovery::open_sockets() {
  for (auto [family, socket, device_name] : {std::tuple(AF_INET, m_socket_inet.get(), &m_settings.inet_device_name),
                                             std::tuple(AF_INET6, m_socket_inet6.get(), &m_settings.inet6_device_name)}) {
    bool is_used = std::any_of(m_interfaces.begin(), m_interfaces.end(), [f = family](const auto& interface) {
        return interface.address.sa.sa_family == f;
      });

    if (is_used && !socket->is_open())
      socket->open(family, m_interfaces, *device_name);
  }
}

void
LocalDiscovery::close_sockets() {
  m_socket_inet->close();
  m_socket_inet6->close();
}

std::vector<LocalDiscoveryQueue::candidate>
LocalDiscovery::find_candidates() {
  std::vector<LocalDiscoveryQueue::candidate> result;

  for (const auto& download : *runtime::download_manager())
    if (can_use(download->info()))
      result.push_back({download->info()->hash(), download->main()->file_list()->is_done()});

  return result;
}

void
LocalDiscovery::announce(const std::vector<LocalDiscoveryQueue::candidate>& candidates) {
  auto now = this_thread::cached_time();

  LocalDiscoveryMessage message;
  message.port   = m_settings.port;
  message.cookie = m_cookie;
  message.hashes = m_queue.next(candidates, now, LocalDiscoveryMessage::max_hashes);

  if (message.hashes.empty())
    return;

  m_has_announced = true;
  m_last_announce = now;
  m_statistics.sent_torrents += message.hashes.size();

  auto message_inet  = message.write(host_inet);
  auto message_inet6 = message.write(host_inet6);

  for (auto itr = m_interfaces.begin(); itr != m_interfaces.end(); ++itr) {
    auto family = itr->address.sa.sa_family;

    // Once for each interface and family, whatever the number of its addresses.
    if (std::any_of(m_interfaces.begin(), itr, [&](const auto& other) { return other.index == itr->index && other.address.sa.sa_family == family; }))
      continue;

    if (m_slot_send(*itr, family == AF_INET ? message_inet : message_inet6))
      m_statistics.sent_packets++;
    else
      m_statistics.send_failed++;
  }
}

// From the address of the interface, which is where the other clients connect to.
bool
LocalDiscovery::send(const interface& interface, std::string_view message) {
  int family = interface.address.sa.sa_family;
  int fd     = fd_open(socket_flags(family));

  if (fd == -1)
    return false;

  auto address = sa_copy_addr(&interface.address.sa);
  auto group   = make_group(family, interface.index);

  bool sent =
    fd_bind(fd, address.get()) &&
    set_send_options(fd, interface) &&
    ::sendto(fd, message.data(), message.size(), 0, group.get(), sa_length(group.get())) == static_cast<ssize_t>(message.size());

  if (!sent)
    LT_LOG("could not send : %s : %s", interface.name.c_str(), system::errno_enum_str(errno).c_str());

  fd_close(fd);
  return sent;
}

void
LocalDiscovery::receive(std::string_view data, const sockaddr* from) {
  if (!m_enabled)
    return;

  m_statistics.received_packets++;

  if (std::none_of(m_interfaces.begin(), m_interfaces.end(), [from](const auto& interface) { return is_neighbour(interface, from); })) {
    m_statistics.dropped_foreign++;
    return;
  }

  if (!count_packet(from)) {
    m_statistics.dropped_too_many++;
    return;
  }

  auto message = LocalDiscoveryMessage::parse(data);

  if (!message) {
    m_statistics.dropped_malformed++;
    return;
  }

  bool own_address = std::any_of(m_interfaces.begin(), m_interfaces.end(), [from](const auto& interface) { return sa_equal_addr(&interface.address.sa, from); });

  if (message->cookie == m_cookie || (own_address && message->port == m_settings.port)) {
    m_statistics.received_own++;
    return;
  }

  if (m_settings.block_outgoing)
    return;

  auto address = sa_copy_addr(from, message->port);

  for (const auto& hash : message->hashes)
    add_peer(hash, address.get());
}

bool
LocalDiscovery::count_packet(const sockaddr* from) {
  auto now = this_thread::cached_time();

  if (now - m_minute >= std::chrono::minutes(1)) {
    m_minute = now;
    m_peers  = 0;
    m_senders.clear();
  }

  if (now - m_second >= std::chrono::seconds(1)) {
    m_second  = now;
    m_packets = 0;
  }

  auto key = socket_address_key::from_sockaddr(from);
  auto itr = m_senders.find(key);

  if (itr == m_senders.end()) {
    if (m_senders.size() >= max_senders_per_minute)
      return false;

    itr = m_senders.emplace(key, 0).first;
  }

  // One that sends too much does not use up what is left for the others.
  if (itr->second >= max_packets_per_minute || m_packets >= max_packets_per_second)
    return false;

  itr->second++;
  m_packets++;
  return true;
}

void
LocalDiscovery::add_peer(const HashString& hash, const sockaddr* sa) {
  if (m_peers >= max_peers_per_minute)
    return;

  auto itr = runtime::download_manager()->find(hash);

  if (itr == runtime::download_manager()->end())
    return;

  const auto* info = (*itr)->info();

  if (!can_use(info) || !info->is_accepting_new_peers())
    return;

  auto* connections = (*itr)->main()->connection_list();

  // A peer that connected to us has a port of its own there, and tells the one it listens on in its handshake.
  bool is_connected = std::any_of(connections->begin(), connections->end(), [sa](const auto& peer) {
      const auto* peer_info = peer->peer_info();

      return sa_equal_addr(peer_info->socket_address(), sa) &&
        (sa_port(peer_info->socket_address()) == sa_port(sa) || peer_info->listen_port() == sa_port(sa));
    });

  if (is_connected || manager->handshake_manager()->find(sa))
    return;

  m_peers++;
  m_statistics.peers++;

  LT_LOG("found peer : %s", sa_pretty_str(sa).c_str());

  download::Download(*itr).add_peer(sa, sa_port(sa));
}

} // namespace torrent::net
