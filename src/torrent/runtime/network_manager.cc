#include "config.h"

#include "torrent/runtime/network_manager.h"

#include <cassert>

#include "net/listen.h"
#include "net/utp_manager.h"
#include "torrent/exceptions.h"
#include "torrent/runtime/client_config.h"
#include "torrent/runtime/network_config.h"
#include "torrent/runtime/runtime.h"
#include "torrent/system/thread.h"
#include "torrent/tracker/dht_controller.h"
#include "torrent/utils/log.h"

// TODO: Add runtime category and add it to important/complete log outputs.

#define LT_LOG_ERROR(log_fmt, ...)                                     \
  lt_log_print(LOG_ERRORS, "runtime::network_manager : " log_fmt, __VA_ARGS__);

namespace torrent::runtime {

// The DHT and uTP share one UDP socket on the listen port. As long as the DHT holds its descriptor the port is taken,
// and once the uTP manager closed the socket nobody reads the DHT's packets.
class NetworkManager::PausedDht {
public:
  PausedDht(NetworkManager* manager);
  ~PausedDht();

  PausedDht(const PausedDht&) = delete;
  PausedDht& operator=(const PausedDht&) = delete;

private:
  tracker::DhtController* m_stopped_dht{};
};

NetworkManager::PausedDht::PausedDht(NetworkManager* manager) {
  auto* dht_controller = manager->dht_controller();

  if (!manager->utp_manager()->is_open() && network_config()->utp_mode() == UTP_MODE_OFF)
    return;

  if (!dht_controller->is_active() || dht_controller->port() != manager->listen_port())
    return;

  dht_controller->stop();
  m_stopped_dht = dht_controller;
}

NetworkManager::PausedDht::~PausedDht() {
  if (m_stopped_dht == nullptr)
    return;

  try {
    m_stopped_dht->start();
  } catch (const base_error& e) {
    LT_LOG_ERROR("Could not start the DHT server again: %s", e.what());
  }
}

NetworkManager::NetworkManager()
  : m_listen_inet(new Listen),
    m_listen_inet6(new Listen),
    m_dht_controller(new tracker::DhtController),
    m_utp_manager(new net::UtpManager) {
}

NetworkManager::~NetworkManager() = default;

bool
NetworkManager::is_listening() const {
  auto guard = lock_guard();
  return is_listening_unsafe();
}

bool
NetworkManager::is_dht_valid() const {
  // auto guard = lock_guard();
  return m_dht_controller->is_valid();
}

bool
NetworkManager::is_dht_active() const {
  // auto guard = lock_guard();
  return m_dht_controller->is_active();
}

bool
NetworkManager::is_dht_active_and_receiving_requests() const {
  // auto guard = lock_guard();
  return m_dht_controller->is_active() && m_dht_controller->is_receiving_requests();
}

// Cleanup should get called twice; when shutdown is initiated and on libtorrent cleanup.
void
NetworkManager::cleanup() {
  auto guard = lock_guard();

  m_dht_controller->stop();
  listen_close_unsafe();
  m_utp_manager->close();
}

std::vector<std::pair<const char*, uint64_t>>
NetworkManager::utp_statistics() const {
  const auto& stats      = m_utp_manager->stats();
  const auto& hole_punch = m_utp_manager->hole_punch_stats();

  return {
    { "streams",       m_utp_manager->stream_count() },
    { "accepted",      stats.accepted },
    { "connected",     stats.connected },
    { "refused",       stats.refused },
    { "refused_came_over_tcp", m_utp_manager->came_over_tcp_count() },
    { "refused_stayed_away",   m_utp_manager->absent_count() },
    { "refused_no_room",       stats.refused_no_room },
    { "recv_packets",  stats.recv_packets },
    { "recv_calls",    stats.recv_calls },
    { "recv_dropped",  stats.recv_dropped },
    { "sent_packets",  stats.sent_packets },
    { "sent_messages", stats.sent_messages },
    { "sent_calls",    stats.sent_calls },
    { "sent_dropped",  stats.sent_dropped },
    { "hole_punch_asked",      hole_punch.asked },
    { "hole_punch_refused",    hole_punch.refused },
    { "hole_punch_relayed",    hole_punch.relayed },
    { "hole_punch_dialled",    hole_punch.dialled },
    { "hole_punch_connected",  hole_punch.connected },
  };
}

void
NetworkManager::utp_open_unsafe() {
  auto mode = network_config()->utp_mode();

  if (m_listen_port == 0 || mode == UTP_MODE_OFF || network_config()->is_block_udp()) {
    m_utp_manager->close_sockets();
    return;
  }

  NetworkConfig::listen_addresses listen_addresses;

  {
    auto nw_config    = network_config();
    auto config_guard = nw_config->lock_guard();
    listen_addresses  = nw_config->listen_addresses_unsafe();
  }

  auto [inet_address, inet_device_name, inet6_address, inet6_device_name, block_ipv4in6] = listen_addresses;

  net::UtpManager::open_options options{
    .inet_address      = inet_address.get(),
    .inet_device_name  = inet_device_name,
    .inet6_address     = inet6_address.get(),
    .inet6_device_name = inet6_device_name,
    .block_ipv4in6     = block_ipv4in6,
    .port              = m_listen_port,
    .mode              = mode,
  };

  m_utp_manager->open(options);
}

// TODO: Log here
// TODO: Verify various combinations of addresses/block_ipv4in6 match tcp46/udp46 sockets
// TODO: Fix DHT

bool
NetworkManager::listen_open(uint16_t begin, uint16_t end) {
  PausedDht paused_dht(this);

  auto guard = lock_guard();
  return listen_open_unsafe(begin, end);
}

void
NetworkManager::listen_close() {
  PausedDht paused_dht(this);

  auto guard = lock_guard();
  listen_close_unsafe();
  m_utp_manager->close();
}

void
NetworkManager::listen_restart() {
  PausedDht paused_dht(this);

  auto guard = lock_guard();
  listen_restart_unsafe();

  // The streams wait for new sockets during a restart only.
  if (!m_utp_manager->is_open())
    m_utp_manager->close();
}

uint16_t
NetworkManager::listen_port() const {
  auto guard = lock_guard();
  return m_listen_port;
}

uint16_t
NetworkManager::listen_port_or_throw() const {
  auto guard = lock_guard();

  if (m_listen_port == 0)
    throw input_error("Tried to get listen port but it is not set.");

  return m_listen_port;
}

void
NetworkManager::set_listen_port(uint16_t port) {
  assert(std::this_thread::get_id() == main_thread::thread_id());

  PausedDht paused_dht(this);

  {
    auto guard = lock_guard();

    if (port == 0)
      throw input_error("Invalid listen port number, zero is not allowed.");

    if (port == m_listen_port)
      return;

    if (is_network_initialized() && !network_config()->is_block_incoming()) {
      try {
        if (!listen_open_unsafe(port, port))
          throw input_error("Could not open listening port : " + std::to_string(port));
      } catch (const resource_error& e) {
        throw input_error(e.what());
      }
    } else {
      listen_close_unsafe();
    }

    m_listen_port = port;

    client_config()->set_listen_port_range(port, port);
  }

  if (runtime::network_config()->override_dht_port() == 0)
    dht_restart();
}

void
NetworkManager::dht_restart() {
  assert(std::this_thread::get_id() == main_thread::thread_id());

  if (!runtime::network_manager()->dht_controller()->is_active())
    return;

  try {
    runtime::network_manager()->dht_controller()->stop();
    runtime::network_manager()->dht_controller()->start();

  } catch (const base_error& e) {
    LT_LOG_ERROR("Could not restart DHT server: %" PRIu16 " : %s", dht_port(), e.what());
    return;
  }
}

uint16_t
NetworkManager::dht_port() {
  // auto guard = lock_guard();
  return m_dht_controller->port();
}

void
NetworkManager::set_dht_port(uint16_t port) {
  if (port == runtime::network_config()->override_dht_port())
    return;

  runtime::network_config()->set_override_dht_port(port);

  if (port != 0)
    dht_restart();
}

// TODO: Make bootstrap nodes explicit, and when we add them also try adding as node if we're
// already running.

// TODO: Consider adding dht bootstrap nodes to network config.

void
NetworkManager::dht_add_bootstrap_node(std::string host, int port){
  // auto guard = lock_guard();
  m_dht_controller->add_bootstrap_node(std::move(host), port);
}

void
NetworkManager::dht_add_peer_node(const sockaddr* sa, int port) {
  // A family whose table is populated skips it, the other family may still need nodes (BEP 32).
  m_dht_controller->add_peer_node(sa, port);
}

bool
NetworkManager::is_listening_unsafe() const {
  return m_listen_inet->is_open() || m_listen_inet6->is_open();
}

bool
NetworkManager::listen_open_unsafe(uint16_t first, uint16_t last) {
  assert(std::this_thread::get_id() == main_thread::thread_id());

  Listen::open_options options = {
    .first_port = first,
    .last_port  = last,
  };

  NetworkConfig::listen_addresses listen_addresses;

  {
    auto nw_config    = runtime::network_config();
    auto config_guard = nw_config->lock_guard();

    options.backlog  = nw_config->listen_backlog_unsafe();
    listen_addresses = nw_config->listen_addresses_unsafe();

    if (first != last && nw_config->override_dht_port_unsafe() == 0)
      options.check_dht = true;
  }

  auto [inet_address, inet_device_name, inet6_address, inet6_device_name, block_ipv4in6] = listen_addresses;

  options.block_ipv4in6 = block_ipv4in6;

  if (inet_address == nullptr && inet6_address == nullptr)
    throw input_error("Neither IPv4 nor IPv6 listen address are suitable for opening listen sockets, check block_ipv4 and block_ipv6 settings.");

  if (inet_address != nullptr && inet6_address != nullptr) {
    if (!Listen::open_both({m_listen_inet.get(), inet_address.get(), inet_device_name},
                           {m_listen_inet6.get(), inet6_address.get(), inet6_device_name},
                           options))
      return false;

    m_listen_port = m_listen_inet->port();
    utp_open_unsafe();
    return true;
  }

  if (inet_address != nullptr) {
    if (!Listen::open_single({m_listen_inet.get(), inet_address.get(), inet_device_name}, options))
      return false;

    m_listen_port = m_listen_inet->port();
    utp_open_unsafe();
    return true;
  }

  if (inet6_address != nullptr) {
    if (!Listen::open_single({m_listen_inet6.get(), inet6_address.get(), inet6_device_name}, options))
      return false;

    m_listen_port = m_listen_inet6->port();
    utp_open_unsafe();
    return true;
  }

  throw internal_error("NetworkManager::open_listen(): reached unreachable code.");
}

void
NetworkManager::listen_close_unsafe() {
  assert(std::this_thread::get_id() == main_thread::thread_id());

  m_listen_inet->close();
  m_listen_inet6->close();
  m_utp_manager->close_sockets();
}

void
NetworkManager::listen_restart_unsafe() {
  assert(std::this_thread::get_id() == main_thread::thread_id());

  // The UDP sockets that are still right stay open, see UtpManager::open().
  m_listen_inet->close();
  m_listen_inet6->close();

  // TODO: If listen port was always 0, we need to properly open it using port range/randomizing.
  if (m_listen_port == 0 || !is_network_initialized() || network_config()->is_block_incoming()) {
    m_utp_manager->close_sockets();
    return;
  }

  try {
    if (listen_open_unsafe(m_listen_port, m_listen_port))
      return;

  } catch (const base_error& e) {
    LT_LOG_ERROR("Could not restart listen socket: %" PRIu16 " : %s", m_listen_port, e.what());
  }

  m_utp_manager->close_sockets();
}

} // namespace torrent::runtime
