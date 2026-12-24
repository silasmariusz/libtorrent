#include "config.h"

#include "torrent/runtime/network_manager.h"

#include <cassert>
#include <cinttypes>
#include <cstring>

#include "net/listen.h"
#include "net/socket_datagram.h"
#include "torrent/net/fd.h"
#include "torrent/net/socket_address.h"
#include "torrent/runtime/socket_manager.h"
#include "torrent/system/poll.h"
#include "torrent/system/types.h"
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

#define LT_LOG_REFUSE(log_fmt, ...)                                    \
  lt_log_print(LOG_CONNECTION_LISTEN, "utp_refuse: " log_fmt, __VA_ARGS__);

namespace torrent::runtime {

namespace {

// libtorrent speaks BitTorrent over TCP only. libtorrent-rasterbar and Transmission dial a peer they know nothing
// about with uTP (BEP 29) first, and neither reads the ICMP port unreachable that an empty UDP port sends back:
// rasterbar goes on to TCP after its 3 s uTP connect timeout, Transmission after about 21 s of SYN retries, with
// what is left of its 30 s handshake timer for TCP. A uTP stack that answers a SYN with ST_RESET ends that wait in
// one round trip, and both go on to TCP at once. This socket is that answer and nothing more: it never accepts a
// uTP connection. docs/research/seed-protocols.md (Rtorrent 16).
class UtpRefuse : public SocketDatagram {
public:
  static constexpr unsigned int max_read_datagrams = 64;
  static constexpr uint32_t     max_resets_per_second = 256;
  static constexpr size_t       header_size = 20;
  static constexpr uint8_t      st_syn_v1 = (4 << 4) | 1;
  static constexpr uint8_t      st_reset_v1 = (3 << 4) | 1;

  ~UtpRefuse() override { close(); }

  const char*         type_name() const override { return "utp_refuse"; }

  bool                open(const sockaddr* bind_address, const std::string& device_name, uint16_t port, bool v6only);
  void                close();

  uint32_t            count() const { return m_count; }

  void                event_read() override;
  void                event_write() override {}
  void                event_error() override {}

  // The reply to one datagram: false when it is not a uTP version 1 SYN.
  static bool         make_reset(const uint8_t* packet, size_t length, uint8_t* reply, uint32_t now_us);

private:
  uint32_t            m_count{};
  int64_t             m_second{};
  uint32_t            m_second_count{};
};

bool
UtpRefuse::make_reset(const uint8_t* packet, size_t length, uint8_t* reply, uint32_t now_us) {
  if (length < header_size || packet[0] != st_syn_v1)
    return false;

  std::memset(reply, 0, header_size);
  reply[0] = st_reset_v1;
  // connection_id: the SYN carries the id the dialler receives on, which is the one every answer must carry.
  reply[2] = packet[2];
  reply[3] = packet[3];
  reply[4] = static_cast<uint8_t>(now_us >> 24);
  reply[5] = static_cast<uint8_t>(now_us >> 16);
  reply[6] = static_cast<uint8_t>(now_us >> 8);
  reply[7] = static_cast<uint8_t>(now_us);
  // ack_nr: the SYN's seq_nr
  reply[18] = packet[16];
  reply[19] = packet[17];
  return true;
}

bool
UtpRefuse::open(const sockaddr* bind_address, const std::string& device_name, uint16_t port, bool v6only) {
  fd_flags open_flags = fd_flag_datagram | fd_flag_nonblock;

  if (bind_address->sa_family == AF_INET)
    open_flags |= fd_flag_v4only;
  else if (v6only)
    open_flags |= fd_flag_v6only;

  int fd = fd_open(open_flags);

  if (fd == -1) {
    LT_LOG_REFUSE("could not open datagram socket : %s", system::errno_enum_str(errno).c_str());
    return false;
  }

  auto address = sa_copy(bind_address);
  sa_set_port(address.get(), port);

  if ((!device_name.empty() && !fd_bind_to_device(fd, device_name.c_str(), bind_address->sa_family)) ||
      !fd_bind(fd, address.get())) {
    LT_LOG_REFUSE("could not bind : %s : %s", sa_pretty_str(address.get()).c_str(), system::errno_enum_str(errno).c_str());
    fd_close(fd);
    return false;
  }

  set_file_descriptor(fd);

  runtime::socket_manager()->register_event_or_throw(this, runtime::category_internal, [this]() {
      this_thread::poll()->open(this);
      this_thread::poll()->insert_read(this);
    });

  LT_LOG_REFUSE("opened : %s", sa_pretty_str(address.get()).c_str());
  return true;
}

void
UtpRefuse::close() {
  if (!is_open())
    return;

  runtime::socket_manager()->close_event_or_throw(this, [this]() {
      this_thread::poll()->remove_and_close(this);
      fd_close_and_clear(file_descriptor_ref());
    });

  LT_LOG_REFUSE("closed : refused:%" PRIu32, m_count);
}

void
UtpRefuse::event_read() {
  for (unsigned int count = 0; count < max_read_datagrams; ++count) {
    uint8_t     buffer[64];
    uint8_t     reply[header_size];
    sockaddr_in6 from_raw{};
    auto*       from = reinterpret_cast<sockaddr*>(&from_raw);

    int read = read_datagram_sa(buffer, sizeof(buffer), from, sizeof(from_raw));

    if (read < 0)
      break;

    auto now = this_thread::cached_time();
    auto now_us = static_cast<uint32_t>(now.count());

    if (!make_reset(buffer, static_cast<size_t>(read), reply, now_us))
      continue;

    // No amplification (20 bytes for at least 20), and a cap on how many a second, for a flood of forged SYNs.
    auto second = std::chrono::duration_cast<std::chrono::seconds>(now).count();

    if (second != m_second) {
      m_second = second;
      m_second_count = 0;
    }

    if (++m_second_count > max_resets_per_second)
      continue;

    if (write_datagram_sa(reply, header_size, from) == static_cast<int>(header_size))
      m_count++;
  }
}

std::unique_ptr<UtpRefuse> utp_refuse_inet;
std::unique_ptr<UtpRefuse> utp_refuse_inet6;

} // namespace

NetworkManager::NetworkManager()
  : m_listen_inet(new Listen),
    m_listen_inet6(new Listen),
    m_dht_controller(new tracker::DhtController) {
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
}

void
NetworkManager::utp_refuse_close() {
  if (utp_refuse_inet)
    utp_refuse_inet->close();
  if (utp_refuse_inet6)
    utp_refuse_inet6->close();
}

uint32_t
NetworkManager::utp_refuse_count() const {
  return (utp_refuse_inet ? utp_refuse_inet->count() : 0) + (utp_refuse_inet6 ? utp_refuse_inet6->count() : 0);
}

// Only when the DHT is on a port of its own: a DHT without an override port takes the listen port, and its socket
// must find the port free.
void
NetworkManager::utp_refuse_open_unsafe() {
  utp_refuse_close();

  if (m_listen_port == 0)
    return;

  auto dht_port = network_config()->override_dht_port();

  if (dht_port == 0 || dht_port == m_listen_port) {
    LT_LOG_REFUSE("not opened : the dht may use the listen port : listen:%" PRIu16 " dht:%" PRIu16, m_listen_port, dht_port);
    return;
  }

  NetworkConfig::listen_addresses listen_addresses;

  {
    auto nw_config    = network_config();
    auto config_guard = nw_config->lock_guard();
    listen_addresses  = nw_config->listen_addresses_unsafe();
  }

  auto [inet_address, inet_device_name, inet6_address, inet6_device_name, block_ipv4in6] = listen_addresses;

  if (!utp_refuse_inet)
    utp_refuse_inet = std::make_unique<UtpRefuse>();
  if (!utp_refuse_inet6)
    utp_refuse_inet6 = std::make_unique<UtpRefuse>();

  if (inet_address != nullptr)
    utp_refuse_inet->open(inet_address.get(), inet_device_name, m_listen_port, false);

  if (inet6_address != nullptr)
    utp_refuse_inet6->open(inet6_address.get(), inet6_device_name, m_listen_port, inet_address != nullptr || block_ipv4in6);
}

// TODO: Log here
// TODO: Verify various combinations of addresses/block_ipv4in6 match tcp46/udp46 sockets
// TODO: Fix DHT

bool
NetworkManager::listen_open(uint16_t begin, uint16_t end) {
  auto guard = lock_guard();
  return listen_open_unsafe(begin, end);
}

void
NetworkManager::listen_close() {
  auto guard = lock_guard();
  listen_close_unsafe();
}

void
NetworkManager::listen_restart() {
  auto guard = lock_guard();
  listen_restart_unsafe();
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
    utp_refuse_open_unsafe();
    return true;
  }

  if (inet_address != nullptr) {
    if (!Listen::open_single({m_listen_inet.get(), inet_address.get(), inet_device_name}, options))
      return false;

    m_listen_port = m_listen_inet->port();
    utp_refuse_open_unsafe();
    return true;
  }

  if (inet6_address != nullptr) {
    if (!Listen::open_single({m_listen_inet6.get(), inet6_address.get(), inet6_device_name}, options))
      return false;

    m_listen_port = m_listen_inet6->port();
    utp_refuse_open_unsafe();
    return true;
  }

  throw internal_error("NetworkManager::open_listen(): reached unreachable code.");
}

void
NetworkManager::listen_close_unsafe() {
  assert(std::this_thread::get_id() == main_thread::thread_id());

  m_listen_inet->close();
  m_listen_inet6->close();
  utp_refuse_close();
}

void
NetworkManager::listen_restart_unsafe() {
  assert(std::this_thread::get_id() == main_thread::thread_id());

  listen_close_unsafe();

  // TODO: If listen port was always 0, we need to properly open it using port range/randomizing.
  if (m_listen_port == 0)
    return;

  if (!is_network_initialized() || network_config()->is_block_incoming())
    return;

  try {
    listen_open_unsafe(m_listen_port, m_listen_port);

  } catch (const base_error& e) {
    LT_LOG_ERROR("Could not restart listen socket: %" PRIu16 " : %s", m_listen_port, e.what());
    return;
  }
}

} // namespace torrent::runtime
