#include "config.h"

#include "net/utp_manager.h"

#include <cerrno>

#ifdef USE_UTP

#include <algorithm>
#include <array>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <fcntl.h>
#include <net/if.h>
#include <netinet/in.h>
#include <netinet/udp.h>
#include <random>
#include <sys/socket.h>
#include <sys/uio.h>
#include <utility>
#include <vector>

#ifdef __linux__
#include <linux/errqueue.h>
#endif

#ifndef POSIX
#define POSIX 1
#endif

#include "net/utp/utp_internal.h"

#include "net/socket_datagram.h"
#include "net/utp_accept_policy.h"
#include "net/utp_buffers.h"
#include "net/virtual_socket.h"
#include "protocol/handshake.h"
#include "torrent/exceptions.h"
#include "torrent/net/fd.h"
#include "torrent/net/socket_address.h"
#include "torrent/runtime/network_config.h"
#include "torrent/runtime/socket_manager.h"
#include "torrent/system/poll.h"
#include "torrent/system/scheduler.h"
#include "torrent/system/thread.h"
#include "torrent/system/types.h"
#include "torrent/utils/log.h"

#ifdef __linux__
#ifndef UDP_SEGMENT
#define UDP_SEGMENT 103
#endif
#ifndef UDP_GRO
#define UDP_GRO 104
#endif
#endif

#define LT_LOG(log_fmt, ...)                                            \
  lt_log_print(LOG_CONNECTION_LISTEN, "utp: " log_fmt, __VA_ARGS__);

namespace torrent::net {

namespace {

constexpr auto     timer_interval          = 50ms;
constexpr auto     timer_overdue           = 200ms;
constexpr auto     device_queue_wait       = 1ms;
constexpr int      udp_send_buffer_size    = 4 << 20;
constexpr int      udp_receive_buffer_size = 16 << 20;

// What one stream may have on its way: its speed is at most this much per round trip, 60 MiB/s at 200 ms. The receive
// buffer of the socket may be smaller, as it holds only what arrives between two reads.
constexpr int      stream_window           = 12 << 20;

// The queue that all uTP connections together may build on the way out in safe mode, in microseconds. A quarter of what
// LEDBAT allows each of them: a call or a game beside it does not notice, and a home line stays full.
constexpr int      safe_queue_delay        = 25'000;

// How long packets go out one by one after the way to a peer turned out to lead over a device that cannot cut up a
// message, such as a tunnel. Peers behind another device wait no longer than this to get their segments back.
constexpr auto     segmented_retry_interval = 30s;

// Microseconds the wall clock may drift from the steady one between two reads of a socket.
constexpr int64_t  max_clock_drift         = 1000;

// Accepted streams whose peers have not sent any data yet. libutp gives up on them after the same time, but not on one
// whose peer has sent a packet without data.
constexpr size_t   max_unclaimed_streams   = 512;
constexpr auto     unclaimed_time_limit    = 30s;

constexpr size_t   utp_header_size      = 20;
constexpr size_t   utp_id_offset        = 2;
constexpr size_t   utp_timestamp_offset = 4;
constexpr size_t   utp_seq_nr_offset    = 16;
constexpr size_t   utp_ack_nr_offset    = 18;

constexpr uint8_t  utp_version          = 1;
constexpr uint8_t  utp_type_max         = 4;
constexpr uint8_t  utp_type_reset       = 3;
constexpr uint8_t  utp_type_syn         = 4;

constexpr uint8_t  icmp_dest_unreachable     = 3;
constexpr uint8_t  icmp_net_unreachable      = 0;
constexpr uint8_t  icmp_host_unreachable     = 1;
constexpr uint8_t  icmp_fragmentation_needed = 4;

using utp_header_type = std::array<uint8_t, utp_header_size>;

uint64_t
to_microseconds(const timespec& time) {
  return time.tv_sec * uint64_t{1000000} + time.tv_nsec / 1000;
}

uint64_t
clock_microseconds(clockid_t id) {
  timespec time{};
  ::clock_gettime(id, &time);

  return to_microseconds(time);
}

// One reading of the clock for a whole batch.
class HeldClock {
public:
  HeldClock(utp_context* context, uint64_t now) : m_context(context) { utp_context_set_time(context, now / 1000, now); }
  ~HeldClock() { utp_context_clear_time(m_context); }

private:
  HeldClock(const HeldClock&) = delete;
  HeldClock& operator=(const HeldClock&) = delete;

  utp_context* m_context;
};

bool
is_utp_packet(const uint8_t* data, size_t length) {
  return length >= utp_header_size && (data[0] & 0x0f) == utp_version && (data[0] >> 4) <= utp_type_max;
}

// The answer that ends a connection attempt at once. The peer looks for the id it receives on, which is the one in its
// request.
utp_header_type
make_refusal(const uint8_t* request) {
  utp_header_type reset{};

  reset[0] = utp_type_reset << 4 | utp_version;

  std::memcpy(&reset[utp_id_offset], request + utp_id_offset, sizeof(uint16_t));
  std::memcpy(&reset[utp_ack_nr_offset], request + utp_seq_nr_offset, sizeof(uint16_t));

  return reset;
}

} // namespace

class UtpStream;

// The part of a packet that is still in the send queue of its stream.
struct UtpPayload {
  UtpStream*          stream{};
  uint64_t            offset{};
  size_t              length{};
};

class UtpSocket : public SocketDatagram {
public:
  static constexpr unsigned int read_messages     = 16;
  static constexpr unsigned int read_rounds       = 4;
  static constexpr size_t       read_buffer_size  = 1 << 16;

  static constexpr size_t       send_buffer_size  = 2 << 20;
  static constexpr size_t       send_flush_size   = 1 << 20;
  static constexpr unsigned int segments_max      = 64;
  static constexpr size_t       segments_max_size = 65000;
  static constexpr unsigned int parts_max         = 1024;       // UIO_MAXIOV

  UtpSocket(UtpManager::Internal* manager);
  ~UtpSocket() override { close(); }

  const char*         type_name() const override { return "utp"; }

  bool                open(const sockaddr* bind_address, const std::string& device_name, uint16_t port, bool v6only);
  void                close();

  bool                is_inet6() const      { return m_address->sa_family == AF_INET6; }
  bool                is_dual_stack() const { return m_dual_stack; }
  bool                is_bound_to(const sockaddr* sa, const std::string& device_name) const;
  bool                is_open_as(const sockaddr* bind_address, const std::string& device_name, uint16_t port, bool v6only) const;
  void                update_priority();
  int                 receive_buffer_size() const;
  const sockaddr*     address() const       { return m_address.get(); }

  // Queues a packet for the next flush(). Its payload, if it has one, stays with the stream.
  void                push(const uint8_t* data, size_t length, const sockaddr* sa, bool dont_fragment, const UtpPayload& payload = {});
  void                flush();

  // Tells libutp about the packets that the kernel did not take. Returns true if there were any.
  bool                report_errors();

  // After this no packet in the queue refers to the bytes of the stream.
  void                forget(UtpStream* stream);

  // The streams may let go of what their peers have acknowledged, unless packets wait in the queue.
  void                release_streams();

  void                rejoin_poll();

  // Reads everything that has arrived up to now.
  void                read_arrived();

  void                event_read() override;
  void                event_write() override;
  void                event_error() override;

private:
  // The first bytes are in m_send_buffer and the payload in m_payload_parts.
  struct Packet {
    uint32_t          buffer_offset;
    uint16_t          buffer_length;
    uint16_t          length;
    uint32_t          first_part;
    uint32_t          part_count;
    UtpStream*        stream;
    bool              dont_fragment;
    bool              is_stamped;
    uint32_t          hash;
    int32_t           next_packet;
    sockaddr_in6      address;
  };

  struct Message {
    int32_t           first_packet;
    int32_t           last_packet;
    uint32_t          packet_count;
    uint32_t          size;
    uint32_t          part_count;
    uint16_t          segment_size;
    bool              is_complete;
  };

  struct UnsentPacket {
    utp_header_type   header;
    sockaddr_in6      address;
    int               error;
  };

  // Returns true if the socket may hold more packets.
  bool                read_batch();
  void                read_errors();
  void                stamp_packets();
  void                build_messages();
  void                send_single(const Packet& packet);
  void                send_failed(const Packet& packet, int error);
  void                report_error(const UnsentPacket& packet);
  void                add_parts(const Packet& packet, std::vector<iovec>& parts) const;
  void                clear_queue();
  void                compact_queue();
  void                keep_unsent_messages(size_t first_message);
  void                send_again();

  socklen_t           address_length() const { return is_inet6() ? sizeof(sockaddr_in6) : sizeof(sockaddr_in); }

  UtpManager::Internal*      m_manager;
  c_sa_unique_ptr            m_address;
  std::string                m_device_name;
  unsigned int               m_device_index{};
  int                        m_priority{};
  bool                       m_dual_stack{};
  bool                       m_can_send_segmented{};
  uint64_t                   m_segmented_after{};
  bool                       m_blocked{};
  bool                       m_must_rejoin_poll{};
  system::SchedulerEntry     m_task_send_again;
  int64_t                    m_clock_offset{};
  uint64_t                   m_last_arrival{};

  std::unique_ptr<uint8_t[]> m_send_buffer;
  size_t                     m_send_buffer_used{};
  size_t                     m_queued_bytes{};
  std::vector<Packet>        m_packets;
  std::vector<iovec>         m_payload_parts;
  std::vector<UtpStream*>    m_streams;             // Those with a payload in m_packets.
  std::vector<UnsentPacket>  m_unsent_packets;
  std::vector<Message>       m_messages;
  std::vector<iovec>         m_iovecs;
#ifdef __linux__
  std::vector<mmsghdr>       m_headers;
#else
  std::vector<msghdr>        m_headers;
#endif
  std::vector<std::array<char, CMSG_SPACE(sizeof(uint16_t))>> m_controls;
};

struct UtpManager::Internal : std::enable_shared_from_this<UtpManager::Internal> {
  Internal(UtpManager* m) : manager(m) {}

  void                create_context();
  void                destroy_context();

  UtpSocket*          socket_for(int family) const;

  void                process_packet(const uint8_t* data, size_t length, const sockaddr* sa, uint64_t received);
  void                process_foreign_packet(const uint8_t* data, size_t length, const sockaddr* sa);
  void                hand_over_streams();
  void                close_silent_streams();
  void                before_wait();

  void                set_mode(utp_mode new_mode);

  void                start_timer();
  void                receive_timer();

  // Decides about a connection request that belongs to no stream.
  UtpAcceptPolicy::answer answer_request(const sockaddr* sa);
  void                    refuse(const sockaddr* sa, const uint8_t* request);
  void                    schedule_absent_timer();
  void                    receive_absent_timer();

  static UtpStream*   stream_of(utp_callback_arguments* args)   { return static_cast<UtpStream*>(utp_get_userdata(args->socket)); }
  static Internal*    internal_of(utp_callback_arguments* args) { return static_cast<Internal*>(utp_context_get_userdata(args->context)); }

  static uint64       on_firewall(utp_callback_arguments*);
  static uint64       on_accept(utp_callback_arguments*);
  static uint64       on_error(utp_callback_arguments*);
  static uint64       on_read(utp_callback_arguments*);
  static uint64       on_state_change(utp_callback_arguments*);
  static uint64       get_read_buffer_size(utp_callback_arguments*);
  static uint64       get_random(utp_callback_arguments*);
  static uint64       get_microseconds(utp_callback_arguments*) { return clock_microseconds(CLOCK_MONOTONIC); }
  static uint64       get_milliseconds(utp_callback_arguments*) { return clock_microseconds(CLOCK_MONOTONIC) / 1000; }
  static uint64       on_sendto(utp_callback_arguments*);

  UtpManager*                manager;
  statistics                 stats;
  utp_context*               context{};
  utp_mode                   mode{UTP_MODE_FULL};

  std::unique_ptr<UtpSocket> socket_inet;
  std::unique_ptr<UtpSocket> socket_inet6;

  // For the packets of the protocol that shares the sockets: see share_socket().
  slot_foreign_type          slot_foreign_inet;
  slot_foreign_type          slot_foreign_inet6;

  std::unique_ptr<uint8_t[]> read_buffer;

  UtpBlockPool               blocks;
  std::vector<UtpStream*>    streams;
  std::vector<UtpStream*>    streams_to_hand_over;

  // Incoming streams whose peer has sent no data yet, the oldest first.
  std::vector<UtpStream*>    unclaimed_streams;

  UtpAcceptPolicy            accept_policy;
  UtpAcceptPolicy::answer    last_answer{UtpAcceptPolicy::answer::accept};

  system::SchedulerEntry     task_timer;
  uint64_t                   timer_started{};

  system::SchedulerEntry     task_absent;
};

class UtpStream final : public VirtualSocket {
public:
  UtpStream(UtpManager::Internal* manager, utp_socket* socket, const sockaddr* peer, bool incoming);
  ~UtpStream() override;

  ssize_t             recv(void* buffer, size_t length) override;
  ssize_t             send(const void* buffer, size_t length, const std::shared_ptr<const void>& owner) override;
  void                close() override;
  int                 socket_error() override { return m_error; }

  const sockaddr*     peer_address() const override { return m_peer.get(); }
  const sockaddr*     socket_address() const override;

  size_t              received_size() const { return m_receive_queue.size(); }
  bool                is_ended() const      { return m_socket == nullptr || m_eof || m_error != 0; }
  void                set_claimed();
  void                apply_mode();

  // From libutp. None of them calls back into libutp or the owner of the stream.
  void                receive_connected() { set_ready(flag_write); }
  void                receive_data(const uint8_t* data, size_t length);
  void                receive_eof();
  void                receive_error(int error);
  void                receive_destroying();

  void                log_statistics() const;

private:
  friend class UtpSocket;
  friend struct UtpManager::Internal;

  // Leaves the connection to libutp, which sends what is still to be sent.
  void                close_socket();
  void                leave_unacknowledged();
  void                release_acknowledged();

  // The last streams may be closed after the manager is gone.
  std::shared_ptr<UtpManager::Internal> m_manager;
  utp_socket*           m_socket;
  c_sa_unique_ptr       m_peer;

  UtpReceiveQueue       m_receive_queue;
  UtpSendQueue          m_send_queue;
  UtpSocket*            m_sending_socket{}; // The socket with packets that refer to m_send_queue.

  size_t                m_index;
  int                   m_error{};
  bool                  m_eof{};
  // Incoming, and the peer has not proven its address with data of its own yet.
  bool                  m_unclaimed;
  std::chrono::microseconds m_arrived{this_thread::cached_time()};
};

//
// UtpStream:
//

UtpStream::UtpStream(UtpManager::Internal* manager, utp_socket* socket, const sockaddr* peer, bool incoming)
  : m_manager(manager->shared_from_this()),
    m_socket(socket),
    m_peer(sa_copy(peer)),
    m_receive_queue(&manager->blocks),
    m_send_queue(&manager->blocks),
    m_index(manager->streams.size()),
    m_unclaimed(incoming) {

  utp_setsockopt(socket, UTP_WRITE_REF, 1);
  apply_mode();

  manager->streams.push_back(this);

  if (m_unclaimed)
    manager->unclaimed_streams.push_back(this);
}

UtpStream::~UtpStream() {
  if (m_unclaimed)
    set_claimed();

  if (m_sending_socket != nullptr)
    m_sending_socket->forget(this);

  m_manager->streams[m_index] = m_manager->streams.back();
  m_manager->streams[m_index]->m_index = m_index;
  m_manager->streams.pop_back();
}

// A local peer is not behind the line that the other connections share, so it keeps to the short queue by itself.
void
UtpStream::apply_mode() {
  if (m_socket == nullptr || !UtpAcceptPolicy::is_local_peer(m_peer.get()))
    return;

  bool is_safe = m_manager->mode == UTP_MODE_SAFE;

  utp_setsockopt(m_socket, UTP_SHARED_WINDOW, 0);
  utp_setsockopt(m_socket, UTP_TARGET_DELAY, is_safe ? safe_queue_delay : utp_context_get_option(m_manager->context, UTP_TARGET_DELAY));
}

void
UtpStream::set_claimed() {
  auto& unclaimed_streams = m_manager->unclaimed_streams;

  m_unclaimed = false;
  unclaimed_streams.erase(std::find(unclaimed_streams.begin(), unclaimed_streams.end(), this));
}

const sockaddr*
UtpStream::socket_address() const {
  static const sockaddr_in any{ .sin_family = AF_INET };

  auto* socket = m_manager->socket_for(m_peer->sa_family);

  return socket != nullptr ? socket->address() : reinterpret_cast<const sockaddr*>(&any);
}

ssize_t
UtpStream::recv(void* buffer, size_t length) {
  if (m_receive_queue.empty()) {
    if (m_error != 0) {
      errno = m_error;
      return -1;
    }

    if (m_eof)
      return 0;

    clear_ready(flag_read);
    errno = EAGAIN;
    return -1;
  }

  auto copied = m_receive_queue.read(buffer, length);

  // As recv() answers when it cannot write to a mapped file.
  if (copied == 0 && length != 0) {
    errno = EFAULT;
    return -1;
  }

  if (m_receive_queue.empty() && !m_eof && m_error == 0)
    clear_ready(flag_read);

  if (m_socket != nullptr)
    utp_read_drained(m_socket);

  return copied;
}

ssize_t
UtpStream::send(const void* buffer, size_t length, const std::shared_ptr<const void>& owner) {
  if (m_error != 0 || m_eof || m_socket == nullptr) {
    errno = m_error != 0 ? m_error : EPIPE;
    return -1;
  }

  HeldClock   clock(m_manager->context, clock_microseconds(CLOCK_MONOTONIC));
  const auto* data = static_cast<const uint8_t*>(buffer);
  size_t      sent = 0;

  while (sent != length) {
    // libutp asks for the bytes while it takes them, so they have to be in the queue before.
    auto offered = m_send_queue.append(data + sent, length - sent, owner);

    if (offered == 0) {
      if (sent != 0)
        break;

      errno = EFAULT;
      return -1;
    }

    auto taken = static_cast<size_t>(std::max<ssize_t>(utp_write_ref(m_socket, offered), 0));

    sent += taken;

    if (taken != offered) {
      m_send_queue.remove_last(offered - taken);
      clear_ready(flag_write);
      break;
    }
  }

  if (sent != 0)
    return sent;

  errno = EAGAIN;
  return -1;
}

void
UtpStream::close() {
  if (m_socket != nullptr)
    close_socket();

  delete this;
}

// libutp still sends what the peer has not acknowledged, but the owner of the bytes does not wait for that.
void
UtpStream::leave_unacknowledged() {
  std::vector<uint8_t> bytes;

  // Without them libutp has nothing to send again, and ends the connection after a while.
  if (!m_send_queue.copy(bytes))
    return;

  utp_iovec unacknowledged{ bytes.data(), bytes.size() };

  if (utp_write_ref_copy(m_socket, &unacknowledged, 1) == -1)
    throw internal_error("UtpStream::leave_unacknowledged() the send queue and libutp do not hold the same bytes.");
}

void
UtpStream::close_socket() {
  log_statistics();

  if (m_sending_socket != nullptr)
    m_sending_socket->forget(this);

  release_acknowledged();
  leave_unacknowledged();

  m_send_queue.clear();

  utp_set_userdata(m_socket, nullptr);
  utp_close(std::exchange(m_socket, nullptr));
}

void
UtpStream::release_acknowledged() {
  if (m_socket != nullptr && !m_send_queue.empty())
    m_send_queue.release_before(utp_write_ref_acked(m_socket));
}

void
UtpStream::receive_data(const uint8_t* data, size_t length) {
  m_receive_queue.append(data, length);
  set_ready(flag_read);
}

void
UtpStream::receive_eof() {
  m_eof = true;
  set_ready(flag_read | flag_write);
}

void
UtpStream::receive_error(int error) {
  if (m_error == 0)
    m_error = error;

  set_ready(flag_read | flag_write);
}

void
UtpStream::receive_destroying() {
  m_socket = nullptr;

  if (!m_eof)
    receive_error(ECONNABORTED);
}

void
UtpStream::log_statistics() const {
  const auto* statistics = utp_get_stats(m_socket);

  if (statistics == nullptr)
    return;

  LT_LOG("stream ended : %s : sent:%" PRIu64 " received:%" PRIu64 " resent:%u duplicates:%u packet_size:%u"
         " waited_for_window_ms:%u waited_for_peer_ms:%u idle_ms:%u loss_cuts:%u loss_cut_bytes:%" PRIu64 " delay_cut_bytes:%" PRIu64,
         sa_pretty_str(m_peer.get()).c_str(), static_cast<uint64_t>(statistics->nbytes_xmit), static_cast<uint64_t>(statistics->nbytes_recv),
         statistics->rexmit, statistics->nduprecv, statistics->mtu_guess,
         statistics->cwnd_limited_ms, statistics->rwnd_limited_ms, statistics->app_limited_ms,
         statistics->loss_cuts, static_cast<uint64_t>(statistics->loss_cut_bytes), static_cast<uint64_t>(statistics->delay_cut_bytes));
}

//
// UtpSocket:
//

UtpSocket::UtpSocket(UtpManager::Internal* manager) : m_manager(manager) {
  m_task_send_again.slot() = [this]() { send_again(); };
}

bool
UtpSocket::open(const sockaddr* bind_address, const std::string& device_name, uint16_t port, bool v6only) {
  fd_flags open_flags = fd_flag_datagram | fd_flag_nonblock;

  if (bind_address->sa_family == AF_INET)
    open_flags |= fd_flag_v4only;
  else if (v6only)
    open_flags |= fd_flag_v6only;

  int fd = fd_open(open_flags);

  if (fd == -1) {
    LT_LOG("could not open datagram socket : %s", system::errno_enum_str(errno).c_str());
    return false;
  }

  auto address = sa_copy(bind_address);
  sa_set_port(address.get(), port);

  if ((!device_name.empty() && !fd_bind_to_device(fd, device_name.c_str(), bind_address->sa_family)) ||
      !fd_bind(fd, address.get())) {
    LT_LOG("could not bind : %s : %s", sa_pretty_str(address.get()).c_str(), system::errno_enum_str(errno).c_str());
    fd_close(fd);
    return false;
  }

  // The kernel lowers these to its own maximum.
  fd_set_send_buffer_size(fd, udp_send_buffer_size);
  fd_set_receive_buffer_size(fd, udp_receive_buffer_size);

#ifdef __linux__
  int enable       = 1;
  int may_fragment = IP_PMTUDISC_DONT;
  int no_segments  = 0;

  // A kernel older than 4.18 would send the whole message as one packet.
  m_can_send_segmented = ::setsockopt(fd, IPPROTO_UDP, UDP_SEGMENT, &no_segments, sizeof(no_segments)) == 0;
  m_segmented_after    = 0;

  // Without GRO every segment is a message of its own.
  ::setsockopt(fd, IPPROTO_UDP, UDP_GRO, &enable, sizeof(enable));

  // When a packet reached this host, for the delay measurement: see read_batch().
  ::setsockopt(fd, SOL_SOCKET, SO_TIMESTAMPNS, &enable, sizeof(enable));

  ::setsockopt(fd, IPPROTO_IP, IP_RECVERR, &enable, sizeof(enable));
  ::setsockopt(fd, IPPROTO_IP, IP_MTU_DISCOVER, &may_fragment, sizeof(may_fragment));

  if (bind_address->sa_family == AF_INET6) {
    ::setsockopt(fd, IPPROTO_IPV6, IPV6_RECVERR, &enable, sizeof(enable));
    ::setsockopt(fd, IPPROTO_IPV6, IPV6_MTU_DISCOVER, &may_fragment, sizeof(may_fragment));
  }
#endif

  m_address      = std::move(address);
  m_device_name  = device_name;
  m_device_index = ::if_nametoindex(device_name.c_str());
  m_priority     = runtime::NetworkConfig::iptos_default;
  m_dual_stack   = bind_address->sa_family == AF_INET6 && !v6only;
  m_blocked      = false;
  m_send_buffer  = std::make_unique<uint8_t[]>(send_buffer_size);

  set_file_descriptor(fd);
  update_priority();

  runtime::socket_manager()->register_event_or_throw(this, runtime::category_internal, [this]() {
      this_thread::poll()->open(this);
      this_thread::poll()->insert_read(this);
    });

  LT_LOG("opened : %s : receive buffer:%i", sa_pretty_str(m_address.get()).c_str(), receive_buffer_size());
  return true;
}

void
UtpSocket::close() {
  if (!is_open())
    return;

  runtime::socket_manager()->close_event_or_throw(this, [this]() {
      this_thread::poll()->remove_and_close(this);
      fd_close_and_clear(file_descriptor_ref());
    });

  this_thread::scheduler()->erase(&m_task_send_again);

  clear_queue();
  release_streams();
  m_unsent_packets.clear();

  LT_LOG("closed : %s", sa_pretty_str(m_address.get()).c_str());
}

bool
UtpSocket::is_bound_to(const sockaddr* sa, const std::string& device_name) const {
  return is_open() && sa_equal(m_address.get(), sa) && m_device_name == device_name;
}

// A device that was removed and made again has another index, and the socket stays with the old one.
bool
UtpSocket::is_open_as(const sockaddr* bind_address, const std::string& device_name, uint16_t port, bool v6only) const {
  auto address = sa_copy(bind_address);
  sa_set_port(address.get(), port);

  return is_bound_to(address.get(), device_name) &&
         m_device_index == ::if_nametoindex(device_name.c_str()) &&
         m_dual_stack == (bind_address->sa_family == AF_INET6 && !v6only);
}

void
UtpSocket::update_priority() {
  auto priority = runtime::network_config()->priority();

  if (priority == m_priority)
    return;

  if (!fd_set_priority(file_descriptor(), m_address->sa_family, priority))
    LT_LOG("could not set the priority : %s", system::errno_enum_str(errno).c_str());

  m_priority = priority;
}

void
UtpSocket::push(const uint8_t* data, size_t length, const sockaddr* sa, bool dont_fragment, const UtpPayload& payload) {
  auto packet_length = length + payload.length;

  if (m_queued_bytes + packet_length > send_flush_size && !m_blocked)
    flush();

  if (m_queued_bytes + packet_length > send_buffer_size) {
    m_manager->stats.sent_dropped++;
    return;
  }

  Packet packet{};

  packet.buffer_offset = m_send_buffer_used;
  packet.buffer_length = length;
  packet.length        = packet_length;
  packet.first_part    = m_payload_parts.size();
  packet.dont_fragment = dont_fragment;
  packet.is_stamped    = m_blocked;

  if (payload.length != 0) {
    payload.stream->m_send_queue.find(payload.offset, payload.length, m_payload_parts);

    packet.part_count = m_payload_parts.size() - packet.first_part;
    packet.stream     = payload.stream;

    if (payload.stream->m_sending_socket == nullptr) {
      payload.stream->m_sending_socket = this;
      m_streams.push_back(payload.stream);
    }
  }

  if (!is_inet6())
    std::memcpy(&packet.address, sa, sizeof(sockaddr_in));
  else if (sa->sa_family == AF_INET6)
    std::memcpy(&packet.address, sa, sizeof(sockaddr_in6));
  else
    std::memcpy(&packet.address, sa_to_v4mapped(sa).get(), sizeof(sockaddr_in6));

  const auto* words = reinterpret_cast<const uint32_t*>(&packet.address);

  // The port and all of the address, for both families.
  packet.hash = words[0];
  for (unsigned int i = 1; i != sizeof(sockaddr_in6) / sizeof(uint32_t); ++i)
    packet.hash = (packet.hash ^ words[i]) * 0x9e3779b1u;
  packet.hash ^= packet.hash >> 16;

  std::memcpy(m_send_buffer.get() + m_send_buffer_used, data, length);

  m_send_buffer_used += length;
  m_queued_bytes     += packet_length;
  m_packets.push_back(packet);
}

void
UtpSocket::clear_queue() {
  m_packets.clear();
  m_payload_parts.clear();

  m_send_buffer_used = 0;
  m_queued_bytes     = 0;
}

// The packets that went away no longer count, nor hold a place in the buffer.
void
UtpSocket::compact_queue() {
  std::sort(m_packets.begin(), m_packets.end(), [](const auto& a, const auto& b) { return a.buffer_offset < b.buffer_offset; });

  m_send_buffer_used = 0;
  m_queued_bytes     = 0;

  uint32_t part_count{};

  for (auto& packet : m_packets) {
    auto first = m_payload_parts.begin() + packet.first_part;

    std::memmove(m_send_buffer.get() + m_send_buffer_used, m_send_buffer.get() + packet.buffer_offset, packet.buffer_length);
    std::copy(first, first + packet.part_count, m_payload_parts.begin() + part_count);

    packet.buffer_offset = m_send_buffer_used;
    packet.first_part    = part_count;

    m_send_buffer_used += packet.buffer_length;
    m_queued_bytes     += packet.length;
    part_count         += packet.part_count;
  }

  m_payload_parts.resize(part_count);
}

void
UtpSocket::release_streams() {
  if (!m_packets.empty())
    return;

  for (auto* stream : m_streams) {
    stream->m_sending_socket = nullptr;
    stream->release_acknowledged();
  }

  m_streams.clear();
}

void
UtpSocket::forget(UtpStream* stream) {
  flush();

  // What the kernel does not take now is lost on the way, as far as the peer can tell.
  if (std::erase_if(m_packets, [stream](auto& packet) { return packet.stream == stream; }) != 0)
    compact_queue();

  std::erase(m_streams, stream);

  stream->m_sending_socket = nullptr;
}

// The peer takes the delay of the path from the time in the header. libutp put it there when it made the packet, and the
// rest of the loop's turn has passed since: time spent here must not look like a queue in the network, or both sides slow
// down for it. What waits here because the kernel took no more is in such a queue, so those packets keep their time.
void
UtpSocket::stamp_packets() {
  uint32_t now = htonl(static_cast<uint32_t>(clock_microseconds(CLOCK_MONOTONIC)));

  for (auto& packet : m_packets)
    if (!std::exchange(packet.is_stamped, true))
      std::memcpy(m_send_buffer.get() + packet.buffer_offset + utp_timestamp_offset, &now, sizeof(now));
}

// What the kernel granted, its own overhead included.
int
UtpSocket::receive_buffer_size() const {
  int       size{};
  socklen_t length = sizeof(size);

  if (::getsockopt(file_descriptor(), SOL_SOCKET, SO_RCVBUF, &size, &length) == -1)
    return 0;

  return size;
}

// Packets of the same size to the same peer go as one message that the kernel or the network card cuts up again. The
// order within a peer stays as it was.
void
UtpSocket::build_messages() {
  constexpr unsigned int table_size = 128;

  std::array<int32_t, table_size> table;
  table.fill(-1);

  bool is_segmented = m_can_send_segmented && clock_microseconds(CLOCK_MONOTONIC) >= m_segmented_after;

  m_messages.clear();

  for (int32_t i = 0, last = m_packets.size(); i != last; ++i) {
    auto& packet = m_packets[i];
    auto& slot   = table[packet.hash % table_size];

    packet.next_packet = -1;

    if (is_segmented && slot != -1 && !packet.dont_fragment) {
      auto&       message = m_messages[slot];
      const auto& other   = m_packets[message.first_packet];

      if (!message.is_complete && message.packet_count < segments_max && message.part_count + packet.part_count < parts_max &&
          packet.length <= message.segment_size && message.size + packet.length <= segments_max_size &&
          other.hash == packet.hash && std::memcmp(&other.address, &packet.address, sizeof(packet.address)) == 0) {

        m_packets[message.last_packet].next_packet = i;

        message.last_packet   = i;
        message.packet_count += 1;
        message.size         += packet.length;
        message.part_count   += 1 + packet.part_count;
        message.is_complete   = packet.length < message.segment_size;
        continue;
      }
    }

    slot = m_messages.size();

    m_messages.push_back(Message{
        .first_packet = i,
        .last_packet  = i,
        .packet_count = 1,
        .size         = packet.length,
        .part_count   = 1 + packet.part_count,
        .segment_size = packet.length,
        .is_complete  = packet.dont_fragment,
      });
  }
}

void
UtpSocket::add_parts(const Packet& packet, std::vector<iovec>& parts) const {
  auto first = m_payload_parts.begin() + packet.first_part;

  parts.push_back(iovec{ m_send_buffer.get() + packet.buffer_offset, packet.buffer_length });
  parts.insert(parts.end(), first, first + packet.part_count);
}

#ifdef __linux__

void
UtpSocket::flush() {
  if (m_packets.empty() || m_blocked || !is_open())
    return;

  auto& statistics = m_manager->stats;

  stamp_packets();
  build_messages();

  m_iovecs.clear();
  m_iovecs.reserve(m_packets.size() + m_payload_parts.size());
  m_headers.resize(m_messages.size());
  m_controls.resize(m_messages.size());

  for (size_t i = 0; i != m_messages.size(); ++i) {
    const auto& message = m_messages[i];
    auto&       header  = m_headers[i].msg_hdr;

    header = {};
    header.msg_name    = &m_packets[message.first_packet].address;
    header.msg_namelen = address_length();
    header.msg_iov     = m_iovecs.data() + m_iovecs.size();
    header.msg_iovlen  = message.part_count;

    for (auto index = message.first_packet; index != -1; index = m_packets[index].next_packet)
      add_parts(m_packets[index], m_iovecs);

    if (message.packet_count == 1)
      continue;

    header.msg_control    = m_controls[i].data();
    header.msg_controllen = m_controls[i].size();

    auto* control = CMSG_FIRSTHDR(&header);

    control->cmsg_level = IPPROTO_UDP;
    control->cmsg_type  = UDP_SEGMENT;
    control->cmsg_len   = CMSG_LEN(sizeof(uint16_t));
    std::memcpy(CMSG_DATA(control), &message.segment_size, sizeof(uint16_t));
  }

  size_t position{};
  bool   retried{};

  while (position != m_messages.size()) {
    if (m_packets[m_messages[position].first_packet].dont_fragment) {
      send_single(m_packets[m_messages[position].first_packet]);
      position++;
      continue;
    }

    size_t last = position + 1;

    while (last != m_messages.size() && last - position < 1024 && !m_packets[m_messages[last].first_packet].dont_fragment)
      last++;

    int result = ::sendmmsg(file_descriptor(), &m_headers[position], last - position, 0);

    statistics.sent_calls++;

    if (result > 0) {
      for (auto end = position + result; position != end; ++position) {
        statistics.sent_messages++;
        statistics.sent_packets += m_messages[position].packet_count;
      }

      retried = false;
      continue;
    }

    if (errno == EINTR)
      continue;

    if (errno == EAGAIN || errno == EWOULDBLOCK) {
      keep_unsent_messages(position);
      this_thread::poll()->insert_write(this);
      return;
    }

    // The queue of the network device is full. The socket itself has room and would be reported as ready at once.
    if (errno == ENOBUFS) {
      keep_unsent_messages(position);
      this_thread::scheduler()->wait_for(&m_task_send_again, device_queue_wait);
      return;
    }

    // An ICMP error for an earlier packet is reported once by whatever call comes next.
    if (!std::exchange(retried, true))
      continue;

    retried = false;

    auto error = errno;

    if (m_messages[position].packet_count == 1) {
      send_failed(m_packets[m_messages[position].first_packet], error);

    } else {
      // The device cannot do it. Any other error is about this message alone, such as a path MTU below the segment size.
      if (error == EIO || error == EOPNOTSUPP)
        m_segmented_after = clock_microseconds(CLOCK_MONOTONIC) + std::chrono::microseconds(segmented_retry_interval).count();

      for (auto index = m_messages[position].first_packet; index != -1; index = m_packets[index].next_packet)
        send_single(m_packets[index]);
    }

    position++;
  }

  clear_queue();
}

void
UtpSocket::send_single(const Packet& packet) {
  auto set_path_mtu_discovery = [this](int mode) {
      if (is_inet6())
        ::setsockopt(file_descriptor(), IPPROTO_IPV6, IPV6_MTU_DISCOVER, &mode, sizeof(mode));

      if (!is_inet6() || is_dual_stack())
        ::setsockopt(file_descriptor(), IPPROTO_IP, IP_MTU_DISCOVER, &mode, sizeof(mode));
    };

  // A probe goes out whole or not at all, also above the path MTU the kernel knows.
  if (packet.dont_fragment)
    set_path_mtu_discovery(IP_PMTUDISC_PROBE);

  m_iovecs.clear();
  add_parts(packet, m_iovecs);

  msghdr header{};
  header.msg_name    = const_cast<sockaddr_in6*>(&packet.address);
  header.msg_namelen = address_length();
  header.msg_iov     = m_iovecs.data();
  header.msg_iovlen  = m_iovecs.size();

  ssize_t result{};

  for (int i = 0; i != 2; ++i) {
    result = ::sendmsg(file_descriptor(), &header, 0);

    if (result != -1 || errno == EAGAIN || errno == EMSGSIZE)
      break;
  }

  auto error = errno;

  if (packet.dont_fragment)
    set_path_mtu_discovery(IP_PMTUDISC_DONT);

  auto& statistics = m_manager->stats;

  statistics.sent_calls++;

  if (result == -1)
    return send_failed(packet, error);

  statistics.sent_messages++;
  statistics.sent_packets++;
}

#else

void
UtpSocket::flush() {
  if (!is_open())
    return;

  stamp_packets();

  for (const auto& packet : m_packets)
    send_single(packet);

  clear_queue();
}

void
UtpSocket::send_single(const Packet& packet) {
  m_manager->stats.sent_calls++;

  m_iovecs.clear();
  add_parts(packet, m_iovecs);

  msghdr header{};
  header.msg_name    = const_cast<sockaddr_in6*>(&packet.address);
  header.msg_namelen = address_length();
  header.msg_iov     = m_iovecs.data();
  header.msg_iovlen  = m_iovecs.size();

  if (::sendmsg(file_descriptor(), &header, 0) == -1)
    return send_failed(packet, errno);

  m_manager->stats.sent_messages++;
  m_manager->stats.sent_packets++;
}

#endif

// Packets are sent while libutp is in the middle of making more of them, so it hears of the failure later.
void
UtpSocket::send_failed(const Packet& packet, int error) {
  m_manager->stats.sent_dropped++;

  if (packet.buffer_length < utp_header_size)
    return;

  UnsentPacket failed{};

  std::memcpy(failed.header.data(), m_send_buffer.get() + packet.buffer_offset, utp_header_size);

  failed.address = packet.address;
  failed.error   = error;

  m_unsent_packets.push_back(failed);
}

bool
UtpSocket::report_errors() {
  if (m_unsent_packets.empty())
    return false;

  for (const auto& packet : std::exchange(m_unsent_packets, {}))
    report_error(packet);

  return true;
}

void
UtpSocket::report_error(const UnsentPacket& packet) {
  utp_icmp_report report{};

  report.buffer = packet.header.data();
  report.len    = packet.header.size();
  report.to     = reinterpret_cast<const sockaddr*>(&packet.address);
  report.tolen  = address_length();
  report.type   = icmp_dest_unreachable;

  switch (packet.error) {
  case EMSGSIZE:
    report.code = icmp_fragmentation_needed;
    break;

  case ENETUNREACH:
  case EHOSTUNREACH:
  case EADDRNOTAVAIL:
    // The kernel has no way to the peer, so there is no answer to wait for. A connection that is up survives a change of
    // routes.
    if (packet.header[0] >> 4 == utp_type_syn) {
      utp_process_icmp_error(m_manager->context, report.buffer, report.len, report.to, report.tolen);
      return;
    }

    report.code = packet.error == ENETUNREACH ? icmp_net_unreachable : icmp_host_unreachable;
    break;

  default:
    // Counts as lost on the way.
    return;
  }

  utp_process_icmp(m_manager->context, &report);
}

// The kernel takes no more now: the rest waits for send_again().
void
UtpSocket::keep_unsent_messages(size_t position) {
  std::vector<Packet> kept;

  for (; position != m_messages.size(); ++position)
    for (auto index = m_messages[position].first_packet; index != -1; index = m_packets[index].next_packet)
      kept.push_back(m_packets[index]);

  m_packets = std::move(kept);
  m_blocked = true;

  compact_queue();
}

void
UtpSocket::send_again() {
  m_blocked = false;
  flush();
}

void
UtpSocket::event_write() {
  this_thread::poll()->remove_write(this);

  send_again();
}

void
UtpSocket::event_read() {
  for (unsigned int round = 0; round != read_rounds && read_batch(); ++round)
    ; // Empty.

  m_manager->hand_over_streams();
}

void
UtpSocket::read_arrived() {
  auto now = clock_microseconds(CLOCK_MONOTONIC);

  while (read_batch() && m_last_arrival < now)
    ; // Empty.

  m_manager->hand_over_streams();
}

#ifdef __linux__

bool
UtpSocket::read_batch() {
  std::array<mmsghdr, read_messages>      headers;
  std::array<iovec, read_messages>        iovecs;
  std::array<sockaddr_in6, read_messages> addresses;

  alignas(cmsghdr) char controls[read_messages][CMSG_SPACE(sizeof(int)) + CMSG_SPACE(sizeof(timespec))];

  for (unsigned int i = 0; i != read_messages; ++i) {
    iovecs[i]  = iovec{ m_manager->read_buffer.get() + i * read_buffer_size, read_buffer_size };
    headers[i] = {};
    headers[i].msg_hdr.msg_name       = &addresses[i];
    headers[i].msg_hdr.msg_namelen    = sizeof(sockaddr_in6);
    headers[i].msg_hdr.msg_iov        = &iovecs[i];
    headers[i].msg_hdr.msg_iovlen     = 1;
    headers[i].msg_hdr.msg_control    = controls[i];
    headers[i].msg_hdr.msg_controllen = sizeof(controls[i]);
  }

  int count = ::recvmmsg(file_descriptor(), headers.data(), read_messages, MSG_DONTWAIT, nullptr);

  if (count <= 0)
    return false;

  m_manager->stats.recv_calls++;

  // The kernel stamps packets with the wall clock. When someone sets that clock, the stamps of the batch say nothing.
  uint64_t now       = clock_microseconds(CLOCK_MONOTONIC);
  int64_t  offset    = clock_microseconds(CLOCK_REALTIME) - now;
  bool     is_steady = std::abs(offset - std::exchange(m_clock_offset, offset)) < max_clock_drift;

  HeldClock clock(m_manager->context, now);

  for (int i = 0; i != count; ++i) {
    size_t   length       = headers[i].msg_len;
    size_t   segment_size = length;
    uint64_t arrival      = 0;

    for (auto* control = CMSG_FIRSTHDR(&headers[i].msg_hdr); control != nullptr; control = CMSG_NXTHDR(&headers[i].msg_hdr, control)) {
      if (control->cmsg_level == IPPROTO_UDP && control->cmsg_type == UDP_GRO) {
        int size;
        std::memcpy(&size, CMSG_DATA(control), sizeof(size));

        if (size > 0)
          segment_size = size;

      } else if (control->cmsg_level == SOL_SOCKET && control->cmsg_type == SCM_TIMESTAMPNS && is_steady) {
        timespec stamp;
        std::memcpy(&stamp, CMSG_DATA(control), sizeof(stamp));

        arrival = std::min<uint64_t>(to_microseconds(stamp) - offset, now);
      }
    }

    const auto* data = static_cast<const uint8_t*>(iovecs[i].iov_base);

    for (size_t position = 0; position < length; position += segment_size)
      m_manager->process_packet(data + position, std::min(segment_size, length - position), reinterpret_cast<sockaddr*>(&addresses[i]), arrival);

    m_last_arrival = arrival != 0 ? arrival : now;
  }

  return count == static_cast<int>(read_messages);
}

#else

bool
UtpSocket::read_batch() {
  for (unsigned int i = 0; i != read_messages; ++i) {
    sockaddr_in6 address{};

    int length = read_datagram_sa(m_manager->read_buffer.get(), read_buffer_size, reinterpret_cast<sockaddr*>(&address), sizeof(address));

    if (length < 0)
      return false;

    m_last_arrival = clock_microseconds(CLOCK_MONOTONIC);

    m_manager->stats.recv_calls++;
    m_manager->process_packet(m_manager->read_buffer.get(), length, reinterpret_cast<sockaddr*>(&address), 0);
  }

  return true;
}

#endif

// The poll expects an event that got an error to leave it, so the socket goes back in with rejoin_poll().
void
UtpSocket::event_error() {
  read_errors();

  this_thread::poll()->remove_read(this);
  this_thread::poll()->remove_write(this);

  m_must_rejoin_poll = true;
}

void
UtpSocket::rejoin_poll() {
  if (!m_must_rejoin_poll || !is_open())
    return;

  m_must_rejoin_poll = false;

  this_thread::poll()->insert_read(this);

  if (m_blocked && !m_task_send_again.is_scheduled())
    this_thread::poll()->insert_write(this);
}

void
UtpSocket::read_errors() {
#ifdef __linux__
  int       error{};
  socklen_t error_length = sizeof(error);

  ::getsockopt(file_descriptor(), SOL_SOCKET, SO_ERROR, &error, &error_length);

  while (true) {
    uint8_t      data[2048];
    sockaddr_in6 address{};
    iovec        iov{ data, sizeof(data) };

    alignas(cmsghdr) char control[512];

    msghdr header{};
    header.msg_name       = &address;
    header.msg_namelen    = sizeof(address);
    header.msg_iov        = &iov;
    header.msg_iovlen     = 1;
    header.msg_control    = control;
    header.msg_controllen = sizeof(control);

    auto length = ::recvmsg(file_descriptor(), &header, MSG_ERRQUEUE | MSG_DONTWAIT);

    if (length == -1)
      return;

    for (auto* cmsg = CMSG_FIRSTHDR(&header); cmsg != nullptr; cmsg = CMSG_NXTHDR(&header, cmsg)) {
      bool is_error4 = cmsg->cmsg_level == IPPROTO_IP && cmsg->cmsg_type == IP_RECVERR;
      bool is_error6 = cmsg->cmsg_level == IPPROTO_IPV6 && cmsg->cmsg_type == IPV6_RECVERR;

      if (!is_error4 && !is_error6)
        continue;

      // The offender's address follows the error.
      auto* extended = reinterpret_cast<sock_extended_err*>(CMSG_DATA(cmsg));
      auto* offender = SO_EE_OFFENDER(extended);

      // send_failed() has seen the local ones.
      if ((extended->ee_origin != SO_EE_ORIGIN_ICMP && extended->ee_origin != SO_EE_ORIGIN_ICMP6) || !is_utp_packet(data, length))
        continue;

      utp_icmp_report report{};

      report.buffer       = data;
      report.len          = length;
      report.to           = reinterpret_cast<sockaddr*>(&address);
      report.tolen        = header.msg_namelen;
      report.offender     = offender;
      report.offenderlen  = offender->sa_family == AF_INET6 ? sizeof(sockaddr_in6) : sizeof(sockaddr_in);
      report.flags        = extended->ee_origin == SO_EE_ORIGIN_ICMP6 ? UTP_ICMP_V6 : 0;
      report.type         = extended->ee_type;
      report.code         = extended->ee_code;
      report.next_hop_mtu = extended->ee_info;

      utp_process_icmp(m_manager->context, &report);
    }
  }
#endif
}

//
// UtpManager::Internal:
//

void
UtpManager::Internal::create_context() {
  if (context != nullptr)
    return;

  context = utp_init(2);

  if (context == nullptr)
    throw internal_error("UtpManager::create_context() utp_init() failed.");

  utp_context_set_userdata(context, this);

  utp_set_callback(context, UTP_ON_FIREWALL, &on_firewall);
  utp_set_callback(context, UTP_ON_ACCEPT, &on_accept);
  utp_set_callback(context, UTP_ON_ERROR, &on_error);
  utp_set_callback(context, UTP_ON_READ, &on_read);
  utp_set_callback(context, UTP_ON_STATE_CHANGE, &on_state_change);
  utp_set_callback(context, UTP_GET_READ_BUFFER_SIZE, &get_read_buffer_size);
  utp_set_callback(context, UTP_GET_RANDOM, &get_random);
  utp_set_callback(context, UTP_GET_MICROSECONDS, &get_microseconds);
  utp_set_callback(context, UTP_GET_MILLISECONDS, &get_milliseconds);
  utp_set_callback(context, UTP_SENDTO, &on_sendto);

  utp_context_set_option(context, UTP_RCVBUF, stream_window);
  utp_context_set_option(context, UTP_SNDBUF, stream_window);

  read_buffer = std::make_unique<uint8_t[]>(UtpSocket::read_messages * UtpSocket::read_buffer_size);

  task_timer.slot()  = [this]() { receive_timer(); };
  task_absent.slot() = [this]() { receive_absent_timer(); };

  VirtualSocket::set_slot_before_wait([this]() { before_wait(); });
}

void
UtpManager::Internal::destroy_context() {
  if (context == nullptr)
    return;

  VirtualSocket::set_slot_before_wait(nullptr);
  this_thread::scheduler()->erase(&task_timer);
  this_thread::scheduler()->erase(&task_absent);

  // Says goodbye on the open sockets; the owners of the streams see ECONNABORTED and close them.
  for (auto* stream : std::vector<UtpStream*>(streams)) {
    if (stream->m_unclaimed) {
      stream->close();
      continue;
    }

    if (stream->m_socket == nullptr)
      continue;

    stream->close_socket();
    stream->receive_destroying();
  }

  if (socket_inet)
    socket_inet->flush();

  if (socket_inet6)
    socket_inet6->flush();

  utp_destroy(std::exchange(context, nullptr));
  read_buffer.reset();
}

void
UtpManager::Internal::set_mode(utp_mode new_mode) {
  // Safe mode sends the local peers to TCP, and full mode has to find out first that TCP works.
  if (new_mode != mode)
    accept_policy.clear();

  mode = new_mode;

  utp_context_set_option(context, UTP_SHARED_WINDOW, mode == UTP_MODE_SAFE ? safe_queue_delay : 0);

  for (auto* stream : streams)
    stream->apply_mode();

  if (mode == UTP_MODE_SAFE)
    accept_policy.expect_tcp_from_local();
}

UtpSocket*
UtpManager::Internal::socket_for(int family) const {
  if (family == AF_INET && socket_inet && socket_inet->is_open())
    return socket_inet.get();

  if (socket_inet6 && socket_inet6->is_open() && (family == AF_INET6 || socket_inet6->is_dual_stack()))
    return socket_inet6.get();

  return nullptr;
}

void
UtpManager::Internal::process_packet(const uint8_t* data, size_t length, const sockaddr* sa, uint64_t received) {
  // Nothing can be sent to port 0.
  if (sa_port(sa) == 0) {
    stats.recv_dropped++;
    return;
  }

  if (!is_utp_packet(data, length))
    return process_foreign_packet(data, length, sa);

  stats.recv_packets++;
  last_answer = UtpAcceptPolicy::answer::accept;

  utp_process_udp_received(context, data, length, sa, sa_length(sa), received);

  if (last_answer == UtpAcceptPolicy::answer::refuse)
    refuse(sa, data);
  else if (last_answer == UtpAcceptPolicy::answer::hold)
    accept_policy.hold(sa, data, length, received != 0 ? received : clock_microseconds(CLOCK_MONOTONIC));

  // The peer of the oldest one had the most time to answer.
  if (unclaimed_streams.size() > max_unclaimed_streams)
    unclaimed_streams.front()->close();
}

void
UtpManager::Internal::process_foreign_packet(const uint8_t* data, size_t length, const sockaddr* sa) {
  // A copy, as the one who shares the socket may stop doing so while it handles the packet.
  auto slot = sa->sa_family == AF_INET ? slot_foreign_inet : slot_foreign_inet6;

  // An IPv4 address on an IPv6 socket is not for the one who shares it.
  if (slot == nullptr || length == 0 || sa_is_v4mapped(sa)) {
    stats.recv_dropped++;
    return;
  }

  slot(sa, data, length);
}

UtpAcceptPolicy::answer
UtpManager::Internal::answer_request(const sockaddr* sa) {
  if (manager->m_slot_accepted == nullptr)
    return UtpAcceptPolicy::answer::refuse;

  auto answer = accept_policy.answer_request(sa, this_thread::cached_time());

  if (answer == UtpAcceptPolicy::answer::hold) {
    LT_LOG("request held until the peer comes over tcp : %s", sa_pretty_str(sa).c_str());

  } else if (answer == UtpAcceptPolicy::answer::refuse) {
    LT_LOG("request refused, tcp comes first : %s", sa_pretty_str(sa).c_str());
    schedule_absent_timer();

  } else if (!runtime::socket_manager()->can_open_socket(runtime::category_generic)) {
    LT_LOG("request refused, no room for another connection : %s", sa_pretty_str(sa).c_str());
    stats.refused_no_room++;

    return UtpAcceptPolicy::answer::refuse;
  }

  return answer;
}

void
UtpManager::Internal::refuse(const sockaddr* sa, const uint8_t* request) {
  stats.refused++;

  auto refusal = make_refusal(request);

  if (auto* socket = socket_for(sa->sa_family); socket != nullptr)
    socket->push(refusal.data(), refusal.size(), sa, false);
}

void
UtpManager::Internal::schedule_absent_timer() {
  if (auto time = accept_policy.next_absent_time(); time && !task_absent.is_scheduled())
    this_thread::scheduler()->wait_until(&task_absent, *time);
}

void
UtpManager::Internal::receive_absent_timer() {
  for (const auto& peer : accept_policy.take_absent(this_thread::cached_time())) {
    LT_LOG("refused peer did not come over tcp : %s : held requests:%zu", sa_pretty_str(peer.address.get()).c_str(), peer.requests.size());

    // The policy accepts them now.
    for (const auto& request : peer.requests)
      process_packet(request.packet.data(), request.packet.size(), request.address.get(), request.received);

    if (peer.requests.empty() && manager->m_slot_absent != nullptr)
      manager->m_slot_absent(sa_copy_unmapped(peer.address.get()).get());
  }

  schedule_absent_timer();
}

// An incoming stream is handed over once its peer has sent data, which only one that got our answer can do: a flood
// of requests with forged addresses takes no place from real peers.
void
UtpManager::Internal::hand_over_streams() {
  for (auto* stream : std::exchange(streams_to_hand_over, {})) {
    auto  fd        = stream->file_descriptor();
    auto  sa        = sa_copy(stream->peer_address());
    auto  handshake = std::make_unique<Handshake>();

    auto open_func = [&]() {
        manager->m_slot_accepted(handshake, fd, sa.get());
      };

    auto cleanup_func = [&](bool opened) {
        LT_LOG("failed to accept connection : socket manager triggered cleanup : %s", sa_pretty_str(sa.get()).c_str());

        if (!opened) {
          stats.refused_no_room++;
          fd_close(fd);
          return;
        }

        if (handshake && handshake->is_open())
          handshake->destroy_connection(false);
      };

    stats.accepted++;

    runtime::socket_manager()->open_event_or_cleanup(handshake.get(), runtime::category_generic, open_func, cleanup_func);
  }
}

void
UtpManager::Internal::close_silent_streams() {
  auto arrived_before = this_thread::cached_time() - unclaimed_time_limit;

  for (auto* stream : std::vector<UtpStream*>(unclaimed_streams))
    if (stream->is_ended() || stream->m_arrived <= arrived_before)
      stream->close();
}

void
UtpManager::Internal::before_wait() {
  if (context == nullptr)
    return;

  auto now = clock_microseconds(CLOCK_MONOTONIC);

  // The scheduler goes by the time of day: when that is set back its tasks wait as long as the step was.
  if (task_timer.is_scheduled() && now - timer_started > std::chrono::microseconds(timer_overdue).count()) {
    this_thread::scheduler()->erase(&task_timer);
    receive_timer();
  }

  {
    HeldClock clock(context, now);
    utp_issue_deferred_acks(context);
  }

  for (auto* socket : { socket_inet.get(), socket_inet6.get() }) {
    if (socket == nullptr || !socket->is_open())
      continue;

    socket->flush();

    if (socket->report_errors())
      socket->flush();

    socket->release_streams();
    socket->rejoin_poll();
  }
}

void
UtpManager::Internal::start_timer() {
  if (task_timer.is_scheduled())
    return;

  this_thread::scheduler()->wait_for(&task_timer, timer_interval);
  timer_started = clock_microseconds(CLOCK_MONOTONIC);
}

void
UtpManager::Internal::receive_timer() {
  // The timers run before the poll: an answer that waits in a socket must not count as missing.
  for (auto* socket : { socket_inet.get(), socket_inet6.get() })
    if (socket != nullptr && socket->is_open())
      socket->read_arrived();

  {
    HeldClock clock(context, clock_microseconds(CLOCK_MONOTONIC));
    utp_check_timeouts(context);
  }

  close_silent_streams();

  // A stream that has nothing more to send does not hear of the last acknowledgements.
  for (auto* stream : streams)
    if (stream->m_sending_socket == nullptr)
      stream->release_acknowledged();

  if (context->utp_sockets.size() != 0)
    start_timer();
}

uint64
UtpManager::Internal::on_firewall(utp_callback_arguments* args) {
  auto* internal = internal_of(args);

  internal->last_answer = internal->answer_request(args->address);
  return internal->last_answer != UtpAcceptPolicy::answer::accept;
}

uint64
UtpManager::Internal::on_accept(utp_callback_arguments* args) {
  auto* internal = internal_of(args);
  auto* stream   = new UtpStream(internal, args->socket, args->address, true);

  utp_set_userdata(args->socket, stream);
  internal->start_timer();
  return 0;
}

uint64
UtpManager::Internal::on_error(utp_callback_arguments* args) {
  auto* stream = stream_of(args);

  if (stream == nullptr)
    return 0;

  switch (args->error_code) {
  case UTP_ECONNREFUSED: stream->receive_error(ECONNREFUSED); break;
  case UTP_ETIMEDOUT:    stream->receive_error(ETIMEDOUT); break;
  case UTP_EHOSTUNREACH: stream->receive_error(EHOSTUNREACH); break;
  case UTP_ENETUNREACH:  stream->receive_error(ENETUNREACH); break;
  default:               stream->receive_error(ECONNRESET); break;
  }

  return 0;
}

uint64
UtpManager::Internal::on_read(utp_callback_arguments* args) {
  auto* stream = stream_of(args);

  if (stream == nullptr)
    return 0;

  // libutp says nothing when the first data makes an incoming stream writable.
  if (stream->m_unclaimed) {
    stream->set_claimed();
    internal_of(args)->streams_to_hand_over.push_back(stream);
    stream->receive_connected();
  }

  stream->receive_data(args->buf, args->len);
  return 0;
}

uint64
UtpManager::Internal::on_state_change(utp_callback_arguments* args) {
  auto* stream = stream_of(args);

  if (stream == nullptr)
    return 0;

  switch (args->state) {
  case UTP_STATE_CONNECT:
    internal_of(args)->stats.connected++;
    stream->receive_connected();
    break;

  case UTP_STATE_WRITABLE:
    stream->receive_connected();
    break;

  case UTP_STATE_EOF:
    stream->receive_eof();
    break;

  case UTP_STATE_DESTROYING:
    stream->log_statistics();
    stream->receive_destroying();

    if (stream->m_unclaimed)
      stream->close();

    break;
  }

  return 0;
}

uint64
UtpManager::Internal::get_read_buffer_size(utp_callback_arguments* args) {
  auto* stream = stream_of(args);

  return stream != nullptr ? stream->received_size() : 0;
}

uint64
UtpManager::Internal::get_random(utp_callback_arguments*) {
  // Connection ids and first sequence numbers: someone who does not see the packets must not be able to guess them.
  static std::random_device random_device;

  return random_device();
}

uint64
UtpManager::Internal::on_sendto(utp_callback_arguments* args) {
  auto* internal = internal_of(args);
  auto* socket   = internal->socket_for(args->address->sa_family);

  if (socket == nullptr)
    return 0;

  UtpPayload payload;

  if (args->flags & UTP_UDP_BY_REFERENCE) {
    payload = UtpPayload{ stream_of(args), args->ref_offset, args->ref_len };

    // Closed, and its bytes could not be read any more.
    if (payload.stream == nullptr)
      return 0;
  }

  // UTP_UDP_FRAGMENT asks for what the sockets do by default.
  socket->push(args->buf, args->len, args->address, args->flags & UTP_UDP_DONTFRAG, payload);
  return 0;
}

//
// UtpManager:
//

UtpManager::UtpManager() : m_internal(std::make_shared<Internal>(this)) {}

UtpManager::~UtpManager() = default;

bool
UtpManager::is_supported() {
  return true;
}

bool
UtpManager::is_open() const {
  return is_open_family(AF_INET) || is_open_family(AF_INET6);
}

bool
UtpManager::is_open_family(int family) const {
  return m_internal->socket_for(family) != nullptr;
}

const UtpManager::statistics&
UtpManager::stats() const {
  return m_internal->stats;
}

uint64_t
UtpManager::came_over_tcp_count() const {
  return m_internal->accept_policy.came_over_tcp_count();
}

uint64_t
UtpManager::absent_count() const {
  return m_internal->accept_policy.absent_count();
}

size_t
UtpManager::stream_count() const {
  return m_internal->streams.size();
}

void
UtpManager::tcp_connection_from(const sockaddr* sa) {
  for (const auto& request : m_internal->accept_policy.tcp_connection_from(sa))
    m_internal->refuse(request.address.get(), request.packet.data());
}

bool
UtpManager::is_tcp_port_open(int family) const {
  return m_internal->accept_policy.is_tcp_port_open(family);
}

bool
UtpManager::open(const open_options& options) {
  bool v6only = options.inet_address != nullptr || options.block_ipv4in6;

  auto is_right = [&options](const auto& socket, const sockaddr* address, const std::string& device_name, bool v6only) {
      if (address == nullptr)
        return socket == nullptr;

      return socket != nullptr && socket->is_open_as(address, device_name, options.port, v6only);
    };

  // While a port is closed the kernel answers its packets with "port unreachable", and a peer that hears this drops its
  // connection. So the sockets stay open when only something else changed.
  if (!is_right(m_internal->socket_inet, options.inet_address, options.inet_device_name, false) ||
      !is_right(m_internal->socket_inet6, options.inet6_address, options.inet6_device_name, v6only))
    close_sockets();

  m_internal->create_context();
  m_internal->set_mode(options.mode);

  auto open_socket = [this, &options](auto& socket, const sockaddr* address, const std::string& device_name, bool v6only) {
      if (address == nullptr)
        return;

      if (socket != nullptr)
        return socket->update_priority();

      socket = std::make_unique<UtpSocket>(m_internal.get());
      socket->open(address, device_name, options.port, v6only);
    };

  open_socket(m_internal->socket_inet, options.inet_address, options.inet_device_name, false);
  open_socket(m_internal->socket_inet6, options.inet6_address, options.inet6_device_name, v6only);

  if (!is_open()) {
    close();
    return false;
  }

  return true;
}

int
UtpManager::share_socket(const sockaddr* bind_address, const std::string& device_name, slot_foreign_type slot) {
  bool  is_inet = bind_address->sa_family == AF_INET;
  auto* socket  = is_inet ? m_internal->socket_inet.get() : m_internal->socket_inet6.get();

  if (socket == nullptr || !socket->is_bound_to(bind_address, device_name))
    return -1;

  int fd = ::fcntl(socket->file_descriptor(), F_DUPFD_CLOEXEC, 0);

  if (fd == -1)
    throw resource_error("Could not duplicate the utp socket: " + system::errno_enum_str(errno));

  (is_inet ? m_internal->slot_foreign_inet : m_internal->slot_foreign_inet6) = std::move(slot);

  LT_LOG("shared : %s", sa_pretty_str(bind_address).c_str());
  return fd;
}

void
UtpManager::stop_sharing(int family) {
  (family == AF_INET ? m_internal->slot_foreign_inet : m_internal->slot_foreign_inet6) = nullptr;
}

void
UtpManager::close_sockets() {
  if (m_internal->socket_inet)
    m_internal->socket_inet->flush();

  if (m_internal->socket_inet6)
    m_internal->socket_inet6->flush();

  m_internal->socket_inet.reset();
  m_internal->socket_inet6.reset();

  m_internal->accept_policy.clear();
}

void
UtpManager::close() {
  m_internal->destroy_context();
  close_sockets();
}

int
UtpManager::connect(const sockaddr* sa) {
  if (!is_open_family(sa->sa_family)) {
    errno = EAFNOSUPPORT;
    return -1;
  }

  auto* socket = utp_create_socket(m_internal->context);

  if (socket == nullptr) {
    errno = ENOMEM;
    return -1;
  }

  auto* stream = new UtpStream(m_internal.get(), socket, sa, false);

  utp_set_userdata(socket, stream);

  if (utp_connect(socket, sa, sa_length(sa)) == -1) {
    stream->close();
    errno = ECONNREFUSED;
    return -1;
  }

  m_internal->start_timer();
  return stream->file_descriptor();
}

} // namespace torrent::net

#else // USE_UTP

namespace torrent::net {

struct UtpManager::Internal {};

UtpManager::UtpManager() = default;
UtpManager::~UtpManager() = default;

bool   UtpManager::is_supported()           { return false; }
bool   UtpManager::is_open() const          { return false; }
bool   UtpManager::is_open_family(int) const { return false; }
size_t UtpManager::stream_count() const     { return 0; }

const UtpManager::statistics& UtpManager::stats() const { static const statistics none; return none; }

uint64_t UtpManager::came_over_tcp_count() const { return 0; }
uint64_t UtpManager::absent_count() const        { return 0; }

void   UtpManager::tcp_connection_from(const sockaddr*) {}
bool   UtpManager::is_tcp_port_open(int) const { return false; }

bool   UtpManager::open(const open_options&) { return false; }
int    UtpManager::share_socket(const sockaddr*, const std::string&, slot_foreign_type) { return -1; }
void   UtpManager::stop_sharing(int)        {}
void   UtpManager::close_sockets()          {}
void   UtpManager::close()                  {}

int
UtpManager::connect(const sockaddr*) {
  errno = EPROTONOSUPPORT;
  return -1;
}

} // namespace torrent::net

#endif
