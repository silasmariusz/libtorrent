#include "config.h"

#include "test/net/test_utp_manager.h"

#include <array>
#include <cstring>
#include <optional>
#include <thread>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <unistd.h>

#include "net/utp_manager.h"
#include "protocol/handshake.h"
#include "torrent/net/fd.h"
#include "torrent/runtime/socket_manager.h"
#include "torrent/system/poll.h"

CPPUNIT_TEST_SUITE_NAMED_REGISTRATION(test_utp_manager, "net");

#ifdef USE_UTP

namespace {

bool packets_come_from_port_zero = false;

constexpr int packet_data   = 0;
constexpr int packet_state  = 2;
constexpr int packet_reset  = 3;
constexpr int packet_syn    = 4;

constexpr uint16_t first_sequence_number = 1;

struct utp_header {
  uint8_t  type_and_version;
  uint8_t  extension;
  uint16_t connection_id;
  uint32_t sent_time;
  uint32_t delay;
  uint32_t window;
  uint16_t sequence_number;
  uint16_t acknowledged;
};

static_assert(sizeof(utp_header) == 20);

// A manager on a port of 127.0.0.1, and a socket that sends it packets made by hand.
class OpenManager {
public:
  OpenManager();
  ~OpenManager();

  void                      open(torrent::utp_mode mode);

  void                      send(int type, uint16_t connection_id, uint16_t sequence_number, uint16_t acknowledged, const std::string& data = "");
  std::optional<utp_header> receive_answer(uint16_t connection_id);
  void                      poll_and_drop_answers();

  void                      connect_and_send_data(uint16_t connection_id);

  torrent::net::UtpManager  manager;
  int                       accepted_count{};

private:
  int                       m_fd;
  sockaddr_in               m_address{};
};

void
poll_once() {
  torrent::this_thread::poll()->do_poll(0us);
}

OpenManager::OpenManager()
  : m_fd(::socket(AF_INET, SOCK_DGRAM | SOCK_NONBLOCK, 0)) {

  torrent::runtime::socket_manager()->set_max_size_and_adjust(1024);

  socklen_t length = sizeof(m_address);

  m_address.sin_family      = AF_INET;
  m_address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);

  // The kernel picks a free port for a socket that is closed again.
  int fd = ::socket(AF_INET, SOCK_DGRAM, 0);
  CPPUNIT_ASSERT(::bind(fd, reinterpret_cast<sockaddr*>(&m_address), sizeof(m_address)) == 0);
  CPPUNIT_ASSERT(::getsockname(fd, reinterpret_cast<sockaddr*>(&m_address), &length) == 0);
  ::close(fd);

  manager.slot_accepted() = [this](auto&, int fd, auto) {
      accepted_count++;
      torrent::fd_close(fd);
    };

  open(torrent::UTP_MODE_FULL);
  CPPUNIT_ASSERT(::connect(m_fd, reinterpret_cast<sockaddr*>(&m_address), sizeof(m_address)) == 0);
}

OpenManager::~OpenManager() {
  manager.close();
  ::close(m_fd);
}

void
OpenManager::open(torrent::utp_mode mode) {
  torrent::net::UtpManager::open_options options;
  options.inet_address = reinterpret_cast<sockaddr*>(&m_address);
  options.port         = ntohs(m_address.sin_port);
  options.mode         = mode;

  CPPUNIT_ASSERT(manager.open(options));
}

void
OpenManager::send(int type, uint16_t connection_id, uint16_t sequence_number, uint16_t acknowledged, const std::string& data) {
  utp_header header{};
  header.type_and_version = type << 4 | 1;
  header.connection_id    = htons(connection_id);
  header.window           = htonl(1 << 20);
  header.sequence_number  = htons(sequence_number);
  header.acknowledged     = htons(acknowledged);

  std::string packet(reinterpret_cast<char*>(&header), sizeof(header));
  packet += data;

  CPPUNIT_ASSERT(::send(m_fd, packet.data(), packet.size(), 0) == static_cast<ssize_t>(packet.size()));
}

std::optional<utp_header>
OpenManager::receive_answer(uint16_t connection_id) {
  utp_header header;

  while (::recv(m_fd, &header, sizeof(header), 0) == sizeof(header))
    if (header.connection_id == htons(connection_id))
      return header;

  return std::nullopt;
}

void
OpenManager::poll_and_drop_answers() {
  char packet[2048];

  // The answers leave before the second wait.
  poll_once();
  poll_once();

  while (::recv(m_fd, packet, sizeof(packet), 0) > 0)
    ;
}

void
OpenManager::connect_and_send_data(uint16_t connection_id) {
  send(packet_syn, connection_id, first_sequence_number, 0);
  poll_once();
  poll_once();

  auto answer = receive_answer(connection_id);

  CPPUNIT_ASSERT(answer.has_value());
  CPPUNIT_ASSERT_EQUAL(packet_state, answer->type_and_version >> 4);

  // The answer to a request takes no sequence number.
  send(packet_data, connection_id + 1, first_sequence_number + 1, ntohs(answer->sequence_number) - 1, "x");
  poll_once();
}

} // namespace

// The library calls this one instead of libc's. Only a raw socket could send from port 0.
#ifdef __GLIBC__
extern "C" int
recvmmsg(int fd, mmsghdr* messages, unsigned int count, int flags, timespec* timeout) {
  int result = ::syscall(SYS_recvmmsg, fd, messages, count, flags, timeout);

  if (packets_come_from_port_zero)
    for (int i = 0; i < result; ++i)
      static_cast<sockaddr_in*>(messages[i].msg_hdr.msg_name)->sin_port = 0;

  return result;
}
#endif

// Requests with forged addresses: nobody answers for them.
void
test_utp_manager::test_flood_of_requests_leaves_room() {
  OpenManager open;

  for (unsigned int i = 0; i != 2000; ++i) {
    open.send(packet_syn, 10 * i, first_sequence_number, 0);

    if (i % 100 == 0)
      open.poll_and_drop_answers();
  }

  open.poll_and_drop_answers();
  CPPUNIT_ASSERT_EQUAL(0, open.accepted_count);

  open.connect_and_send_data(50001);

  CPPUNIT_ASSERT_EQUAL(1, open.accepted_count);
  CPPUNIT_ASSERT_EQUAL(uint64_t{}, open.manager.stats().refused_no_room);
}

void
test_utp_manager::test_silent_request_is_given_up() {
  m_main_thread->test_set_cached_time(0s);

  OpenManager open;

  open.send(packet_syn, 100, first_sequence_number, 0);
  open.send(packet_syn, 200, first_sequence_number, 0);
  poll_once();
  CPPUNIT_ASSERT_EQUAL(size_t{2}, open.manager.stream_count());

  // One gives up by itself.
  open.send(packet_reset, 101, first_sequence_number, 0);
  poll_once();

  m_main_thread->test_add_cached_time(1s);
  m_main_thread->test_process_events_without_cached_time();
  CPPUNIT_ASSERT_EQUAL(size_t{1}, open.manager.stream_count());

  m_main_thread->test_add_cached_time(30s);
  m_main_thread->test_process_events_without_cached_time();
  CPPUNIT_ASSERT_EQUAL(size_t{0}, open.manager.stream_count());
}

// As after the time of day was set back.
void
test_utp_manager::test_timers_run_when_the_scheduler_stands_still() {
  m_main_thread->test_set_cached_time(0s);

  OpenManager open;

  open.send(packet_syn, 100, first_sequence_number, 0);
  poll_once();
  CPPUNIT_ASSERT_EQUAL(size_t{1}, open.manager.stream_count());

  m_main_thread->test_add_cached_time(31s);
  std::this_thread::sleep_for(250ms);
  poll_once();

  CPPUNIT_ASSERT_EQUAL(size_t{0}, open.manager.stream_count());
}

// The other side of the test is on 127.0.0.1.
void
test_utp_manager::test_safe_mode_leaves_local_peers_to_tcp() {
  OpenManager open;
  open.open(torrent::UTP_MODE_SAFE);

  open.send(packet_syn, 100, first_sequence_number, 0);
  poll_once();
  poll_once();
  CPPUNIT_ASSERT_EQUAL(size_t{0}, open.manager.stream_count());
  CPPUNIT_ASSERT_EQUAL(packet_reset, open.receive_answer(100).value().type_and_version >> 4);

  open.open(torrent::UTP_MODE_FULL);
  open.send(packet_syn, 200, first_sequence_number, 0);
  poll_once();
  CPPUNIT_ASSERT_EQUAL(size_t{1}, open.manager.stream_count());
}

void
test_utp_manager::test_open_again_keeps_the_socket() {
  OpenManager open;

  open.send(packet_syn, 100, first_sequence_number, 0);
  open.open(torrent::UTP_MODE_FULL);
  poll_once();

  // The packet was waiting in the socket.
  CPPUNIT_ASSERT_EQUAL(size_t{1}, open.manager.stream_count());
}

void
test_utp_manager::test_packet_from_port_zero_is_dropped() {
#ifdef __GLIBC__
  OpenManager open;

  packets_come_from_port_zero = true;
  open.send(packet_syn, 100, first_sequence_number, 0);
  poll_once();
  packets_come_from_port_zero = false;

  CPPUNIT_ASSERT_EQUAL(size_t{0}, open.manager.stream_count());
  CPPUNIT_ASSERT_EQUAL(uint64_t{1}, open.manager.stats().recv_dropped);
#endif
}

#else

void test_utp_manager::test_flood_of_requests_leaves_room() {}
void test_utp_manager::test_silent_request_is_given_up() {}
void test_utp_manager::test_timers_run_when_the_scheduler_stands_still() {}
void test_utp_manager::test_safe_mode_leaves_local_peers_to_tcp() {}
void test_utp_manager::test_open_again_keeps_the_socket() {}
void test_utp_manager::test_packet_from_port_zero_is_dropped() {}

#endif
