// swarm: the peers around the client under test, and their tracker, in one process.
//
//   swarm --mode seed|leech --torrents FILE --peers N --per-torrent N --target ADDRESS:PORT --stats FILE [...]
//
// Every peer has an IPv4 address of its own (the namespace routes the whole network to itself, see runner.py), a TCP
// listener and a UDP socket on the same port, and speaks plain BEP 3 over TCP and over uTP. The uTP side is
// retransmission/libutp with one patch (0002: every write has its own array, without which the threads here share one),
// one sendto() a datagram, as today's clients send. rtorrent's own batching is not used on this side.
//
//   --mode seed   the peers have everything; the client under test finds them through the tracker and downloads.
//   --mode leech  the peers have nothing; each dials the client under test and downloads its torrents from it.
//
// All pieces of all torrents have the same bytes, so a peer needs one piece in memory, whatever the torrents' size. A
// client under test does not know that: it hashes, writes and reads every piece. A leeching peer compares every byte.
//
// FILE has one line a torrent: info hash in hex, piece length, total length.
#include <algorithm>
#include <arpa/inet.h>
#include <array>
#include <atomic>
#include <cerrno>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <fcntl.h>
#include <fstream>
#include <map>
#include <memory>
#include <mutex>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <random>
#include <set>
#include <sstream>
#include <string>
#include <sys/epoll.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <thread>
#include <unistd.h>
#include <unordered_map>
#include <vector>

#include <libutp/utp.h>

namespace {

constexpr uint32_t block_size = 16384;

struct Options {
  std::string mode{"seed"};
  std::string torrents;
  std::string stats;
  std::string target{"198.19.0.2:22000"};
  std::string network{"198.18.0.0"};
  std::string tracker{"198.19.0.1:6970"};
  unsigned    peers{100};
  unsigned    per_torrent{50};
  unsigned    threads{4};
  unsigned    port{6881};
  unsigned    pipeline{64};   // blocks a leeching peer asks for in advance
  double      peer_rate{0};   // bytes a second for each peer, 0 = no limit
  double      tcp_only{0};    // share of the peers without uTP
  double      utp_only{0};    // share of the peers no TCP connection reaches, and that open none
  unsigned    interval{30};   // of the tracker, seconds
  unsigned    retry{10};      // seconds before a leeching peer dials again
  double      ramp{0};        // seconds between the first dial of one leeching peer and that of the next
  unsigned    window_kib{1024};   // send and receive buffer of a uTP connection
  unsigned    times{1};       // how often a leeching peer asks for the whole torrent on one connection
} options;

struct Torrent {
  std::array<uint8_t, 20> hash;
  uint32_t                piece_length;
  uint64_t                length;
  uint32_t                pieces;
  std::vector<unsigned>   peers;
};

std::vector<Torrent>            torrents;
std::map<std::string, unsigned> torrent_by_hash;
std::vector<uint8_t>            piece_bytes;
std::atomic<bool>               stopping{false};

struct Counters {
  std::atomic<uint64_t> sent_tcp{0}, sent_utp{0}, received_tcp{0}, received_utp{0};
  std::atomic<int64_t>  open_tcp{0}, open_utp{0};
  std::atomic<uint64_t> opened_tcp{0}, opened_utp{0}, wrong_bytes{0}, complete{0}, failed_dials{0}, announces{0}, foreign{0};
} counters;

std::vector<std::atomic<uint64_t>> peer_bytes; // moved by each peer, in the direction of the mode

double
seconds_now() {
  timespec now;
  clock_gettime(CLOCK_MONOTONIC, &now);
  return now.tv_sec + now.tv_nsec / 1e9;
}

enum class Kind { both, tcp_only, utp_only };

Kind
kind_of(unsigned index) {
  // Spread over the whole range, so that every torrent gets its share of each kind.
  double place = (index * 0.6180339887498949) - uint64_t(index * 0.6180339887498949);

  if (place < options.tcp_only)
    return Kind::tcp_only;
  if (place < options.tcp_only + options.utp_only)
    return Kind::utp_only;
  return Kind::both;
}

// The lower half of the network for the peers TCP reaches, the upper half for the others: runner.py drops TCP to it.
uint32_t
address_of(unsigned index) {
  uint32_t base = ntohl(inet_addr(options.network.c_str()));
  return base + (kind_of(index) == Kind::utp_only ? 0x8000 : 0) + 256 + index;
}

sockaddr_in
socket_address(uint32_t address, uint16_t port) {
  sockaddr_in result{};
  result.sin_family      = AF_INET;
  result.sin_addr.s_addr = htonl(address);
  result.sin_port        = htons(port);
  return result;
}

sockaddr_in
parse_address(const std::string& text) {
  auto colon = text.find(':');
  return socket_address(ntohl(inet_addr(text.substr(0, colon).c_str())), std::stoi(text.substr(colon + 1)));
}

void
fail(const char* what) {
  fprintf(stderr, "swarm: %s: %s\n", what, strerror(errno));
  exit(1);
}

struct Worker;
struct Connection;

struct EpollTarget {
  enum class Type { udp, listener, connection } type;
  void* object;
};

struct Peer {
  unsigned                       index;
  Worker*                        worker;
  Kind                           kind;
  sockaddr_in                    address;
  int                            udp{-1};
  int                            listener{-1};
  utp_context*                   utp{nullptr};
  double                         tokens{0};
  EpollTarget                    udp_target, listener_target;
  std::map<unsigned, Connection*> by_torrent;
};

struct Connection {
  Peer*       peer;
  int         fd{-1};
  utp_socket* socket{nullptr};
  EpollTarget target;
  bool        dialled{false}, connected{false}, dead{false}, blocked{false}, choked{true}, handshaken{false}, sent_handshake{false};
  bool        wants_write_event{false};
  int         torrent{-1};

  std::vector<uint8_t> in;
  size_t               in_begin{0};
  std::string          control;

  // Sending blocks.
  struct Request {
    uint32_t piece, offset, length;
  };
  std::deque<Request>     requests;
  std::array<uint8_t, 13> header;
  Request                 current{};
  uint32_t                current_sent{0}; // of the header and the block
  bool                    has_current{false};

  // Receiving blocks.
  uint32_t payload_left{0}, payload_offset{0};
  uint64_t next_block{0}, blocks{0}, received_blocks{0}, first_block{0};
  unsigned outstanding{0};

  bool is_utp() const { return socket != nullptr; }
};

struct Dial {
  double   at;
  unsigned peer, torrent;
  bool     over_utp;

  bool operator<(const Dial& other) const { return at < other.at; }
};

struct Worker {
  int                                      epoll{-1};
  std::vector<std::unique_ptr<Peer>>       peers;
  std::set<Connection*>                    connections;
  std::vector<Connection*>                 dead;
  std::multiset<Dial>                      dials;
  std::map<unsigned, Peer*>                by_index;
  sockaddr_in                              target;
  std::mt19937                             random;
  std::vector<uint8_t>                     receive_buffer = std::vector<uint8_t>(1 << 18);

  void run();
  void open_peer(unsigned index);
  void read_udp(Peer* peer);
  void accept_tcp(Peer* peer);
  void watch(Connection* connection, bool write);
  void dial(const Dial& dial);
  void dial_failed(Connection* connection);
  void start(Connection* connection);
  void close(Connection* connection);
  void bury();
  void received(Connection* connection, const uint8_t* bytes, size_t length);
  bool parse(Connection* connection);
  void block_bytes(Connection* connection, const uint8_t* bytes, size_t length);
  void ask(Connection* connection);
  void pump(Connection* connection);
  void read_tcp(Connection* connection);
  size_t write(Connection* connection, const iovec* parts, int count);
  void   refill(double seconds);
};

void
set_buffers(int fd, int size) {
  setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &size, sizeof(size));
  setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &size, sizeof(size));
}

uint64
utp_read_callback(utp_callback_arguments* args) {
  auto connection = static_cast<Connection*>(utp_get_userdata(args->socket));
  if (connection != nullptr && !connection->dead)
    connection->peer->worker->received(connection, args->buf, args->len);
  utp_read_drained(args->socket);
  return 0;
}

uint64
utp_accept_callback(utp_callback_arguments* args) {
  auto peer       = static_cast<Peer*>(utp_context_get_userdata(args->context));
  auto connection = new Connection{.peer = peer};
  connection->socket = args->socket;
  utp_set_userdata(args->socket, connection);
  peer->worker->connections.insert(connection);
  peer->worker->start(connection);
  return 0;
}

uint64
utp_state_callback(utp_callback_arguments* args) {
  auto connection = static_cast<Connection*>(utp_get_userdata(args->socket));
  if (connection == nullptr || connection->dead)
    return 0;

  switch (args->state) {
  case UTP_STATE_CONNECT:
    connection->peer->worker->start(connection);
    break;
  case UTP_STATE_WRITABLE:
    connection->blocked = false;
    connection->peer->worker->pump(connection);
    break;
  case UTP_STATE_EOF:
    connection->peer->worker->close(connection);
    break;
  }
  return 0;
}

uint64
utp_error_callback(utp_callback_arguments* args) {
  auto connection = static_cast<Connection*>(utp_get_userdata(args->socket));
  if (connection == nullptr || connection->dead)
    return 0;
  if (!connection->connected)
    connection->peer->worker->dial_failed(connection);
  connection->peer->worker->close(connection);
  return 0;
}

uint64
utp_sendto_callback(utp_callback_arguments* args) {
  auto peer = static_cast<Peer*>(utp_context_get_userdata(args->context));
  sendto(peer->udp, args->buf, args->len, MSG_DONTWAIT, args->address, args->address_len);
  return 0;
}

void
Worker::open_peer(unsigned index) {
  auto peer     = std::make_unique<Peer>();
  peer->index   = index;
  peer->worker  = this;
  peer->kind    = kind_of(index);
  peer->address = socket_address(address_of(index), options.port);

  if (peer->kind != Kind::tcp_only) {
    peer->udp = socket(AF_INET, SOCK_DGRAM | SOCK_NONBLOCK, 0);
    set_buffers(peer->udp, options.window_kib << 10);
    if (bind(peer->udp, reinterpret_cast<sockaddr*>(&peer->address), sizeof(sockaddr_in)) != 0)
      fail("bind the UDP socket of a peer");

    peer->utp = utp_init(2);
    utp_context_set_userdata(peer->utp, peer.get());
    utp_context_set_option(peer->utp, UTP_SNDBUF, options.window_kib << 10);
    utp_context_set_option(peer->utp, UTP_RCVBUF, options.window_kib << 10);
    utp_set_callback(peer->utp, UTP_ON_READ, &utp_read_callback);
    utp_set_callback(peer->utp, UTP_ON_ACCEPT, &utp_accept_callback);
    utp_set_callback(peer->utp, UTP_ON_STATE_CHANGE, &utp_state_callback);
    utp_set_callback(peer->utp, UTP_ON_ERROR, &utp_error_callback);
    utp_set_callback(peer->utp, UTP_SENDTO, &utp_sendto_callback);

    peer->udp_target = {EpollTarget::Type::udp, peer.get()};
    epoll_event event{.events = EPOLLIN, .data = {.ptr = &peer->udp_target}};
    epoll_ctl(epoll, EPOLL_CTL_ADD, peer->udp, &event);
  }

  if (peer->kind != Kind::utp_only) {
    peer->listener = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);
    int on = 1;
    setsockopt(peer->listener, SOL_SOCKET, SO_REUSEADDR, &on, sizeof(on));
    if (bind(peer->listener, reinterpret_cast<sockaddr*>(&peer->address), sizeof(sockaddr_in)) != 0 || listen(peer->listener, 1024) != 0)
      fail("listen for a peer");

    peer->listener_target = {EpollTarget::Type::listener, peer.get()};
    epoll_event event{.events = EPOLLIN, .data = {.ptr = &peer->listener_target}};
    epoll_ctl(epoll, EPOLL_CTL_ADD, peer->listener, &event);
  }

  by_index[index] = peer.get();
  peers.push_back(std::move(peer));
}

void
Worker::read_udp(Peer* peer) {
  constexpr int batch = 32;
  static thread_local std::array<mmsghdr, batch>     messages;
  static thread_local std::array<iovec, batch>       parts;
  static thread_local std::array<sockaddr_in, batch> from;

  for (int round = 0; round < 8; round++) {
    for (int i = 0; i < batch; i++) {
      parts[i]    = {receive_buffer.data() + i * 2048, 2048};
      messages[i] = {};
      messages[i].msg_hdr = {.msg_name = &from[i], .msg_namelen = sizeof(sockaddr_in), .msg_iov = &parts[i], .msg_iovlen = 1};
    }

    int count = recvmmsg(peer->udp, messages.data(), batch, MSG_DONTWAIT, nullptr);
    for (int i = 0; i < count; i++)
      utp_process_udp(peer->utp, static_cast<uint8_t*>(parts[i].iov_base), messages[i].msg_len, reinterpret_cast<sockaddr*>(&from[i]), sizeof(sockaddr_in));
    if (count < batch)
      break;
  }
  utp_issue_deferred_acks(peer->utp);
}

void
Worker::watch(Connection* connection, bool write) {
  if (connection->wants_write_event == write)
    return;
  connection->wants_write_event = write;
  epoll_event event{.events = write ? uint32_t(EPOLLIN) | EPOLLOUT : uint32_t(EPOLLIN), .data = {.ptr = &connection->target}};
  epoll_ctl(epoll, EPOLL_CTL_MOD, connection->fd, &event);
}

void
Worker::accept_tcp(Peer* peer) {
  while (true) {
    int fd = accept4(peer->listener, nullptr, nullptr, SOCK_NONBLOCK);
    if (fd < 0)
      return;

    auto connection    = new Connection{.peer = peer};
    connection->fd     = fd;
    connection->target = {EpollTarget::Type::connection, connection};
    epoll_event event{.events = EPOLLIN, .data = {.ptr = &connection->target}};
    epoll_ctl(epoll, EPOLL_CTL_ADD, fd, &event);
    connections.insert(connection);
    start(connection);
  }
}

void
Worker::dial(const Dial& dial) {
  auto peer = by_index[dial.peer];
  if (peer->by_torrent.count(dial.torrent))
    return;

  auto connection     = new Connection{.peer = peer};
  connection->dialled = true;
  connection->torrent = dial.torrent;
  connections.insert(connection);
  peer->by_torrent[dial.torrent] = connection;

  if (dial.over_utp) {
    connection->socket = utp_create_socket(peer->utp);
    utp_set_userdata(connection->socket, connection);
    utp_connect(connection->socket, reinterpret_cast<const sockaddr*>(&target), sizeof(target));
    return;
  }

  connection->fd   = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);
  auto from        = peer->address;
  from.sin_port    = 0;
  int on           = 1;
  setsockopt(connection->fd, SOL_IP, IP_BIND_ADDRESS_NO_PORT, &on, sizeof(on));
  bind(connection->fd, reinterpret_cast<sockaddr*>(&from), sizeof(from));
  connection->target            = {EpollTarget::Type::connection, connection};
  connection->wants_write_event = true;
  epoll_event event{.events = EPOLLIN | EPOLLOUT, .data = {.ptr = &connection->target}};
  epoll_ctl(epoll, EPOLL_CTL_ADD, connection->fd, &event);

  if (connect(connection->fd, reinterpret_cast<const sockaddr*>(&target), sizeof(target)) != 0 && errno != EINPROGRESS) {
    dial_failed(connection);
    close(connection);
  }
}

// uTP first, TCP at once when uTP is refused or silent, the way qBittorrent and Transmission dial.
void
Worker::dial_failed(Connection* connection) {
  if (!connection->dialled)
    return;
  counters.failed_dials++;

  bool was_utp = connection->is_utp();
  if (was_utp && connection->peer->kind == Kind::both)
    dials.insert({seconds_now(), connection->peer->index, unsigned(connection->torrent), false});
  else
    dials.insert({seconds_now() + options.retry, connection->peer->index, unsigned(connection->torrent), connection->peer->kind != Kind::tcp_only});
}

void
Worker::start(Connection* connection) {
  connection->connected = true;
  (connection->is_utp() ? counters.open_utp : counters.open_tcp)++;
  (connection->is_utp() ? counters.opened_utp : counters.opened_tcp)++;

  auto send_handshake = [connection] {
    connection->sent_handshake = true;
    connection->control += '\x13';
    connection->control += "BitTorrent protocol";
    connection->control.append(8, '\0');
    connection->control.append(reinterpret_cast<const char*>(torrents[connection->torrent].hash.data()), 20);
    char id[21];
    snprintf(id, sizeof(id), "-SW0001-%012u", connection->peer->index);
    connection->control.append(id, 20);
  };

  if (connection->dialled) {
    send_handshake();
    pump(connection);
  }
}

void
Worker::close(Connection* connection) {
  if (connection->dead)
    return;
  connection->dead = true;
  dead.push_back(connection);

  if (connection->connected)
    (connection->is_utp() ? counters.open_utp : counters.open_tcp)--;

  if (connection->torrent >= 0) {
    auto itr = connection->peer->by_torrent.find(connection->torrent);
    if (itr != connection->peer->by_torrent.end() && itr->second == connection) {
      connection->peer->by_torrent.erase(itr);

      bool unfinished = options.mode == "leech" && connection->connected && connection->received_blocks < connection->blocks;
      if (unfinished || (options.mode == "leech" && connection->connected && connection->blocks == 0))
        dials.insert({seconds_now() + options.retry, connection->peer->index, unsigned(connection->torrent), connection->peer->kind != Kind::tcp_only});
    }
  }
}

void
Worker::bury() {
  for (auto connection : dead) {
    connections.erase(connection);
    if (connection->socket != nullptr) {
      utp_set_userdata(connection->socket, nullptr);
      utp_close(connection->socket);
    } else if (connection->fd >= 0) {
      ::close(connection->fd);
    }
    delete connection;
  }
  dead.clear();
}

uint32_t
get32(const uint8_t* bytes) {
  uint32_t value;
  memcpy(&value, bytes, 4);
  return ntohl(value);
}

void
put32(std::string& out, uint32_t value) {
  value = htonl(value);
  out.append(reinterpret_cast<const char*>(&value), 4);
}

void
Worker::received(Connection* connection, const uint8_t* bytes, size_t length) {
  // The bytes of a block are compared where they arrived; only the messages around them are gathered.
  while (length != 0 && !connection->dead) {
    if (connection->payload_left != 0 && connection->in.size() == connection->in_begin) {
      auto taken = std::min<size_t>(length, connection->payload_left);
      block_bytes(connection, bytes, taken);
      bytes += taken;
      length -= taken;
      continue;
    }

    // Up to the next header and no further, so that the block behind it is not copied.
    auto taken = std::min<size_t>(length, options.mode == "leech" && connection->handshaken ? 13 : 16384);
    connection->in.insert(connection->in.end(), bytes, bytes + taken);
    bytes += taken;
    length -= taken;
    while (!connection->dead && parse(connection))
      ;
    if (connection->in_begin == connection->in.size()) {
      connection->in.clear();
      connection->in_begin = 0;
    }
  }
  if (!connection->dead)
    pump(connection);
}

// One step of the messages gathered in connection->in; false when more bytes are needed.
bool
Worker::parse(Connection* connection) {
  auto bytes = connection->in.data() + connection->in_begin;
  auto left  = connection->in.size() - connection->in_begin;

  if (connection->payload_left != 0) {
    auto taken = std::min<size_t>(left, connection->payload_left);
    if (taken == 0)
      return false;
    block_bytes(connection, bytes, taken);
    connection->in_begin += taken;
    return true;
  }

  if (!connection->handshaken) {
    if (left < 48)
      return false;
    if (bytes[0] != 19 || memcmp(bytes + 1, "BitTorrent protocol", 19) != 0) {
      counters.foreign++; // an encrypted handshake: the peers speak plain BEP 3 only
      close(connection);
      return false;
    }
    if (left < 68)
      return false;

    auto itr = torrent_by_hash.find(std::string(reinterpret_cast<const char*>(bytes) + 28, 20));
    if (itr == torrent_by_hash.end()) {
      close(connection);
      return false;
    }

    connection->in_begin += 68;
    connection->handshaken = true;

    if (!connection->dialled) {
      if (connection->peer->by_torrent.count(itr->second)) {
        close(connection);
        return false;
      }
      connection->torrent                       = itr->second;
      connection->peer->by_torrent[itr->second] = connection;
      connection->control += '\x13';
      connection->control += "BitTorrent protocol";
      connection->control.append(8, '\0');
      connection->control.append(reinterpret_cast<const char*>(torrents[connection->torrent].hash.data()), 20);
      char id[21];
      snprintf(id, sizeof(id), "-SW0001-%012u", connection->peer->index);
      connection->control.append(id, 20);
    }

    auto& torrent = torrents[connection->torrent];
    if (options.mode == "seed") {
      std::string bitfield((torrent.pieces + 7) / 8, '\xff');
      if (torrent.pieces % 8)
        bitfield.back() = char(0xff << (8 - torrent.pieces % 8));
      put32(connection->control, 1 + bitfield.size());
      connection->control += '\x05';
      connection->control += bitfield;
    } else {
      connection->blocks      = (torrent.length + block_size - 1) / block_size * options.times;
      connection->first_block = (random() % torrent.pieces) * uint64_t(torrent.piece_length / block_size);
      put32(connection->control, 1);
      connection->control += '\x02'; // interested
    }
    return true;
  }

  if (left < 4)
    return false;
  uint32_t length = get32(bytes);
  if (length == 0) {
    connection->in_begin += 4;
    return true;
  }
  if (left < 5)
    return false;

  uint8_t type = bytes[4];
  if (type == 7) { // a block
    if (left < 13)
      return false;
    uint32_t offset = get32(bytes + 9);
    connection->payload_left   = length - 9;
    connection->payload_offset = offset;
    connection->in_begin += 13;
    return true;
  }

  if (left < 4 + length)
    return false;
  connection->in_begin += 4 + length;

  switch (type) {
  case 0: // choke
    connection->choked      = true;
    connection->next_block -= connection->outstanding;
    connection->outstanding = 0;
    break;
  case 1: // unchoke
    connection->choked = false;
    break;
  case 2: // interested
    if (options.mode == "seed") {
      put32(connection->control, 1);
      connection->control += '\x01';
    }
    break;
  case 6: // request
    if (options.mode == "seed")
      connection->requests.push_back({get32(bytes + 5), get32(bytes + 9), get32(bytes + 13)});
    break;
  case 8: // cancel
    for (auto itr = connection->requests.begin(); itr != connection->requests.end(); ++itr)
      if (itr->piece == get32(bytes + 5) && itr->offset == get32(bytes + 9)) {
        connection->requests.erase(itr);
        break;
      }
    break;
  }
  return true;
}

void
Worker::block_bytes(Connection* connection, const uint8_t* bytes, size_t length) {
  if (memcmp(bytes, piece_bytes.data() + connection->payload_offset, length) != 0)
    counters.wrong_bytes += length;

  connection->payload_offset += length;
  connection->payload_left -= length;
  (connection->is_utp() ? counters.received_utp : counters.received_tcp) += length;
  peer_bytes[connection->peer->index] += length;

  if (connection->payload_left != 0)
    return;

  connection->received_blocks++;
  if (connection->outstanding != 0)
    connection->outstanding--;
  if (connection->received_blocks == connection->blocks) {
    counters.complete++;
    close(connection);
  }
}

// The requests of a leeching peer: in order from a random piece, round the end, a fixed number in advance.
void
Worker::ask(Connection* connection) {
  auto& torrent = torrents[connection->torrent];

  while (!connection->choked && connection->outstanding < options.pipeline && connection->next_block < connection->blocks) {
    if (options.peer_rate != 0 && connection->peer->tokens <= 0)
      return;

    uint64_t begin  = (connection->first_block + connection->next_block) % (connection->blocks / options.times) * block_size;
    uint32_t length = std::min<uint64_t>(block_size, torrent.length - begin);
    put32(connection->control, 13);
    connection->control += '\x06';
    put32(connection->control, begin / torrent.piece_length);
    put32(connection->control, begin % torrent.piece_length);
    put32(connection->control, length);
    connection->next_block++;
    connection->outstanding++;
    connection->peer->tokens -= length;
  }
}

size_t
Worker::write(Connection* connection, const iovec* parts, int count) {
  ssize_t result;

  if (connection->is_utp()) {
    std::array<utp_iovec, 2> utp_parts;
    for (int i = 0; i < count; i++)
      utp_parts[i] = {parts[i].iov_base, parts[i].iov_len};
    result = utp_writev(connection->socket, utp_parts.data(), count);
  } else {
    result = ::writev(connection->fd, parts, count);
    if (result < 0 && errno != EAGAIN) {
      close(connection);
      return 0;
    }
  }

  size_t wanted = 0;
  for (int i = 0; i < count; i++)
    wanted += parts[i].iov_len;
  if (result < ssize_t(wanted)) {
    connection->blocked = true;
    if (!connection->is_utp())
      watch(connection, true);
  }
  return std::max<ssize_t>(result, 0);
}

void
Worker::pump(Connection* connection) {
  if (connection->dead || !connection->connected)
    return;
  if (options.mode == "leech" && connection->handshaken)
    ask(connection);

  while (!connection->blocked && !connection->dead) {
    if (connection->has_current) {
      iovec parts[2];
      int   count = 0;
      if (connection->current_sent < 13)
        parts[count++] = {connection->header.data() + connection->current_sent, 13 - connection->current_sent};
      uint32_t sent_of_block = connection->current_sent < 13 ? 0 : connection->current_sent - 13;
      parts[count++]         = {piece_bytes.data() + connection->current.offset + sent_of_block, connection->current.length - sent_of_block};

      auto sent = write(connection, parts, count);
      connection->current_sent += sent;
      (connection->is_utp() ? counters.sent_utp : counters.sent_tcp) += sent;
      peer_bytes[connection->peer->index] += sent;
      if (connection->current_sent == 13 + connection->current.length)
        connection->has_current = false;
      continue;
    }

    if (!connection->control.empty()) {
      iovec part{connection->control.data(), connection->control.size()};
      auto  sent = write(connection, &part, 1);
      connection->control.erase(0, sent);
      continue;
    }

    if (connection->requests.empty() || (options.peer_rate != 0 && connection->peer->tokens <= 0))
      return;

    auto request = connection->requests.front();
    connection->requests.pop_front();
    if (uint64_t(request.offset) + request.length > piece_bytes.size() || request.length > (1 << 17)) {
      close(connection);
      return;
    }

    std::string header;
    put32(header, 9 + request.length);
    header += '\x07';
    put32(header, request.piece);
    put32(header, request.offset);
    std::copy(header.begin(), header.end(), connection->header.begin());
    connection->current      = request;
    connection->current_sent = 0;
    connection->has_current  = true;
    connection->peer->tokens -= request.length;
  }
}

void
Worker::read_tcp(Connection* connection) {
  for (int round = 0; round < 4 && !connection->dead; round++) {
    auto length = recv(connection->fd, receive_buffer.data(), receive_buffer.size(), 0);
    if (length > 0) {
      received(connection, receive_buffer.data(), length);
      if (size_t(length) < receive_buffer.size())
        return;
      continue;
    }
    if (length < 0 && errno == EAGAIN)
      return;
    if (!connection->connected)
      dial_failed(connection);
    close(connection);
  }
}

void
Worker::refill(double seconds) {
  if (options.peer_rate == 0)
    return;
  double most = std::max(options.peer_rate * 0.1, 2.0 * block_size);
  for (auto& peer : peers) {
    bool was_empty = peer->tokens <= 0;
    peer->tokens   = std::min(most, peer->tokens + options.peer_rate * seconds);
    if (!was_empty || peer->tokens <= 0)
      continue;
    // Begin at another connection every time, or the first torrent takes the whole rate.
    auto count = peer->by_torrent.size();
    if (count == 0)
      continue;
    auto itr = std::next(peer->by_torrent.begin(), random() % count);
    std::vector<Connection*> turn;
    for (size_t i = 0; i < count; i++) {
      turn.push_back(itr->second);
      if (++itr == peer->by_torrent.end())
        itr = peer->by_torrent.begin();
    }
    for (auto connection : turn)
      if (!connection->dead && !connection->blocked && peer->tokens > 0)
        pump(connection);
  }
}

void
Worker::run() {
  std::array<epoll_event, 256> events;
  double                       last_refill = seconds_now(), last_timeouts = last_refill;

  while (!stopping) {
    int count = epoll_wait(epoll, events.data(), events.size(), 10);

    for (int i = 0; i < count; i++) {
      auto target = static_cast<EpollTarget*>(events[i].data.ptr);
      switch (target->type) {
      case EpollTarget::Type::udp:
        read_udp(static_cast<Peer*>(target->object));
        break;
      case EpollTarget::Type::listener:
        accept_tcp(static_cast<Peer*>(target->object));
        break;
      case EpollTarget::Type::connection: {
        auto connection = static_cast<Connection*>(target->object);
        if (connection->dead)
          break;
        if (!connection->connected && (events[i].events & (EPOLLOUT | EPOLLERR | EPOLLHUP))) {
          int       error  = 0;
          socklen_t length = sizeof(error);
          getsockopt(connection->fd, SOL_SOCKET, SO_ERROR, &error, &length);
          if (error != 0) {
            dial_failed(connection);
            close(connection);
            break;
          }
          int on = 1;
          setsockopt(connection->fd, IPPROTO_TCP, TCP_NODELAY, &on, sizeof(on));
          watch(connection, false);
          start(connection);
          break;
        }
        if (events[i].events & EPOLLOUT) {
          connection->blocked = false;
          watch(connection, false);
          pump(connection);
        }
        if (!connection->dead && (events[i].events & (EPOLLIN | EPOLLERR | EPOLLHUP)))
          read_tcp(connection);
        break;
      }
      }
    }
    bury();

    double now = seconds_now();
    if (now - last_refill >= 0.01) {
      refill(now - last_refill);
      last_refill = now;
    }
    if (now - last_timeouts >= 0.05) {
      last_timeouts = now;
      for (auto& peer : peers)
        if (peer->utp != nullptr)
          utp_check_timeouts(peer->utp);
    }
    while (!dials.empty() && dials.begin()->at <= now) {
      auto next = *dials.begin();
      dials.erase(dials.begin());
      dial(next);
    }
    bury();
  }
}

void
serve_tracker() {
  auto address  = parse_address(options.tracker);
  int  listener = socket(AF_INET, SOCK_STREAM, 0);
  int  on       = 1;
  setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &on, sizeof(on));
  if (bind(listener, reinterpret_cast<sockaddr*>(&address), sizeof(address)) != 0 || listen(listener, 4096) != 0)
    fail("listen as the tracker");
  timeval wait{.tv_sec = 1, .tv_usec = 0};
  setsockopt(listener, SOL_SOCKET, SO_RCVTIMEO, &wait, sizeof(wait));
  std::mt19937 random(1);

  while (!stopping) {
    int fd = accept(listener, nullptr, nullptr);
    if (fd < 0)
      continue;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &wait, sizeof(wait));

    std::string request;
    char        buffer[4096];
    while (request.find("\r\n\r\n") == std::string::npos) {
      auto length = recv(fd, buffer, sizeof(buffer), 0);
      if (length <= 0)
        break;
      request.append(buffer, length);
    }

    std::string hash;
    size_t      wanted = 50;
    if (auto at = request.find("info_hash="); at != std::string::npos)
      for (at += 10; at < request.size() && request[at] != '&' && request[at] != ' '; at++) {
        if (request[at] == '%' && at + 2 < request.size()) {
          hash += char(std::stoi(request.substr(at + 1, 2), nullptr, 16));
          at += 2;
        } else {
          hash += request[at];
        }
      }
    if (auto at = request.find("numwant="); at != std::string::npos)
      wanted = std::clamp(atoi(request.c_str() + at + 8), 0, 200);

    std::string peers;
    auto        itr = torrent_by_hash.find(hash);
    if (itr != torrent_by_hash.end() && options.mode == "seed" && request.find("event=stopped") == std::string::npos) {
      auto list = torrents[itr->second].peers;
      std::shuffle(list.begin(), list.end(), random);
      list.resize(std::min(list.size(), wanted));
      for (auto index : list) {
        put32(peers, address_of(index));
        uint16_t port = htons(options.port);
        peers.append(reinterpret_cast<const char*>(&port), 2);
      }
    }
    counters.announces++;

    auto members = itr == torrent_by_hash.end() ? 0 : torrents[itr->second].peers.size();
    std::ostringstream body, answer;
    body << "d8:completei" << (options.mode == "seed" ? members : 1) << "e10:incompletei" << (options.mode == "seed" ? 1 : members)
         << "e8:intervali" << options.interval << "e12:min intervali" << options.interval << "e5:peers" << peers.size() << ":" << peers << "e";
    answer << "HTTP/1.0 200 OK\r\nContent-Type: text/plain\r\nContent-Length: " << body.str().size() << "\r\nConnection: close\r\n\r\n" << body.str();
    auto text = answer.str();
    send(fd, text.data(), text.size(), MSG_NOSIGNAL);
    ::close(fd);
  }
}

void
write_stats(std::ofstream& out, double since) {
  rusage usage{};
  getrusage(RUSAGE_SELF, &usage);
  double   cpu    = usage.ru_utime.tv_sec + usage.ru_stime.tv_sec + (usage.ru_utime.tv_usec + usage.ru_stime.tv_usec) / 1e6;
  unsigned served = 0, served_utp_only = 0, utp_only = 0;
  for (unsigned i = 0; i < options.peers; i++) {
    bool has_bytes = peer_bytes[i] != 0;
    served += has_bytes;
    if (kind_of(i) == Kind::utp_only) {
      utp_only++;
      served_utp_only += has_bytes;
    }
  }
  out << "{\"at\": " << seconds_now() - since << ", \"sent_tcp\": " << counters.sent_tcp << ", \"sent_utp\": " << counters.sent_utp
      << ", \"received_tcp\": " << counters.received_tcp << ", \"received_utp\": " << counters.received_utp
      << ", \"open_tcp\": " << counters.open_tcp << ", \"open_utp\": " << counters.open_utp << ", \"opened_tcp\": " << counters.opened_tcp
      << ", \"opened_utp\": " << counters.opened_utp << ", \"failed_dials\": " << counters.failed_dials << ", \"complete\": " << counters.complete
      << ", \"wrong_bytes\": " << counters.wrong_bytes << ", \"foreign\": " << counters.foreign << ", \"announces\": " << counters.announces
      << ", \"peers_served\": " << served << ", \"utp_only\": " << utp_only << ", \"utp_only_served\": " << served_utp_only << ", \"cpu\": " << cpu << "}"
      << std::endl;
}

// What the connections still open at the end wait for, one line each: a client that leaves a peer behind shows here.
void
report_open(const Worker& worker) {
  for (auto connection : worker.connections)
    fprintf(stderr,
            "open at the end: peer %u torrent %d %s connected %d handshaken %d choked %d blocked %d outstanding %u asked %llu "
            "received %llu of %llu unsent %zu block_left %u requests %zu\n",
            connection->peer->index, connection->torrent, connection->is_utp() ? "utp" : "tcp", connection->connected, connection->handshaken,
            connection->choked, connection->blocked, connection->outstanding, (unsigned long long)connection->next_block,
            (unsigned long long)connection->received_blocks, (unsigned long long)connection->blocks, connection->control.size(),
            connection->payload_left, connection->requests.size());
}

void
parse_options(int argc, char** argv) {
  std::map<std::string, std::string*> texts{{"--mode", &options.mode}, {"--torrents", &options.torrents}, {"--stats", &options.stats},
                                            {"--target", &options.target}, {"--network", &options.network}, {"--tracker", &options.tracker}};
  std::map<std::string, unsigned*>    numbers{{"--peers", &options.peers}, {"--per-torrent", &options.per_torrent}, {"--threads", &options.threads},
                                              {"--port", &options.port}, {"--pipeline", &options.pipeline}, {"--interval", &options.interval},
                                              {"--retry", &options.retry}, {"--times", &options.times},
                                              {"--window-kib", &options.window_kib}};
  std::map<std::string, double*>      shares{{"--peer-rate", &options.peer_rate}, {"--tcp-only", &options.tcp_only}, {"--utp-only", &options.utp_only},
                                            {"--ramp", &options.ramp}};

  for (int i = 1; i + 1 < argc; i += 2) {
    if (auto text = texts.find(argv[i]); text != texts.end())
      *text->second = argv[i + 1];
    else if (auto number = numbers.find(argv[i]); number != numbers.end())
      *number->second = std::stoul(argv[i + 1]);
    else if (auto share = shares.find(argv[i]); share != shares.end())
      *share->second = std::stod(argv[i + 1]);
    else {
      fprintf(stderr, "swarm: no option %s\n", argv[i]);
      exit(2);
    }
  }
}

} // namespace

int
main(int argc, char** argv) {
  parse_options(argc, argv);
  signal(SIGPIPE, SIG_IGN);
  signal(SIGTERM, [](int) { stopping = true; });
  signal(SIGINT, [](int) { stopping = true; });

  rlimit files{};
  getrlimit(RLIMIT_NOFILE, &files);
  files.rlim_cur = files.rlim_max;
  setrlimit(RLIMIT_NOFILE, &files);

  std::ifstream list(options.torrents);
  std::string   hash;
  Torrent       torrent{};
  uint32_t      longest = 0;
  while (list >> hash >> torrent.piece_length >> torrent.length) {
    for (int i = 0; i < 20; i++)
      torrent.hash[i] = std::stoi(hash.substr(i * 2, 2), nullptr, 16);
    torrent.pieces = (torrent.length + torrent.piece_length - 1) / torrent.piece_length;
    longest        = std::max(longest, torrent.piece_length);

    auto number = torrents.size();
    torrent.peers.clear();
    for (unsigned i = 0; i < std::min(options.per_torrent, options.peers); i++)
      torrent.peers.push_back((number * options.per_torrent + i) % options.peers);
    torrent_by_hash[std::string(reinterpret_cast<char*>(torrent.hash.data()), 20)] = number;
    torrents.push_back(torrent);
  }
  if (torrents.empty()) {
    fprintf(stderr, "swarm: no torrents in %s\n", options.torrents.c_str());
    return 2;
  }

  // The same bytes as runner.py writes: a 32-bit xorshift sequence.
  piece_bytes.resize(longest);
  uint32_t state = 2463534242;
  for (size_t i = 0; i + 4 <= piece_bytes.size(); i += 4) {
    state ^= state << 13;
    state ^= state >> 17;
    state ^= state << 5;
    memcpy(piece_bytes.data() + i, &state, 4);
  }

  peer_bytes = std::vector<std::atomic<uint64_t>>(options.peers);
  std::vector<std::unique_ptr<Worker>> workers;
  for (unsigned i = 0; i < options.threads; i++) {
    workers.push_back(std::make_unique<Worker>());
    workers.back()->epoll  = epoll_create1(0);
    workers.back()->target = parse_address(options.target);
    workers.back()->random.seed(i + 1);
  }
  for (unsigned i = 0; i < options.peers; i++)
    workers[i % options.threads]->open_peer(i);

  if (options.mode == "leech") {
    double at = seconds_now() + 0.2;
    for (unsigned number = 0; number < torrents.size(); number++)
      for (auto peer : torrents[number].peers) {
        workers[peer % options.threads]->dials.insert({at + peer * options.ramp, peer, number, kind_of(peer) != Kind::tcp_only});
        at += 0.001;
      }
  }

  std::thread              tracker(serve_tracker);
  std::vector<std::thread> threads;
  for (auto& worker : workers)
    threads.emplace_back([&worker] { worker->run(); });

  std::ofstream out(options.stats, std::ios::app);
  double        since = seconds_now();
  puts("ready");
  fflush(stdout);
  while (!stopping) {
    for (int i = 0; i < 5 && !stopping; i++)
      usleep(100000);
    write_stats(out, since);
  }
  for (auto& thread : threads)
    thread.join();
  tracker.join();
  write_stats(out, since);
  for (auto& worker : workers)
    report_open(*worker);
  _exit(0);
}
