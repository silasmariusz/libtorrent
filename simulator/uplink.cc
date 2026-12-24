// One uploader with many uTP connections behind one home uplink, on a virtual clock.
//
// The uploader's context holds all connections. They send through one FIFO queue of the uplink; the
// receivers answer over a path that only adds delay. The program prints what a ping through that
// queue would see.
//
// Options, each as name=value:
//   rate Mbit/s, rtt ms, queue packets of 1500 bytes, seconds, seed
//   peers, every (seconds between two new peers), spread (ms, largest extra round trip of a peer)
//   target (us, each connection's own delay target), shared (us, target of the shared window; 0 = off)
//   buffer (MiB, send and receive buffer of a connection), chunk (bytes per write)
//   loss (percent of the data packets; the same seed loses the same packet numbers)
//   call (Mbit/s of a call beside the upload), tcp_from and tcp_to (seconds, another device's TCP Reno upload)
//   drift (us per second between the two clocks), turn (us the uploader's program is busy after each read)
//   later=1 (write after the callback has returned, as rtorrent does)
//   step (seconds; prints one line for each step)
//
// Copyright (c) Silas, Mariusz Grzybacz
#include <algorithm>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <libutp/utp.h>
#include <map>
#include <netinet/in.h>
#include <queue>
#include <string>
#include <sys/socket.h>
#include <vector>

typedef unsigned long long u64;

static u64 g_now = 1000000000ull; // microseconds
static u64 const g_start = g_now;

struct Options {
  double rate = 20, rtt = 50, call = 0, seconds = 40, step = 0, tcp_from = 0, tcp_to = 0, spread = 0, every = 0,
         drift = 0;
  int queue = 1000, peers = 10, target = 100000, shared = 0, chunk = 64 << 10, turn_us = 0, later = 0, buffer = 6;
  double loss = 0; // percent of the data packets, by packet number and seed
  unsigned seed = 1;
} options;

enum PacketKind { TO_RECEIVER, TO_UPLOADER, OTHER_TCP, OTHER_TCP_LOST };

struct Packet {
  std::vector<unsigned char> data;
  sockaddr_in from, to;
  PacketKind kind;
  u64 number;
  double delay_us;
};
struct Event {
  u64 at, order;
  Packet* packet;
  bool operator<(Event const& other) const { return at != other.at ? at > other.at : order > other.order; }
};
static std::priority_queue<Event> g_events;
static u64 g_order;

static utp_context *g_up, *g_down;
static sockaddr_in g_up_address;

// The uplink.
static double g_link_free; // when its last queued byte has left, us
static u64 g_dropped, g_packets, g_bytes, g_small, g_other_dropped;

static double queue_us() { return std::max(0.0, g_link_free - double(g_now)); }

static bool through_uplink(size_t size, double& leaves) {
  double bytes_per_us = options.rate / 8;
  if (queue_us() * bytes_per_us + size > double(options.queue) * 1500) return false;
  g_link_free = std::max(g_link_free, double(g_now)) + size / bytes_per_us;
  leaves = g_link_free;
  return true;
}

static void deliver(Packet* packet, double at) { g_events.push({u64(at + 0.999), ++g_order, packet}); }

// The path loses the same packet numbers for the same seed, whatever the library draws.
static u64 g_loss_state, g_next_loss = ~0ull, g_lost;
static double loss_random() {
  g_loss_state += 0x9e3779b97f4a7c15ull;
  u64 z = g_loss_state;
  z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ull, z = (z ^ (z >> 27)) * 0x94d049bb133111ebull;
  return double((z ^ (z >> 31)) >> 11) / 9007199254740992.0;
}
static void draw_next_loss() { g_next_loss = g_packets + 1 + u64(-log(1 - loss_random()) * 100 / options.loss); }

static unsigned g_random = 1;
static unsigned next_random() { return g_random = g_random * 1103515245u + 12345u; }

struct Receiver {
  double extra = 0;
  u64 bytes = 0;
};
static std::vector<Receiver> g_receivers;
static int receiver_of(sockaddr_in const& address) { return ntohs(address.sin_port) - 10000; }

static uint64 on_sendto(utp_callback_arguments* a) {
  sockaddr_in const* to = (sockaddr_in const*)a->address;
  Packet* p = new Packet;
  p->data.assign(a->buf, a->buf + a->len);
  p->to = *to;
  size_t const size = a->len + 28;
  if (a->context == g_up) {
    p->from = g_up_address;
    // The receivers share one context: each sees the uploader at a port of its own, or two
    // connections with the same id would be one.
    p->from.sin_port = htons(20000 + receiver_of(*to));
    p->kind = TO_RECEIVER;
    double leaves;
    g_packets++;
    g_bytes += size;
    if (size < 200) g_small++;
    if (g_packets >= g_next_loss) {
      if (!g_lost) printf("  first loss at %.2f s\n", (g_now - g_start) / 1e6);
      g_lost++;
      draw_next_loss();
      delete p;
      return 0;
    }
    if (!through_uplink(size, leaves)) {
      g_dropped++;
      delete p;
      return 0;
    }
    deliver(p, leaves + (options.rtt * 1000 + g_receivers[receiver_of(*to)].extra) / 2);
  } else {
    p->from = *to; // set below
    p->kind = TO_UPLOADER;
    int const who = ntohs(to->sin_port) - 20000;
    p->from.sin_addr.s_addr = htonl(0xc6120001);
    p->from.sin_port = htons(10000 + who);
    deliver(p, g_now + (options.rtt * 1000 + g_receivers[who].extra) / 2);
  }
  return 0;
}

static uint64 on_ms(utp_callback_arguments*) { return g_now / 1000; }
static uint64 on_us(utp_callback_arguments* a) {
  return a->context == g_up ? g_now : g_now + 777777777ull + u64(options.drift * (g_now - g_start) / 1e6);
}
static uint64 on_random(utp_callback_arguments*) { return next_random() >> 8; }

static std::vector<unsigned char> g_data;
static void write_all(utp_socket* s) {
  while (utp_write(s, g_data.data(), g_data.size()) == ssize_t(g_data.size())) {
  }
}
static std::vector<utp_socket*> g_writable; // with later=1 the program writes after the callback, as rtorrent does

// What a program does after it has read: write, then let the library answer, until nobody asks.
static void write_and_answer() {
  do {
    std::vector<utp_socket*> ready;
    ready.swap(g_writable);
    for (utp_socket* s : ready)
      write_all(s);
    utp_issue_deferred_acks(g_up);
  } while (!g_writable.empty());
}
static uint64 on_state(utp_callback_arguments* a) {
  if (a->context == g_up && (a->state == UTP_STATE_WRITABLE || a->state == UTP_STATE_CONNECT)) {
    if (options.later)
      g_writable.push_back(a->socket);
    else
      write_all(a->socket);
  }
  return 0;
}
static uint64 on_accept(utp_callback_arguments* a) {
  sockaddr_in uploader;
  socklen_t size = sizeof uploader;
  utp_getpeername(a->socket, (sockaddr*)&uploader, &size);
  utp_set_userdata(a->socket, (void*)(size_t)(ntohs(uploader.sin_port) - 20000 + 1));
  return 0;
}
static uint64 on_read(utp_callback_arguments* a) {
  int const who = int((size_t)utp_get_userdata(a->socket)) - 1;
  if (a->context == g_down && who >= 0) g_receivers[who].bytes += a->len;
  utp_read_drained(a->socket);
  return 0;
}
static uint64 on_error(utp_callback_arguments* a) {
  static int shown;
  if (shown++ < 5) printf("error %d at %.1f s\n", a->error_code, (g_now - g_start) / 1e6);
  return 0;
}
static uint64 on_read_size(utp_callback_arguments*) { return 0; }

static utp_context* make_context() {
  utp_context* c = utp_init(2);
  utp_set_callback(c, UTP_SENDTO, on_sendto);
  utp_set_callback(c, UTP_GET_MILLISECONDS, on_ms);
  utp_set_callback(c, UTP_GET_MICROSECONDS, on_us);
  utp_set_callback(c, UTP_GET_RANDOM, on_random);
  utp_set_callback(c, UTP_ON_STATE_CHANGE, on_state);
  utp_set_callback(c, UTP_ON_ACCEPT, on_accept);
  utp_set_callback(c, UTP_ON_READ, on_read);
  utp_set_callback(c, UTP_ON_ERROR, on_error);
  utp_set_callback(c, UTP_GET_READ_BUFFER_SIZE, on_read_size);
  utp_context_set_option(c, UTP_SNDBUF, options.buffer << 20);
  utp_context_set_option(c, UTP_RCVBUF, options.buffer << 20);
  return c;
}

// One TCP Reno upload of another device: window in packets, halved once per round trip with a loss.
struct Tcp {
  double window = 10, threshold = 1e9;
  u64 next = 0, acked = 0, recover = 0;
  int in_flight = 0;
  bool running = false;
  u64 delivered = 0;
} g_tcp;

static void tcp_send() {
  while (g_tcp.running && g_tcp.in_flight < int(g_tcp.window)) {
    Packet* p = new Packet;
    p->kind = OTHER_TCP;
    p->number = g_tcp.next++;
    g_tcp.in_flight++;
    double leaves;
    if (!through_uplink(1500, leaves)) {
      g_other_dropped++;
      p->kind = OTHER_TCP_LOST; // the loss is known one round trip later
      deliver(p, g_now + queue_us() + options.rtt * 1000);
    } else {
      deliver(p, leaves + options.rtt * 1000);
    }
  }
}
static void tcp_answer(Packet const& p) {
  g_tcp.in_flight--;
  if (p.kind == OTHER_TCP_LOST) {
    if (p.number >= g_tcp.recover) {
      g_tcp.threshold = g_tcp.window = std::max(2.0, g_tcp.window / 2);
      g_tcp.recover = g_tcp.next;
    }
  } else {
    g_tcp.delivered += 1448;
    if (g_tcp.window < g_tcp.threshold)
      g_tcp.window += 1;
    else
      g_tcp.window += 1 / g_tcp.window;
  }
  tcp_send();
}

static double percentile(std::vector<double> v, double p) {
  if (v.empty()) return 0;
  std::sort(v.begin(), v.end());
  return v[std::min(v.size() - 1, size_t(p * v.size()))];
}

int main(int argc, char** argv) {
  std::map<std::string, double> values;
  for (int i = 1; i < argc; i++) {
    char* equals = strchr(argv[i], '=');
    if (!equals) return fprintf(stderr, "name=value\n"), 2;
    values[std::string(argv[i], equals - argv[i])] = atof(equals + 1);
  }
  auto take = [&](char const* name, auto& to) {
    auto it = values.find(name);
    if (it != values.end()) to = it->second, values.erase(it);
  };
  take("rate", options.rate), take("rtt", options.rtt), take("queue", options.queue), take("peers", options.peers),
      take("target", options.target);
  take("call", options.call), take("seconds", options.seconds), take("every", options.every),
      take("shared", options.shared), take("step", options.step);
  take("tcp_from", options.tcp_from), take("tcp_to", options.tcp_to), take("spread", options.spread),
      take("seed", options.seed), take("chunk", options.chunk);
  take("drift", options.drift), take("turn", options.turn_us), take("later", options.later), take("loss", options.loss),
      take("buffer", options.buffer);
  if (!values.empty()) return fprintf(stderr, "unknown option %s\n", values.begin()->first.c_str()), 2;
  if (options.step == 0) options.step = options.seconds;
  g_random = options.seed;
  g_loss_state = options.seed * 7919ull;
  if (options.loss > 0) draw_next_loss();
  g_data.assign(options.chunk, 'x');

  g_up = make_context();
  g_down = make_context();
  utp_context_set_option(g_up, UTP_TARGET_DELAY, options.target);
  if (options.shared) utp_context_set_option(g_up, UTP_SHARED_WINDOW, options.shared);
  memset(&g_up_address, 0, sizeof g_up_address);
  g_up_address.sin_family = AF_INET;
  g_up_address.sin_port = htons(6881);
  g_up_address.sin_addr.s_addr = htonl(0x0a000001);
  g_receivers.resize(options.peers);
  for (auto& r : g_receivers)
    r.extra = options.spread * 1000 * ((next_random() >> 8) % 1000) / 1000;

  std::vector<utp_socket*> sockets;
  std::vector<double> queue_samples, first;
  u64 const end = g_start + u64(options.seconds * 1e6);
  u64 next_sample = g_now, next_timer = g_now, next_peer = g_now, next_call = g_now,
      next_step = g_start + u64(options.step * 1e6);

  double busy_empty = 0;
  std::vector<double> steps;
  std::vector<u64> before(options.peers, 0);

  u64 turn_ends = 0;
  while (g_now < end) {
    u64 next = std::min({next_sample, next_timer, end});
    if (int(sockets.size()) < options.peers) next = std::min(next, next_peer);
    if (options.call > 0) next = std::min(next, next_call);
    if (!g_events.empty()) next = std::min(next, std::max(g_events.top().at, turn_ends));
    g_now = std::max(g_now, next);

    if (int(sockets.size()) < options.peers && g_now >= next_peer) {
      sockaddr_in to = g_up_address;
      to.sin_addr.s_addr = htonl(0xc6120001);
      to.sin_port = htons(10000 + int(sockets.size()));
      utp_socket* s = utp_create_socket(g_up);
      utp_set_userdata(s, (void*)(sockets.size() + 1));
      sockets.push_back(s);
      utp_connect(s, (sockaddr*)&to, sizeof to);
      next_peer = g_now + u64(options.every > 0 ? options.every * 1e6 : 1000);
    }
    bool any = false;
    // A busy program reads what arrived during its last turn, never what has yet to arrive.
    while (g_now >= turn_ends && !g_events.empty() && g_events.top().at <= g_now) {
      Packet* p = g_events.top().packet;
      g_events.pop();
      any = true;
      if (p->kind == TO_RECEIVER) {
        utp_process_udp(g_down, p->data.data(), p->data.size(), (sockaddr*)&p->from, sizeof p->from);
      } else if (p->kind == TO_UPLOADER) {
        utp_process_udp(g_up, p->data.data(), p->data.size(), (sockaddr*)&p->from, sizeof p->from);
      } else {
        tcp_answer(*p);
      }
      delete p;
    }
    if (any) {
      turn_ends = g_now + options.turn_us;
      utp_issue_deferred_acks(g_down);
      write_and_answer();
    }
    if (g_now >= next_timer) {
      utp_check_timeouts(g_down);
      utp_check_timeouts(g_up);
      write_and_answer();
      next_timer += 50000;
    }
    if (options.call > 0 && g_now >= next_call) {
      double leaves;
      if (!through_uplink(1240, leaves)) g_other_dropped++;
      next_call += u64(1240 * 8 / options.call);
    }
    double const t = (g_now - g_start) / 1e6;
    bool const tcp = options.tcp_to > 0 && t >= options.tcp_from && t < options.tcp_to;
    if (tcp && !g_tcp.running) g_tcp.running = true, tcp_send();
    if (!tcp) g_tcp.running = false;
    if (g_now >= next_sample) {
      double const ms = queue_us() / 1000;
      (t < 10 ? first : queue_samples).push_back(ms);
      steps.push_back(ms);
      if (ms < 0.05) busy_empty += 1;
      next_sample += 5000;
    }
    if (g_now >= next_step || g_now >= end) {
      double const length = options.step - (g_now >= end && g_now < next_step ? (next_step - g_now) / 1e6 : 0);
      if (options.step < options.seconds) {
        std::vector<double> got;
        for (int i = 0; i < options.peers; i++)
          got.push_back((g_receivers[i].bytes - before[i]) / length / 1048576), before[i] = g_receivers[i].bytes;
        double sum = 0;
        for (double x : got)
          sum += x;
        printf("  %7.0f s  queue ms p5 %6.1f median %6.1f p95 %6.1f max %6.1f  uTP %5.2f MiB/s  peers %d\n", t,
               percentile(steps, 0.05), percentile(steps, 0.5), percentile(steps, 0.95), percentile(steps, 1), sum,
               int(sockets.size()));
      }
      steps.clear();
      next_step += u64(options.step * 1e6);
    }
  }
  u64 total = 0, least = ~0ull, most = 0;
  int none = 0;
  for (auto const& r : g_receivers) {
    total += r.bytes, least = std::min(least, r.bytes), most = std::max(most, r.bytes);
    if (r.bytes == 0) none++;
  }
  double const seconds = options.seconds;
  if (options.loss > 0) {
    u64 resent = 0, fast = 0;
    for (utp_socket* one : sockets)
      if (utp_socket_stats* stats = utp_get_stats(one)) resent += stats->rexmit, fast += stats->fastrexmit;
    printf("  lost %llu resent %llu fast %llu\n", g_lost, resent, fast);
  }
  printf(
      "peers %d target %d shared %d: queue ms median %.1f p95 %.1f max %.1f | first 10 s p95 %.1f | uTP %.2f MiB/s | "
      "%.0f packets/s of %.0f B, small %.1f%% dropped %llu | per peer KiB/s least %.1f most %.1f, none %d | TCP %.2f "
      "MiB/s | empty %.1f%%\n",
      options.peers, options.target, options.shared, percentile(queue_samples, 0.5), percentile(queue_samples, 0.95),
      percentile(queue_samples, 1), percentile(first, 0.95), total / seconds / 1048576, g_packets / seconds,
      double(g_bytes) / std::max<u64>(1, g_packets), 100.0 * g_small / std::max<u64>(1, g_packets), g_dropped,
      least / seconds / 1024, most / seconds / 1024, none,
      options.tcp_to > options.tcp_from
          ? g_tcp.delivered / (std::min(options.tcp_to, options.seconds) - options.tcp_from) / 1048576
          : 0.0,
      100.0 * busy_empty / std::max<size_t>(1, queue_samples.size() + first.size()));
  return 0;
}
