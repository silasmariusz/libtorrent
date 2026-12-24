#include "config.h"

#include "net/virtual_socket.h"

#include <cassert>
#include <utility>
#include <vector>

#include "data/mapped_copy.h"
#include "torrent/exceptions.h"
#include "torrent/system/event.h"
#include "torrent/system/thread.h"

namespace torrent::net {

namespace {

// Per thread, so that the poll of another thread sees an empty queue and never a socket of the main thread.
struct VirtualSockets {
  std::vector<VirtualSocket*> slots;
  std::vector<int>            free_slots;
  std::vector<VirtualSocket*> ready;
  VirtualSocket*              current{};
  std::function<void()>       slot_before_wait;
};

thread_local VirtualSockets t_sockets;

} // namespace

VirtualSocket::VirtualSocket() {
  if (t_sockets.free_slots.empty()) {
    m_fd = base_fd + static_cast<int>(t_sockets.slots.size());
    t_sockets.slots.push_back(this);
    return;
  }

  auto index = t_sockets.free_slots.back();
  t_sockets.free_slots.pop_back();

  assert(t_sockets.slots[index] == nullptr);

  m_fd = base_fd + index;
  t_sockets.slots[index] = this;
}

VirtualSocket::~VirtualSocket() {
  assert(m_event == nullptr && "VirtualSocket::~VirtualSocket() called while in a poll.");

  if (m_queue_index != not_queued)
    t_sockets.ready[m_queue_index] = nullptr;

  if (t_sockets.current == this)
    t_sockets.current = nullptr;

  t_sockets.slots[m_fd - base_fd] = nullptr;
  t_sockets.free_slots.push_back(m_fd - base_fd);
}

VirtualSocket*
VirtualSocket::get(int fd) {
  auto index = static_cast<size_t>(fd - base_fd);

  if (!is_virtual(fd) || index >= t_sockets.slots.size() || t_sockets.slots[index] == nullptr)
    throw internal_error("VirtualSocket::get() no such socket: " + std::to_string(fd));

  return t_sockets.slots[index];
}

void
VirtualSocket::set_interest(system::Event* event, uint8_t flags) {
  m_event    = flags != 0 ? event : nullptr;
  m_interest = flags;

  queue_if_ready();
}

void
VirtualSocket::set_ready(uint8_t flags) {
  m_ready |= flags;

  queue_if_ready();
}

void
VirtualSocket::queue_if_ready() {
  if (m_queue_index != not_queued || !(m_interest & m_ready) || t_sockets.current == this)
    return;

  m_queue_index = t_sockets.ready.size();
  t_sockets.ready.push_back(this);
}

bool
VirtualSocket::has_ready() {
  return !t_sockets.ready.empty();
}

unsigned int
VirtualSocket::process_ready() {
  auto&        ready = t_sockets.ready;
  auto         last  = ready.size();
  unsigned int count{};

  if (last == 0)
    return 0;

  // Each peer copies what it received to the mapped files.
  MappedCopyGuard guard;

  for (size_t i = 0; i != last; ++i) {
    if (ready[i] == nullptr)
      continue;

    system::Thread::self()->process_interrupt_callbacks();

    if (ready[i] == nullptr)
      continue;

    auto* socket = std::exchange(ready[i], nullptr);

    socket->m_queue_index = not_queued;
    t_sockets.current     = socket;

    if (socket->m_interest & socket->m_ready & flag_read) {
      socket->m_event->event_read();
      count++;
    }

    if (t_sockets.current == socket && socket->m_interest & socket->m_ready & flag_write) {
      socket->m_event->event_write();
      count++;
    }

    // Unset by the destructor.
    if (std::exchange(t_sockets.current, nullptr) == socket)
      socket->queue_if_ready();
  }

  // What was queued while the loop ran waits for the next round, after the kernel's events.
  ready.erase(ready.begin(), ready.begin() + last);

  for (size_t i = 0; i != ready.size(); ++i)
    if (ready[i] != nullptr)
      ready[i]->m_queue_index = i;

  return count;
}

void
VirtualSocket::before_wait() {
  if (t_sockets.slot_before_wait)
    t_sockets.slot_before_wait();
}

void
VirtualSocket::set_slot_before_wait(std::function<void()> slot) {
  t_sockets.slot_before_wait = std::move(slot);
}

} // namespace torrent::net
