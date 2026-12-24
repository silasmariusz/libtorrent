// A stream socket that lives in this process instead of the kernel (uTP).
//
// It is named by a number of the same type as a file descriptor, outside of the range the kernel hands out, so every
// class that carries an 'int fd' (Handshake, PeerConnectionBase, SocketManager, ConnectionList) works on it
// unchanged. Only the functions that would pass the number to the kernel look at is_virtual(): fd_* in
// torrent/net/fd.cc, SocketStream::read_stream()/write_stream() and Poll.
//
// Readiness is level-triggered, as with a kernel socket: an event that did not take everything is called again in the
// next round.
//
// Main thread only, except for is_virtual().

#ifndef LIBTORRENT_NET_VIRTUAL_SOCKET_H
#define LIBTORRENT_NET_VIRTUAL_SOCKET_H

#include <cinttypes>
#include <functional>
#include <memory>
#include <sys/types.h>

#include "torrent/common.h"

struct sockaddr;

namespace torrent::net {

class LIBTORRENT_EXPORT VirtualSocket {
public:
  static constexpr int     base_fd    = 1 << 30;

  static constexpr uint8_t flag_read  = 0x1;
  static constexpr uint8_t flag_write = 0x2;

  static constexpr bool   is_virtual(int fd);
  static VirtualSocket*   get(int fd);

  int                     file_descriptor() const;

  // The socket calls, with the return values and errno of recv(2), send(2) and getsockopt(SO_ERROR). After close()
  // the object is gone.
  //
  // With an owner, send() may keep it and read the bytes until the peer has them, in place of making a copy.
  virtual ssize_t         recv(void* buffer, size_t length) = 0;
  virtual ssize_t         send(const void* buffer, size_t length, const std::shared_ptr<const void>& owner) = 0;
  virtual void            close() = 0;
  virtual int             socket_error() = 0;

  virtual const sockaddr* peer_address() const = 0;
  virtual const sockaddr* socket_address() const = 0;

  // Called by Poll.
  void                    set_interest(system::Event* event, uint8_t flags);

  static bool             has_ready();
  static unsigned int     process_ready();

  // Called right before the thread sleeps in the kernel.
  static void             before_wait();
  static void             set_slot_before_wait(std::function<void()> slot);

protected:
  VirtualSocket();
  virtual ~VirtualSocket();

  bool                    is_ready(uint8_t flags) const;
  void                    set_ready(uint8_t flags);
  void                    clear_ready(uint8_t flags);

private:
  VirtualSocket(const VirtualSocket&) = delete;
  VirtualSocket& operator=(const VirtualSocket&) = delete;

  static constexpr size_t not_queued = ~size_t{};

  void                    queue_if_ready();

  int                     m_fd{-1};
  uint8_t                 m_interest{};
  uint8_t                 m_ready{};
  size_t                  m_queue_index{not_queued};
  system::Event*          m_event{};
};

constexpr bool VirtualSocket::is_virtual(int fd) { return fd >= base_fd; }

inline int  VirtualSocket::file_descriptor() const       { return m_fd; }
inline bool VirtualSocket::is_ready(uint8_t flags) const { return m_ready & flags; }
inline void VirtualSocket::clear_ready(uint8_t flags)    { m_ready &= ~flags; }

} // namespace torrent::net

#endif
