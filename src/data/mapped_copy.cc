#include "config.h"

#include "mapped_copy.h"

#include <csetjmp>
#include <csignal>
#include <cstring>
#include <mutex>

namespace {
thread_local sigjmp_buf            jmp_disk_full;
thread_local volatile sig_atomic_t jmp_disk_full_armed;

struct sigaction bus_handler_oldact;

void
bus_handler(int signum, siginfo_t*, void*) {
  if (!jmp_disk_full_armed) {
    struct sigaction sa = bus_handler_oldact;

    if ((sa.sa_flags & SA_SIGINFO) == 0 && sa.sa_handler == SIG_IGN)
      sa.sa_handler = SIG_DFL;

    sigaction(signum, &sa, nullptr);
    return;
  }

  jmp_disk_full_armed = 0;
  siglongjmp(jmp_disk_full, 1);
}

std::mutex   bus_handler_mutex;
unsigned int bus_handler_guards;
} // namespace

namespace torrent {

MappedCopyGuard::MappedCopyGuard() {
  std::scoped_lock lock(bus_handler_mutex);

  if (bus_handler_guards++ != 0)
    return;

  struct sigaction sa{};

  sa.sa_sigaction = &bus_handler;
  sa.sa_flags     = SA_SIGINFO | SA_NODEFER;

  sigaction(SIGBUS, &sa, &bus_handler_oldact);
}

MappedCopyGuard::~MappedCopyGuard() {
  std::scoped_lock lock(bus_handler_mutex);

  if (--bus_handler_guards == 0)
    sigaction(SIGBUS, &bus_handler_oldact, nullptr);
}

bool
copy_mapped_memory(void* output, const void* input, size_t length) {
  MappedCopyGuard guard;

  // The handler blocks no signals, so there is no mask to save.
  if (sigsetjmp(jmp_disk_full, 0) != 0)
    return false;

  jmp_disk_full_armed = 1;
  std::memcpy(output, input, length);
  jmp_disk_full_armed = 0;

  return true;
}

} // namespace torrent
