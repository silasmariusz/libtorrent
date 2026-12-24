#include "config.h"

#include "mapped_copy.h"

#include <csetjmp>
#include <csignal>
#include <cstring>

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

class bus_handler_guard {
public:
  bus_handler_guard() {
    struct sigaction sa{};

    sa.sa_sigaction = &bus_handler;
    sa.sa_flags = SA_SIGINFO;
    sigfillset(&sa.sa_mask);

    sigaction(SIGBUS, &sa, &m_oldact);

    if ((m_oldact.sa_flags & SA_SIGINFO) == 0 || m_oldact.sa_sigaction != &bus_handler)
      bus_handler_oldact = m_oldact;
  }

  ~bus_handler_guard() {
    jmp_disk_full_armed = 0;
    sigaction(SIGBUS, &m_oldact, nullptr);
  }

  bus_handler_guard(const bus_handler_guard&) = delete;
  bus_handler_guard& operator=(const bus_handler_guard&) = delete;

private:
  struct sigaction m_oldact;
};
} // namespace

namespace torrent {

bool
copy_to_mapped_memory(void* output, const void* input, size_t length) {
  bus_handler_guard guard;

  if (sigsetjmp(jmp_disk_full, 1) != 0)
    return false;

  jmp_disk_full_armed = 1;
  std::memcpy(output, input, length);
  jmp_disk_full_armed = 0;

  return true;
}

} // namespace torrent
