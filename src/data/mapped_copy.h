#ifndef LIBTORRENT_DATA_MAPPED_COPY_H
#define LIBTORRENT_DATA_MAPPED_COPY_H

#include <cstddef>

namespace torrent {

// Copies when either side may be a mapped file. False when the system could not back the pages, as the file was truncated
// or the disk is full: the system reports this with SIGBUS, where recv() or send() with the same memory return EFAULT.
bool copy_mapped_memory(void* output, const void* input, size_t length);

// Keeps the handler of SIGBUS in place, which each copy otherwise sets and removes with two system calls. Hold one around
// many copies. Guards may overlap, in one thread and in several.
class MappedCopyGuard {
public:
  MappedCopyGuard();
  ~MappedCopyGuard();

  MappedCopyGuard(const MappedCopyGuard&) = delete;
  MappedCopyGuard& operator=(const MappedCopyGuard&) = delete;
};

} // namespace torrent

#endif
