#ifndef LIBTORRENT_DATA_MAPPED_COPY_H
#define LIBTORRENT_DATA_MAPPED_COPY_H

#include <cstddef>

namespace torrent {

// Copies into memory that may be a mapped file. False when the system could not back the pages, as the file was
// truncated or the disk is full: the system reports this with SIGBUS, where recv() into the same memory returns EFAULT.
bool copy_to_mapped_memory(void* output, const void* input, size_t length);

} // namespace torrent

#endif
