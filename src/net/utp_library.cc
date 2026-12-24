#include "config.h"

// libutp, github.com/retransmission/libutp, compiled as one unit. The headers define global names ('byte', 'uint32'),
// so nothing but this file and utp_manager.cc includes them.

#ifdef USE_UTP

#ifndef NDEBUG
#define NDEBUG
#endif

#ifndef POSIX
#define POSIX 1
#endif

#include "net/utp/utp_internal.cpp"
#include "net/utp/utp_api.cpp"
#include "net/utp/utp_callbacks.cpp"
#include "net/utp/utp_hash.cpp"
#include "net/utp/utp_packedsockaddr.cpp"
#include "net/utp/utp_utils.cpp"

#endif // USE_UTP
