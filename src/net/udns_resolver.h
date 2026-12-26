#ifndef LIBTORRENT_NET_UDNSEVENT_H
#define LIBTORRENT_NET_UDNSEVENT_H

#include <map>
#include <mutex>
#include <string>

#include "torrent/net/types.h"
#include "torrent/system/event.h"
#include "torrent/system/scheduler.h"

struct dns_ctx;

namespace torrent::net {

struct UdnsQuery;
class  UdnsResolverInternal;

class UdnsResolver : public system::Event {
public:
  using query_map = std::multimap<void*, std::unique_ptr<UdnsQuery>>;

  UdnsResolver();
  ~UdnsResolver() override;

  const char*         type_name() const override { return "udns"; }

  void                initialize(system::Thread* thread);
  void                cleanup();

  // Callback must happen in thread_net and cannot call back into the resolver.
  //
  // If the hostname is a numeric address, it will result in the callback being called immediately.
  void                resolve(void* requester, const std::string& hostname, int family, resolver_callback&& callback);

  // Cancel may block if the resolver received the response and is calling the callback.
  void                cancel(void* requester);

  void                flush();

  // The name servers the environment names (NSCACHEIP or NAMESERVERS, as udns reads them), separated by commas. Empty
  // when the system's resolver configuration is in use.
  static std::string  environment_name_servers();

  void                event_read() override;
  void                event_write() override;
  void                event_error() override;

protected:
  friend class UdnsResolverInternal;

  query_map::iterator        find_query_or_fail_unsafe(UdnsQuery* query);

  bool                try_resolve_numeric(std::unique_ptr<UdnsQuery>& query);

  bool                update_socket();
  bool                replace_socket(const sockaddr* address, const std::string& device);

  void                process_timeouts();

  static void         process_partial_result_unsafe(query_map::iterator itr);
  static void         process_final_result_unsafe(std::unique_ptr<UdnsQuery>&& query);

  static bool         m_initialized;

  system::Thread*     m_thread{};
  ::dns_ctx*          m_ctx{};

  std::string         m_bound_to;

  system::SchedulerEntry m_task_timeout;

  std::mutex          m_mutex;

  query_map           m_queries_unsafe;
  query_map           m_malformed_queries_unsafe;
};

} // namespace torrent::net

#endif // LIBTORRENT_NET_UDNSEVENT_H
