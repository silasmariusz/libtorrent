// Writes to the socket of a peer connection in a thread of a pool.
//
// The connection stays with the main thread, which keeps reading from the socket and hands over
// what is to be sent: protocol messages, blocks and the quota for them. Messages are sent ahead of
// the blocks that haven't been started.
//
// A block may be handed over while it is being read from the disk. The thread that reads it then sends
// it too if the writer has nothing else to do, so that no other thread has to be woken for the block.
//
// What was sent is reported at once only if the connection has asked for it, which it does when it
// holds back something that is to be sent next. The report otherwise comes along with the next input.
//
// The writer has the socket's send side for itself, together with the encryption of it, and the
// socket is closed in its thread. It sends until the socket is full and then waits for an edge
// triggered event.

#ifndef LIBTORRENT_PROTOCOL_PEER_WRITER_H
#define LIBTORRENT_PROTOCOL_PEER_WRITER_H

#include <array>
#include <condition_variable>
#include <functional>
#include <limits>
#include <list>
#include <memory>
#include <mutex>
#include <vector>
#include <sys/uio.h>

#include "data/chunk.h"
#include "data/chunk_handle.h"
#include "data/chunk_read_task.h"
#include "protocol/encryption_info.h"
#include "torrent/data/piece.h"
#include "torrent/system/thread_pool.h"

namespace torrent {

class PeerWriter : public system::PoolEvent {
public:
  using slot_void = std::function<void()>;

  static constexpr uint32_t header_size = 13;

  // The chunk is to stay mapped until the block has been returned.
  struct Block {
    uint32_t            size() const         { return header_size + piece.length(); }
    bool                is_sent() const      { return position == size(); }

    Piece                         piece;
    ChunkHandle                   chunk;
    std::array<char, header_size> header;
    std::vector<Chunk::data_type> data;

    // Not set if there is nothing to wait for.
    std::shared_ptr<ChunkReadTask> read;

    // Includes the header.
    uint32_t                      position{};
  };

  using block_list = std::list<Block>;

  // Report at once when less than this is queued. The default is each time something was sent, zero is
  // for what the connection has no more of.
  struct ReportLimits {
    static constexpr uint32_t always = std::numeric_limits<uint32_t>::max();

    uint32_t            message_bytes{always};
    uint32_t            block_bytes{always};
    uint32_t            quota{always};
  };

  struct Input {
    bool                empty() const        { return messages.empty() && blocks.empty() && quota == 0; }

    std::vector<char>   messages;
    block_list          blocks;
    uint32_t            quota{};
    ReportLimits        report_limits;
  };

  // What has happened since the last report, and what is left.
  struct Report {
    block_list          returned_blocks;

    uint32_t            sent_block_bytes{};
    uint32_t            sent_other_bytes{};
    uint32_t            unused_quota{};

    uint32_t            queued_blocks{};
    uint32_t            queued_block_bytes{};
    uint32_t            queued_message_bytes{};
    uint32_t            quota{};

    // The error is zero if the peer closed the connection.
    bool                has_failed{};
    int                 error{};
  };

  // Takes over the sending half of the encryption.
  PeerWriter(int fd, const EncryptionInfo& encryption, slot_void slot_reported);
  ~PeerWriter() override;

  const char*         type_name() const override { return "peer_writer"; }

  // Called by the main thread:

  // Returns true if the writer is to be woken, which it isn't for a block that is being read. The
  // input may be empty but for the limits.
  bool                add_input(Input&& input);

  Report              take_report();

  bool                has_unstarted_block(const Piece& piece);

  // Only blocks that haven't been started can be returned. Those being sent right now are returned
  // later, unless they got started.
  bool                cancel_block(const Piece& piece);
  void                withdraw_blocks();

  // True until the next report has the unsent blocks that were taken back.
  bool                is_returning_blocks();

  // Nothing is sent after this and all blocks are returned. Waits for a write that is running.
  void                stop();

  void                event_read() override;
  void                event_write() override;
  void                event_error() override;

protected:
  void                event_woken() override;
  void                event_removed() override;
  void                event_reported() override;

private:
  enum state_type {
    STATE_IDLE,
    STATE_ACTIVE,
    STATE_BLOCKED,
    STATE_FAILED,
    STATE_STOPPED
  };

  // The connections of a thread take turns.
  static constexpr uint32_t max_turn_length    = 1 << 20;

  // Others wait for the disk, so the thread that reads leaves the rest to the one of the pool.
  static constexpr uint32_t max_turn_length_of_reader = 128 << 10;

  static constexpr uint32_t max_write_length   = 256 << 10;
  static constexpr uint32_t crypt_buffer_size  = 64 << 10;
  static constexpr size_t   max_iovec_count    = 64;

  // Called by the thread that has read the next block.
  void                write_read_block();

  // Returns at once if another thread is writing, which then sends all there is. Requires the lock,
  // and releases it.
  void                write_queued(std::unique_lock<std::mutex> lock, uint32_t max_length);

  // These require the lock.
  bool                 is_block_started() const;
  block_list::iterator first_unstarted_block();
  block_list::iterator find_unstarted_block(const Piece& piece);

  void                gather();
  static bool         is_block_read(Block& block);
  bool                is_only_waiting_for_read();
  bool                wait_for_read();
  bool                gather_range(const void* data, uint32_t length, uint32_t max_length);
  void                gather_block(Block& block, uint32_t& quota, uint32_t max_length);
  void                consume(uint32_t length);
  uint32_t            consume_block(uint32_t length);
  void                return_block(block_list::iterator itr);
  void                return_unstarted_blocks();
  bool                has_report() const;
  bool                should_report_at_once() const;

  // Used only by the thread that writes.
  void                encrypt_gathered();
  ssize_t             write_socket();

  slot_void               m_slot_reported;

  EncryptionInfo          m_encryption;
  std::unique_ptr<char[]> m_crypt_buffer;
  uint32_t                m_crypt_position{};
  uint32_t                m_crypt_end{};

  std::vector<iovec>      m_iovecs;
  uint32_t                m_gathered{};

  std::vector<char>       m_sending_messages;
  uint32_t                m_sending_position{};

  align_cacheline

  std::mutex              m_mutex;
  std::condition_variable m_write_finished;

  // Guarded by m_mutex.
  state_type              m_state{STATE_IDLE};
  bool                    m_is_open{};
  bool                    m_is_writing{};
  bool                    m_has_missed_event{};
  bool                    m_is_withdrawing{};
  int                     m_error{};

  // The first ones may be read without the lock while they are being written.
  block_list              m_blocks;
  size_t                  m_blocks_in_write{};
  uint32_t                m_block_bytes{};
  uint32_t                m_quota{};

  std::vector<char>       m_messages;
  uint32_t                m_message_bytes{};

  ReportLimits            m_report_limits;

  block_list              m_returned_blocks;
  bool                    m_is_report_urgent{};
  uint32_t                m_sent_block_bytes{};
  uint32_t                m_sent_other_bytes{};
};

} // namespace torrent

#endif
