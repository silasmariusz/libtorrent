/*
 * Copyright (c) 2010-2013 BitTorrent, Inc.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
 * THE SOFTWARE.
 */

#ifndef __UTP_SHARED_WINDOW_H__
#define __UTP_SHARED_WINDOW_H__

#include <stddef.h>
#include <stdint.h>

#include <algorithm>
#include <limits>

// One congestion window for all connections of a context that share it (UTP_SHARED_WINDOW).
//
// Each connection's own window keeps the queue on its path near the target delay. The queue that
// all of them make together has no such bound:
//   - Each connection may have two packets in flight, whatever the queue is. 200 connections fill
//     the queue of a home uplink with that alone.
//   - A connection that starts while a queue stands takes that queue for the empty line.
// This window counts the bytes in flight of all of them and holds the sum to one target. It only
// takes away: a connection sends when its own window and this one have room.
//
// It works in rounds of about one round trip: a round ends when as many bytes have left the
// network as were in flight at its start.
class SharedWindow
{
public:
	static constexpr size_t FULL_PACKET = 1500;
	// Where all connections together start: ten packets, as one TCP connection does (RFC 6928).
	static constexpr size_t INITIAL_SIZE = 10 * FULL_PACKET;
	// What they may always have in flight: MIN_CWND of RFC 6817.
	static constexpr size_t SMALLEST_SIZE = 2 * FULL_PACKET;

	// The queue to aim at, in microseconds; 0 turns the window off. The bytes in flight are counted
	// either way, so that it can be turned on at any time.
	void set_target(uint32_t target_us)
	{
		if (target_us != 0 && target_ == 0) start_over();
		if (target_us == 0) round_open_ = false;
		target_ = target_us;
	}

	uint32_t target() const { return target_; }
	bool is_on() const { return target_ != 0; }
	// All bytes sent so far
	size_t sent() const { return sent_; }

	// The bytes that may be sent now. With nothing in flight one packet always may: no ACK would
	// come to make room for it.
	size_t room(size_t packet) const
	{
		if (!is_on()) return std::numeric_limits<size_t>::max();
		if (in_flight_ == 0) return std::max(size_, packet);
		return size_ > in_flight_ ? size_ - in_flight_ : 0;
	}

	// The bytes the line carries in `us` microseconds, by the last round.
	size_t carried_in(uint64_t us) const
	{
		return round_us_ == 0 ? 0 : (size_t)(size_ * us / round_us_);
	}

	void on_sent(size_t bytes, uint64_t now_us)
	{
		if (in_flight_ == 0 && now_us > last_left_us_ + PAUSE_US) start_over();
		in_flight_ += bytes;
		sent_ += bytes;
		most_in_flight_ = std::max(most_in_flight_, in_flight_);
		if (is_on() && !round_open_) open_round(now_us);
	}

	// `bytes` are no longer in flight: acknowledged, lost, or their connection ended.
	void on_left(size_t bytes, uint64_t now_us)
	{
		in_flight_ -= std::min(bytes, in_flight_);
		to_leave_ -= std::min(bytes, to_leave_);
		last_left_us_ = now_us;
	}

	// Of the bytes that left, these were lost while others arrived.
	void on_lost(size_t bytes) { lost_ += bytes; }

	// A connection had data to send, and this window had no room for it.
	void on_held_back() { held_back_ = true; }

	// An ACK for `bytes` came with a sample of the queue. `base_fell_us` is by how much it lowered
	// the connection's shortest delay so far: a queue that the connection had not seen.
	void on_delay(uint32_t queue_us, size_t bytes, uint32_t base_fell_us)
	{
		if (!is_on()) return;
		samples_.add(queue_us, bytes, target_);
		base_fell_ = std::max(base_fell_, base_fell_us);
		if (phase_ == FAST_START) {
			if (shows_a_queue(queue_us))
				stop_fast_start(queue_us);
			else if (held_back_)
				size_ += bytes;
		} else if (phase_ == REFILLING) {
			size_ = std::min(size_ + bytes, size_before_drain_);
			if (size_ == size_before_drain_) phase_ = STEADY;
		}
	}

	bool round_is_over() const { return round_open_ && to_leave_ == 0; }

	// Take what the round showed into account and start the next one.
	void end_round(uint64_t now_us)
	{
		round_us_ = std::max<uint64_t>(now_us - round_start_us_, 1);
		adjust(now_us);
		samples_ = Samples();
		base_fell_ = 0;
		lost_ = 0;
		held_back_ = false;
		most_in_flight_ = in_flight_;
		round_open_ = false;
		if (in_flight_ != 0) open_round(now_us);
	}

	// The queue that stands now and is in the first sample of a new connection. While the size
	// changes fast, 0: the next drain corrects a connection's base that is too long, but one that
	// is too short stays for 13 minutes.
	uint32_t standing_queue() const { return is_on() && phase_ == STEADY ? queue_ : 0; }

private:
	// After this long with nothing in flight, the window starts over.
	static constexpr uint64_t PAUSE_US = 1000 * 1000;
	// How often the queue is emptied, so that every connection finds the delay of the empty line. A
	// connection keeps the shortest delay of each minute.
	static constexpr uint64_t DRAIN_EVERY_US = 60 * 1000 * 1000;
	// The connections of a fast start came while its queue grew.
	static constexpr uint64_t FIRST_DRAIN_US = 5 * 1000 * 1000;
	static constexpr int DRAIN_ROUNDS = 8;
	// Differences below this are the noise of a sample.
	static constexpr uint32_t NOISE_US = 1000;
	// How long the size at which packets were lost counts.
	static constexpr uint64_t LOSS_MEMORY_US = 10 * 1000 * 1000;
	// So many samples in a row above a quarter of the target end the fast start: HyStart's rule
	// (RFC 9406, N_RTT_SAMPLE).
	static constexpr int SAMPLES_IN_A_ROW = 8;

	enum Phase {
		FAST_START, // doubles each round, until a queue shows
		STEADY,     // follows the queue
		DRAINING,   // below the line's rate, until the queue is empty
		REFILLING   // back to the size before the drain
	};

	// The queue samples of a round, weighed by the bytes they came for.
	class Samples
	{
	public:
		void add(uint32_t queue_us, size_t bytes, uint32_t target)
		{
			const uint32_t step = std::max<uint32_t>(target / 16, 1);
			Bucket &bucket = buckets_[std::min<uint32_t>(queue_us / step, BUCKETS - 1)];
			bucket.shortest = bucket.bytes == 0 ? queue_us : std::min(bucket.shortest, queue_us);
			bucket.bytes += bytes;
			bytes_ += bytes;
		}

		bool is_empty() const { return bytes_ == 0; }

		// The queue that seven eighths of the bytes met at least. Peers differ in what their own
		// lines and clocks add to a sample, but the queue on our line is in every one of them.
		uint32_t low() const
		{
			size_t below = 0;
			for (const Bucket &bucket : buckets_) {
				below += bucket.bytes;
				if (below > bytes_ / 8) return bucket.shortest;
			}
			return 0;
		}

	private:
		// A sixteenth of the target each: four targets are far too much, whatever the value.
		static constexpr uint32_t BUCKETS = 64;
		struct Bucket {
			size_t bytes = 0;
			uint32_t shortest = 0;
		};
		Bucket buckets_[BUCKETS];
		size_t bytes_ = 0;
	};

	void start_over()
	{
		phase_ = FAST_START;
		size_ = INITIAL_SIZE;
		size_at_loss_ = 0;
		queue_ = 0;
		samples_in_a_row_ = 0;
		next_drain_us_ = 0;
		is_settling_ = false;
		most_in_flight_ = in_flight_;
	}

	void open_round(uint64_t now_us)
	{
		round_open_ = true;
		round_start_us_ = now_us;
		to_leave_ = in_flight_;
	}

	void set_size(size_t size) { size_ = std::max(size, SMALLEST_SIZE); }

	bool shows_a_queue(uint32_t queue_us)
	{
		samples_in_a_row_ = queue_us >= target_ / 4 ? samples_in_a_row_ + 1 : 0;
		return samples_in_a_row_ >= SAMPLES_IN_A_ROW;
	}

	// The packets that met this queue left one round trip ago, when half as many were in flight.
	void stop_fast_start(uint32_t queue_us)
	{
		phase_ = STEADY;
		queue_ = queue_us;
		set_size(std::min(size_, most_in_flight_) / 2);
		is_settling_ = true;
	}

	void adjust(uint64_t now_us)
	{
		const uint32_t queue_before = queue_;
		if (!samples_.is_empty()) queue_ = samples_.low();
		if (next_drain_us_ == 0 && phase_ == STEADY) next_drain_us_ = now_us + FIRST_DRAIN_US;

		// The packets of this round left before the last change.
		if (is_settling_) {
			is_settling_ = false;
			return;
		}
		// Packets of all connections lost at once: the line's queue is shorter than the target, or
		// another sender fills it. Single losses are their connection's own business.
		if (lost_ >= std::max(most_in_flight_ / 16, SMALLEST_SIZE)) {
			phase_ = STEADY;
			size_at_loss_ = size_;
			loss_us_ = now_us;
			set_size(size_ - size_ / 4);
			is_settling_ = true;
			return;
		}
		if (samples_.is_empty()) return;
		if (phase_ == DRAINING)
			keep_draining(queue_before);
		else if (phase_ == STEADY && now_us >= next_drain_us_)
			start_draining(now_us);
		else if (phase_ == STEADY)
			steer(now_us);
	}

	// Half of the step that brings the queue to the target: the samples are one round old.
	void steer(uint64_t now_us)
	{
		if (queue_ > target_) {
			const size_t used = std::min(size_, most_in_flight_);
			const uint64_t too_much = used * (uint64_t)(queue_ - target_) / round_us_ / 2;
			set_size(used - (size_t)std::min<uint64_t>(too_much, used / 2));
			return;
		}
		if (!held_back_) {
			// The connections do not fill the window. Keep it near what they use, so that they
			// cannot all start to send into a large one.
			const size_t enough = 2 * std::max(most_in_flight_, INITIAL_SIZE);
			if (size_ > enough) set_size(size_ - (size_ - enough) / 8);
			return;
		}
		const uint64_t missing = size_ * (uint64_t)(target_ - queue_) / round_us_ / 2;
		size_t step = (size_t)std::min<uint64_t>(missing, size_ / 8);
		if (now_us < loss_us_ + LOSS_MEMORY_US && size_ >= size_at_loss_ - size_at_loss_ / 10)
			step = std::min(step, std::max(size_ / 64, FULL_PACKET));
		size_ += step;
	}

	void start_draining(uint64_t now_us)
	{
		next_drain_us_ = now_us + DRAIN_EVERY_US;
		// A queue far above the target is another sender's: a smaller window would not empty it.
		if (queue_ > 2 * target_) return;
		phase_ = DRAINING;
		drain_rounds_left_ = DRAIN_ROUNDS;
		size_before_drain_ = size_;
		const uint64_t queued_us = std::min<uint64_t>(queue_, round_us_ / 2);
		const size_t without_queue = (size_t)(size_ * (round_us_ - queued_us) / round_us_);
		set_size(without_queue - without_queue / 4);
		is_settling_ = true;
	}

	void keep_draining(uint32_t queue_before)
	{
		const bool is_empty = queue_ < target_ / 8;
		const bool still_falls = queue_ + NOISE_US < queue_before;
		const bool found_shorter_base = base_fell_ >= NOISE_US;
		if (--drain_rounds_left_ > 0 && (found_shorter_base || (!is_empty && still_falls)))
			set_size(size_ - size_ / 4);
		else
			phase_ = REFILLING;
	}

	uint32_t target_ = 0;
	size_t in_flight_ = 0;
	size_t sent_ = 0;
	size_t size_ = INITIAL_SIZE;
	Phase phase_ = FAST_START;
	uint32_t queue_ = 0; // of the last round with samples
	bool is_settling_ = false;
	uint64_t last_left_us_ = 0;

	// The round
	bool round_open_ = false;
	uint64_t round_start_us_ = 0;
	uint64_t round_us_ = 0; // the length of the last one
	size_t to_leave_ = 0;   // bytes that leave the network before it ends
	size_t most_in_flight_ = 0;
	size_t lost_ = 0;
	bool held_back_ = false;
	uint32_t base_fell_ = 0;
	Samples samples_;

	int samples_in_a_row_ = 0; // of the fast start, with a queue

	size_t size_at_loss_ = 0;
	uint64_t loss_us_ = 0;

	uint64_t next_drain_us_ = 0;
	int drain_rounds_left_ = 0;
	size_t size_before_drain_ = 0;
};

#endif //__UTP_SHARED_WINDOW_H__
