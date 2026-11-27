//! Flow control for stream writes, ported from `FlowController` in capnweb's
//! `streams.ts`.
//!
//! The window tracks an estimate of the stream's bandwidth-delay product
//! (BDP), multiplied by a growth factor so that the sender always probes for
//! more bandwidth. During startup the window may double each round trip; in
//! steady state it grows by at most 1.25x and shrinks by at most 0.9x per
//! round trip.
//!
//! Times are in milliseconds and sizes in bytes. The caller supplies the
//! time, so this module has no time source of its own.

const INITIAL_WINDOW: f64 = 256.0 * 1024.0;
const MAX_WINDOW: f64 = 1024.0 * 1024.0 * 1024.0;
const MIN_WINDOW: f64 = 64.0 * 1024.0;
const STARTUP_GROWTH_FACTOR: f64 = 2.0;
const STEADY_GROWTH_FACTOR: f64 = 1.25;
const DECAY_FACTOR: f64 = 0.90;
/// Consecutive rounds without meaningful growth before startup ends.
const STARTUP_EXIT_ROUNDS: u32 = 3;

/// A snapshot taken when a write is sent, passed back when it is acked.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SendToken {
    sent_time: f64,
    size: f64,
    delivered_at_send: f64,
    delivered_time_at_send: f64,
    window_at_send: f64,
    window_full_at_send: bool,
}

#[derive(Debug)]
pub(crate) struct FlowController {
    /// The sender blocks when `bytes_in_flight >= window`.
    pub(crate) window: f64,
    pub(crate) bytes_in_flight: f64,
    pub(crate) in_startup_phase: bool,
    delivered: f64,
    delivered_time: f64,
    first_ack_time: f64,
    first_ack_delivered: f64,
    min_rtt: f64,
    rounds_without_increase: u32,
    last_round_window: f64,
    round_start_time: f64,
}

impl Default for FlowController {
    fn default() -> FlowController {
        FlowController {
            window: INITIAL_WINDOW,
            bytes_in_flight: 0.0,
            in_startup_phase: true,
            delivered: 0.0,
            delivered_time: 0.0,
            first_ack_time: 0.0,
            first_ack_delivered: 0.0,
            min_rtt: f64::INFINITY,
            rounds_without_increase: 0,
            last_round_window: 0.0,
            round_start_time: 0.0,
        }
    }
}

impl FlowController {
    /// Records a write of `size` bytes sent at `now`. Returns its token and
    /// whether the sender should block until an ack frees space.
    pub(crate) fn on_send(&mut self, size: usize, now: f64) -> (SendToken, bool) {
        let size = size as f64;
        self.bytes_in_flight += size;
        let token = SendToken {
            sent_time: now,
            size,
            delivered_at_send: self.delivered,
            delivered_time_at_send: self.delivered_time,
            window_at_send: self.window,
            window_full_at_send: self.bytes_in_flight >= self.window,
        };
        (token, token.window_full_at_send)
    }

    /// Records that a write failed, without updating any estimates.
    pub(crate) fn on_error(&mut self, token: SendToken) {
        self.bytes_in_flight -= token.size;
    }

    /// Records the ack of a write at `now`. Returns whether a blocked sender
    /// may continue.
    pub(crate) fn on_ack(&mut self, token: SendToken, now: f64) -> bool {
        self.delivered += token.size;
        self.delivered_time = now;
        self.bytes_in_flight -= token.size;
        self.min_rtt = self.min_rtt.min(now - token.sent_time);

        if self.first_ack_time == 0.0 {
            // Bandwidth needs an interval between two acks.
            self.first_ack_time = now;
            self.first_ack_delivered = self.delivered;
            return self.bytes_in_flight < self.window;
        }

        // A write sent before any ack measures from the first ack.
        let (base_time, base_delivered) = if token.delivered_time_at_send == 0.0 {
            (self.first_ack_time, self.first_ack_delivered)
        } else {
            (token.delivered_time_at_send, token.delivered_at_send)
        };
        if now <= base_time {
            // A coarse clock left no interval to measure bandwidth over.
            return self.bytes_in_flight < self.window;
        }
        let bandwidth = (self.delivered - base_delivered) / (now - base_time);
        let growth = if self.in_startup_phase {
            STARTUP_GROWTH_FACTOR
        } else {
            STEADY_GROWTH_FACTOR
        };

        // The BDP, plus headroom in case the window itself limited bandwidth,
        // growing by at most `growth` per round trip.
        let mut window = (bandwidth * self.min_rtt * growth).min(token.window_at_send * growth);
        window = if token.window_full_at_send {
            window.max(token.window_at_send * DECAY_FACTOR)
        } else {
            // The application, not the link, limited this write.
            window.max(self.window)
        };
        self.window = window.clamp(MIN_WINDOW, MAX_WINDOW);

        if self.in_startup_phase && token.sent_time >= self.round_start_time {
            if self.window > self.last_round_window * STEADY_GROWTH_FACTOR {
                self.rounds_without_increase = 0;
            } else {
                self.rounds_without_increase += 1;
                if self.rounds_without_increase >= STARTUP_EXIT_ROUNDS {
                    self.in_startup_phase = false;
                }
            }
            self.round_start_time = now;
            self.last_round_window = self.window;
        }

        self.bytes_in_flight < self.window
    }
}

#[cfg(test)]
mod tests {
    // Ported from __tests__/flow-control.test.ts at capnweb@0.13.1.
    use super::*;

    /// Chunk sizes to cycle through, to emulate an irregular writer.
    const CHUNK_SIZES: [usize; 8] = [32 * 1024, 4 * 1024, 16000, 12345, 16, 9999, 4321, 8];

    /// A stream over a link with a fixed round-trip time (ms) and bandwidth
    /// (bytes/ms), on a fake clock. Acks arrive in send order.
    struct Simulator {
        rtt: f64,
        bandwidth: f64,
        t: f64,
        blocked: bool,
        /// The link is busy sending earlier writes until this time.
        link_occupied_until: f64,
        fc: FlowController,
        /// Tokens of writes in flight, with the time each is acked.
        in_flight: std::collections::VecDeque<(SendToken, f64)>,
        next_chunk: usize,
    }

    /// 100ms round trips at 10 KiB/ms, a BDP of 1000 KiB: larger than the
    /// initial window, so a saturated window grows.
    fn simulator() -> Simulator {
        Simulator {
            rtt: 100.0,
            bandwidth: 10.0 * 1024.0,
            t: 0.0,
            blocked: false,
            link_occupied_until: 0.0,
            fc: FlowController::default(),
            in_flight: Default::default(),
            next_chunk: 0,
        }
    }

    impl Simulator {
        fn bdp(&self) -> f64 {
            self.rtt * self.bandwidth
        }

        fn send(&mut self, size: usize) {
            self.link_occupied_until =
                self.link_occupied_until.max(self.t) + size as f64 / self.bandwidth;
            let (token, block) = self.fc.on_send(size, self.t);
            self.in_flight
                .push_back((token, self.link_occupied_until + self.rtt));
            self.blocked = block;
        }

        /// Sends until blocked, returning the number of writes sent.
        fn fill_window(&mut self, size: usize) -> usize {
            let mut count = 0;
            while !self.blocked {
                count += 1;
                self.send(size);
            }
            count
        }

        fn wait_for_next_ack(&mut self) {
            if let Some((token, ack_time)) = self.in_flight.pop_front() {
                self.t = ack_time;
                if self.fc.on_ack(token, self.t) {
                    self.blocked = false;
                }
            }
        }

        /// Writes as fast as the window allows for `duration`, then drains.
        fn saturate_for(&mut self, duration: f64) {
            let end = self.t + duration;
            while self.t < end {
                if self.blocked {
                    self.wait_for_next_ack();
                } else {
                    let size = CHUNK_SIZES[self.next_chunk % CHUNK_SIZES.len()];
                    self.next_chunk += 1;
                    self.send(size);
                }
            }
            while !self.in_flight.is_empty() {
                self.wait_for_next_ack();
            }
        }
    }

    // "blocks when window is full"
    #[test]
    fn blocks_when_the_window_is_full() {
        let mut sim = simulator();
        assert_eq!(sim.fill_window(64 * 1024), 4);
        assert_eq!(sim.fc.bytes_in_flight, INITIAL_WINDOW);
    }

    // "unblocks after ack frees space"
    #[test]
    fn unblocks_after_an_ack_frees_space() {
        let mut sim = simulator();
        for t in 0..3 {
            sim.t = t as f64;
            sim.send(64 * 1024);
        }
        sim.t = 3.0;
        assert!(!sim.blocked);
        sim.send(64 * 1024);
        assert!(sim.blocked);
        sim.wait_for_next_ack();
        assert!(!sim.blocked);
        assert_eq!(sim.fc.bytes_in_flight, 192.0 * 1024.0);
    }

    // "window grows during startup"
    #[test]
    fn window_grows_during_startup() {
        let mut sim = simulator();
        sim.saturate_for(sim.rtt * 5.0);
        assert!(sim.fc.window > sim.bdp());
    }

    // "exits startup after window growth plateaus" and "steady-state window
    // converges near BDP"
    #[test]
    fn window_settles_near_the_bdp_after_startup() {
        let mut sim = simulator();
        sim.saturate_for(sim.rtt * 50.0);
        assert!(!sim.fc.in_startup_phase);
        for _ in 0..2 {
            assert!(sim.fc.window > sim.bdp() * 1.2, "{}", sim.fc.window);
            assert!(sim.fc.window < sim.bdp() * 1.3, "{}", sim.fc.window);
            sim.saturate_for(sim.rtt * 20.0);
        }
    }

    // "window does not shrink when app-limited"
    #[test]
    fn window_does_not_shrink_when_the_app_is_slow() {
        let mut sim = simulator();
        sim.saturate_for(sim.rtt * 50.0);
        let window = sim.fc.window;
        for _ in 0..50 {
            sim.send(1024);
            sim.wait_for_next_ack();
        }
        assert_eq!(sim.fc.window, window);
    }

    // "window shrinks when pipe bandwidth decreases"
    #[test]
    fn window_shrinks_when_bandwidth_drops() {
        let mut sim = simulator();
        sim.saturate_for(sim.rtt * 50.0);
        assert!(sim.fc.window > sim.bdp());
        sim.bandwidth /= 4.0;
        sim.saturate_for(sim.rtt * 200.0);
        assert!(sim.fc.window < sim.bdp() * 2.0, "{}", sim.fc.window);
    }

    // "onError restores bytesInFlight without changing window"
    #[test]
    fn an_error_frees_space_without_changing_the_window() {
        let mut sim = simulator();
        sim.saturate_for(sim.rtt * 5.0);
        let window = sim.fc.window;
        let (token, _) = sim.fc.on_send(64 * 1024, sim.t);
        sim.fc.on_error(token);
        assert_eq!(sim.fc.bytes_in_flight, 0.0);
        assert_eq!(sim.fc.window, window);
    }

    // "growth collar limits window increase to growthFactor per RTT"
    #[test]
    fn window_at_most_doubles_per_round_trip_in_startup() {
        let mut sim = simulator();
        sim.fill_window(64 * 1024);
        sim.wait_for_next_ack();
        let window = sim.fc.window;
        sim.fill_window(64 * 1024);
        while !sim.in_flight.is_empty() {
            sim.wait_for_next_ack();
        }
        assert!(sim.fc.window > window);
        assert!(sim.fc.window <= window * 2.0 + 1.0);
    }

    // Not upstream: a coarse clock can report two acks, and their sends, at
    // the same time, which leaves no interval to measure.
    #[test]
    fn acks_within_one_clock_tick_keep_the_window() {
        let mut fc = FlowController::default();
        let (first, _) = fc.on_send(1024, 5.0);
        let (second, _) = fc.on_send(1024, 5.0);
        fc.on_ack(first, 5.0);
        assert!(fc.on_ack(second, 5.0));
        assert_eq!(fc.window, INITIAL_WINDOW);
    }

    // "minimum window is enforced"
    #[test]
    fn window_is_at_least_the_minimum() {
        let mut sim = simulator();
        sim.rtt = 1.0;
        sim.bandwidth = 1.0;
        sim.saturate_for(10_000_000.0);
        assert_eq!(sim.fc.window, MIN_WINDOW);
    }
}
