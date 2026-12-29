use std::time::{Duration, Instant};

use crate::budget::{AUTO_TUNE_BASE_BYTES, AUTO_TUNE_DECAY_INTERVAL, AUTO_TUNE_DECAY_STREAK};

const DEFAULT_SAMPLE_RTT: Duration = Duration::from_millis(100);
const MIN_SAMPLE_RTT: Duration = Duration::from_millis(10);
const DECAY_COOLDOWN_MIN: Duration = Duration::from_millis(200);
const DECAY_RATE_THRESHOLD: f64 = 0.20;

#[derive(Debug)]
pub(super) struct AutoTuneWindow {
    target: usize,
    prev_sample_bytes: usize,
    sample_bytes: usize,
    sample_start: Instant,
    last_expand_at: Option<Instant>,
    expand_streak: u8,
    decay_bytes: usize,
    decay_start: Instant,
    cooldown_until: Option<Instant>,
    low_streak: u8,
}

impl AutoTuneWindow {
    pub(super) fn new(now: Instant) -> Self {
        Self {
            target: AUTO_TUNE_BASE_BYTES,
            prev_sample_bytes: 0,
            sample_bytes: 0,
            sample_start: now,
            last_expand_at: None,
            expand_streak: 0,
            decay_bytes: 0,
            decay_start: now,
            cooldown_until: None,
            low_streak: 0,
        }
    }

    #[inline]
    pub(super) fn target(&self) -> usize {
        self.target
    }

    #[inline]
    fn sample_window(rtt: Option<Duration>) -> Duration {
        rtt.unwrap_or(DEFAULT_SAMPLE_RTT).max(MIN_SAMPLE_RTT)
    }

    #[inline]
    fn in_cooldown(&self, now: Instant) -> bool {
        self.cooldown_until.is_some_and(|until| now < until)
    }

    /// Event-driven fast expansion guarded by per-RTT real throughput: expands only when real
    /// bytes processed within one RTT window reach at least half the current target (`0.50 * eff / RTT`),
    /// leaving a clean hysteresis deadband above the `0.20 * target / RTT` decay threshold after doubling.
    pub(super) fn record_progress(
        &mut self,
        bytes: usize,
        now: Instant,
        rtt: Option<Duration>,
        pool_share: usize,
    ) -> bool {
        if bytes == 0 {
            return false;
        }
        self.decay_bytes = self.decay_bytes.saturating_add(bytes);
        if self.in_cooldown(now) {
            return false;
        }
        let sample_window = Self::sample_window(rtt);
        let elapsed = now.saturating_duration_since(self.sample_start);
        let effective_bytes = if elapsed <= sample_window {
            self.sample_bytes = self.sample_bytes.saturating_add(bytes);
            let prev_weight =
                sample_window.saturating_sub(elapsed).as_secs_f64() / sample_window.as_secs_f64();
            self.sample_bytes
                .saturating_add(((self.prev_sample_bytes as f64) * prev_weight).round() as usize)
        } else if elapsed <= sample_window.saturating_mul(2) {
            self.prev_sample_bytes = self.sample_bytes;
            self.sample_bytes = bytes;
            self.sample_start += sample_window;
            let new_elapsed = now.saturating_duration_since(self.sample_start);
            let prev_weight = sample_window.saturating_sub(new_elapsed).as_secs_f64()
                / sample_window.as_secs_f64();
            self.sample_bytes
                .saturating_add(((self.prev_sample_bytes as f64) * prev_weight).round() as usize)
        } else {
            self.prev_sample_bytes = 0;
            self.sample_bytes = bytes;
            self.sample_start = now;
            self.sample_bytes
        };
        let eff = self.target.min(pool_share).max(1);
        if effective_bytes >= eff / 2 && self.target < pool_share {
            let since_expand = self.last_expand_at.map(|t| now.saturating_duration_since(t));
            let consecutive_rtt_ramp = since_expand
                .is_some_and(|d| d > sample_window / 2 && d <= sample_window.saturating_mul(2));
            if consecutive_rtt_ramp {
                self.expand_streak = self.expand_streak.saturating_add(1);
            } else {
                self.expand_streak = 1;
            }
            // When consecutive RTT rounds keep saturating the expanded window (high-BDP ramp),
            // step by 4x (strictly capped by `pool_share`) so 2 -> 4 -> 16 -> 64 MiB completes
            // without stalling extra RTTs at intermediate power-of-two caps.
            let mult =
                if self.target > AUTO_TUNE_BASE_BYTES && self.expand_streak >= 2 { 4 } else { 2 };
            self.target =
                self.target.saturating_mul(mult).min(pool_share).max(AUTO_TUNE_BASE_BYTES);
            self.prev_sample_bytes = 0;
            self.sample_bytes = 0;
            self.sample_start = now;
            self.last_expand_at = Some(now);
            self.cooldown_until = None;
            self.low_streak = 0;
            return true;
        }
        false
    }

    /// Expands immediately when active out-of-order backlog for a fast reader already occupies
    /// at least 1/2 of the current target, avoiding HoL stalls under high-RTT random packet loss
    /// even before the receiver acquires an SRTT sample.
    pub(super) fn record_pressure_expand(
        &mut self,
        occupied_bytes: usize,
        now: Instant,
        pool_share: usize,
    ) -> bool {
        if self.in_cooldown(now) {
            return false;
        }
        let eff = self.target.min(pool_share).max(1);
        if occupied_bytes >= eff / 2 && self.target < pool_share {
            self.target = self.target.saturating_mul(2).min(pool_share).max(AUTO_TUNE_BASE_BYTES);
            self.prev_sample_bytes = 0;
            self.sample_bytes = 0;
            self.sample_start = now;
            self.cooldown_until = None;
            self.low_streak = 0;
            return true;
        }
        false
    }

    /// Clamps `target` down to `pool_share` (while keeping at least `AUTO_TUNE_BASE_BYTES`) so a
    /// connection shrunk by peer contention cannot retain an inflated target above its current share.
    pub(super) fn clamp_to_share(&mut self, pool_share: usize) {
        let cap = pool_share.max(AUTO_TUNE_BASE_BYTES);
        if self.target > cap {
            self.target = cap;
        }
    }

    /// Gentle decay: checks every 1s; two consecutive low-utilization periods (`< 0.20 * target / RTT`)
    /// halve `target` back down toward `AUTO_TUNE_BASE_BYTES`, reset the expansion sample window,
    /// and apply a brief cooldown to prevent immediate rebound oscillation.
    pub(super) fn maybe_decay(
        &mut self,
        now: Instant,
        rtt: Option<Duration>,
        active_buffered_bytes: usize,
    ) -> bool {
        if self.target <= AUTO_TUNE_BASE_BYTES {
            self.decay_bytes = 0;
            self.decay_start = now;
            self.low_streak = 0;
            return false;
        }
        let elapsed = now.saturating_duration_since(self.decay_start);
        if elapsed < AUTO_TUNE_DECAY_INTERVAL {
            return false;
        }
        let rtt_secs = Self::sample_window(rtt).as_secs_f64();
        let per_rtt_bytes = (self.decay_bytes as f64) * (rtt_secs / elapsed.as_secs_f64());
        self.decay_bytes = 0;
        self.decay_start = now;
        if active_buffered_bytes >= self.target / 4 {
            self.low_streak = 0;
            return false;
        }
        if per_rtt_bytes < (self.target as f64) * DECAY_RATE_THRESHOLD {
            self.low_streak = self.low_streak.saturating_add(1);
            if self.low_streak >= AUTO_TUNE_DECAY_STREAK {
                self.target = (self.target / 2).max(AUTO_TUNE_BASE_BYTES);
                self.prev_sample_bytes = 0;
                self.sample_bytes = 0;
                self.sample_start = now;
                self.expand_streak = 0;
                self.last_expand_at = None;
                let cooldown = Self::sample_window(rtt).saturating_mul(2).max(DECAY_COOLDOWN_MIN);
                self.cooldown_until = Some(now + cooldown);
                self.low_streak = 0;
                return true;
            }
        } else {
            self.low_streak = 0;
        }
        false
    }

    #[inline]
    pub(super) fn next_decay_at(&self) -> Option<Instant> {
        (self.target > AUTO_TUNE_BASE_BYTES).then_some(self.decay_start + AUTO_TUNE_DECAY_INTERVAL)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auto_tune_fast_expand_slow_decay_and_slow_rate_guard() {
        let t0 = Instant::now();
        let rtt = Some(Duration::from_millis(100));
        let share = 76 * 1024 * 1024;
        let mut at = AutoTuneWindow::new(t0);
        assert_eq!(at.target(), AUTO_TUNE_BASE_BYTES);
        assert!(at.next_decay_at().is_none());

        // Slow rate: < 50% of 2 MiB across separate RTT windows must not expand.
        assert!(!at.record_progress(512 * 1024, t0, rtt, share));
        assert!(!at.record_progress(512 * 1024, t0 + Duration::from_millis(250), rtt, share));
        assert_eq!(at.target(), AUTO_TUNE_BASE_BYTES);

        // Fast rate: >= 50% of 2 MiB within one RTT doubles target -> 4 MiB -> 8 MiB.
        assert!(at.record_progress(1024 * 1024, t0 + Duration::from_millis(300), rtt, share));
        assert_eq!(at.target(), 4 * 1024 * 1024);
        assert!(at.next_decay_at().is_some());
        assert!(at.record_progress(2 * 1024 * 1024, t0 + Duration::from_millis(350), rtt, share));
        assert_eq!(at.target(), 8 * 1024 * 1024);

        // Gentle decay: 1s low-utilization is streak 1 (no shrink yet); 2nd 1s halves 8 MiB -> 4 MiB.
        assert!(!at.maybe_decay(t0 + Duration::from_millis(1400), rtt, 0));
        assert_eq!(at.target(), 8 * 1024 * 1024);
        assert!(at.maybe_decay(t0 + Duration::from_millis(2500), rtt, 0));
        assert_eq!(at.target(), 4 * 1024 * 1024);
        // Immediate rebound during post-decay cooldown must be suppressed.
        assert!(!at.record_progress(2 * 1024 * 1024, t0 + Duration::from_millis(2520), rtt, share));
        assert_eq!(at.target(), 4 * 1024 * 1024);
        assert!(!at.maybe_decay(t0 + Duration::from_millis(3600), rtt, 0));
        assert!(at.maybe_decay(t0 + Duration::from_millis(4700), rtt, 0));
        assert_eq!(at.target(), AUTO_TUNE_BASE_BYTES);
        assert!(at.next_decay_at().is_none());
    }

    #[test]
    fn auto_tune_zero_oscillation_across_steady_rates_128_to_1024_kib_per_rtt() {
        let share = 256 * 1024 * 1024 * 60 / 100;
        let rtt = Some(Duration::from_millis(200));
        for rate_kib in
            [128usize, 256, 320, 352, 384, 448, 480, 500, 512, 544, 640, 704, 736, 768, 1024]
        {
            let t0 = Instant::now();
            let mut at = AutoTuneWindow::new(t0);
            let mut changes = Vec::new();
            for tick in 1..=600u64 {
                let now = t0 + Duration::from_millis(tick * 20);
                let progress = (tick as usize * rate_kib * 1024 / 10)
                    - ((tick as usize - 1) * rate_kib * 1024 / 10);
                let prev = at.target();
                if at.record_progress(progress, now, rtt, share) {
                    at.clamp_to_share(share);
                }
                at.maybe_decay(now, rtt, rate_kib * 1024);
                if prev != at.target() {
                    changes.push((tick * 20, at.target()));
                }
            }
            assert!(
                changes.len() <= 1,
                "steady rate {rate_kib} KiB/RTT oscillated ({} transitions): {changes:?}",
                changes.len()
            );
        }
    }

    #[test]
    fn auto_tune_unknown_srtt_uses_100ms_sample_window_floor() {
        let t0 = Instant::now();
        let share = 32 * 1024 * 1024;
        let mut at = AutoTuneWindow::new(t0);
        // Across 80ms with unknown SRTT, progress accumulates in the same 100ms window instead of
        // being wiped every 10ms.
        assert!(!at.record_progress(600 * 1024, t0, None, share));
        assert!(at.record_progress(600 * 1024, t0 + Duration::from_millis(80), None, share));
        assert_eq!(at.target(), 4 * 1024 * 1024);
    }

    #[test]
    fn auto_tune_sliding_window_carries_across_rtt_boundary() {
        let t0 = Instant::now();
        let rtt = Some(Duration::from_millis(100));
        let share = 32 * 1024 * 1024;
        let mut at = AutoTuneWindow::new(t0);

        // 700 KiB at 90ms + 500 KiB at 110ms (across the 100ms boundary): weighted carry-over
        // (700 * 0.9 + 500 = 1130 KiB >= 1024 KiB) expands without losing an extra RTT.
        assert!(!at.record_progress(700 * 1024, t0 + Duration::from_millis(90), rtt, share));
        assert!(at.record_progress(500 * 1024, t0 + Duration::from_millis(110), rtt, share));
        assert_eq!(at.target(), 4 * 1024 * 1024);

        // Idle gap > 2 * sample_window resets carry-over so sparse traffic cannot accumulate.
        assert!(!at.record_progress(1024 * 1024, t0 + Duration::from_millis(400), rtt, share));
        assert!(!at.record_progress(1024 * 1024, t0 + Duration::from_millis(700), rtt, share));
        assert_eq!(at.target(), 4 * 1024 * 1024);
    }

    #[test]
    fn auto_tune_consecutive_rtt_ramp_steps_4x_and_respects_pool_share() {
        let t0 = Instant::now();
        let rtt = Some(Duration::from_millis(100));
        let share = 20 * 1024 * 1024;
        let mut at = AutoTuneWindow::new(t0);
        assert_eq!(at.target(), AUTO_TUNE_BASE_BYTES);

        // First expansion from base 2 MiB stays 2x -> 4 MiB.
        assert!(at.record_progress(1024 * 1024, t0 + Duration::from_millis(90), rtt, share));
        assert_eq!(at.target(), 4 * 1024 * 1024);

        // Consecutive RTT saturation (~100ms later) steps 4x -> 16 MiB.
        assert!(at.record_progress(2 * 1024 * 1024, t0 + Duration::from_millis(190), rtt, share));
        assert_eq!(at.target(), 16 * 1024 * 1024);

        // Next consecutive RTT saturation is strictly capped at pool_share (20 MiB).
        assert!(at.record_progress(8 * 1024 * 1024, t0 + Duration::from_millis(290), rtt, share));
        assert_eq!(at.target(), share);
    }
}
