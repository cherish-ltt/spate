use std::time::{Duration, Instant};

const PACING_BURST_BYTES: usize = 32 * 1024;
const PACING_MIN_SRTT: Duration = Duration::from_millis(1);

#[derive(Debug)]
pub(super) struct BytePacer {
    tokens: f64,
    last_refill: Instant,
}

impl BytePacer {
    pub(super) fn new(now: Instant) -> Self {
        Self { tokens: PACING_BURST_BYTES as f64, last_refill: now }
    }

    #[inline]
    fn rate_bps(srtt: Option<Duration>, cwnd_bytes: usize) -> Option<f64> {
        let srtt = srtt.filter(|&s| s >= PACING_MIN_SRTT)?;
        let rate = (cwnd_bytes as f64 / srtt.as_secs_f64()) * 1.25;
        (rate > 1.0).then_some(rate)
    }

    #[inline]
    fn refill(&mut self, now: Instant, rate_bps: f64, burst: usize) {
        let dt = now.saturating_duration_since(self.last_refill).as_secs_f64();
        if dt > 0.0 {
            self.tokens = (self.tokens + dt * rate_bps).min(burst as f64);
            self.last_refill = now;
        }
    }

    #[inline]
    pub(super) fn ready(
        &mut self,
        now: Instant,
        srtt: Option<Duration>,
        cwnd_bytes: usize,
    ) -> bool {
        let Some(rate) = Self::rate_bps(srtt, cwnd_bytes) else {
            return true;
        };
        self.refill(now, rate, PACING_BURST_BYTES);
        self.tokens >= 1.0
    }

    #[inline]
    pub(super) fn on_sent(
        &mut self,
        now: Instant,
        bytes: usize,
        srtt: Option<Duration>,
        cwnd_bytes: usize,
    ) {
        let Some(rate) = Self::rate_bps(srtt, cwnd_bytes) else {
            self.last_refill = now;
            return;
        };
        self.refill(now, rate, PACING_BURST_BYTES);
        self.tokens -= bytes as f64;
    }

    #[inline]
    pub(super) fn next_ready_at(
        &mut self,
        now: Instant,
        srtt: Option<Duration>,
        cwnd_bytes: usize,
    ) -> Option<Instant> {
        let rate = Self::rate_bps(srtt, cwnd_bytes)?;
        self.refill(now, rate, PACING_BURST_BYTES);
        if self.tokens >= 1.0 {
            return None;
        }
        let deficit = 1.0 - self.tokens;
        Some(now + Duration::from_secs_f64((deficit / rate).max(0.000_05)))
    }
}
