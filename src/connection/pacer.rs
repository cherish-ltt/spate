use std::time::{Duration, Instant};

const PACING_MIN_BURST_BYTES: usize = 16 * 1024;
const PACING_DEFAULT_BURST_BYTES: usize = 32 * 1024;
const PACING_MAX_BURST_BYTES: usize = 256 * 1024;
const PACING_BURST_HORIZON_SECS: f64 = 0.004;
const PACING_MIN_SRTT: Duration = Duration::from_millis(1);

#[derive(Clone, Copy, Debug)]
pub(super) struct PacingParams {
    pub(super) explicit_rate_bps: Option<f64>,
    pub(super) srtt: Option<Duration>,
    pub(super) cwnd_bytes: usize,
}

#[derive(Debug)]
pub(super) struct BytePacer {
    tokens: f64,
    last_refill: Instant,
}

impl BytePacer {
    pub(super) fn new(now: Instant) -> Self {
        Self { tokens: PACING_DEFAULT_BURST_BYTES as f64, last_refill: now }
    }

    #[inline]
    fn effective_rate(params: PacingParams) -> Option<f64> {
        if let Some(rate) = params.explicit_rate_bps.filter(|&r| r > 1.0 && r.is_finite()) {
            return Some(rate);
        }
        let srtt = params.srtt.filter(|&s| s >= PACING_MIN_SRTT)?;
        let rate = (params.cwnd_bytes as f64 / srtt.as_secs_f64()) * 1.25;
        (rate > 1.0 && rate.is_finite()).then_some(rate)
    }

    #[inline]
    fn burst_for_rate(rate_bps: f64) -> usize {
        ((rate_bps * PACING_BURST_HORIZON_SECS) as usize)
            .clamp(PACING_MIN_BURST_BYTES, PACING_MAX_BURST_BYTES)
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
    pub(super) fn ready(&mut self, now: Instant, params: PacingParams) -> bool {
        let Some(rate) = Self::effective_rate(params) else {
            return true;
        };
        let burst = Self::burst_for_rate(rate);
        self.refill(now, rate, burst);
        self.tokens >= 1.0
    }

    #[inline]
    pub(super) fn on_sent(&mut self, now: Instant, bytes: usize, params: PacingParams) {
        let Some(rate) = Self::effective_rate(params) else {
            self.last_refill = now;
            return;
        };
        let burst = Self::burst_for_rate(rate);
        self.refill(now, rate, burst);
        self.tokens -= bytes as f64;
    }

    #[inline]
    pub(super) fn next_ready_at(&mut self, now: Instant, params: PacingParams) -> Option<Instant> {
        let rate = Self::effective_rate(params)?;
        let burst = Self::burst_for_rate(rate);
        self.refill(now, rate, burst);
        if self.tokens >= 1.0 {
            return None;
        }
        let deficit = 1.0 - self.tokens;
        Some(now + Duration::from_secs_f64((deficit / rate).max(0.000_05)))
    }
}
