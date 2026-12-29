use std::time::{Duration, Instant};

const PACING_MIN_BURST_BYTES: usize = 16 * 1024;
const PACING_DEFAULT_BURST_BYTES: usize = 32 * 1024;
const PACING_MAX_BURST_BYTES: usize = 128 * 1024;
const PACING_SMALL_CWND_THRESHOLD: usize = 768 * 1024;
const PACING_BURST_HORIZON_SECS: f64 = 0.003;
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
    fn burst_for_params(rate_bps: f64, cwnd_bytes: usize) -> usize {
        let (horizon, min_burst, cwnd_cap) = if cwnd_bytes < PACING_SMALL_CWND_THRESHOLD {
            (0.002, PACING_MIN_BURST_BYTES, (cwnd_bytes / 8).max(PACING_MIN_BURST_BYTES))
        } else {
            (PACING_BURST_HORIZON_SECS, 24 * 1024, (cwnd_bytes / 4).max(24 * 1024))
        };
        let time_burst = (rate_bps * horizon) as usize;
        time_burst.min(cwnd_cap).clamp(min_burst, PACING_MAX_BURST_BYTES)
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
        let burst = Self::burst_for_params(rate, params.cwnd_bytes);
        self.refill(now, rate, burst);
        self.tokens >= 1.0
    }

    #[inline]
    pub(super) fn on_sent(&mut self, now: Instant, bytes: usize, params: PacingParams) {
        let Some(rate) = Self::effective_rate(params) else {
            self.last_refill = now;
            return;
        };
        let burst = Self::burst_for_params(rate, params.cwnd_bytes);
        self.refill(now, rate, burst);
        self.tokens -= bytes as f64;
    }

    #[inline]
    pub(super) fn next_ready_at(&mut self, now: Instant, params: PacingParams) -> Option<Instant> {
        let rate = Self::effective_rate(params)?;
        let burst = Self::burst_for_params(rate, params.cwnd_bytes);
        self.refill(now, rate, burst);
        if self.tokens >= 1.0 {
            return None;
        }
        let deficit = 1.0 - self.tokens;
        Some(now + Duration::from_secs_f64((deficit / rate).max(0.000_05)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pacer_tightens_burst_for_small_cwnd_and_caps_high_rate() {
        // Shallow-queue cwnd (~240 KiB) at 100 Mbps (12.5 MB/s):
        // 2ms horizon = 25 KiB, cwnd / 8 = 30 KiB -> burst = 25 KiB (well below old 64-256 KiB).
        let small_burst = BytePacer::burst_for_params(12_500_000.0, 240 * 1024);
        assert!(
            (PACING_MIN_BURST_BYTES..=30 * 1024).contains(&small_burst),
            "unexpected small-cwnd burst: {small_burst}"
        );

        // Very small cwnd (~128 KiB) clamps to PACING_MIN_BURST_BYTES (16 KiB).
        assert_eq!(BytePacer::burst_for_params(12_500_000.0, 128 * 1024), PACING_MIN_BURST_BYTES);

        // High-BDP 500 Mbps (62.5 MB/s) with 12 MiB cwnd caps at PACING_MAX_BURST_BYTES (128 KiB).
        assert_eq!(
            BytePacer::burst_for_params(62_500_000.0, 12 * 1024 * 1024),
            PACING_MAX_BURST_BYTES
        );
    }

    #[test]
    fn pacer_refills_and_computes_next_ready_at() {
        let t0 = Instant::now();
        let mut pacer = BytePacer::new(t0);
        let params = PacingParams {
            explicit_rate_bps: Some(10_000_000.0), // 10 MB/s
            srtt: Some(Duration::from_millis(100)),
            cwnd_bytes: 2 * 1024 * 1024,
        };
        assert!(pacer.ready(t0, params));
        // Consume 40 KiB from initial 32 KiB burst -> -8 KiB deficit.
        pacer.on_sent(t0, 40 * 1024, params);
        assert!(!pacer.ready(t0, params));
        let wake = pacer.next_ready_at(t0, params).expect("should schedule wakeup");
        assert!(wake > t0 && wake <= t0 + Duration::from_millis(2));
        assert!(pacer.ready(wake + Duration::from_micros(100), params));
    }
}
