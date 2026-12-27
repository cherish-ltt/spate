use std::time::{Duration, Instant};

const BW_FILTER_LEN: u64 = 10;
const STARTUP_PACING_GAIN: f64 = 2.89;
const DRAIN_PACING_GAIN: f64 = 0.5;
const PROBE_UP_GAIN: f64 = 1.25;
const PROBE_DOWN_GAIN: f64 = 0.75;
const CWND_GAIN: f64 = 2.0;
const STARTUP_GROWTH_TARGET: f64 = 1.25;
const STARTUP_FULL_BW_ROUNDS: u8 = 3;
const PROBE_BW_CRUISE_ROUNDS: u64 = 6;
const PROBE_BW_MAX_CRUISE_DUR: Duration = Duration::from_millis(1200);
const MIN_RTT_EXPIRY: Duration = Duration::from_secs(10);
const PROBE_RTT_DURATION: Duration = Duration::from_millis(200);
const MAX_LOSS_COMP_GAIN: f64 = 1.35;
const MIN_SAMPLE_INTERVAL: Duration = Duration::from_micros(100);
const LOSS_EWMA_ALPHA: f64 = 63.0 / 64.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ProbeBwPhase {
    Cruise,
    Refill,
    Up,
    Down,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum BbrMode {
    Startup,
    Drain,
    ProbeBw(ProbeBwPhase),
    ProbeRtt,
}

/// Zero-allocation 3-slot Kathleen Nichols windowed max-filter over `BW_FILTER_LEN` RTT rounds.
#[derive(Clone, Copy, Debug, Default)]
struct MaxBwFilter {
    samples: [(u64, f64); 3],
}

impl MaxBwFilter {
    #[inline]
    fn max(&self) -> f64 {
        self.samples[0].1
    }

    fn update(&mut self, round: u64, bw: f64) {
        if bw <= 0.0 || !bw.is_finite() {
            return;
        }
        if self.samples[0].1 == 0.0
            || bw >= self.samples[0].1
            || round.saturating_sub(self.samples[2].0) > BW_FILTER_LEN
        {
            self.samples = [(round, bw); 3];
            return;
        }
        if bw >= self.samples[1].1 {
            self.samples[1] = (round, bw);
            self.samples[2] = (round, bw);
        } else if bw >= self.samples[2].1 {
            self.samples[2] = (round, bw);
        }
        let dt = round.saturating_sub(self.samples[0].0);
        if dt > BW_FILTER_LEN {
            self.samples[0] = self.samples[1];
            self.samples[1] = self.samples[2];
            self.samples[2] = (round, bw);
            if round.saturating_sub(self.samples[0].0) > BW_FILTER_LEN {
                self.samples[0] = self.samples[1];
                self.samples[1] = self.samples[2];
            }
        } else if self.samples[1].0 == self.samples[0].0 && dt > BW_FILTER_LEN / 4 {
            self.samples[2] = (round, bw);
            self.samples[1] = (round, bw);
        } else if self.samples[2].0 == self.samples[1].0 && dt > BW_FILTER_LEN / 2 {
            self.samples[2] = (round, bw);
        }
    }
}

/// Delivery-rate sample extracted from a single ACK batch.
#[derive(Clone, Copy, Debug)]
pub(super) struct RateSample {
    pub(super) delivered_bytes: u64,
    pub(super) interval: Duration,
    pub(super) prior_delivered: u64,
    pub(super) acked_pkts: usize,
    pub(super) acked_bytes: usize,
    pub(super) is_app_limited: bool,
    pub(super) latest_rtt: Option<Duration>,
    pub(super) srtt: Option<Duration>,
    pub(super) reordering_time: Duration,
    pub(super) inflight_before: usize,
    pub(super) inflight_after: usize,
}

/// Congestion-window bounds and delivered-byte context passed to [`BbrState::on_ack`].
#[derive(Clone, Copy, Debug)]
pub(super) struct AckContext {
    pub(super) total_delivered: u64,
    pub(super) min_cwnd: usize,
    pub(super) max_cwnd: usize,
    pub(super) current_cwnd: usize,
}

/// Loss context passed to [`BbrState::on_loss`].
#[derive(Clone, Copy, Debug)]
pub(super) struct LossContext {
    pub(super) lost_pkts: usize,
    pub(super) srtt: Option<Duration>,
    pub(super) latest_rtt: Option<Duration>,
    pub(super) reordering_time: Duration,
    pub(super) inflight_before: usize,
    pub(super) min_cwnd: usize,
    pub(super) max_cwnd: usize,
    pub(super) current_cwnd: usize,
}

/// BBRv2 bandwidth-delay-product congestion controller tuned for high-RTT random-loss WANs.
///
/// Key properties:
/// - Tracks bottleneck delivery rate via a 10-RTT windowed max filter and `min_rtt` over 10s.
/// - Distinguishes non-congestive random WAN loss (flat RTT near `min_rtt`) from congestive
///   queue buildup (`srtt` / `latest_rtt` elevated above `min_rtt`).
/// - Applies bounded `1 / (1 - loss_rate)` (capped at `1.35x`) send-rate compensation during
///   non-congestive cruising/probing to prevent the BBR 20%-loss exponential self-decay trap,
///   while immediately draining (`0.75x`, uncompensated) and bounding `inflight_hi` upon real
///   queue buildup.
#[derive(Debug)]
pub(super) struct BbrState {
    mode: BbrMode,
    max_bw: MaxBwFilter,
    min_rtt: Option<Duration>,
    min_rtt_stamp: Option<Instant>,
    round_count: u64,
    next_round_delivered: u64,
    full_bw: f64,
    full_bw_count: u8,
    cycle_start_round: u64,
    cycle_start_time: Option<Instant>,
    inflight_hi: Option<usize>,
    prior_inflight_hi: Option<usize>,
    prior_cwnd_before_loss: Option<usize>,
    prior_mode_before_loss: Option<BbrMode>,
    probe_rtt_done_at: Option<Instant>,
    prior_cwnd_before_probe_rtt: Option<usize>,
    loss_rate_ewma: f64,
    loss_in_round: bool,
    pacing_rate_bps: Option<f64>,
    target_cwnd_bytes: usize,
}

impl Default for BbrState {
    fn default() -> Self {
        Self::new(128 * 1024)
    }
}

impl BbrState {
    pub(super) fn new(initial_cwnd_bytes: usize) -> Self {
        Self {
            mode: BbrMode::Startup,
            max_bw: MaxBwFilter::default(),
            min_rtt: None,
            min_rtt_stamp: None,
            round_count: 0,
            next_round_delivered: 0,
            full_bw: 0.0,
            full_bw_count: 0,
            cycle_start_round: 0,
            cycle_start_time: None,
            inflight_hi: None,
            prior_inflight_hi: None,
            prior_cwnd_before_loss: None,
            prior_mode_before_loss: None,
            probe_rtt_done_at: None,
            prior_cwnd_before_probe_rtt: None,
            loss_rate_ewma: 0.0,
            loss_in_round: false,
            pacing_rate_bps: None,
            target_cwnd_bytes: initial_cwnd_bytes,
        }
    }

    #[cfg(test)]
    pub(super) fn mode(&self) -> BbrMode {
        self.mode
    }

    #[cfg(test)]
    pub(super) fn btl_bw_bps(&self) -> f64 {
        self.max_bw.max()
    }

    #[cfg(test)]
    pub(super) fn inflight_hi(&self) -> Option<usize> {
        self.inflight_hi
    }

    #[inline]
    pub(super) fn pacing_rate_bps(&self) -> Option<f64> {
        self.pacing_rate_bps
    }

    #[inline]
    pub(super) fn loss_rate(&self) -> f64 {
        self.loss_rate_ewma
    }

    /// Returns `true` when queuing delay indicates real bottleneck buffer buildup.
    /// `reordering_time` discounts pure path reordering/jitter spread so out-of-order early
    /// packets lowering `min_rtt` do not trigger false congestive `cwnd` collapse.
    #[inline]
    pub(super) fn is_queue_building(
        &self,
        srtt: Option<Duration>,
        latest_rtt: Option<Duration>,
        reordering_time: Duration,
    ) -> bool {
        let Some(min_rtt) = self.min_rtt else {
            return false;
        };
        let latest_elevated = latest_rtt
            .is_none_or(|l| l > min_rtt + min_rtt / 6 + Duration::from_millis(5) + reordering_time);
        let srtt_high = latest_elevated
            && srtt.is_some_and(|s| {
                s > min_rtt + min_rtt / 3 + Duration::from_millis(10) + reordering_time
            });
        let latest_high = latest_rtt.is_some_and(|l| {
            l > min_rtt + min_rtt / 2 + Duration::from_millis(15) + reordering_time
        });
        srtt_high || latest_high
    }

    /// Returns `true` when RTT sits close to `min_rtt` (no meaningful bottleneck queue).
    #[inline]
    pub(super) fn is_non_congested(&self, srtt: Option<Duration>) -> bool {
        self.is_non_congested_with_reo(srtt, Duration::ZERO)
    }

    #[inline]
    fn is_non_congested_with_reo(&self, srtt: Option<Duration>, reordering_time: Duration) -> bool {
        let Some(min_rtt) = self.min_rtt else {
            return true;
        };
        srtt.is_none_or(|s| s <= min_rtt + min_rtt / 4 + Duration::from_millis(5) + reordering_time)
    }

    #[inline]
    fn loss_comp_gain(&self, srtt: Option<Duration>, reordering_time: Duration) -> f64 {
        if !reordering_time.is_zero() || !self.is_non_congested(srtt) {
            return 1.0;
        }
        let loss = self.loss_rate_ewma.clamp(0.0, 0.30);
        (1.0 / (1.0 - loss)).min(MAX_LOSS_COMP_GAIN)
    }

    #[inline]
    fn compensated_bw(&self, srtt: Option<Duration>, reordering_time: Duration) -> f64 {
        let bw = self.max_bw.max();
        if bw <= 0.0 {
            return 0.0;
        }
        match self.mode {
            BbrMode::Drain | BbrMode::ProbeBw(ProbeBwPhase::Down) | BbrMode::ProbeRtt => bw,
            BbrMode::Startup
            | BbrMode::ProbeBw(ProbeBwPhase::Cruise | ProbeBwPhase::Refill | ProbeBwPhase::Up) => {
                bw * self.loss_comp_gain(srtt, reordering_time)
            },
        }
    }

    #[inline]
    fn pacing_gain(&self) -> f64 {
        match self.mode {
            BbrMode::Startup => STARTUP_PACING_GAIN,
            BbrMode::Drain => DRAIN_PACING_GAIN,
            BbrMode::ProbeBw(ProbeBwPhase::Cruise | ProbeBwPhase::Refill) => 1.0,
            BbrMode::ProbeBw(ProbeBwPhase::Up) => PROBE_UP_GAIN,
            BbrMode::ProbeBw(ProbeBwPhase::Down) => PROBE_DOWN_GAIN,
            BbrMode::ProbeRtt => 1.0,
        }
    }

    #[inline]
    fn bdp_bytes(&self, srtt: Option<Duration>, reordering_time: Duration) -> usize {
        let bw = self.compensated_bw(srtt, reordering_time);
        let Some(rtt) = self.min_rtt.or(srtt) else {
            return 0;
        };
        if bw <= 0.0 || rtt.is_zero() {
            return 0;
        }
        // Floor effective RTT at 1ms so 0-RTT loopback never collapses BDP below one burst.
        let eff_rtt = rtt.max(Duration::from_millis(1));
        (bw * eff_rtt.as_secs_f64()).round() as usize
    }

    fn update_min_rtt(&mut self, latest_rtt: Option<Duration>, now: Instant) -> bool {
        let Some(rtt) = latest_rtt.filter(|d| !d.is_zero()) else {
            return false;
        };
        let expired = self
            .min_rtt_stamp
            .is_some_and(|stamp| now.saturating_duration_since(stamp) >= MIN_RTT_EXPIRY);
        if self.min_rtt.is_none_or(|m| rtt <= m) || expired {
            self.min_rtt = Some(rtt);
            self.min_rtt_stamp = Some(now);
            return expired;
        }
        false
    }

    /// Processes an ACK delivery-rate sample and returns the updated congestion window in bytes.
    pub(super) fn on_ack(&mut self, sample: &RateSample, ctx: AckContext, now: Instant) -> usize {
        let AckContext { total_delivered, min_cwnd, max_cwnd, current_cwnd } = ctx;
        // Decay packet-level loss EWMA for each newly acknowledged packet.
        if sample.acked_pkts > 0 {
            self.loss_rate_ewma *= LOSS_EWMA_ALPHA.powi(sample.acked_pkts.min(32) as i32);
        }

        // Advance RTT round counter.
        let mut round_start = false;
        if sample.prior_delivered >= self.next_round_delivered {
            self.next_round_delivered = total_delivered;
            self.round_count = self.round_count.saturating_add(1);
            round_start = true;
        }

        // Update windowed BtlBw filter.
        if sample.delivered_bytes > 0 && sample.interval >= MIN_SAMPLE_INTERVAL {
            let bw = sample.delivered_bytes as f64 / sample.interval.as_secs_f64();
            if !sample.is_app_limited || bw >= self.max_bw.max() {
                self.max_bw.update(self.round_count, bw);
            }
        }

        let min_rtt_expired = self.update_min_rtt(sample.latest_rtt, now);
        let queue_building =
            self.is_queue_building(sample.srtt, sample.latest_rtt, sample.reordering_time);
        let bdp = self.bdp_bytes(sample.srtt, sample.reordering_time);

        self.advance_state(
            round_start,
            min_rtt_expired,
            queue_building,
            bdp,
            sample,
            min_cwnd,
            current_cwnd,
            now,
        );

        if round_start {
            self.loss_in_round = false;
        }

        let new_cwnd = self.compute_cwnd(sample, bdp, (min_cwnd, max_cwnd), current_cwnd);
        self.target_cwnd_bytes = new_cwnd;
        self.update_pacing_rate(sample.srtt, sample.reordering_time, new_cwnd, min_cwnd);
        new_cwnd
    }

    #[allow(clippy::too_many_arguments)]
    fn advance_state(
        &mut self,
        round_start: bool,
        min_rtt_expired: bool,
        queue_building: bool,
        bdp: usize,
        sample: &RateSample,
        min_cwnd: usize,
        current_cwnd: usize,
        now: Instant,
    ) {
        if min_rtt_expired
            && !matches!(self.mode, BbrMode::ProbeRtt)
            && sample.inflight_after > min_cwnd
        {
            self.prior_cwnd_before_probe_rtt = Some(current_cwnd);
            self.probe_rtt_done_at = None;
            self.mode = BbrMode::ProbeRtt;
            return;
        }

        match self.mode {
            BbrMode::Startup => {
                let cwnd_filled = sample.inflight_before >= current_cwnd / 2;
                let has_bw = self.max_bw.max() > 0.0;
                // Require non-app-limited or round_count >= 3 before queue-based Startup exit so
                // an early bimodal reordering spike during initial handshake cannot strand Startup
                // at a low initial bw sample.
                let queue_exit_ready = self.round_count >= 2
                    && has_bw
                    && cwnd_filled
                    && (sample.reordering_time.is_zero() || self.round_count >= 4);
                if queue_building && queue_exit_ready {
                    // Real bottleneck queue buildup detected: exit Startup immediately into Drain.
                    self.mode = BbrMode::Drain;
                    self.cycle_start_round = self.round_count;
                    self.cycle_start_time = Some(now);
                    return;
                }
                if round_start && !sample.is_app_limited && cwnd_filled {
                    let bw = self.max_bw.max();
                    if bw >= self.full_bw * STARTUP_GROWTH_TARGET {
                        self.full_bw = bw;
                        self.full_bw_count = 0;
                    } else if bw > 0.0 {
                        self.full_bw_count = self.full_bw_count.saturating_add(1);
                        if self.full_bw_count >= STARTUP_FULL_BW_ROUNDS {
                            self.mode = BbrMode::Drain;
                            self.cycle_start_round = self.round_count;
                            self.cycle_start_time = Some(now);
                        }
                    }
                }
            },
            BbrMode::Drain => {
                let drained = bdp == 0
                    || sample.inflight_after <= bdp
                    || self.round_count > self.cycle_start_round;
                if drained {
                    self.enter_probe_bw(ProbeBwPhase::Cruise, now);
                }
            },
            BbrMode::ProbeBw(ProbeBwPhase::Cruise) => {
                if queue_building && self.loss_in_round {
                    self.enter_probe_bw(ProbeBwPhase::Down, now);
                    return;
                }
                // Once RTT stays flat in Cruise, relax stale inflight_hi so random loss does not
                // leave cwnd permanently pinned below 2x BDP.
                if round_start
                    && self.is_non_congested_with_reo(sample.srtt, sample.reordering_time)
                    && !queue_building
                {
                    self.inflight_hi = None;
                }
                let rounds_elapsed = self.round_count.saturating_sub(self.cycle_start_round);
                let time_elapsed = self
                    .cycle_start_time
                    .map_or(Duration::ZERO, |t| now.saturating_duration_since(t));
                if rounds_elapsed >= PROBE_BW_CRUISE_ROUNDS
                    || time_elapsed >= PROBE_BW_MAX_CRUISE_DUR
                {
                    let next = if self.inflight_hi.is_some() {
                        ProbeBwPhase::Refill
                    } else {
                        ProbeBwPhase::Up
                    };
                    self.enter_probe_bw(next, now);
                }
            },
            BbrMode::ProbeBw(ProbeBwPhase::Refill) => {
                if queue_building {
                    self.enter_probe_bw(ProbeBwPhase::Down, now);
                } else if self.round_count > self.cycle_start_round {
                    self.enter_probe_bw(ProbeBwPhase::Up, now);
                }
            },
            BbrMode::ProbeBw(ProbeBwPhase::Up) => {
                if queue_building {
                    if self.loss_in_round && bdp > 0 {
                        let min_hi = ((bdp as f64) * 1.5).round() as usize;
                        let bound = min_hi.max(sample.inflight_before * 85 / 100);
                        self.inflight_hi = Some(bound);
                    }
                    self.enter_probe_bw(ProbeBwPhase::Down, now);
                } else if self.round_count >= self.cycle_start_round.saturating_add(2)
                    || (self.round_count > self.cycle_start_round
                        && bdp > 0
                        && sample.inflight_before >= bdp.saturating_mul(2))
                {
                    // Successful probe with flat RTT: no queue to drain, return straight to Cruise.
                    self.inflight_hi = None;
                    self.enter_probe_bw(ProbeBwPhase::Cruise, now);
                }
            },
            BbrMode::ProbeBw(ProbeBwPhase::Down) => {
                let drained = !queue_building
                    && (bdp == 0
                        || sample.inflight_after <= ((bdp as f64) * 1.25).round() as usize
                        || self.round_count > self.cycle_start_round);
                let timed_out = self.round_count >= self.cycle_start_round.saturating_add(2);
                if drained || timed_out {
                    self.enter_probe_bw(ProbeBwPhase::Cruise, now);
                }
            },
            BbrMode::ProbeRtt => {
                if self.probe_rtt_done_at.is_none() && sample.inflight_after <= min_cwnd {
                    self.probe_rtt_done_at = Some(now + PROBE_RTT_DURATION);
                }
                if self.probe_rtt_done_at.is_some_and(|done| now >= done) {
                    self.min_rtt_stamp = Some(now);
                    self.probe_rtt_done_at = None;
                    self.enter_probe_bw(ProbeBwPhase::Cruise, now);
                }
            },
        }
    }

    #[inline]
    fn enter_probe_bw(&mut self, phase: ProbeBwPhase, now: Instant) {
        self.mode = BbrMode::ProbeBw(phase);
        self.cycle_start_round = self.round_count;
        self.cycle_start_time = Some(now);
    }

    fn compute_cwnd(
        &mut self,
        sample: &RateSample,
        bdp: usize,
        (min_cwnd, max_cwnd): (usize, usize),
        current_cwnd: usize,
    ) -> usize {
        if matches!(self.mode, BbrMode::ProbeRtt) {
            return min_cwnd.min(max_cwnd);
        }

        // Preserve app-limited guard when cwnd is already above 256 KiB and under-utilized.
        let cwnd_utilized =
            current_cwnd <= 256 * 1024 || sample.inflight_before >= current_cwnd / 2;

        let mut target = if bdp > 0 {
            let loss_headroom =
                if self.is_non_congested_with_reo(sample.srtt, sample.reordering_time) {
                    self.loss_rate_ewma.clamp(0.0, 0.30) * 2.0
                } else {
                    0.0
                };
            let bdp_cwnd = ((bdp as f64) * (CWND_GAIN + loss_headroom)).round() as usize;
            if matches!(self.mode, BbrMode::Startup) {
                let ramp = if cwnd_utilized {
                    let step =
                        if self.is_non_congested_with_reo(sample.srtt, sample.reordering_time) {
                            sample.acked_bytes.saturating_mul(2)
                        } else {
                            sample.acked_bytes
                        };
                    current_cwnd.saturating_add(step)
                } else {
                    current_cwnd
                };
                if cwnd_utilized { ramp.max(bdp_cwnd) } else { current_cwnd }
            } else if let Some(prior) = self.prior_cwnd_before_probe_rtt.take() {
                bdp_cwnd.max(prior)
            } else if cwnd_utilized {
                bdp_cwnd
            } else {
                current_cwnd.max(bdp_cwnd.min(current_cwnd))
            }
        } else if cwnd_utilized {
            current_cwnd.saturating_add(sample.acked_bytes)
        } else {
            current_cwnd
        };

        // Respect inflight_hi bound during non-probing phases when real congestion occurred.
        if let Some(hi) = self.inflight_hi
            && !matches!(self.mode, BbrMode::ProbeBw(ProbeBwPhase::Up))
        {
            target = target.min(hi.max(min_cwnd));
        }

        target.clamp(min_cwnd.min(max_cwnd), max_cwnd)
    }

    fn update_pacing_rate(
        &mut self,
        srtt: Option<Duration>,
        reordering_time: Duration,
        cwnd_bytes: usize,
        min_cwnd: usize,
    ) {
        let comp_bw = self.compensated_bw(srtt, reordering_time);
        let gain = self.pacing_gain();
        let min_rate =
            srtt.filter(|d| !d.is_zero()).map_or(0.0, |s| min_cwnd as f64 / s.as_secs_f64());
        let rate = if comp_bw > 0.0 {
            let bw_rate = comp_bw * gain;
            if matches!(self.mode, BbrMode::Startup)
                && let Some(s) = srtt.filter(|d| !d.is_zero())
            {
                // During Startup cold ramp, ensure pacing never lags behind growing cwnd.
                let cwnd_rate = (cwnd_bytes as f64 / s.as_secs_f64()) * 2.0;
                bw_rate.max(cwnd_rate)
            } else {
                bw_rate
            }
        } else if let Some(s) = srtt.filter(|d| !d.is_zero()) {
            (cwnd_bytes as f64 / s.as_secs_f64()) * gain.min(2.0)
        } else {
            return;
        };
        let rate = rate.max(min_rate);
        if rate > 1.0 && rate.is_finite() {
            self.pacing_rate_bps = Some(rate);
        }
    }

    /// Updates packet-level loss EWMA on real non-PTO losses (called even within an active
    /// recovery epoch so `loss_rate_ewma` stays accurate under 10–20% random WAN loss).
    pub(super) fn record_loss(&mut self, lost_pkts: usize) {
        if lost_pkts > 0 {
            let keep = LOSS_EWMA_ALPHA.powi(lost_pkts.min(32) as i32);
            self.loss_rate_ewma = self.loss_rate_ewma * keep + (1.0 - keep);
            self.loss_in_round = true;
        }
    }

    /// Handles congestive loss recovery on entering a new recovery epoch. Non-congestive random
    /// WAN loss (flat RTT) never collapses `cwnd` or `inflight_hi`; congestive queue-buildup loss
    /// triggers `ProbeBW::Down` and bounds `inflight_hi`.
    pub(super) fn on_loss(&mut self, ctx: LossContext, now: Instant) -> (usize, bool) {
        let LossContext {
            lost_pkts,
            srtt,
            latest_rtt,
            reordering_time,
            inflight_before,
            min_cwnd,
            max_cwnd,
            current_cwnd,
        } = ctx;
        self.record_loss(lost_pkts);
        if !self.is_queue_building(srtt, latest_rtt, reordering_time) {
            // Pure random WAN loss with flat RTT: never collapse cwnd or inflight_hi.
            return (current_cwnd, false);
        }
        // Snapshot pre-shrink state (preserving high watermark across consecutive false shrinks)
        // so a late ACK confirming spurious loss can cleanly roll back the penalty.
        if self.prior_cwnd_before_loss.is_none() {
            self.prior_inflight_hi = self.inflight_hi;
            self.prior_cwnd_before_loss = Some(current_cwnd);
            self.prior_mode_before_loss = Some(self.mode);
        }
        // Congestive loss with queue buildup: cap inflight_hi and enter ProbeBW::Down.
        let bdp = self.bdp_bytes(srtt, reordering_time);
        let min_hi = ((bdp as f64) * 1.5).round() as usize;
        let new_hi = ((inflight_before as f64) * 0.85).round() as usize;
        let bounded_hi = new_hi.max(min_hi).max(min_cwnd).min(max_cwnd);
        self.inflight_hi = Some(bounded_hi);
        if !matches!(self.mode, BbrMode::ProbeRtt) {
            self.enter_probe_bw(ProbeBwPhase::Down, now);
        }
        let shrunk = ((current_cwnd as f64) * 0.75).round() as usize;
        let next_cwnd = shrunk.clamp(min_cwnd.min(max_cwnd), max_cwnd);
        self.target_cwnd_bytes = next_cwnd;
        self.update_pacing_rate(srtt, reordering_time, next_cwnd, min_cwnd);
        (next_cwnd, next_cwnd < current_cwnd)
    }

    /// Reverses false loss penalties when a late ACK proves the loss was spurious reordering.
    pub(super) fn on_spurious_loss(&mut self, srtt: Option<Duration>, min_cwnd: usize) {
        // Exact mathematical inverse of one `record_loss(1)` step:
        // `x' = x * alpha + (1 - alpha)` => `x = (x' - (1 - alpha)) / alpha`.
        self.loss_rate_ewma =
            ((self.loss_rate_ewma - (1.0 - LOSS_EWMA_ALPHA)) / LOSS_EWMA_ALPHA).max(0.0);
        self.loss_in_round = false;
        self.inflight_hi = self.prior_inflight_hi.take();
        if let Some(prior_mode) = self.prior_mode_before_loss.take()
            && matches!(self.mode, BbrMode::ProbeBw(ProbeBwPhase::Down))
        {
            self.mode = prior_mode;
        } else if matches!(self.mode, BbrMode::ProbeBw(ProbeBwPhase::Down)) {
            self.mode = BbrMode::ProbeBw(ProbeBwPhase::Cruise);
        }
        if let Some(prior_cwnd) = self.prior_cwnd_before_loss.take() {
            self.target_cwnd_bytes = self.target_cwnd_bytes.max(prior_cwnd);
            self.update_pacing_rate(srtt, Duration::ZERO, self.target_cwnd_bytes, min_cwnd);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bbr_random_20pct_loss_does_not_decay_bw_or_collapse_cwnd() {
        let mut bbr = BbrState::new(128 * 1024);
        let t0 = Instant::now();
        let rtt = Duration::from_millis(200);
        let link_bps = 12.5 * 1024.0 * 1024.0; // 100 Mbps ~ 12.5 MB/s
        let mut cwnd = 128 * 1024;
        let mut delivered: u64 = 0;

        // Simulate 25 rounds of 200ms RTT with 20% random loss and flat RTT (no queuing).
        for round in 0..25u64 {
            let now = t0 + rtt * (round as u32 + 1);
            let pace = bbr.pacing_rate_bps().unwrap_or(cwnd as f64 / rtt.as_secs_f64());
            let send_bps = pace.min(link_bps);
            let sent_bytes = (send_bps * rtt.as_secs_f64()) as usize;
            let delivered_round = (sent_bytes as f64 * 0.80) as u64; // 20% random loss
            let prior = delivered;
            delivered += delivered_round;

            // Record 20% random losses with flat RTT.
            let (after_loss, shrunk) = bbr.on_loss(
                LossContext {
                    lost_pkts: 10,
                    srtt: Some(rtt + Duration::from_millis(3)),
                    latest_rtt: Some(rtt + Duration::from_millis(4)),
                    reordering_time: Duration::ZERO,
                    inflight_before: sent_bytes,
                    min_cwnd: 16 * 1024,
                    max_cwnd: 16 * 1024 * 1024,
                    current_cwnd: cwnd,
                },
                now,
            );
            assert!(!shrunk, "non-congestive random loss must not shrink cwnd");
            cwnd = after_loss;

            let sample = RateSample {
                delivered_bytes: delivered_round,
                interval: rtt,
                prior_delivered: prior,
                acked_pkts: 40,
                acked_bytes: delivered_round as usize,
                is_app_limited: false,
                latest_rtt: Some(rtt + Duration::from_millis(3)),
                srtt: Some(rtt + Duration::from_millis(3)),
                reordering_time: Duration::ZERO,
                inflight_before: sent_bytes,
                inflight_after: sent_bytes / 2,
            };
            cwnd = bbr.on_ack(
                &sample,
                AckContext {
                    total_delivered: delivered,
                    min_cwnd: 16 * 1024,
                    max_cwnd: 16 * 1024 * 1024,
                    current_cwnd: cwnd,
                },
                now,
            );
        }

        // After 25 rounds at 20% random loss, pacing rate must stay near 100 Mbps (no 0.8^k decay)
        // and cwnd must cover >= 1.5x BDP.
        assert!(
            bbr.btl_bw_bps() >= link_bps * 0.55,
            "btl_bw decayed under 20% random loss: {:.0} B/s",
            bbr.btl_bw_bps()
        );
        let final_pace = bbr.pacing_rate_bps().expect("pacing rate set");
        assert!(
            final_pace >= link_bps * 0.70,
            "pacing rate decayed under 20% random loss: {final_pace:.0} B/s vs link {link_bps:.0} B/s"
        );
        assert!(cwnd >= 3 * 1024 * 1024, "cwnd collapsed under 20% random loss: {cwnd} bytes");
        assert!(bbr.inflight_hi().is_none(), "random loss must not clamp inflight_hi");
    }

    #[test]
    fn bbr_congestive_queue_buildup_triggers_down_and_bounds_inflight_hi() {
        let mut bbr = BbrState::new(512 * 1024);
        let t0 = Instant::now();
        let min_rtt = Duration::from_millis(100);
        let mut cwnd = 512 * 1024;
        let mut delivered: u64 = 0;

        // Establish baseline min_rtt and BtlBw in Startup.
        for r in 0..4u32 {
            let now = t0 + min_rtt * (r + 1);
            let prior = delivered;
            delivered += 1_250_000;
            let sample = RateSample {
                delivered_bytes: 1_250_000,
                interval: min_rtt,
                prior_delivered: prior,
                acked_pkts: 80,
                acked_bytes: 1_250_000,
                is_app_limited: false,
                latest_rtt: Some(min_rtt),
                srtt: Some(min_rtt),
                reordering_time: Duration::ZERO,
                inflight_before: 1_250_000,
                inflight_after: 600_000,
            };
            cwnd = bbr.on_ack(
                &sample,
                AckContext {
                    total_delivered: delivered,
                    min_cwnd: 16 * 1024,
                    max_cwnd: 16 * 1024 * 1024,
                    current_cwnd: cwnd,
                },
                now,
            );
        }

        // Inject real queue buildup (srtt = 160ms > 100*1.33 + 10ms) + loss.
        let congested_rtt = Duration::from_millis(165);
        let now = t0 + Duration::from_millis(550);
        let (shrunk_cwnd, did_shrink) = bbr.on_loss(
            LossContext {
                lost_pkts: 5,
                srtt: Some(congested_rtt),
                latest_rtt: Some(Duration::from_millis(180)),
                reordering_time: Duration::ZERO,
                inflight_before: 2_500_000,
                min_cwnd: 16 * 1024,
                max_cwnd: 16 * 1024 * 1024,
                current_cwnd: cwnd,
            },
            now,
        );
        assert!(did_shrink, "congestive loss must shrink cwnd");
        assert!(shrunk_cwnd < cwnd);
        assert_eq!(bbr.mode(), BbrMode::ProbeBw(ProbeBwPhase::Down));
        assert!(bbr.inflight_hi().is_some(), "congestive loss must bound inflight_hi");
    }

    #[test]
    fn bbr_probe_rtt_triggers_after_10s_and_recovers() {
        let mut bbr = BbrState::new(1024 * 1024);
        let t0 = Instant::now();
        let rtt = Duration::from_millis(100);
        let min_cwnd = 16 * 1024;
        let max_cwnd = 8 * 1024 * 1024;
        let mut cwnd = 1024 * 1024;
        let mut delivered = 0u64;

        // Establish min_rtt at t0 + 100ms.
        let sample0 = RateSample {
            delivered_bytes: 1_000_000,
            interval: rtt,
            prior_delivered: 0,
            acked_pkts: 50,
            acked_bytes: 1_000_000,
            is_app_limited: false,
            latest_rtt: Some(rtt),
            srtt: Some(rtt),
            reordering_time: Duration::ZERO,
            inflight_before: 1_000_000,
            inflight_after: 500_000,
        };
        delivered += 1_000_000;
        cwnd = bbr.on_ack(
            &sample0,
            AckContext { total_delivered: delivered, min_cwnd, max_cwnd, current_cwnd: cwnd },
            t0 + rtt,
        );
        assert_ne!(bbr.mode(), BbrMode::ProbeRtt);

        // 10.2s later with no lower RTT -> enters ProbeRTT and drops cwnd to min_cwnd.
        let t_exp = t0 + Duration::from_secs(10) + Duration::from_millis(200);
        let sample1 = RateSample {
            delivered_bytes: 500_000,
            interval: rtt,
            prior_delivered: delivered,
            acked_pkts: 30,
            acked_bytes: 500_000,
            is_app_limited: false,
            latest_rtt: Some(rtt + Duration::from_millis(10)),
            srtt: Some(rtt + Duration::from_millis(5)),
            reordering_time: Duration::ZERO,
            inflight_before: 500_000,
            inflight_after: 200_000,
        };
        delivered += 500_000;
        cwnd = bbr.on_ack(
            &sample1,
            AckContext { total_delivered: delivered, min_cwnd, max_cwnd, current_cwnd: cwnd },
            t_exp,
        );
        assert_eq!(bbr.mode(), BbrMode::ProbeRtt);
        assert_eq!(cwnd, min_cwnd);

        // Once inflight drains <= min_cwnd, hold 200ms then exit ProbeRTT and restore cwnd.
        let sample2 = RateSample {
            delivered_bytes: 200_000,
            interval: rtt,
            prior_delivered: delivered,
            acked_pkts: 10,
            acked_bytes: 200_000,
            is_app_limited: false,
            latest_rtt: Some(rtt),
            srtt: Some(rtt),
            reordering_time: Duration::ZERO,
            inflight_before: min_cwnd,
            inflight_after: min_cwnd / 2,
        };
        delivered += 200_000;
        let _ = bbr.on_ack(
            &sample2,
            AckContext { total_delivered: delivered, min_cwnd, max_cwnd, current_cwnd: cwnd },
            t_exp + rtt,
        );
        assert_eq!(bbr.mode(), BbrMode::ProbeRtt);

        let sample3 = RateSample {
            delivered_bytes: 16_000,
            interval: rtt,
            prior_delivered: delivered,
            acked_pkts: 5,
            acked_bytes: 16_000,
            is_app_limited: false,
            latest_rtt: Some(rtt),
            srtt: Some(rtt),
            reordering_time: Duration::ZERO,
            inflight_before: min_cwnd,
            inflight_after: 0,
        };
        delivered += 16_000;
        cwnd = bbr.on_ack(
            &sample3,
            AckContext { total_delivered: delivered, min_cwnd, max_cwnd, current_cwnd: cwnd },
            t_exp + rtt + Duration::from_millis(250),
        );
        assert_eq!(bbr.mode(), BbrMode::ProbeBw(ProbeBwPhase::Cruise));
        assert!(cwnd > min_cwnd, "cwnd must recover after ProbeRTT");
    }
}
