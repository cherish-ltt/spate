use std::time::{Duration, Instant};

const BW_FILTER_LEN: u64 = 10;
const STARTUP_PACING_GAIN: f64 = 2.89;
const DRAIN_PACING_GAIN: f64 = 0.5;
const PROBE_UP_GAIN: f64 = 1.25;
const PROBE_DOWN_GAIN: f64 = 0.75;
const CWND_GAIN: f64 = 2.0;
const STARTUP_GROWTH_TARGET: f64 = 1.25;
const STARTUP_FULL_BW_ROUNDS: u8 = 3;
const STARTUP_MAX_CWND_CAP_GRACE_ROUNDS: u8 = 2;
const PROBE_BW_CRUISE_ROUNDS: u64 = 6;
const PROBE_BW_BOUNDED_CRUISE_ROUNDS: u64 = 12;
const PROBE_BW_MAX_CRUISE_DUR: Duration = Duration::from_millis(1200);
const PROBE_BW_BOUNDED_MAX_CRUISE_DUR: Duration = Duration::from_millis(2400);
const PROBE_UP_BOUNDED_GAIN: f64 = 1.25;
const SHALLOW_LOSS_THRESH: f64 = 0.32;
const SHALLOW_MIN_ROUND_PKTS: usize = 64;
const PROBE_UP_LOSS_DELTA: f64 = 0.05;
const PROBE_UP_FAST_EXIT_LOST_PKTS: usize = 8;
const ELASTICITY_MIN_ROUND_PKTS: usize = 48;
const ELASTICITY_MAX_TIGHTEN_STEPS: u8 = 2;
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
    last_max_cwnd: usize,
    max_cwnd_cap_rounds: u8,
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
    round_acked_pkts: usize,
    round_lost_pkts: usize,
    round_delivered_bytes: usize,
    inflight_hi_round: u64,
    shallow_bounded: bool,
    ceiling_confirmed: bool,
    cruise_loss_rate: f64,
    cruise_loss_rounds: u8,
    elasticity_pre_loss: f64,
    elasticity_tighten_steps: u8,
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
            last_max_cwnd: 0,
            max_cwnd_cap_rounds: 0,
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
            round_acked_pkts: 0,
            round_lost_pkts: 0,
            round_delivered_bytes: 0,
            inflight_hi_round: 0,
            shallow_bounded: false,
            ceiling_confirmed: false,
            cruise_loss_rate: 0.0,
            cruise_loss_rounds: 0,
            elasticity_pre_loss: 0.0,
            elasticity_tighten_steps: 0,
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

    #[allow(dead_code)]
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

    /// Returns `true` when RTT sits close to `min_rtt` and no shallow-queue ceiling
    /// (`shallow_bounded`) is actively bounding the pipe.
    #[inline]
    pub(super) fn is_non_congested(&self, srtt: Option<Duration>) -> bool {
        !self.shallow_bounded && self.is_non_congested_with_reo(srtt, Duration::ZERO)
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
        if self.shallow_bounded || !reordering_time.is_zero() || !self.is_non_congested(srtt) {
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
            self.round_acked_pkts = self.round_acked_pkts.saturating_add(sample.acked_pkts);
            self.round_delivered_bytes =
                self.round_delivered_bytes.saturating_add(sample.acked_bytes);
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

        if round_start {
            self.evaluate_round_loss(
                sample.reordering_time,
                queue_building,
                (min_cwnd, max_cwnd),
                now,
            );
        }

        let bdp = self.bdp_bytes(sample.srtt, sample.reordering_time);

        self.advance_state(
            round_start,
            min_rtt_expired,
            queue_building,
            bdp,
            sample,
            (min_cwnd, max_cwnd),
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

    /// Evaluates per-round delivery vs loss to detect shallow-queue / policer tail-drop overflow
    /// (which produces flat RTTs with high burst loss) while preserving 1–20% random WAN loss.
    fn evaluate_round_loss(
        &mut self,
        reordering_time: Duration,
        queue_building: bool,
        (min_cwnd, max_cwnd): (usize, usize),
        now: Instant,
    ) {
        let r_acked = self.round_acked_pkts;
        let r_lost = self.round_lost_pkts;
        let r_delivered = self.round_delivered_bytes;
        self.round_acked_pkts = 0;
        self.round_lost_pkts = 0;
        self.round_delivered_bytes = 0;

        if !reordering_time.is_zero() || matches!(self.mode, BbrMode::ProbeRtt) {
            return;
        }
        let r_tot = r_acked.saturating_add(r_lost);
        if r_tot == 0 {
            return;
        }
        let r_loss = r_lost as f64 / r_tot as f64;
        let cap_est = r_delivered.clamp(min_cwnd.min(max_cwnd), max_cwnd);

        if matches!(self.mode, BbrMode::Drain | BbrMode::ProbeBw(ProbeBwPhase::Down)) {
            return;
        }
        if !queue_building && r_tot >= SHALLOW_MIN_ROUND_PKTS && r_loss > SHALLOW_LOSS_THRESH {
            if matches!(self.mode, BbrMode::Startup) {
                // First high-loss burst during Startup (2.89x pacing): exit Startup into Drain
                // first without locking shallow_bounded yet so a one-shot Startup burst overflow
                // (e.g. loopback socket buffer) does not prematurely pin cwnd. If high loss
                // recurs after Drain in Cruise/ProbeBW, shallow_bounded locks immediately.
                self.mode = BbrMode::Drain;
                self.cycle_start_round = self.round_count;
                self.cycle_start_time = Some(now);
                return;
            }
            let next_hi = match self.inflight_hi {
                Some(hi) if self.shallow_bounded => {
                    (((hi as f64) * 0.90).round() as usize).min(cap_est.max(hi * 85 / 100))
                },
                _ => cap_est,
            }
            .clamp(min_cwnd.min(max_cwnd), max_cwnd);
            self.inflight_hi = Some(next_hi);
            self.inflight_hi_round = self.round_count;
            self.shallow_bounded = true;
            self.ceiling_confirmed = false;
            self.cruise_loss_rounds = 0;
            self.elasticity_tighten_steps = 0;
            self.enter_probe_bw(ProbeBwPhase::Down, now);
            return;
        }
        if self.shallow_bounded
            && matches!(self.mode, BbrMode::ProbeBw(ProbeBwPhase::Up))
            && let Some(hi) = self.inflight_hi
            && r_tot >= 16
            && r_loss > (self.cruise_loss_rate + PROBE_UP_LOSS_DELTA).max(PROBE_UP_LOSS_DELTA)
        {
            // ProbeUp collided with the shallow-queue ceiling (loss jumped meaningfully above
            // the Cruise baseline): lock inflight_hi just below the wall and cruise longer.
            let next_hi =
                (((hi as f64) * 0.92).round() as usize).clamp(min_cwnd.min(max_cwnd), max_cwnd);
            self.inflight_hi = Some(next_hi);
            self.inflight_hi_round = self.round_count;
            self.ceiling_confirmed = true;
            self.cruise_loss_rounds = 0;
            self.elasticity_tighten_steps = 0;
            self.enter_probe_bw(ProbeBwPhase::Down, now);
            return;
        }
        self.check_cruise_loss_elasticity(r_tot, r_loss, queue_building, (min_cwnd, max_cwnd));
    }

    /// Causal elasticity check during shallow-bounded `Cruise`: tightens `inflight_hi` by 15%
    /// and verifies whether loss rate drops materially (>= 40% relative reduction or < 8% absolute)
    /// over a statistically meaningful sample (`>= ELASTICITY_MIN_ROUND_PKTS`). If loss drops
    /// materially, the loss is elastic (real shallow queue) so `inflight_hi` is kept; otherwise it
    /// is inelastic random WAN loss so `inflight_hi` and `shallow_bounded` are released immediately.
    fn check_cruise_loss_elasticity(
        &mut self,
        r_tot: usize,
        r_loss: f64,
        queue_building: bool,
        (min_cwnd, max_cwnd): (usize, usize),
    ) {
        if !self.shallow_bounded {
            return;
        }
        let Some(hi) = self.inflight_hi else {
            self.shallow_bounded = false;
            return;
        };
        if !matches!(self.mode, BbrMode::ProbeBw(ProbeBwPhase::Cruise)) {
            return;
        }
        if r_tot >= 16 {
            self.cruise_loss_rate = self.cruise_loss_rate * 0.5 + r_loss * 0.5;
        }
        if queue_building || self.round_count < self.inflight_hi_round.saturating_add(2) {
            return;
        }
        if self.cruise_loss_rounds == 0 {
            if r_tot >= ELASTICITY_MIN_ROUND_PKTS && r_loss > 0.06 && r_loss <= SHALLOW_LOSS_THRESH
            {
                self.elasticity_pre_loss = r_loss;
                self.cruise_loss_rounds = 1;
                let tightened =
                    (((hi as f64) * 0.85).round() as usize).clamp(min_cwnd.min(max_cwnd), max_cwnd);
                self.inflight_hi = Some(tightened);
                self.inflight_hi_round = self.round_count;
            }
            return;
        }

        if r_loss <= 0.05 {
            self.cruise_loss_rounds = 0;
            self.ceiling_confirmed = true;
            return;
        }
        if r_tot < ELASTICITY_MIN_ROUND_PKTS {
            return;
        }
        // Classify as elastic shallow queue only when tightening by 15% produces a strong
        // deterministic loss drop (>= 40% relative reduction, e.g. 20% -> <= 12%) or brings
        // loss below 8%. Otherwise, persistent high loss is inelastic random WAN loss and
        // `shallow_bounded` / `inflight_hi` must be released immediately.
        if r_loss <= self.elasticity_pre_loss * 0.60 || r_loss < 0.08 {
            self.ceiling_confirmed = true;
            if r_loss > 0.05 && self.elasticity_tighten_steps < ELASTICITY_MAX_TIGHTEN_STEPS {
                self.elasticity_pre_loss = r_loss;
                self.elasticity_tighten_steps = self.elasticity_tighten_steps.saturating_add(1);
                let tightened =
                    (((hi as f64) * 0.90).round() as usize).clamp(min_cwnd.min(max_cwnd), max_cwnd);
                self.inflight_hi = Some(tightened);
                self.inflight_hi_round = self.round_count;
            } else {
                self.cruise_loss_rounds = 0;
            }
        } else {
            self.inflight_hi = None;
            self.shallow_bounded = false;
            self.ceiling_confirmed = false;
            self.cruise_loss_rounds = 0;
            self.elasticity_tighten_steps = 0;
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn advance_state(
        &mut self,
        round_start: bool,
        min_rtt_expired: bool,
        queue_building: bool,
        bdp: usize,
        sample: &RateSample,
        (min_cwnd, max_cwnd): (usize, usize),
        current_cwnd: usize,
        now: Instant,
    ) {
        if max_cwnd > self.last_max_cwnd && matches!(self.mode, BbrMode::Startup) {
            self.full_bw_count = 0;
            self.max_cwnd_cap_rounds = 0;
        }
        self.last_max_cwnd = max_cwnd;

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
                // Early startup queue exit under clean/ordered links after the initial cold
                // rounds: exit before 2.89x pacing overflows ~1x BDP queues (e.g. lim850) while
                // leaving cold-start small windows and random-loss / reorder links untouched.
                // Require `!self.loss_in_round` and `< 1%` loss EWMA so 5% random-loss high-BDP
                // links (where `loss_rate_ewma` can transiently decay during a clean ACK burst)
                // do not prematurely exit Startup on minor pacing-burst jitter, while 0%-loss
                // ~1x BDP queues (lim850) still trigger immediately on `latest_rtt` rise.
                let startup_early_queue = self.round_count >= 3
                    && sample.reordering_time.is_zero()
                    && !self.loss_in_round
                    && self.loss_rate_ewma < 0.01
                    && self.min_rtt.is_some_and(|m| {
                        let srtt_rise =
                            sample.srtt.is_some_and(|s| s > m + m / 5 + Duration::from_millis(8));
                        let latest_rise = sample
                            .latest_rtt
                            .is_some_and(|l| l > m + m / 4 + Duration::from_millis(10));
                        srtt_rise || latest_rise
                    });
                if (queue_building || startup_early_queue) && queue_exit_ready {
                    // Real bottleneck queue buildup detected: exit Startup immediately into Drain.
                    self.mode = BbrMode::Drain;
                    self.cycle_start_round = self.round_count;
                    self.cycle_start_time = Some(now);
                    return;
                }
                if round_start && !sample.is_app_limited && cwnd_filled {
                    let bw = self.max_bw.max();
                    let cwnd_capped_by_local = current_cwnd >= max_cwnd
                        && !queue_building
                        && (bdp == 0 || current_cwnd < bdp.saturating_mul(3) / 2);
                    if bw >= self.full_bw * STARTUP_GROWTH_TARGET {
                        self.full_bw = bw;
                        self.full_bw_count = 0;
                        self.max_cwnd_cap_rounds = 0;
                    } else if cwnd_capped_by_local
                        && self.max_cwnd_cap_rounds < STARTUP_MAX_CWND_CAP_GRACE_ROUNDS
                    {
                        self.max_cwnd_cap_rounds = self.max_cwnd_cap_rounds.saturating_add(1);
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
                let drain_target = if self.shallow_bounded {
                    self.inflight_hi.map_or(bdp, |hi| if bdp > 0 { bdp.min(hi) } else { hi })
                } else {
                    bdp
                };
                let drained = drain_target == 0
                    || sample.inflight_after <= drain_target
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
                // Under sustained non-congestive random loss (>2% EWMA, or >0.5% EWMA with active
                // loss in this flat-RTT round, covering 1% random-loss high-BDP links), relax a
                // stale deep-queue `inflight_hi` so random loss does not stay pinned below 2x BDP.
                // Under clean links (0% loss, e.g. ~1x BDP queues like lim850/lim2000), retain
                // `inflight_hi` through Cruise and let ProbeUp test headroom cleanly.
                if !self.shallow_bounded
                    && (self.loss_rate_ewma > 0.02
                        || (self.loss_rate_ewma > 0.005 && self.loss_in_round))
                    && round_start
                    && self.is_non_congested_with_reo(sample.srtt, sample.reordering_time)
                    && !queue_building
                {
                    self.inflight_hi = None;
                }
                let rounds_elapsed = self.round_count.saturating_sub(self.cycle_start_round);
                let time_elapsed = self
                    .cycle_start_time
                    .map_or(Duration::ZERO, |t| now.saturating_duration_since(t));
                let (max_rounds, max_dur) = if self.shallow_bounded {
                    if self.ceiling_confirmed {
                        (PROBE_BW_BOUNDED_CRUISE_ROUNDS, PROBE_BW_BOUNDED_MAX_CRUISE_DUR)
                    } else {
                        (2, Duration::from_millis(400))
                    }
                } else {
                    (PROBE_BW_CRUISE_ROUNDS, PROBE_BW_MAX_CRUISE_DUR)
                };
                if rounds_elapsed >= max_rounds || time_elapsed >= max_dur {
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
                    if self.loss_in_round {
                        let bound = ((sample.inflight_before as f64) * 0.85).round() as usize;
                        let next_hi = if self.shallow_bounded {
                            self.inflight_hi.map_or(bound, |hi| hi.min(bound)).max(min_cwnd)
                        } else {
                            let min_hi = ((bdp as f64) * 1.5).round() as usize;
                            min_hi.max(bound).max(min_cwnd)
                        };
                        self.inflight_hi = Some(next_hi);
                        self.inflight_hi_round = self.round_count;
                        if self.shallow_bounded {
                            self.ceiling_confirmed = true;
                        }
                    }
                    self.enter_probe_bw(ProbeBwPhase::Down, now);
                } else if self.shallow_bounded
                    && let Some(hi) = self.inflight_hi
                {
                    if self.round_count > self.cycle_start_round {
                        // Clean bounded probe without hitting the ceiling: grow inflight_hi by
                        // 1.25x and keep probing upward until we locate the real capacity wall
                        // or reach 2x BDP (freeing shallow_bounded).
                        let grown = ((hi as f64) * PROBE_UP_BOUNDED_GAIN).round() as usize;
                        if bdp > 0 && grown >= bdp.saturating_mul(2) {
                            self.inflight_hi = None;
                            self.shallow_bounded = false;
                            self.ceiling_confirmed = false;
                            self.enter_probe_bw(ProbeBwPhase::Cruise, now);
                        } else {
                            self.inflight_hi = Some(grown.max(min_cwnd));
                            self.inflight_hi_round = self.round_count;
                            self.cycle_start_round = self.round_count;
                            self.cycle_start_time = Some(now);
                        }
                    }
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
                let down_target = if self.shallow_bounded {
                    self.inflight_hi.map_or(0, |hi| hi.saturating_mul(90) / 100)
                } else {
                    ((bdp as f64) * 1.25).round() as usize
                };
                let drained = !queue_building
                    && (down_target == 0
                        || sample.inflight_after <= down_target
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
            let loss_headroom = if !self.shallow_bounded
                && self.is_non_congested_with_reo(sample.srtt, sample.reordering_time)
            {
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

        // Respect inflight_hi bound: hard cap outside ProbeUp, controlled +25% cap during
        // shallow-bounded ProbeUp.
        if let Some(hi) = self.inflight_hi {
            if self.shallow_bounded {
                let cap = if matches!(self.mode, BbrMode::ProbeBw(ProbeBwPhase::Up)) {
                    let gain = if self.ceiling_confirmed { 1.125 } else { PROBE_UP_BOUNDED_GAIN };
                    ((hi as f64) * gain).round() as usize
                } else {
                    hi
                };
                target = target.min(cap.max(min_cwnd));
            } else if !matches!(self.mode, BbrMode::ProbeBw(ProbeBwPhase::Up)) {
                target = target.min(hi.max(min_cwnd));
            }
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
        let mut rate = if comp_bw > 0.0 {
            let bw_rate = comp_bw * gain;
            if matches!(self.mode, BbrMode::Startup)
                && let Some(s) = srtt.filter(|d| !d.is_zero())
            {
                // During Startup cold ramp, ensure pacing keeps pace with growing cwnd.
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
        // When shallow_bounded is active, cap pacing rate to the sustainable inflight_hi / rtt
        // ceiling so a stale burst max_bw sample cannot keep overflowing the shallow queue.
        if self.shallow_bounded
            && let Some(hi) = self.inflight_hi
            && let Some(rtt) = self.min_rtt.or(srtt).filter(|d| !d.is_zero())
        {
            let eff_rtt = rtt.max(Duration::from_millis(1)).as_secs_f64();
            let hi_gain = match self.mode {
                BbrMode::Drain | BbrMode::ProbeBw(ProbeBwPhase::Down) => PROBE_DOWN_GAIN,
                BbrMode::ProbeBw(ProbeBwPhase::Up) => {
                    if self.ceiling_confirmed {
                        1.125
                    } else {
                        PROBE_UP_BOUNDED_GAIN
                    }
                },
                _ => 1.0,
            };
            let hi_rate = (hi as f64 / eff_rtt) * hi_gain;
            rate = rate.min(hi_rate);
        }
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
            self.round_lost_pkts = self.round_lost_pkts.saturating_add(lost_pkts);
        }
    }

    /// Handles congestive loss recovery on entering a new recovery epoch. Non-congestive random
    /// WAN loss (flat RTT) never collapses `cwnd` or `inflight_hi`; congestive queue-buildup loss
    /// or bounded `ProbeBW::Up` tail-drop triggers `ProbeBW::Down` and bounds `inflight_hi`.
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
        let probe_up_collision = self.shallow_bounded
            && matches!(self.mode, BbrMode::ProbeBw(ProbeBwPhase::Up))
            && self.inflight_hi.is_some()
            && self.cruise_loss_rate < 0.03
            && reordering_time.is_zero()
            && lost_pkts >= PROBE_UP_FAST_EXIT_LOST_PKTS;
        let queue_building = self.is_queue_building(srtt, latest_rtt, reordering_time);
        if !queue_building && !probe_up_collision {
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
        let bounded_hi = if probe_up_collision && !queue_building {
            let hi = self.inflight_hi.unwrap_or(inflight_before);
            (((hi as f64) * 0.96).round() as usize).clamp(min_cwnd.min(max_cwnd), max_cwnd)
        } else if self.shallow_bounded {
            let new_hi = ((inflight_before as f64) * 0.85).round() as usize;
            self.inflight_hi
                .map_or(new_hi, |hi| hi.min(new_hi))
                .clamp(min_cwnd.min(max_cwnd), max_cwnd)
        } else {
            // Deep-queue congestive buildup: preserve 1.5x BDP floor so transient Startup
            // queuing under 1-20% random loss does not pin cwnd below BDP.
            let bdp = self.bdp_bytes(srtt, reordering_time);
            let min_hi = ((bdp as f64) * 1.5).round() as usize;
            let new_hi = ((inflight_before as f64) * 0.85).round() as usize;
            new_hi.max(min_hi).clamp(min_cwnd.min(max_cwnd), max_cwnd)
        };
        self.inflight_hi = Some(bounded_hi);
        self.inflight_hi_round = self.round_count;
        if self.shallow_bounded {
            self.ceiling_confirmed = true;
        }
        self.cruise_loss_rounds = 0;
        self.elasticity_tighten_steps = 0;
        if !matches!(self.mode, BbrMode::ProbeRtt) {
            self.enter_probe_bw(ProbeBwPhase::Down, now);
        }
        let shrunk = ((current_cwnd as f64) * 0.75).round() as usize;
        let next_cwnd = if self.shallow_bounded {
            shrunk.min(bounded_hi).clamp(min_cwnd.min(max_cwnd), max_cwnd)
        } else {
            shrunk.clamp(min_cwnd.min(max_cwnd), max_cwnd)
        };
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
        self.round_lost_pkts = self.round_lost_pkts.saturating_sub(1);
        self.inflight_hi = self.prior_inflight_hi.take();
        if self.inflight_hi.is_none() {
            self.shallow_bounded = false;
            self.ceiling_confirmed = false;
        }
        self.cruise_loss_rounds = 0;
        self.elasticity_tighten_steps = 0;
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

    #[test]
    fn bbr_shallow_queue_tail_drop_converges_inflight_hi_and_disables_loss_comp() {
        let mut bbr = BbrState::new(256 * 1024);
        let t0 = Instant::now();
        let min_rtt = Duration::from_millis(100);
        let link_bps = 12.5 * 1024.0 * 1024.0; // 100 Mbps
        let full_bdp = (link_bps * min_rtt.as_secs_f64()) as usize; // ~1.25 MiB
        // Shallow pipe cap: ~450 KiB per RTT (< 0.4x full BDP), with only 5-10ms queuing delay.
        let pipe_cap_bytes: usize = 450 * 1024;
        let pkt_bytes: usize = 1493;
        let mut cwnd = 256 * 1024;
        let mut delivered: u64 = 0;

        let mut late_sent_pkts = 0usize;
        let mut late_lost_pkts = 0usize;

        for round in 0..30u64 {
            let now = t0 + min_rtt * (round as u32 + 1);
            let pace = bbr.pacing_rate_bps().unwrap_or(cwnd as f64 / min_rtt.as_secs_f64());
            let desired_bytes = ((pace * min_rtt.as_secs_f64()) as usize).min(cwnd).max(pkt_bytes);
            let delivered_round = desired_bytes.min(pipe_cap_bytes);
            let lost_bytes = desired_bytes.saturating_sub(pipe_cap_bytes);
            let acked_pkts = (delivered_round / pkt_bytes).max(1);
            let lost_pkts = lost_bytes / pkt_bytes;

            if round >= 10 {
                late_sent_pkts += acked_pkts + lost_pkts;
                late_lost_pkts += lost_pkts;
            }

            // Shallow queue adds only 8ms queuing delay (far below the 43ms deep-queue threshold).
            let rtt_sample = if lost_pkts > 0 {
                min_rtt + Duration::from_millis(8)
            } else {
                min_rtt + Duration::from_millis(2)
            };

            if lost_pkts > 0 {
                let (after_loss, _) = bbr.on_loss(
                    LossContext {
                        lost_pkts,
                        srtt: Some(rtt_sample),
                        latest_rtt: Some(rtt_sample + Duration::from_millis(2)),
                        reordering_time: Duration::ZERO,
                        inflight_before: desired_bytes,
                        min_cwnd: 16 * 1024,
                        max_cwnd: 16 * 1024 * 1024,
                        current_cwnd: cwnd,
                    },
                    now,
                );
                cwnd = after_loss;
            }

            let prior = delivered;
            delivered += delivered_round as u64;
            // Simulate realistic burst delivery-rate sample (near link_bps for delivered burst).
            let sample_interval =
                Duration::from_secs_f64((delivered_round as f64 / link_bps).max(0.005));
            let sample = RateSample {
                delivered_bytes: delivered_round as u64,
                interval: sample_interval,
                prior_delivered: prior,
                acked_pkts,
                acked_bytes: delivered_round,
                is_app_limited: false,
                latest_rtt: Some(rtt_sample),
                srtt: Some(rtt_sample),
                reordering_time: Duration::ZERO,
                inflight_before: desired_bytes,
                inflight_after: desired_bytes / 2,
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

        let hi = bbr.inflight_hi().expect("shallow queue tail-drop must lock inflight_hi");
        assert!(
            hi < (full_bdp * 3) / 2,
            "inflight_hi must converge below 1.5x BDP: hi={hi} vs 1.5*bdp={}",
            (full_bdp * 3) / 2
        );
        assert!(
            !bbr.is_non_congested(Some(min_rtt + Duration::from_millis(5))),
            "bounded shallow-queue state must disable non-congestive loss compensation"
        );
        let late_loss_rate = late_lost_pkts as f64 / late_sent_pkts.max(1) as f64;
        assert!(
            late_loss_rate < 0.20,
            "steady-state shallow-queue loss rate must converge well below 20%: {:.2}%",
            late_loss_rate * 100.0
        );
    }

    #[test]
    fn bbr_bounded_cruise_releases_inflight_hi_under_persistent_random_loss() {
        let mut bbr = BbrState::new(512 * 1024);
        let t0 = Instant::now();
        let rtt = Duration::from_millis(100);
        let min_cwnd = 16 * 1024;
        let max_cwnd = 16 * 1024 * 1024;
        let mut cwnd = 1_500_000;
        let mut delivered = 0u64;

        // Seed min_rtt and BtlBw and exit Startup -> Drain -> Cruise cleanly.
        for r in 0..6u32 {
            let now = t0 + rtt * (r + 1);
            let prior = delivered;
            delivered += 1_250_000;
            let sample = RateSample {
                delivered_bytes: 1_250_000,
                interval: rtt,
                prior_delivered: prior,
                acked_pkts: 80,
                acked_bytes: 1_250_000,
                is_app_limited: false,
                latest_rtt: Some(rtt),
                srtt: Some(rtt),
                reordering_time: Duration::ZERO,
                inflight_before: cwnd,
                inflight_after: 600_000,
            };
            cwnd = bbr.on_ack(
                &sample,
                AckContext { total_delivered: delivered, min_cwnd, max_cwnd, current_cwnd: cwnd },
                now,
            );
        }
        assert_eq!(bbr.mode(), BbrMode::ProbeBw(ProbeBwPhase::Cruise));

        // Trigger shallow_bounded during Cruise via one transient >32% loss burst round.
        bbr.record_loss(40);
        let prior = delivered;
        delivered += 600_000;
        let burst_sample = RateSample {
            delivered_bytes: 600_000,
            interval: rtt,
            prior_delivered: prior,
            acked_pkts: 60,
            acked_bytes: 600_000,
            is_app_limited: false,
            latest_rtt: Some(rtt + Duration::from_millis(2)),
            srtt: Some(rtt + Duration::from_millis(2)),
            reordering_time: Duration::ZERO,
            inflight_before: cwnd,
            inflight_after: cwnd / 2,
        };
        cwnd = bbr.on_ack(
            &burst_sample,
            AckContext { total_delivered: delivered, min_cwnd, max_cwnd, current_cwnd: cwnd },
            t0 + rtt * 7,
        );
        assert!(bbr.inflight_hi().is_some());
        assert!(bbr.shallow_bounded);

        // Subsequent rounds have flat RTT and persistent ~18% random loss (inelastic to cwnd cut).
        for r in 8..20u32 {
            let now = t0 + rtt * (r + 1);
            bbr.record_loss(18);
            let prior = delivered;
            delivered += 900_000;
            let sample = RateSample {
                delivered_bytes: 900_000,
                interval: rtt,
                prior_delivered: prior,
                acked_pkts: 82,
                acked_bytes: 900_000,
                is_app_limited: false,
                latest_rtt: Some(rtt + Duration::from_millis(2)),
                srtt: Some(rtt + Duration::from_millis(2)),
                reordering_time: Duration::ZERO,
                inflight_before: cwnd,
                inflight_after: cwnd / 2,
            };
            cwnd = bbr.on_ack(
                &sample,
                AckContext { total_delivered: delivered, min_cwnd, max_cwnd, current_cwnd: cwnd },
                now,
            );
        }
        assert!(
            bbr.inflight_hi().is_none(),
            "persistent flat-RTT random loss must release inflight_hi via causal elasticity check"
        );
    }

    #[test]
    fn bbr_startup_max_cwnd_cap_grace_avoids_premature_exit_and_resets_on_expand() {
        let mut bbr = BbrState::new(2 * 1024 * 1024);
        let t0 = Instant::now();
        let rtt = Duration::from_millis(100);
        let min_cwnd = 16 * 1024;
        let mut max_cwnd = 2 * 1024 * 1024;
        let mut cwnd = max_cwnd;
        let mut delivered = 0u64;

        // First round establishes baseline full_bw at 2 MiB / 100ms.
        for r in 0..3u32 {
            let now = t0 + rtt * (r + 1);
            let prior = delivered;
            delivered += 2 * 1024 * 1024;
            let sample = RateSample {
                delivered_bytes: 2 * 1024 * 1024,
                interval: rtt,
                prior_delivered: prior,
                acked_pkts: 1400,
                acked_bytes: 2 * 1024 * 1024,
                is_app_limited: false,
                latest_rtt: Some(rtt),
                srtt: Some(rtt),
                reordering_time: Duration::ZERO,
                inflight_before: cwnd,
                inflight_after: cwnd / 2,
            };
            cwnd = bbr.on_ack(
                &sample,
                AckContext { total_delivered: delivered, min_cwnd, max_cwnd, current_cwnd: cwnd },
                now,
            );
            // Local max_cwnd cap with flat RTT grants 2 grace rounds without exiting Startup.
            assert_eq!(bbr.mode(), BbrMode::Startup, "premature Startup exit at round {}", r + 1);
        }

        // Expanding max_cwnd resets grace and full_bw_count so Startup continues climbing.
        max_cwnd = 8 * 1024 * 1024;
        let prior = delivered;
        delivered += 4 * 1024 * 1024;
        let sample = RateSample {
            delivered_bytes: 4 * 1024 * 1024,
            interval: rtt,
            prior_delivered: prior,
            acked_pkts: 2800,
            acked_bytes: 4 * 1024 * 1024,
            is_app_limited: false,
            latest_rtt: Some(rtt),
            srtt: Some(rtt),
            reordering_time: Duration::ZERO,
            inflight_before: cwnd,
            inflight_after: cwnd / 2,
        };
        cwnd = bbr.on_ack(
            &sample,
            AckContext { total_delivered: delivered, min_cwnd, max_cwnd, current_cwnd: cwnd },
            t0 + rtt * 4,
        );
        assert_eq!(bbr.mode(), BbrMode::Startup);
        assert!(cwnd > 2 * 1024 * 1024, "cwnd must grow once max_cwnd expands: {cwnd}");
    }

    #[test]
    fn bbr_clean_cruise_retains_inflight_hi_until_probe_up() {
        let mut bbr = BbrState::new(1024 * 1024);
        let t0 = Instant::now();
        let rtt = Duration::from_millis(100);
        let min_cwnd = 16 * 1024;
        let max_cwnd = 16 * 1024 * 1024;
        let mut cwnd = 1_500_000;
        let mut delivered = 0u64;

        // Seed min_rtt and BtlBw.
        for r in 0..4u32 {
            let now = t0 + rtt * (r + 1);
            let prior = delivered;
            delivered += 1_250_000;
            let sample = RateSample {
                delivered_bytes: 1_250_000,
                interval: rtt,
                prior_delivered: prior,
                acked_pkts: 80,
                acked_bytes: 1_250_000,
                is_app_limited: false,
                latest_rtt: Some(rtt),
                srtt: Some(rtt),
                reordering_time: Duration::ZERO,
                inflight_before: cwnd,
                inflight_after: 600_000,
            };
            cwnd = bbr.on_ack(
                &sample,
                AckContext { total_delivered: delivered, min_cwnd, max_cwnd, current_cwnd: cwnd },
                now,
            );
        }

        // Congestive loss sets non-shallow inflight_hi and enters Down.
        let (shrunk, did_shrink) = bbr.on_loss(
            LossContext {
                lost_pkts: 3,
                srtt: Some(Duration::from_millis(170)),
                latest_rtt: Some(Duration::from_millis(180)),
                reordering_time: Duration::ZERO,
                inflight_before: 2_000_000,
                min_cwnd,
                max_cwnd,
                current_cwnd: cwnd,
            },
            t0 + Duration::from_millis(450),
        );
        assert!(did_shrink);
        cwnd = shrunk;
        assert!(bbr.inflight_hi().is_some());

        // Drain to Cruise and run 2 clean flat-RTT rounds: inflight_hi must remain retained.
        for r in 5..8u32 {
            let now = t0 + rtt * r;
            let prior = delivered;
            delivered += 1_250_000;
            let sample = RateSample {
                delivered_bytes: 1_250_000,
                interval: rtt,
                prior_delivered: prior,
                acked_pkts: 80,
                acked_bytes: 1_250_000,
                is_app_limited: false,
                latest_rtt: Some(rtt),
                srtt: Some(rtt),
                reordering_time: Duration::ZERO,
                inflight_before: cwnd,
                inflight_after: 600_000,
            };
            cwnd = bbr.on_ack(
                &sample,
                AckContext { total_delivered: delivered, min_cwnd, max_cwnd, current_cwnd: cwnd },
                now,
            );
        }
        assert_eq!(bbr.mode(), BbrMode::ProbeBw(ProbeBwPhase::Cruise));
        assert!(
            bbr.inflight_hi().is_some(),
            "clean 0%-loss Cruise must retain inflight_hi until ProbeUp"
        );
    }

    #[test]
    fn bbr_startup_early_queue_skips_random_loss_but_exits_on_clean_queue() {
        let mut bbr_loss = BbrState::new(1024 * 1024);
        let mut bbr_clean = BbrState::new(1024 * 1024);
        let t0 = Instant::now();
        let rtt = Duration::from_millis(100);
        let min_cwnd = 16 * 1024;
        let max_cwnd = 32 * 1024 * 1024;
        let mut cwnd_loss = 2 * 1024 * 1024;
        let mut cwnd_clean = 2 * 1024 * 1024;
        let mut delivered = 0u64;

        // Seed 3 Startup rounds with flat 100ms RTT.
        for r in 0..3u32 {
            let now = t0 + rtt * (r + 1);
            let prior = delivered;
            delivered += 2 * 1024 * 1024;
            let sample = RateSample {
                delivered_bytes: 2 * 1024 * 1024,
                interval: rtt,
                prior_delivered: prior,
                acked_pkts: 80,
                acked_bytes: 2 * 1024 * 1024,
                is_app_limited: false,
                latest_rtt: Some(rtt),
                srtt: Some(rtt),
                reordering_time: Duration::ZERO,
                inflight_before: 2 * 1024 * 1024,
                inflight_after: 1024 * 1024,
            };
            cwnd_loss = bbr_loss.on_ack(
                &sample,
                AckContext {
                    total_delivered: delivered,
                    min_cwnd,
                    max_cwnd,
                    current_cwnd: cwnd_loss,
                },
                now,
            );
            cwnd_clean = bbr_clean.on_ack(
                &sample,
                AckContext {
                    total_delivered: delivered,
                    min_cwnd,
                    max_cwnd,
                    current_cwnd: cwnd_clean,
                },
                now,
            );
        }

        // Inject a 5% random-loss event on `bbr_loss` (raises `loss_in_round` & `loss_rate_ewma`).
        bbr_loss.record_loss(2);

        // Mild +36ms transient RTT rise (above startup_early_queue threshold, below full queue_building):
        // clean 0%-loss link exits Startup into Drain to protect ~1x BDP shallow queues (lim850),
        // while 5% random-loss link stays in Startup to reach full 500M BDP.
        let prior = delivered;
        delivered += 4 * 1024 * 1024;
        let sample = RateSample {
            delivered_bytes: 4 * 1024 * 1024,
            interval: rtt,
            prior_delivered: prior,
            acked_pkts: 40,
            acked_bytes: 4 * 1024 * 1024,
            is_app_limited: false,
            latest_rtt: Some(Duration::from_millis(136)),
            srtt: Some(Duration::from_millis(129)),
            reordering_time: Duration::ZERO,
            inflight_before: cwnd_loss,
            inflight_after: cwnd_loss / 2,
        };
        let _ = bbr_loss.on_ack(
            &sample,
            AckContext { total_delivered: delivered, min_cwnd, max_cwnd, current_cwnd: cwnd_loss },
            t0 + rtt * 4,
        );
        let _ = bbr_clean.on_ack(
            &sample,
            AckContext { total_delivered: delivered, min_cwnd, max_cwnd, current_cwnd: cwnd_clean },
            t0 + rtt * 4,
        );
        assert_eq!(
            bbr_loss.mode(),
            BbrMode::Startup,
            "random-loss high-BDP link must not prematurely exit Startup on mild jitter"
        );
        assert_eq!(
            bbr_clean.mode(),
            BbrMode::Drain,
            "clean 0%-loss link must still exit Startup early on ~1x BDP queue rise"
        );
    }

    #[test]
    fn bbr_elasticity_rejects_20pct_random_loss_jitter_and_releases_shallow_bound() {
        let mut bbr = BbrState::new(1024 * 1024);
        let t0 = Instant::now();
        let rtt = Duration::from_millis(100);
        let min_cwnd = 16 * 1024;
        let max_cwnd = 16 * 1024 * 1024;
        let mut cwnd = 1_500_000;
        let mut delivered = 0u64;

        // Establish steady Cruise at ~100 Mbps.
        for r in 0..6u32 {
            let now = t0 + rtt * (r + 1);
            let prior = delivered;
            delivered += 1_250_000;
            let sample = RateSample {
                delivered_bytes: 1_250_000,
                interval: rtt,
                prior_delivered: prior,
                acked_pkts: 80,
                acked_bytes: 1_250_000,
                is_app_limited: false,
                latest_rtt: Some(rtt),
                srtt: Some(rtt),
                reordering_time: Duration::ZERO,
                inflight_before: cwnd,
                inflight_after: cwnd / 2,
            };
            cwnd = bbr.on_ack(
                &sample,
                AckContext { total_delivered: delivered, min_cwnd, max_cwnd, current_cwnd: cwnd },
                now,
            );
        }
        assert_eq!(bbr.mode(), BbrMode::ProbeBw(ProbeBwPhase::Cruise));

        // Force entry into shallow_bounded via a single >32% burst round.
        bbr.record_loss(35);
        let prior = delivered;
        delivered += 600_000;
        let burst = RateSample {
            delivered_bytes: 600_000,
            interval: rtt,
            prior_delivered: prior,
            acked_pkts: 65,
            acked_bytes: 600_000,
            is_app_limited: false,
            latest_rtt: Some(rtt + Duration::from_millis(2)),
            srtt: Some(rtt + Duration::from_millis(2)),
            reordering_time: Duration::ZERO,
            inflight_before: cwnd,
            inflight_after: cwnd / 2,
        };
        cwnd = bbr.on_ack(
            &burst,
            AckContext { total_delivered: delivered, min_cwnd, max_cwnd, current_cwnd: cwnd },
            t0 + rtt * 7,
        );
        assert!(bbr.shallow_bounded);

        // Drain back to Cruise, then run 10 rounds of 20% random-loss statistical jitter
        // (small-sample 22% blip ignored, then alternating 22% -> 16% -> 19% -> 16%):
        // none of these achieve a >= 40% elastic loss drop, so shallow_bounded must release.
        let round_losses: [(usize, usize); 10] = [
            (0, 60),  // Down -> Cruise
            (10, 50), // Cruise +1
            (5, 19),  // r_tot=24 (< 48): small sample ignored
            (14, 50), // 21.9% (r_tot=64): initiates elasticity tighten
            (12, 52), // cooldown +1
            (10, 54), // 15.6% (28.6% relative drop < 40%): inelastic -> release!
            (12, 52),
            (10, 54),
            (12, 52),
            (11, 53),
        ];
        for (idx, (lost, acked)) in round_losses.into_iter().enumerate() {
            let now = t0 + rtt * (8 + idx as u32);
            if lost > 0 {
                bbr.record_loss(lost);
            }
            let prior = delivered;
            delivered += 900_000;
            let sample = RateSample {
                delivered_bytes: 900_000,
                interval: rtt,
                prior_delivered: prior,
                acked_pkts: acked,
                acked_bytes: 900_000,
                is_app_limited: false,
                latest_rtt: Some(rtt + Duration::from_millis(2)),
                srtt: Some(rtt + Duration::from_millis(2)),
                reordering_time: Duration::ZERO,
                inflight_before: cwnd,
                inflight_after: cwnd / 2,
            };
            cwnd = bbr.on_ack(
                &sample,
                AckContext { total_delivered: delivered, min_cwnd, max_cwnd, current_cwnd: cwnd },
                now,
            );
        }
        assert!(
            !bbr.shallow_bounded && bbr.inflight_hi().is_none(),
            "20% random-loss jitter (22% -> 16%) must release shallow_bounded instead of locking cwnd"
        );
    }

    #[test]
    fn bbr_cruise_relaxes_non_shallow_inflight_hi_under_1pct_random_loss_only() {
        let mut bbr = BbrState::new(1024 * 1024);
        let t0 = Instant::now();
        let rtt = Duration::from_millis(100);
        let min_cwnd = 16 * 1024;
        let max_cwnd = 32 * 1024 * 1024;
        let mut cwnd = 2_000_000;
        let mut delivered = 0u64;

        // Reach Cruise on a 500 Mbps link.
        for r in 0..5u32 {
            let now = t0 + rtt * (r + 1);
            let prior = delivered;
            delivered += 6_000_000;
            let sample = RateSample {
                delivered_bytes: 6_000_000,
                interval: rtt,
                prior_delivered: prior,
                acked_pkts: 400,
                acked_bytes: 6_000_000,
                is_app_limited: false,
                latest_rtt: Some(rtt),
                srtt: Some(rtt),
                reordering_time: Duration::ZERO,
                inflight_before: cwnd,
                inflight_after: 2_000_000,
            };
            cwnd = bbr.on_ack(
                &sample,
                AckContext { total_delivered: delivered, min_cwnd, max_cwnd, current_cwnd: cwnd },
                now,
            );
        }

        // Transient congestive loss sets non-shallow inflight_hi and enters Down.
        let (shrunk, did_shrink) = bbr.on_loss(
            LossContext {
                lost_pkts: 3,
                srtt: Some(Duration::from_millis(165)),
                latest_rtt: Some(Duration::from_millis(175)),
                reordering_time: Duration::ZERO,
                inflight_before: 6_000_000,
                min_cwnd,
                max_cwnd,
                current_cwnd: cwnd,
            },
            t0 + Duration::from_millis(550),
        );
        assert!(did_shrink);
        cwnd = shrunk;
        assert!(bbr.inflight_hi().is_some() && !bbr.shallow_bounded);

        // Drain to Cruise and experience steady ~1% random loss with flat RTT.
        for r in 6..12u32 {
            let now = t0 + rtt * r;
            bbr.record_loss(4);
            let prior = delivered;
            delivered += 6_000_000;
            let sample = RateSample {
                delivered_bytes: 6_000_000,
                interval: rtt,
                prior_delivered: prior,
                acked_pkts: 400,
                acked_bytes: 6_000_000,
                is_app_limited: false,
                latest_rtt: Some(rtt),
                srtt: Some(rtt),
                reordering_time: Duration::ZERO,
                inflight_before: cwnd,
                inflight_after: 2_000_000,
            };
            cwnd = bbr.on_ack(
                &sample,
                AckContext { total_delivered: delivered, min_cwnd, max_cwnd, current_cwnd: cwnd },
                now,
            );
        }
        assert!(
            bbr.inflight_hi().is_none(),
            "1% flat-RTT random loss must relax stale non-shallow inflight_hi during Cruise"
        );
    }
}
