use std::fmt;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;

use crate::endpoint::EndpointConfig;

pub(crate) const SEND_CONN_FLOOR: usize = 64 * 1024;
pub(crate) const SEND_STREAM_FLOOR: usize = 16 * 1024;
pub(crate) const RECV_CONN_FLOOR: usize = 64 * 1024;
pub(crate) const RECV_STREAM_FLOOR: usize = 64 * 1024;
pub(crate) const AUTO_TUNE_BASE_BYTES: usize = 2 * 1024 * 1024;
pub(crate) const AUTO_TUNE_DECAY_INTERVAL: Duration = Duration::from_secs(1);
pub(crate) const AUTO_TUNE_DECAY_STREAK: u8 = 2;
pub(crate) const INITIAL_PEER_CONN_WINDOW: u64 = RECV_CONN_FLOOR as u64;
pub(crate) const INITIAL_PEER_STREAM_WINDOW: u64 = RECV_STREAM_FLOOR as u64;

/// Minimum delay before an idle connection releases its share of a shared budget pool.
pub(crate) const BUDGET_IDLE_COALESCE: Duration = Duration::from_millis(10);
/// Maximum RTT-adaptive idle grace window so high-RTT links do not oscillate between active/idle.
pub(crate) const BUDGET_IDLE_COALESCE_MAX: Duration = Duration::from_millis(1500);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BudgetSnapshot {
    pub(crate) send_pool: usize,
    pub(crate) recv_pool: usize,
    pub(crate) single_conn_ratio: u8,
    pub(crate) send_active_conns: usize,
    pub(crate) recv_active_conns: usize,
}

/// Shared send/receive pool counters. Connections update active counts directly and observe
/// share changes through a `watch` channel, avoiding a separate coordinator task.
pub(crate) struct BudgetPool {
    snapshot: watch::Sender<BudgetSnapshot>,
}

impl fmt::Debug for BudgetPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BudgetPool").field("snapshot", &self.snapshot()).finish()
    }
}

impl BudgetPool {
    pub(crate) fn new(config: &EndpointConfig) -> Arc<Self> {
        let (send_pool, recv_pool) = pool_split(config);
        let (snapshot, _) = watch::channel(BudgetSnapshot {
            send_pool,
            recv_pool,
            single_conn_ratio: config.single_conn_budget_ratio,
            send_active_conns: 0,
            recv_active_conns: 0,
        });
        Arc::new(Self { snapshot })
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<BudgetSnapshot> {
        self.snapshot.subscribe()
    }

    pub(crate) fn snapshot(&self) -> BudgetSnapshot {
        *self.snapshot.borrow()
    }

    pub(crate) fn set_active(&self, send_delta: i8, recv_delta: i8) {
        if send_delta == 0 && recv_delta == 0 {
            return;
        }
        let adj = |v: &mut usize, d: i8| {
            *v = if d > 0 { *v + 1 } else { v.saturating_sub(usize::from(d < 0)) };
        };
        self.snapshot.send_modify(|snap| {
            adj(&mut snap.send_active_conns, send_delta);
            adj(&mut snap.recv_active_conns, recv_delta);
        });
    }
}

pub(crate) fn pool_split(config: &EndpointConfig) -> (usize, usize) {
    let send_pool =
        config.global_buffer_bytes.saturating_mul(config.send_budget_ratio as usize) / 100;
    let recv_pool = config.global_buffer_bytes.saturating_sub(send_pool);
    (send_pool, recv_pool)
}

/// Computes a connection's share of a unidirectional pool:
/// multi-connection traffic shares 100% of `pool` (`pool / active`), while a single/low-count
/// connection is capped at `pool * single_conn_ratio / 100` (plus any explicit `user_cap`).
pub(crate) fn conn_pool_share(
    active: bool,
    (pool, active_conns, single_conn_ratio): (usize, usize, u8),
    floor: usize,
    user_cap: Option<usize>,
) -> usize {
    let lo = user_cap.map_or(floor, |cap| floor.min(cap)).max(1);
    if !active {
        return lo;
    }
    let ratio_cap = pool.saturating_mul(single_conn_ratio as usize) / 100;
    let equal_share = pool / active_conns.max(1);
    let mut share = equal_share.min(ratio_cap);
    if let Some(cap) = user_cap {
        share = share.min(cap);
    }
    share.max(lo)
}

#[inline]
pub(crate) fn idle_coalesce_delay(srtt: Option<Duration>) -> Duration {
    srtt.map_or(BUDGET_IDLE_COALESCE, |s| {
        s.saturating_mul(2).clamp(BUDGET_IDLE_COALESCE, BUDGET_IDLE_COALESCE_MAX)
    })
}

#[inline]
pub(crate) fn broken_pipe(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, msg)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conn_pool_share_applies_single_conn_ratio_and_full_multi_conn_pool() {
        let pool = 128 * 1024 * 1024;
        assert_eq!(conn_pool_share(false, (pool, 1, 60), SEND_CONN_FLOOR, None), SEND_CONN_FLOOR);
        assert_eq!(conn_pool_share(true, (pool, 1, 60), SEND_CONN_FLOOR, None), pool * 60 / 100);
        assert_eq!(conn_pool_share(true, (pool, 2, 60), SEND_CONN_FLOOR, None), pool / 2);
        assert_eq!(conn_pool_share(true, (pool, 64, 60), SEND_CONN_FLOOR, None), 2 * 1024 * 1024);
        assert_eq!(
            conn_pool_share(true, (pool, 1, 60), SEND_CONN_FLOOR, Some(4 * 1024 * 1024)),
            4 * 1024 * 1024
        );
        // Tiny pool still honors floor.
        assert_eq!(
            conn_pool_share(true, (SEND_CONN_FLOOR, 1, 60), SEND_CONN_FLOOR, None),
            SEND_CONN_FLOOR
        );
    }

    #[test]
    fn idle_coalesce_delay_adapts_to_srtt_with_bounds() {
        assert_eq!(idle_coalesce_delay(None), BUDGET_IDLE_COALESCE);
        assert_eq!(idle_coalesce_delay(Some(Duration::from_millis(2))), BUDGET_IDLE_COALESCE);
        assert_eq!(
            idle_coalesce_delay(Some(Duration::from_millis(100))),
            Duration::from_millis(200)
        );
        assert_eq!(idle_coalesce_delay(Some(Duration::from_secs(2))), BUDGET_IDLE_COALESCE_MAX);
    }
}
