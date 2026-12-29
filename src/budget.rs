use std::fmt;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokio::sync::watch;

use crate::endpoint::EndpointConfig;

pub(crate) const SEND_CONN_FLOOR: usize = 64 * 1024;
pub(crate) const SEND_STREAM_FLOOR: usize = 16 * 1024;
pub(crate) const RECV_CONN_FLOOR: usize = 64 * 1024;
pub(crate) const RECV_STREAM_FLOOR: usize = 64 * 1024;
/// Per-connection lightweight reserve used by Light connections when Heavy connections are
/// concurrently competing for the shared pool, preventing N short-lived small-packet connections
/// from diluting a bulk connection's share via naive `pool / N`.
pub(crate) const LIGHT_CONN_RESERVE_BYTES: usize = 256 * 1024;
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
pub(crate) enum ActivityTier {
    Idle,
    Light,
    Heavy,
}

impl ActivityTier {
    #[inline]
    pub(crate) const fn is_active(self) -> bool {
        !matches!(self, Self::Idle)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BudgetSnapshot {
    pub(crate) send_pool: usize,
    pub(crate) recv_pool: usize,
    pub(crate) single_conn_ratio: u8,
    pub(crate) send_light_conns: usize,
    pub(crate) send_heavy_conns: usize,
    pub(crate) recv_light_conns: usize,
    pub(crate) recv_heavy_conns: usize,
}

/// Shared send/receive pool counters. Connections update active tier counts directly and observe
/// share changes through a `watch` channel, avoiding a separate coordinator task.
pub(crate) struct BudgetPool {
    snapshot: watch::Sender<BudgetSnapshot>,
    recv_pool: usize,
    recv_reserved: AtomicUsize,
}

impl fmt::Debug for BudgetPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BudgetPool")
            .field("snapshot", &self.snapshot())
            .field("recv_reserved", &self.recv_reserved())
            .finish()
    }
}

impl BudgetPool {
    pub(crate) fn new(config: &EndpointConfig) -> Arc<Self> {
        let (send_pool, recv_pool) = pool_split(config);
        let (snapshot, _) = watch::channel(BudgetSnapshot {
            send_pool,
            recv_pool,
            single_conn_ratio: config.single_conn_budget_ratio,
            send_light_conns: 0,
            send_heavy_conns: 0,
            recv_light_conns: 0,
            recv_heavy_conns: 0,
        });
        Arc::new(Self { snapshot, recv_pool, recv_reserved: AtomicUsize::new(0) })
    }

    #[inline]
    pub(crate) fn recv_reserved(&self) -> usize {
        self.recv_reserved.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn recv_available(&self) -> usize {
        self.recv_pool.saturating_sub(self.recv_reserved())
    }

    /// Atomically reserves up to `desired` bytes from the shared receive pool before advertising
    /// `initial_max_data` or `MAX_DATA` to a peer, guaranteeing total committed credits across
    /// all connections never exceed `recv_pool`.
    pub(crate) fn reserve_recv_up_to(&self, desired: usize) -> usize {
        if desired == 0 {
            return 0;
        }
        let pool = self.recv_pool;
        let mut granted = 0usize;
        let _ = self.recv_reserved.try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
            let avail = pool.saturating_sub(cur);
            granted = desired.min(avail);
            if granted == 0 { None } else { Some(cur + granted) }
        });
        granted
    }

    /// Releases previously reserved receive credits back to the shared receive pool (never
    /// revoking already-advertised `MAX_DATA`; called only as unread credit is consumed or a
    /// connection closes).
    pub(crate) fn release_recv(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let prev = self
            .recv_reserved
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| Some(cur.saturating_sub(bytes)))
            .unwrap_or(0);
        if prev > 0 {
            self.snapshot.send_modify(|_| {});
        }
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<BudgetSnapshot> {
        self.snapshot.subscribe()
    }

    pub(crate) fn snapshot(&self) -> BudgetSnapshot {
        *self.snapshot.borrow()
    }

    pub(crate) fn set_tiers(
        &self,
        send: (ActivityTier, ActivityTier),
        recv: (ActivityTier, ActivityTier),
    ) {
        if send.0 == send.1 && recv.0 == recv.1 {
            return;
        }
        let apply =
            |light: &mut usize, heavy: &mut usize, (old, new): (ActivityTier, ActivityTier)| {
                if old == new {
                    return;
                }
                match old {
                    ActivityTier::Idle => {},
                    ActivityTier::Light => *light = light.saturating_sub(1),
                    ActivityTier::Heavy => *heavy = heavy.saturating_sub(1),
                }
                match new {
                    ActivityTier::Idle => {},
                    ActivityTier::Light => *light = light.saturating_add(1),
                    ActivityTier::Heavy => *heavy = heavy.saturating_add(1),
                }
            };
        self.snapshot.send_modify(|snap| {
            apply(&mut snap.send_light_conns, &mut snap.send_heavy_conns, send);
            apply(&mut snap.recv_light_conns, &mut snap.recv_heavy_conns, recv);
        });
    }
}

pub(crate) fn pool_split(config: &EndpointConfig) -> (usize, usize) {
    let send_pool =
        config.global_buffer_bytes.saturating_mul(config.send_budget_ratio as usize) / 100;
    let recv_pool = config.global_buffer_bytes.saturating_sub(send_pool);
    (send_pool, recv_pool)
}

/// Computes a connection's share of a unidirectional pool with two-tier (Light vs Heavy)
/// starvation protection:
/// - When Heavy and Light connections coexist and the pool has headroom above `LIGHT_CONN_RESERVE_BYTES`,
///   each Light connection reserves `LIGHT_CONN_RESERVE_BYTES` and Heavy connections split the
///   remainder evenly, preventing N short-lived small-packet connections from starving a bulk flow.
/// - When the pool is saturated (`equal_share <= LIGHT_CONN_RESERVE_BYTES`) or no Heavy connection
///   is active, all active connections share the full pool evenly (`pool / total_active`).
/// - Total allocated shares across all active connections are strictly bounded by `pool` (modulo
///   per-connection `floor`).
pub(crate) fn conn_pool_share(
    tier: ActivityTier,
    (pool, light_conns, heavy_conns, single_conn_ratio): (usize, usize, usize, u8),
    floor: usize,
    user_cap: Option<usize>,
) -> usize {
    let lo = user_cap.map_or(floor, |cap| floor.min(cap)).max(1);
    if !tier.is_active() {
        return lo;
    }
    let total_active = light_conns.saturating_add(heavy_conns).max(1);
    let ratio_cap = pool.saturating_mul(single_conn_ratio as usize) / 100;
    let equal_share = pool / total_active;
    let raw_share = if heavy_conns == 0
        || equal_share >= AUTO_TUNE_BASE_BYTES
        || equal_share <= LIGHT_CONN_RESERVE_BYTES
    {
        equal_share
    } else {
        let light_reserved = light_conns.saturating_mul(LIGHT_CONN_RESERVE_BYTES);
        if light_reserved >= pool {
            equal_share
        } else {
            match tier {
                ActivityTier::Idle => lo,
                ActivityTier::Light => LIGHT_CONN_RESERVE_BYTES,
                ActivityTier::Heavy => (pool - light_reserved) / heavy_conns.max(1),
            }
        }
    };
    let mut share = raw_share.min(ratio_cap);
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
        assert_eq!(
            conn_pool_share(ActivityTier::Idle, (pool, 0, 1, 60), SEND_CONN_FLOOR, None),
            SEND_CONN_FLOOR
        );
        assert_eq!(
            conn_pool_share(ActivityTier::Heavy, (pool, 0, 1, 60), SEND_CONN_FLOOR, None),
            pool * 60 / 100
        );
        assert_eq!(
            conn_pool_share(ActivityTier::Heavy, (pool, 0, 2, 60), SEND_CONN_FLOOR, None),
            pool / 2
        );
        assert_eq!(
            conn_pool_share(ActivityTier::Heavy, (pool, 0, 64, 60), SEND_CONN_FLOOR, None),
            2 * 1024 * 1024
        );
        assert_eq!(
            conn_pool_share(
                ActivityTier::Heavy,
                (pool, 0, 1, 60),
                SEND_CONN_FLOOR,
                Some(4 * 1024 * 1024),
            ),
            4 * 1024 * 1024
        );
        // Tiny pool still honors floor.
        assert_eq!(
            conn_pool_share(
                ActivityTier::Heavy,
                (SEND_CONN_FLOOR, 0, 1, 60),
                SEND_CONN_FLOOR,
                None,
            ),
            SEND_CONN_FLOOR
        );
    }

    #[test]
    fn conn_pool_share_two_tier_protects_heavy_flow_and_preserves_total_cap() {
        let pool = 16 * 1024 * 1024;
        // 1 Heavy + 32 Light: Light reserves 32 * 256 KiB = 8 MiB; Heavy keeps 8 MiB (< 60% = 9.6 MiB).
        let heavy = conn_pool_share(ActivityTier::Heavy, (pool, 32, 1, 60), SEND_CONN_FLOOR, None);
        let light = conn_pool_share(ActivityTier::Light, (pool, 32, 1, 60), SEND_CONN_FLOOR, None);
        assert_eq!(light, LIGHT_CONN_RESERVE_BYTES);
        assert_eq!(heavy, 8 * 1024 * 1024);
        assert!(heavy + 32 * light <= pool);

        // Saturated pool (1 Heavy + 127 Light = 128 conns -> equal_share = 128 KiB <= 256 KiB):
        // automatically degrades to equal sharing across all 128 connections.
        let sat_heavy =
            conn_pool_share(ActivityTier::Heavy, (pool, 127, 1, 60), SEND_CONN_FLOOR, None);
        let sat_light =
            conn_pool_share(ActivityTier::Light, (pool, 127, 1, 60), SEND_CONN_FLOOR, None);
        assert_eq!(sat_heavy, pool / 128);
        assert_eq!(sat_light, pool / 128);
        assert!(sat_heavy + 127 * sat_light <= pool);

        // Single Light connection with no Heavy contention still gets full single-conn ratio share.
        let solo_light =
            conn_pool_share(ActivityTier::Light, (pool, 1, 0, 60), SEND_CONN_FLOOR, None);
        assert_eq!(solo_light, pool * 60 / 100);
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
