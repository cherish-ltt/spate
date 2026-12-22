use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;

use crate::endpoint::EndpointConfig;

pub(crate) const SEND_CONN_FLOOR: usize = 64 * 1024;
pub(crate) const SEND_STREAM_FLOOR: usize = 16 * 1024;
pub(crate) const RECV_CONN_FLOOR: usize = 64 * 1024;
pub(crate) const RECV_STREAM_FLOOR: usize = 64 * 1024;
pub(crate) const INITIAL_PEER_CONN_WINDOW: u64 = RECV_CONN_FLOOR as u64;
pub(crate) const INITIAL_PEER_STREAM_WINDOW: u64 = RECV_STREAM_FLOOR as u64;

/// Delay before an idle connection releases its share of a shared budget pool.
pub(crate) const BUDGET_IDLE_COALESCE: Duration = Duration::from_millis(10);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BudgetSnapshot {
    pub(crate) send_pool: usize,
    pub(crate) recv_pool: usize,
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
        self.snapshot.send_modify(|snap| {
            if send_delta > 0 {
                snap.send_active_conns += 1;
            } else if send_delta < 0 {
                snap.send_active_conns = snap.send_active_conns.saturating_sub(1);
            }
            if recv_delta > 0 {
                snap.recv_active_conns += 1;
            } else if recv_delta < 0 {
                snap.recv_active_conns = snap.recv_active_conns.saturating_sub(1);
            }
        });
    }
}

pub(crate) fn pool_split(config: &EndpointConfig) -> (usize, usize) {
    let send_pool =
        config.global_buffer_bytes.saturating_mul(config.send_budget_ratio as usize) / 100;
    let recv_pool = config.global_buffer_bytes.saturating_sub(send_pool);
    (send_pool, recv_pool)
}
