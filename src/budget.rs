use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep_until};

use crate::endpoint::EndpointConfig;

pub(crate) const SEND_CONN_FLOOR: usize = 64 * 1024;
pub(crate) const SEND_STREAM_FLOOR: usize = 16 * 1024;
pub(crate) const RECV_CONN_FLOOR: usize = 64 * 1024;
pub(crate) const RECV_STREAM_FLOOR: usize = 64 * 1024;
pub(crate) const INITIAL_PEER_CONN_WINDOW: u64 = RECV_CONN_FLOOR as u64;
pub(crate) const INITIAL_PEER_STREAM_WINDOW: u64 = RECV_STREAM_FLOOR as u64;

const RECOMPUTE_COALESCE: Duration = Duration::from_millis(10);

static NEXT_CONN_TOKEN: AtomicU64 = AtomicU64::new(1);

pub(crate) fn next_conn_token() -> u64 {
    NEXT_CONN_TOKEN.fetch_add(1, Ordering::Relaxed)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BudgetSnapshot {
    pub(crate) send_pool: usize,
    pub(crate) recv_pool: usize,
    pub(crate) send_active_conns: usize,
    pub(crate) recv_active_conns: usize,
}

#[derive(Debug)]
pub(crate) enum BudgetEvent {
    Activity { token: u64, send_active: bool, recv_active: bool },
    Unregister { token: u64 },
}

#[derive(Clone)]
pub(crate) struct BudgetHandle {
    pub(crate) events: Option<mpsc::UnboundedSender<BudgetEvent>>,
    pub(crate) snapshot: watch::Receiver<BudgetSnapshot>,
}

pub(crate) struct BudgetGuard {
    events: Option<mpsc::UnboundedSender<BudgetEvent>>,
    token: u64,
}

impl Drop for BudgetGuard {
    fn drop(&mut self) {
        if let Some(events) = &self.events {
            let _ = events.send(BudgetEvent::Unregister { token: self.token });
        }
    }
}

pub(crate) fn pool_split(config: &EndpointConfig) -> (usize, usize) {
    let send_pool =
        config.global_buffer_bytes.saturating_mul(config.send_budget_ratio as usize) / 100;
    let recv_pool = config.global_buffer_bytes.saturating_sub(send_pool);
    (send_pool, recv_pool)
}

pub(crate) fn spawn_budget_coordinator(config: &EndpointConfig) -> (BudgetHandle, JoinHandle<()>) {
    let (send_pool, recv_pool) = pool_split(config);
    let initial =
        BudgetSnapshot { send_pool, recv_pool, send_active_conns: 0, recv_active_conns: 0 };
    let (events_tx, events_rx) = mpsc::unbounded_channel();
    let (snap_tx, snap_rx) = watch::channel(initial);
    let handle = BudgetHandle { events: Some(events_tx), snapshot: snap_rx };
    let join = tokio::spawn(run_coordinator(events_rx, snap_tx, initial));
    (handle, join)
}

#[cfg(test)]
pub(crate) fn local_budget_handle(config: &EndpointConfig) -> BudgetHandle {
    let (send_pool, recv_pool) = pool_split(config);
    let snapshot =
        BudgetSnapshot { send_pool, recv_pool, send_active_conns: 1, recv_active_conns: 1 };
    let (_tx, rx) = watch::channel(snapshot);
    BudgetHandle { events: None, snapshot: rx }
}

impl BudgetHandle {
    pub(crate) fn connection_parts(
        &self,
    ) -> (
        Option<mpsc::UnboundedSender<BudgetEvent>>,
        watch::Receiver<BudgetSnapshot>,
        BudgetGuard,
        u64,
    ) {
        let token = next_conn_token();
        let guard = BudgetGuard { events: self.events.clone(), token };
        (self.events.clone(), self.snapshot.clone(), guard, token)
    }
}

async fn run_coordinator(
    mut events: mpsc::UnboundedReceiver<BudgetEvent>,
    snap_tx: watch::Sender<BudgetSnapshot>,
    initial: BudgetSnapshot,
) {
    let send_pool = initial.send_pool;
    let recv_pool = initial.recv_pool;
    let mut states: HashMap<u64, (bool, bool)> = HashMap::new();
    let (mut send_active, mut recv_active) = (0usize, 0usize);
    let mut last = initial;
    let mut deadline: Option<Instant> = None;

    loop {
        tokio::select! {
            maybe = events.recv() => {
                let Some(first) = maybe else { break; };
                let mut activated = false;
                let mut pending = Some(first);
                while let Some(event) = pending.take().or_else(|| events.try_recv().ok()) {
                    match event {
                        BudgetEvent::Activity { token, send_active: sa, recv_active: ra } => {
                            let old = states.insert(token, (sa, ra)).unwrap_or((false, false));
                            if !old.0 && sa {
                                send_active += 1;
                                activated = true;
                            } else if old.0 && !sa {
                                send_active = send_active.saturating_sub(1);
                            }
                            if !old.1 && ra {
                                recv_active += 1;
                                activated = true;
                            } else if old.1 && !ra {
                                recv_active = recv_active.saturating_sub(1);
                            }
                        },
                        BudgetEvent::Unregister { token } => {
                            if let Some((sa, ra)) = states.remove(&token) {
                                if sa {
                                    send_active = send_active.saturating_sub(1);
                                }
                                if ra {
                                    recv_active = recv_active.saturating_sub(1);
                                }
                            }
                        },
                    }
                }
                let next = BudgetSnapshot {
                    send_pool,
                    recv_pool,
                    send_active_conns: send_active,
                    recv_active_conns: recv_active,
                };
                if next != last {
                    if activated {
                        let _ = snap_tx.send(next);
                        last = next;
                        deadline = None;
                    } else if deadline.is_none() {
                        deadline = Some(Instant::now() + RECOMPUTE_COALESCE);
                    }
                }
            }
            _ = async { sleep_until(deadline.unwrap_or_else(Instant::now)).await }, if deadline.is_some() => {
                let next = BudgetSnapshot {
                    send_pool,
                    recv_pool,
                    send_active_conns: send_active,
                    recv_active_conns: recv_active,
                };
                if next != last {
                    let _ = snap_tx.send(next);
                    last = next;
                }
                deadline = None;
            }
        }
    }
}
