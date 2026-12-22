//! The standalone capacity manager's periodic reconciliation.
use anyhow::{Context, Result};
use buildpool::{Pool, log::Failures};
use std::time::Duration;

/// Reconcile until interrupted.
pub(super) async fn run(pool: &Pool, period: Duration) -> Result<()> {
    buildpool::log::timestamps();
    let mut interval = tokio::time::interval(period);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut failures = Failures::new("buildpool: AWS reconciliation", "failed");
    let interrupt = tokio::signal::ctrl_c();
    tokio::pin!(interrupt);
    loop {
        tokio::select! {
            signal = &mut interrupt => return signal.context("waiting for interrupt"),
            _ = interval.tick() => failures.report(&pool.reconcile().await),
        }
    }
}
