//! Renewals of pull leases while another process has the database locked.
//!
//! An agent stops its job soon after its last accepted renewal, so a renewal that could not be
//! written must not be refused for that alone. It is kept here, and the next transaction writes
//! it before anything in it looks at a lease. So every decision about a lease sees it.
//!
//! A controller that ends before that loses the renewal. Its successor then holds the slots of
//! the lease for a full lease period from its own start, which is longer than the agent goes on.
use super::{LEASE_MS, State, clock, lookup, renew, restart};
use crate::controller::{
    database::{Database, lockout::Locked},
    pull::Lease,
};
use anyhow::Result;
use rusqlite::Transaction;
use std::collections::HashMap;

struct Renewal {
    /// When the lease in the database was last seen to be valid. The lease has been renewed
    /// without a gap since.
    seen: u64,
    /// When the last renewal was accepted.
    at: u64,
}

/// By job.
#[derive(Default)]
pub(in crate::controller::database) struct Unsaved(HashMap<i64, Renewal>);

impl Unsaved {
    pub(in crate::controller::database) fn save(&self, tx: &Transaction<'_>) -> Result<()> {
        for (id, renewal) in &self.0 {
            renew(tx, *id, renewal.at)?;
        }
        Ok(())
    }

    pub(in crate::controller::database) fn clear(&mut self) {
        self.0.clear();
    }
}

impl Database {
    /// Renews a lease without writing. It judges the lease as a transaction would.
    pub(super) fn renew_unsaved(
        &self,
        worker: &str,
        lease: &Lease,
        clock: impl clock::Clock,
    ) -> Result<bool> {
        self.read(|conn| {
            let mut unsaved = self.unsaved()?;
            let now = clock::lease_now(conn, clock)?;
            let seen = match unsaved.0.get(&lease.job_id) {
                Some(renewal) if now < renewal.at.saturating_add(LEASE_MS) => renewal.seen,
                _ => now,
            };
            if !matches!(lookup(conn, worker, lease, seen)?, State::Active) {
                return Ok(false);
            }
            // The period of a lease that nobody has renewed since a start counts from that
            // start, also for the next controller. Only a written renewal changes that.
            anyhow::ensure!(!restart::held(conn, lease.job_id)?, Locked);
            unsaved.0.insert(lease.job_id, Renewal { seen, at: now });
            Ok(true)
        })
    }
}
