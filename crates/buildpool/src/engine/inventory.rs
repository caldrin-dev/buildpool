//! AWS inventory refreshes, which go on when the job that started one no longer waits for it.
//!
//! A refresh drains workers named in interruption notices, asks for capacity and retires
//! instances. Dropped midway, it would lose the answer to a request, and a notice it had received
//! but not yet acted on would come back only later.
use super::{Pool, SESSION_STOP};
use crate::{
    aws::Aws,
    fleet::{self, Inventory, Refresh},
};
use anyhow::{Result, bail};
use std::panic::resume_unwind;
use tokio::{runtime::Handle, time::timeout};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

/// The refreshes of one pool. Those still running when it is dropped are stopped.
#[derive(Default)]
pub(super) struct Refreshes {
    tasks: TaskTracker,
    stop: CancellationToken,
}

impl Drop for Refreshes {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

impl Pool {
    /// The current inventory, from AWS if the saved one is too old. Dropping this leaves a
    /// refresh that has started to end by itself.
    pub(super) async fn cloud_candidates(&self) -> Result<Inventory> {
        let Some(config) = &self.config.aws else {
            return Ok(Inventory::default());
        };
        let due = match fleet::begin_refresh(config, &self.slots)? {
            Refresh::Current(inventory) => return Ok(*inventory),
            Refresh::Due(due) => due,
        };
        let (config, slots) = (config.clone(), self.slots.clone());
        let (aws, stop) = (self.aws.clone(), self.refreshes.stop.clone());
        // It uses the database between its awaits, so it gets a blocking thread.
        let refresh = self.refreshes.tasks.spawn_blocking(move || {
            Handle::current().block_on(async {
                let refresh = async {
                    let aws = aws.get_or_init(|| Aws::connect(&config)).await;
                    fleet::refresh(&config, aws, &slots, due).await
                };
                tokio::select! {
                    biased;
                    () = stop.cancelled() => bail!("the AWS inventory refresh was stopped"),
                    inventory = refresh => inventory,
                }
            })
        });
        match refresh.await {
            Ok(inventory) => inventory,
            Err(error) => match error.try_into_panic() {
                Ok(panic) => resume_unwind(panic),
                Err(error) => Err(error.into()),
            },
        }
    }

    /// Waits for the running refreshes, and stops those that take longer than a job's session
    /// may take to close. Only for a pool that starts no more of them.
    pub(crate) async fn finish_refreshes(&self) {
        let Refreshes { tasks, stop } = &self.refreshes;
        tasks.close();
        if timeout(SESSION_STOP, tasks.wait()).await.is_err() {
            stop.cancel();
            tasks.wait().await;
        }
    }
}

#[cfg(test)]
mod tests;
