//! Drain managed workers named in EC2 interruption notices, one queue at a time.

use super::AwsView;
use crate::{aws::Aws, config::AwsConfig, slots::Slots};
use anyhow::{Error, Result, anyhow};
use futures::future::join_all;
use std::{collections::BTreeSet, future::Future, time::Duration};
use tokio::time::timeout;

/// A queue that takes longer than this counts as unreadable for this pass.
/// It stays well under admission's inventory wait, so a dead queue cannot
/// starve admission of the healthy fleets.
const QUEUE_TIMEOUT: Duration = Duration::from_secs(3);

/// Where interruption notices come from.
pub(super) trait Notices {
    /// Call `on_notice` with the instance ID of every notice in one batch of
    /// `queue`, and acknowledge the batch once every call succeeded.
    fn notices(
        &self,
        queue: &str,
        on_notice: impl FnMut(&str) -> Result<()>,
    ) -> impl Future<Output = Result<()>>;
}

impl Notices for Aws {
    fn notices(
        &self,
        queue: &str,
        on_notice: impl FnMut(&str) -> Result<()>,
    ) -> impl Future<Output = Result<()>> {
        Aws::notices(self, queue, on_notice)
    }
}

/// Read every interruption queue and drain the workers its notices name. A
/// notice is about one instance and this controller owns it, so a notice from
/// any queue drains it. A Spot fleet whose queue cannot be read is held: it
/// gets no placement, scaling or idle retirement until the queue is read
/// again, while the rest of the inventory proceeds. Returns one problem per
/// unreadable queue.
pub(super) async fn apply(
    config: &AwsConfig,
    source: &impl Notices,
    slots: &Slots,
    view: &mut AwsView<'_>,
) -> Vec<String> {
    let queues = config.queues();
    let failed = poll(&queues, |queue| {
        source.notices(queue, |id| {
            slots.briefly(|| slots.mark_draining(&format!("ec2-{id}")))
        })
    })
    .await;
    hold(config, view, failed)
}

async fn poll<'q, Fut>(
    queues: &BTreeSet<&'q str>,
    read: impl Fn(&'q str) -> Fut,
) -> Vec<(&'q str, Error)>
where
    Fut: Future<Output = Result<()>>,
{
    join_all(queues.iter().map(|&queue| {
        let read = timeout(QUEUE_TIMEOUT, read(queue));
        async move {
            match read.await {
                Ok(Ok(())) => None,
                Ok(Err(error)) => Some((queue, error)),
                Err(_) => Some((
                    queue,
                    anyhow!("no answer within {} seconds", QUEUE_TIMEOUT.as_secs()),
                )),
            }
        }
    }))
    .await
    .into_iter()
    .flatten()
    .collect()
}

fn hold(config: &AwsConfig, view: &mut AwsView<'_>, failed: Vec<(&str, Error)>) -> Vec<String> {
    failed
        .into_iter()
        .map(|(queue, error)| {
            let mut held = Vec::new();
            for (i, (fleet, _)) in view.fleets.iter().enumerate() {
                if config.fleet_queue(fleet) == Some(queue) {
                    view.held.insert(i);
                    held.push(fleet.name.as_str());
                }
            }
            if held.is_empty() {
                format!("interruption queue {queue} is unreadable: {error:#}")
            } else {
                format!(
                    "interruption queue {queue} is unreadable, holding {}: {error:#}",
                    held.join(", ")
                )
            }
        })
        .collect()
}

#[cfg(test)]
mod tests;
