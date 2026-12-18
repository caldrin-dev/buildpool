//! Drain managed workers named in EC2 interruption notices, one queue at a time.

use super::AwsView;
use crate::{aws::Aws, config::AwsConfig, slots::Slots};
use anyhow::{Error, Result, anyhow};
use futures::future::join_all;
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    future::Future,
    time::Duration,
};
use tokio::time::timeout;

/// A queue that takes longer than this counts as unreadable for this pass.
const QUEUE_TIMEOUT: Duration = Duration::from_secs(10);

/// The queues in use and the queue each known instance relies on.
struct Routes<'a> {
    queues: BTreeSet<&'a str>,
    owners: HashMap<String, Option<&'a str>>,
}

impl<'a> Routes<'a> {
    fn new(config: &'a AwsConfig, view: &AwsView<'a>) -> Self {
        let mut queues = BTreeSet::new();
        let mut owners = HashMap::new();
        for (instance, _) in &view.instances {
            let queue = config.instance_queue();
            queues.extend(queue);
            owners.insert(instance.instance_id.clone(), queue);
        }
        for (fleet, group) in &view.fleets {
            let queue = config.fleet_queue(fleet);
            queues.extend(queue);
            for member in &group.members {
                owners.insert(member.id.clone(), queue);
            }
        }
        Self { queues, owners }
    }

    /// EventBridge can copy one notice into every queue of the account, so a
    /// queue drains an instance unless a different queue is responsible for it.
    fn drains(&self, queue: &str, instance: &str) -> bool {
        self.owners
            .get(instance)
            .is_none_or(|owner| owner.is_none_or(|owner| owner == queue))
    }
}

/// Read every queue the inventory relies on and drain the workers its notices
/// name. A queue that cannot be read holds back the instances and fleets that
/// rely on it: they get no placement, scaling or idle retirement until it is
/// read again. The others proceed. Returns one problem per unreadable queue.
pub(super) async fn apply(
    config: &AwsConfig,
    aws: &Aws,
    slots: &Slots,
    view: &mut AwsView<'_>,
) -> Vec<String> {
    let failed = {
        let routes = Routes::new(config, view);
        poll(&routes.queues, |queue| {
            let routes = &routes;
            aws.notices(queue, move |id| {
                if routes.drains(queue, id) {
                    slots.mark_draining(&format!("ec2-{id}"))
                } else {
                    Ok(())
                }
            })
        })
        .await
    };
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
    let unreadable: HashSet<&str> = failed.iter().map(|(queue, _)| *queue).collect();
    let problems = failed
        .iter()
        .map(|(queue, error)| {
            let held = view
                .instances
                .iter()
                .filter(|_| config.instance_queue() == Some(*queue))
                .map(|(instance, _)| instance.name.as_str())
                .chain(
                    view.fleets
                        .iter()
                        .filter(|(fleet, _)| config.fleet_queue(fleet) == Some(*queue))
                        .map(|(fleet, _)| fleet.name.as_str()),
                )
                .collect::<Vec<_>>()
                .join(", ");
            format!("interruption queue {queue} is unreadable, holding {held}: {error:#}")
        })
        .collect();
    let readable = |queue: Option<&str>| queue.is_none_or(|queue| !unreadable.contains(queue));
    view.instances.retain(|_| readable(config.instance_queue()));
    view.fleets
        .retain(|(fleet, _)| readable(config.fleet_queue(fleet)));
    problems
}

#[cfg(test)]
mod tests;
