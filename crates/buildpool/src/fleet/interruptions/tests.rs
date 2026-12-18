use super::*;
use crate::{
    Config, Provider,
    aws::{Group, InstanceState, Member},
    fleet::{Capacity, assign},
    queue::{Request, now_ms},
};
use std::{collections::HashMap, future::pending};

const CI_QUEUE: &str = "https://sqs.us-east-2.amazonaws.com/123456789012/ci";
const DEV_QUEUE: &str = "https://sqs.us-east-2.amazonaws.com/123456789012/dev";

enum Reply {
    Notices(&'static [&'static str]),
    Fail,
    Stuck,
}

/// Answers each queue with a fixed reply.
struct Queues(HashMap<&'static str, Reply>);

impl Notices for Queues {
    async fn notices(
        &self,
        queue: &str,
        mut on_notice: impl FnMut(&str) -> Result<()>,
    ) -> Result<()> {
        match self.0.get(queue) {
            Some(Reply::Notices(ids)) => ids.iter().try_for_each(|id| on_notice(id)),
            Some(Reply::Fail) => Err(anyhow!("access denied")),
            Some(Reply::Stuck) => pending().await,
            None => panic!("read a queue no entry relies on: {queue}"),
        }
    }
}

fn aws(contents: &str) -> AwsConfig {
    Config::parse(&format!("default_platform = 'linux/amd64'\n{contents}"))
        .unwrap()
        .aws
        .unwrap()
}

fn group(members: &[&str]) -> Group {
    Group {
        desired: 0,
        min: 0,
        max: 2,
        members: members
            .iter()
            .map(|id| Member {
                id: (*id).into(),
                in_service: true,
                launch_template: None,
            })
            .collect(),
        counts_instances: true,
    }
}

fn held<'a>(view: &AwsView<'a>) -> Vec<&'a str> {
    view.held
        .iter()
        .map(|&i| view.fleets[i].0.name.as_str())
        .collect()
}

#[tokio::test(start_paused = true)]
async fn drains_from_every_queue_and_holds_only_spot_fleets_behind_an_unreadable_one() {
    // A CI instance and a Spot fleet on the default queue, a development Spot
    // fleet on its own queue, and an On-Demand fleet that relies on none.
    let config = aws(&format!(
        "[aws]\nregion = 'us-east-2'\ninterruption_queue = '{CI_QUEUE}'\n\
         [[aws.instances]]\nname = 'ci-linux'\ninstance_id = 'i-00000000000000001'\n\
         platform = 'linux/amd64'\nslots = 2\n\
         [[aws.fleets]]\nname = 'dev-spot'\ngroup = 'dev-spot'\nmarket = 'spot'\n\
         platform = 'linux/amd64'\nslots_per_instance = 2\nmax_instances = 2\n\
         interruption_queue = '{DEV_QUEUE}'\n\
         [[aws.fleets]]\nname = 'ci-spot'\ngroup = 'ci-spot'\nmarket = 'spot'\n\
         platform = 'linux/amd64'\nslots_per_instance = 2\nmax_instances = 2\n\
         [[aws.fleets]]\nname = 'dev-on-demand'\ngroup = 'dev-on-demand'\n\
         market = 'on-demand'\nplatform = 'linux/amd64'\nslots_per_instance = 2\n\
         max_instances = 1\n"
    ));
    let ids = [
        "i-00000000000000001",
        "i-00000000000000002",
        "i-00000000000000003",
        "i-00000000000000004",
        "i-0000000000000000f",
    ];
    // Each notice names a worker that relies on the other queue, or none.
    for (ci, dev, expected_held, drained) in [
        (
            Reply::Notices(&["i-00000000000000002", "i-0000000000000000f"]),
            Reply::Notices(&["i-00000000000000001", "i-00000000000000003"]),
            &[][..],
            &[ids[0], ids[1], ids[2], ids[4]][..],
        ),
        (
            Reply::Fail,
            Reply::Notices(&["i-00000000000000004"]),
            &["ci-spot"][..],
            &[ids[3]][..],
        ),
        (
            Reply::Notices(&["i-00000000000000003"]),
            Reply::Stuck,
            &["dev-spot"][..],
            &[ids[2]][..],
        ),
        (
            Reply::Fail,
            Reply::Fail,
            &["dev-spot", "ci-spot"][..],
            &[][..],
        ),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let slots = Slots::Files(directory.path().into());
        let mut view = AwsView {
            instances: vec![(&config.instances[0], InstanceState::Running)],
            fleets: vec![
                (&config.fleets[0], group(&[ids[1]])),
                (&config.fleets[1], group(&[ids[2]])),
                (&config.fleets[2], group(&[ids[3]])),
            ],
            held: BTreeSet::new(),
        };
        let source = Queues(HashMap::from([(CI_QUEUE, ci), (DEV_QUEUE, dev)]));
        let problems = apply(&config, &source, &slots, &mut view).await;

        assert_eq!(held(&view), expected_held);
        assert_eq!(problems.len(), expected_held.len(), "{problems:?}");
        for name in expected_held {
            assert!(
                problems.iter().any(|problem| problem.contains(name)),
                "{problems:?}"
            );
        }
        for id in ids {
            let draining = slots.worker_flags(&format!("ec2-{id}")).unwrap().0;
            assert_eq!(draining, drained.contains(&id), "{id}");
        }
    }
}

#[tokio::test]
async fn an_unreadable_default_queue_holds_nothing_without_spot_fleets() {
    let config = aws(&format!(
        "[aws]\nregion = 'us-east-2'\ninterruption_queue = '{CI_QUEUE}'\n\
         [[aws.instances]]\nname = 'ci-linux'\ninstance_id = 'i-00000000000000001'\n\
         platform = 'linux/amd64'\nslots = 2\n\
         [[aws.fleets]]\nname = 'dev-on-demand'\ngroup = 'dev-on-demand'\n\
         market = 'on-demand'\nplatform = 'linux/amd64'\nslots_per_instance = 2\n\
         max_instances = 1\n"
    ));
    let directory = tempfile::tempdir().unwrap();
    let slots = Slots::Files(directory.path().into());
    let mut view = AwsView {
        instances: vec![(&config.instances[0], InstanceState::Stopped)],
        fleets: vec![(&config.fleets[0], group(&[]))],
        held: BTreeSet::new(),
    };
    let source = Queues(HashMap::from([(CI_QUEUE, Reply::Fail)]));
    let problems = apply(&config, &source, &slots, &mut view).await;
    assert!(view.held.is_empty());
    assert!(
        problems.len() == 1 && problems[0].contains(CI_QUEUE),
        "{problems:?}"
    );
}

#[tokio::test]
async fn a_held_spot_fleet_keeps_spot_demand_until_the_on_demand_fallback() {
    let config = aws(&format!(
        "[aws]\nregion = 'us-east-2'\n\
         [[aws.instances]]\nname = 'ci-linux'\ninstance_id = 'i-00000000000000001'\n\
         platform = 'linux/amd64'\nslots = 2\n\
         [[aws.fleets]]\nname = 'dev-spot'\ngroup = 'dev-spot'\nmarket = 'spot'\n\
         platform = 'linux/amd64'\nslots_per_instance = 2\nmax_instances = 2\n\
         interruption_queue = '{DEV_QUEUE}'\n\
         [[aws.fleets]]\nname = 'dev-on-demand'\ngroup = 'dev-on-demand'\n\
         market = 'on-demand'\nplatform = 'linux/amd64'\nslots_per_instance = 2\n\
         max_instances = 1\nfallback_after_seconds = 60\n"
    ));
    let directory = tempfile::tempdir().unwrap();
    let slots = Slots::Files(directory.path().into());
    let mut view = AwsView {
        instances: vec![(&config.instances[0], InstanceState::Stopped)],
        fleets: vec![
            (&config.fleets[0], group(&[])),
            (&config.fleets[1], group(&[])),
        ],
        held: BTreeSet::new(),
    };
    let source = Queues(HashMap::from([(DEV_QUEUE, Reply::Fail)]));
    apply(&config, &source, &slots, &mut view).await;
    assert_eq!(held(&view), ["dev-spot"]);

    let capacity = |ceiling| Capacity {
        desired: 0,
        ready: 0,
        busy_slots: 0,
        draining_slots: 0,
        slots: 2,
        floor: 0,
        ceiling,
    };
    // Demand per (instance, Spot fleet, On-Demand fleet).
    for (age_ms, expected) in [(0, [0, 1, 0]), (61_000, [0, 0, 1])] {
        let request = Request {
            platform: "linux/amd64".into(),
            provider: Some(Provider::Aws),
            spot: true,
            submitted_ms: now_ms().saturating_sub(age_ms),
            pull: false,
        };
        let (instances, fleets) = assign(
            std::slice::from_ref(&request),
            &config,
            &view,
            &[2],
            &[capacity(2), capacity(1)],
        );
        assert_eq!(
            [instances[0].count, fleets[0].count, fleets[1].count],
            expected,
            "request aged {age_ms} ms"
        );
    }
}
