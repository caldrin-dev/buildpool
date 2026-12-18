use super::*;
use crate::{
    Config,
    aws::{Group, InstanceState, Member},
};
use std::{cell::RefCell, future::pending};

const CI_QUEUE: &str = "https://sqs.example/ci";
const DEV_QUEUE: &str = "https://sqs.example/dev";

/// A CI instance and a fleet on the default queue, and a development fleet on
/// its own queue.
fn config() -> AwsConfig {
    Config::parse(&format!(
        "default_platform = 'linux/amd64'\n\
         [aws]\nregion = 'us-east-2'\ninterruption_queue = '{CI_QUEUE}'\n\
         [[aws.instances]]\nname = 'ci-linux'\ninstance_id = 'i-00000000000000001'\n\
         platform = 'linux/amd64'\nslots = 2\n\
         [[aws.fleets]]\nname = 'dev-spot'\ngroup = 'dev-spot'\nmarket = 'spot'\n\
         platform = 'linux/amd64'\nslots_per_instance = 2\nmax_instances = 2\n\
         interruption_queue = '{DEV_QUEUE}'\n\
         [[aws.fleets]]\nname = 'dev-on-demand'\ngroup = 'dev-on-demand'\n\
         market = 'on-demand'\nplatform = 'linux/amd64'\nslots_per_instance = 2\n\
         max_instances = 1\n"
    ))
    .unwrap()
    .aws
    .unwrap()
}

fn group(members: &[&str]) -> Group {
    Group {
        desired: 1,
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

fn view(config: &AwsConfig) -> AwsView<'_> {
    AwsView {
        instances: vec![(&config.instances[0], InstanceState::Running)],
        fleets: vec![
            (&config.fleets[0], group(&["i-00000000000000002"])),
            (&config.fleets[1], group(&["i-00000000000000003"])),
        ],
    }
}

#[test]
fn routes_each_notice_to_the_queue_its_worker_relies_on() {
    let config = config();
    let view = view(&config);
    let routes = Routes::new(&config, &view);
    assert_eq!(
        routes.queues.iter().copied().collect::<Vec<_>>(),
        [CI_QUEUE, DEV_QUEUE]
    );
    let ci = "i-00000000000000001";
    let dev = "i-00000000000000002";
    assert!(routes.drains(CI_QUEUE, ci) && !routes.drains(DEV_QUEUE, ci));
    assert!(routes.drains(DEV_QUEUE, dev) && !routes.drains(CI_QUEUE, dev));
    let inherited = "i-00000000000000003";
    assert!(routes.drains(CI_QUEUE, inherited) && !routes.drains(DEV_QUEUE, inherited));
    // An instance this controller does not manage drains as it always has.
    let unknown = "i-0000000000000000f";
    assert!(routes.drains(CI_QUEUE, unknown) && routes.drains(DEV_QUEUE, unknown));
}

#[test]
fn a_worker_without_a_queue_drains_from_any_queue() {
    let config = Config::parse(&format!(
        "default_platform = 'linux/amd64'\n[aws]\nregion = 'us-east-2'\n\
         [[aws.instances]]\nname = 'builder'\ninstance_id = 'i-00000000000000001'\n\
         platform = 'linux/amd64'\nslots = 2\n\
         [[aws.fleets]]\nname = 'spot'\ngroup = 'spot'\nmarket = 'spot'\n\
         platform = 'linux/amd64'\nslots_per_instance = 2\nmax_instances = 2\n\
         interruption_queue = '{DEV_QUEUE}'\n"
    ))
    .unwrap()
    .aws
    .unwrap();
    let view = AwsView {
        instances: vec![(&config.instances[0], InstanceState::Running)],
        fleets: vec![(&config.fleets[0], group(&["i-00000000000000002"]))],
    };
    let routes = Routes::new(&config, &view);
    assert_eq!(
        routes.queues.iter().copied().collect::<Vec<_>>(),
        [DEV_QUEUE]
    );
    assert!(routes.drains(DEV_QUEUE, "i-00000000000000001"));
}

#[test]
fn no_queue_is_read_without_an_interruption_queue() {
    let config = Config::parse(
        "default_platform = 'linux/amd64'\n[aws]\nregion = 'us-east-2'\n\
         [[aws.instances]]\nname = 'builder'\ninstance_id = 'i-00000000000000001'\n\
         platform = 'linux/amd64'\nslots = 2\n",
    )
    .unwrap()
    .aws
    .unwrap();
    let view = AwsView {
        instances: vec![(&config.instances[0], InstanceState::Running)],
        fleets: Vec::new(),
    };
    assert!(Routes::new(&config, &view).queues.is_empty());
}

#[test]
fn a_single_default_queue_drains_every_worker() {
    let config = Config::parse(&format!(
        "default_platform = 'linux/amd64'\n\
         [aws]\nregion = 'us-east-2'\ninterruption_queue = '{DEV_QUEUE}'\n\
         [[aws.instances]]\nname = 'builder'\ninstance_id = 'i-00000000000000001'\n\
         platform = 'linux/amd64'\nslots = 2\n\
         [[aws.fleets]]\nname = 'spot'\ngroup = 'spot'\nmarket = 'spot'\n\
         platform = 'linux/amd64'\nslots_per_instance = 2\nmax_instances = 2\n"
    ))
    .unwrap()
    .aws
    .unwrap();
    let view = AwsView {
        instances: vec![(&config.instances[0], InstanceState::Running)],
        fleets: vec![(&config.fleets[0], group(&["i-00000000000000002"]))],
    };
    let routes = Routes::new(&config, &view);
    assert_eq!(
        routes.queues.iter().copied().collect::<Vec<_>>(),
        [DEV_QUEUE]
    );
    for id in [
        "i-00000000000000001",
        "i-00000000000000002",
        "i-0000000000000000f",
    ] {
        assert!(routes.drains(DEV_QUEUE, id));
    }
}

#[tokio::test(start_paused = true)]
async fn an_unreadable_or_stuck_queue_does_not_stall_the_others() {
    let read = RefCell::new(Vec::new());
    let queues = BTreeSet::from(["broken", "healthy", "stuck"]);
    let failed = poll(&queues, |queue| {
        let read = &read;
        async move {
            match queue {
                "broken" => Err(anyhow!("access denied")),
                "stuck" => pending().await,
                _ => {
                    read.borrow_mut().push(queue);
                    Ok(())
                }
            }
        }
    })
    .await;
    assert_eq!(read.into_inner(), ["healthy"]);
    let failed = failed
        .into_iter()
        .map(|(queue, error)| (queue, format!("{error:#}")))
        .collect::<Vec<_>>();
    assert_eq!(
        failed,
        [
            ("broken", "access denied".to_owned()),
            ("stuck", "no answer within 10 seconds".to_owned()),
        ]
    );
}

#[test]
fn holds_back_only_the_capacity_behind_an_unreadable_queue() {
    let config = config();
    let mut view = view(&config);
    let problems = hold(
        &config,
        &mut view,
        vec![(DEV_QUEUE, anyhow!("access denied"))],
    );
    assert_eq!(
        problems,
        [format!(
            "interruption queue {DEV_QUEUE} is unreadable, holding dev-spot: access denied"
        )]
    );
    assert_eq!(view.instances.len(), 1);
    assert_eq!(
        view.fleets
            .iter()
            .map(|(fleet, _)| fleet.name.as_str())
            .collect::<Vec<_>>(),
        ["dev-on-demand"]
    );

    let problems = hold(&config, &mut view, vec![(CI_QUEUE, anyhow!("timed out"))]);
    assert_eq!(
        problems,
        [format!(
            "interruption queue {CI_QUEUE} is unreadable, holding ci-linux, dev-on-demand: timed out"
        )]
    );
    assert!(view.instances.is_empty() && view.fleets.is_empty());
}

#[test]
fn nothing_is_held_when_every_queue_is_read() {
    let config = config();
    let mut view = view(&config);
    assert!(hold(&config, &mut view, Vec::new()).is_empty());
    assert_eq!((view.instances.len(), view.fleets.len()), (1, 2));
}
