use super::*;
use serde_json::{Value, json};

fn observation(id: &str, provider: Provider, observed_ms: i64) -> Observation {
    Observation {
        worker: ProviderWorker {
            worker: id.into(),
            physical_id: Some(id.into()),
            provider,
            platform: "linux/amd64".into(),
            instance_type: None,
            region: None,
            availability_zone: None,
            market: None,
            lifecycle: "running".into(),
            provider_ready: Some(true),
            observed_ms,
            slots: 1,
            vcpu_per_slot: None,
            memory_mib_per_slot: None,
            rate: Some(Rate {
                micro_usd: 3_600_000,
                observed_ms,
            }),
        },
        cpu: None,
        memory: None,
    }
}

fn aws_poll(
    observed_ms: Option<i64>,
    complete: bool,
    observations: Vec<Observation>,
    unconfirmed: &[&str],
) -> AwsPoll {
    AwsPoll {
        inventory: AwsInventory {
            configured: Some(true),
            observed_ms,
            complete,
        },
        observations,
        unconfirmed: unconfirmed.iter().map(|id| (*id).to_owned()).collect(),
    }
}

#[test]
fn mac_success_does_not_make_an_unobserved_aws_inventory_complete() {
    let observer = ObserverTelemetry::default();
    let at_ms = now();
    observer.publish(
        aws_poll(None, false, Vec::new(), &[]),
        Some(vec![observation("mac", Provider::Mac, at_ms)]),
    );
    let view = serde_json::to_value(observer.view(at_ms - 10_000, at_ms)).unwrap();
    assert!(view["observed_ms"].is_number());
    assert_eq!(
        view["aws_inventory"],
        json!({"configured": true, "observed_ms": null, "complete": false})
    );
}

#[tokio::test]
async fn a_config_without_aws_reports_aws_as_not_configured() {
    const CONFIG: &str = r#"default_platform = "linux/amd64"
[[workers]]
name = "engine"
provider = "mac"
platform = "linux/amd64"
slots = 1
engine = "tcp://127.0.0.1:1""#;
    let dir = tempfile::tempdir().unwrap();
    let database = Database::open(&dir.path().join("controller.sqlite"), CONFIG).unwrap();
    let observer = ObserverTelemetry::default();
    let at_ms = now();
    // AWS was observed before it was removed from the config.
    observer.publish(aws_poll(Some(at_ms), true, Vec::new(), &[]), None);
    observer
        .update(&database, &mut None, &mut Mac::default())
        .await;
    let view = serde_json::to_value(observer.view(at_ms - 10_000, at_ms)).unwrap();
    assert_eq!(
        view["aws_inventory"],
        json!({"configured": false, "observed_ms": null, "complete": false})
    );
}

#[test]
fn partial_inventories_keep_known_spend_without_bridging_failed_observations() {
    let observer = ObserverTelemetry::default();
    let at_ms = now();
    let both = |time| {
        vec![
            observation("ec2-one", Provider::Aws, time),
            observation("ec2-two", Provider::Aws, time),
        ]
    };
    for previous in [at_ms - 90_000, at_ms - 60_000] {
        observer.publish(aws_poll(Some(previous), true, both(previous), &[]), None);
    }
    let partial = at_ms - 30_000;
    observer.publish(
        aws_poll(
            Some(partial),
            false,
            vec![observation("ec2-one", Provider::Aws, partial)],
            &["ec2-two"],
        ),
        None,
    );
    let view = serde_json::to_value(observer.view(at_ms - 90_000, at_ms)).unwrap();
    assert_eq!(
        view["aws_inventory"],
        json!({"configured": true, "observed_ms": partial, "complete": false})
    );
    let workers = view["workers"].as_array().unwrap();
    assert_eq!(workers[0]["lifecycle"], "running");
    assert_eq!(workers[0]["cost"]["accrued_micro_usd"], 60_000);
    assert_eq!(workers[1]["lifecycle"], "unknown");
    assert_eq!(workers[1]["cost"]["hourly_micro_usd"], Value::Null);
    assert_eq!(workers[1]["cost"]["accrued_micro_usd"], 30_000);

    observer.publish(aws_poll(Some(at_ms), true, both(at_ms), &[]), None);
    let view = serde_json::to_value(observer.view(at_ms - 90_000, at_ms)).unwrap();
    assert_eq!(view["aws_inventory"]["complete"], true);
    assert_eq!(view["workers"][0]["cost"]["accrued_micro_usd"], 90_000);
    assert_eq!(view["workers"][1]["cost"]["accrued_micro_usd"], 30_000);
}

#[test]
fn worker_telemetry_reports_configured_limits_without_dividing_the_host() {
    let observer = ObserverTelemetry::default();
    let at = now();
    let mut limited = observation("limited", Provider::Aws, at);
    limited.worker.vcpu_per_slot = Some(6);
    limited.worker.memory_mib_per_slot = Some(12288);
    let shared = observation("shared", Provider::Aws, at);
    observer.publish(aws_poll(Some(at), true, vec![limited, shared], &[]), None);
    let data = serde_json::to_value(observer.view(at - 1000, at)).unwrap();
    let rows = &data["workers"];
    assert_eq!(rows[0]["vcpu_per_slot"], 6);
    assert_eq!(rows[0]["memory_mib_per_slot"], 12288);
    assert_eq!(rows[1].get("vcpu_per_slot"), Some(&Value::Null));
    assert_eq!(rows[1].get("memory_mib_per_slot"), Some(&Value::Null));
}
