use crate::config::{AwsConfig, instance_id};
use anyhow::{Context, Result, bail, ensure};
use aws_config::timeout::TimeoutConfig;
use aws_sdk_autoscaling::{
    config::{Builder as AutoScalingConfig, retry::RetryConfig},
    types::MixedInstancesPolicy,
};
use serde::Deserialize;
use serde_json::json;
use std::{
    net::{Ipv4Addr, TcpListener},
    num::NonZeroU16,
    process::Stdio,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::{Child, Command},
    time::timeout,
};

pub(crate) mod sdk;

/// A process of the AWS CLI that `config` names. The CLI finds the machine's
/// credentials by itself, so every process of it is built here.
///
/// # Panics
///
/// In this crate's unit tests, when the command could be the real CLI: it is
/// named `aws`, or it is looked up on the `PATH`. A test's stand-in is an
/// absolute path with another name.
pub(crate) fn cli(config: &AwsConfig) -> Command {
    if cfg!(test) {
        let path = &config.command;
        assert!(
            path.is_absolute() && path.file_stem().is_none_or(|name| name != "aws"),
            "this test would run the AWS CLI ({}), which acts on the AWS account of whoever \
             runs it: set `command` to the absolute path of a stand-in",
            path.display()
        );
    }
    Command::new(&config.command)
}

#[cfg(test)]
mod cli_tests {
    use super::{AwsConfig, Tunnel, cli};
    use std::num::NonZeroU16;

    fn config(command: &str) -> AwsConfig {
        toml::from_str(&format!("region = 'us-east-2'\ncommand = '{command}'")).unwrap()
    }

    #[test]
    fn unit_tests_can_run_only_a_stand_in_for_the_aws_cli() {
        for (command, allowed) in [
            ("aws", false),
            ("aws-vault", false),
            ("./stand-in", false),
            ("/opt/homebrew/bin/aws", false),
            ("/no-such-directory/stand-in", true),
        ] {
            let config = config(command);
            let built = std::panic::catch_unwind(|| cli(&config));
            assert_eq!(built.is_ok(), allowed, "{command}");
        }
    }

    // The path does not exist, so nothing runs even if the guard is lost.
    #[tokio::test]
    #[should_panic(expected = "would run the AWS CLI")]
    async fn a_tunnel_refuses_the_aws_cli_in_unit_tests() {
        let config = config("/no-such-directory/aws");
        let _ = Tunnel::open(&config, "i-00000000000000001", NonZeroU16::MIN).await;
    }
}

pub(crate) struct Aws {
    ec2: aws_sdk_ec2::Client,
    scaling: aws_sdk_autoscaling::Client,
    sqs: aws_sdk_sqs::Client,
}

pub(crate) struct Group {
    pub desired: u32,
    pub min: u32,
    pub max: u32,
    pub members: Vec<Member>,
    pub counts_instances: bool,
}

pub(crate) enum RetirementRequestOutcome {
    Accepted,
    Rejected,
}

#[derive(Clone)]
pub(crate) struct Member {
    pub id: String,
    pub in_service: bool,
    pub launch_template: Option<LaunchTemplate>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LaunchTemplate {
    pub id: String,
    pub version: String,
}

fn launch_template(
    template: &aws_sdk_autoscaling::types::LaunchTemplateSpecification,
) -> Option<LaunchTemplate> {
    let id = template.launch_template_id()?;
    let version = template.version()?;
    version.parse::<std::num::NonZeroU64>().ok()?;
    Some(LaunchTemplate {
        id: id.into(),
        version: version.into(),
    })
}

fn instance_capacity_units(capacity_type: Option<&str>) -> bool {
    capacity_type.is_none_or(|unit| unit == "units")
}

fn counts_instances(capacity_type: Option<&str>, mixed: Option<&MixedInstancesPolicy>) -> bool {
    instance_capacity_units(capacity_type)
        && mixed.is_none_or(|policy| {
            policy.launch_template().is_some_and(|template| {
                template.launch_template_specification().is_some()
                    && template.overrides().iter().all(|entry| {
                        entry.instance_requirements().is_none()
                            && entry.weighted_capacity().is_none_or(|weight| weight == "1")
                    })
            })
        })
}

#[cfg(test)]
mod capacity_tests {
    use super::counts_instances;
    use aws_sdk_autoscaling::types::{
        InstanceRequirements, LaunchTemplate, LaunchTemplateOverrides, LaunchTemplateSpecification,
        MixedInstancesPolicy,
    };

    #[test]
    fn replacement_requires_unambiguous_instance_capacity_bp_dwb_3_7() {
        let fixed = LaunchTemplateOverrides::builder()
            .instance_type("m7a.large")
            .build();
        let weighted = LaunchTemplateOverrides::builder()
            .instance_type("m7a.large")
            .weighted_capacity("2")
            .build();
        let attributes = LaunchTemplateOverrides::builder()
            .instance_requirements(InstanceRequirements::builder().build())
            .build();
        for (capacity, entry, allowed) in [
            (None, fixed.clone(), true),
            (Some("units"), fixed.clone(), true),
            (Some("vcpu"), fixed.clone(), false),
            (Some("memory-mib"), fixed, false),
            (Some("units"), weighted, false),
            (Some("units"), attributes, false),
        ] {
            let template = LaunchTemplate::builder()
                .launch_template_specification(
                    LaunchTemplateSpecification::builder()
                        .launch_template_id("lt-12345678")
                        .version("1")
                        .build(),
                )
                .overrides(entry)
                .build();
            let policy = MixedInstancesPolicy::builder()
                .launch_template(template)
                .build();
            assert_eq!(counts_instances(capacity, Some(&policy)), allowed);
        }
        assert!(counts_instances(None, None));
        assert!(!counts_instances(
            Some("units"),
            Some(&MixedInstancesPolicy::builder().build())
        ));
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum InstanceState {
    Stopped,
    Running,
    Stopping,
    Starting,
    Gone,
}

#[derive(Deserialize)]
struct Event {
    source: String,
    #[serde(rename = "detail-type")]
    kind: String,
    detail: EventDetail,
}

#[derive(Deserialize)]
struct EventDetail {
    #[serde(rename = "instance-id")]
    instance: String,
}

impl Aws {
    pub(crate) fn ec2(&self) -> &aws_sdk_ec2::Client {
        &self.ec2
    }

    pub(crate) async fn connect(config: &AwsConfig) -> Self {
        let timeouts = TimeoutConfig::builder()
            .operation_timeout(Duration::from_secs(12))
            .build();
        Self::new(&sdk::load(&config.region, config.profile.as_deref(), Some(timeouts)).await)
    }

    pub(crate) fn new(sdk: &aws_config::SdkConfig) -> Self {
        Self {
            ec2: aws_sdk_ec2::Client::new(sdk),
            scaling: aws_sdk_autoscaling::Client::new(sdk),
            sqs: aws_sdk_sqs::Client::new(sdk),
        }
    }

    pub(crate) async fn state(&self, id: &str) -> Result<InstanceState> {
        let result = self.ec2.describe_instances().instance_ids(id).send().await;
        let description = match result {
            Ok(description) => description,
            Err(error)
                if error.as_service_error().is_some_and(|error| {
                    use aws_sdk_ec2::error::ProvideErrorMetadata;
                    error.code() == Some("InvalidInstanceID.NotFound")
                }) =>
            {
                return Ok(InstanceState::Gone);
            }
            Err(error) => {
                return Err(error).with_context(|| format!("describing EC2 instance {id}"));
            }
        };
        let state = description
            .reservations()
            .iter()
            .flat_map(|reservation| reservation.instances())
            .find(|item| item.instance_id() == Some(id))
            .and_then(|item| item.state())
            .and_then(|state| state.name())
            .context("EC2 did not return an instance state")?;
        match state.as_str() {
            "running" => Ok(InstanceState::Running),
            "stopped" => Ok(InstanceState::Stopped),
            "stopping" => Ok(InstanceState::Stopping),
            "pending" => Ok(InstanceState::Starting),
            "shutting-down" | "terminated" => Ok(InstanceState::Gone),
            other => bail!("unexpected instance state {other}"),
        }
    }

    pub(crate) async fn start(&self, id: &str) -> Result<()> {
        self.ec2
            .start_instances()
            .instance_ids(id)
            .send()
            .await
            .with_context(|| format!("starting EC2 instance {id}"))?;
        Ok(())
    }

    pub(crate) async fn stop(&self, id: &str) -> Result<()> {
        self.ec2
            .stop_instances()
            .instance_ids(id)
            .send()
            .await
            .with_context(|| format!("stopping EC2 instance {id}"))?;
        Ok(())
    }

    pub(crate) async fn group(&self, name: &str) -> Result<Group> {
        let output = self
            .scaling
            .describe_auto_scaling_groups()
            .auto_scaling_group_names(name)
            .send()
            .await
            .with_context(|| format!("describing Auto Scaling group {name}"))?;
        let group = output
            .auto_scaling_groups()
            .iter()
            .find(|group| group.auto_scaling_group_name() == Some(name))
            .with_context(|| format!("Auto Scaling group {name} was not found"))?;
        let capacity_type = group.desired_capacity_type();
        ensure!(
            instance_capacity_units(capacity_type),
            "Auto Scaling group {name} must use instance-count capacity"
        );
        let members = group
            .instances()
            .iter()
            .filter_map(|instance| {
                let id = instance.instance_id()?;
                instance_id(id).then(|| Member {
                    id: id.to_owned(),
                    in_service: instance
                        .lifecycle_state()
                        .is_some_and(|value| value.as_str() == "InService")
                        && instance.health_status() == Some("Healthy"),
                    launch_template: instance.launch_template().and_then(launch_template),
                })
            })
            .collect();
        Ok(Group {
            desired: group
                .desired_capacity()
                .context("missing ASG desired capacity")?
                .try_into()?,
            min: group
                .min_size()
                .context("missing ASG minimum size")?
                .try_into()?,
            max: group
                .max_size()
                .context("missing ASG maximum size")?
                .try_into()?,
            members,
            counts_instances: counts_instances(capacity_type, group.mixed_instances_policy()),
        })
    }

    pub(crate) async fn resize(&self, group: &str, desired: u32) -> Result<()> {
        self.scaling
            .set_desired_capacity()
            .auto_scaling_group_name(group)
            .desired_capacity(desired.try_into()?)
            .send()
            .await
            .with_context(|| format!("requesting {desired} instances for {group}"))?;
        Ok(())
    }

    pub(crate) async fn retire(&self, id: &str) -> Result<()> {
        self.scaling
            .terminate_instance_in_auto_scaling_group()
            .instance_id(id)
            .should_decrement_desired_capacity(true)
            .send()
            .await
            .with_context(|| format!("scaling in EC2 instance {id}"))?;
        Ok(())
    }

    pub(crate) async fn retire_for_replacement(
        &self,
        id: &str,
    ) -> Result<RetirementRequestOutcome> {
        // The controller journals attempts. An SDK retry could hide an
        // ambiguous earlier result behind a later definitive rejection.
        let result = self
            .scaling
            .terminate_instance_in_auto_scaling_group()
            .instance_id(id)
            .should_decrement_desired_capacity(false)
            .customize()
            .config_override(AutoScalingConfig::new().retry_config(RetryConfig::disabled()))
            .send()
            .await;
        match result {
            Ok(_) => Ok(RetirementRequestOutcome::Accepted),
            Err(error)
                if error
                    .as_service_error()
                    .is_some_and(|service| service.is_scaling_activity_in_progress_fault()) =>
            {
                // AWS explicitly documents that the operation can't be
                // performed when a scaling activity is already in progress.
                Ok(RetirementRequestOutcome::Rejected)
            }
            Err(error) => {
                Err(error).with_context(|| format!("retiring EC2 instance {id} for replacement"))
            }
        }
    }

    pub(crate) async fn notices(
        &self,
        queue: &str,
        mut on_notice: impl FnMut(&str) -> Result<()>,
    ) -> Result<()> {
        let result = self
            .sqs
            .receive_message()
            .queue_url(queue)
            .max_number_of_messages(10)
            .wait_time_seconds(0)
            .send()
            .await
            .context("reading Spot interruption events")?;
        for message in result.messages() {
            if let Some(event) = message
                .body()
                .and_then(|body| serde_json::from_str::<Event>(body).ok())
                && event.source == "aws.ec2"
                && matches!(
                    event.kind.as_str(),
                    "EC2 Instance Rebalance Recommendation"
                        | "EC2 Spot Instance Interruption Warning"
                )
                && instance_id(&event.detail.instance)
            {
                on_notice(&event.detail.instance)?;
            }
        }
        // Commit all drains before acknowledging any message in the batch.
        for message in result.messages() {
            if let Some(handle) = message.receipt_handle() {
                self.sqs
                    .delete_message()
                    .queue_url(queue)
                    .receipt_handle(handle)
                    .send()
                    .await
                    .context("acknowledging Spot interruption event")?;
            }
        }
        Ok(())
    }
}

pub(crate) struct Tunnel {
    process: Child,
    pub endpoint: String,
}

impl Tunnel {
    /// A tunnel to nowhere that lasts as long as `process`, which must have a
    /// process group of its own and be killed when it is dropped.
    #[cfg(test)]
    pub(crate) fn stand_in(process: Child) -> Self {
        Self {
            process,
            endpoint: String::new(),
        }
    }

    pub(crate) async fn open(config: &AwsConfig, id: &str, port: NonZeroU16) -> Result<Self> {
        // The Session Manager plugin binds the ephemeral port. If the port is
        // claimed in the short handoff, the session fails and placement retries.
        let port_claim = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let local = port_claim.local_addr()?.port();
        let mut command = cli(config);
        command.args(["--region", &config.region, "--no-cli-pager"]);
        if let Some(profile) = &config.profile {
            command.args(["--profile", profile]);
        }
        command
            .args([
                "ssm",
                "start-session",
                "--target",
                id,
                "--document-name",
                "AWS-StartPortForwardingSession",
                "--parameters",
            ])
            .arg(
                json!({ "portNumber": [port.to_string()], "localPortNumber": [local.to_string()] })
                    .to_string(),
            )
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .process_group(0)
            .kill_on_drop(true);
        drop(port_claim);
        let mut tunnel = Self {
            process: command.spawn().context(
                "starting AWS Session Manager (requires AWS CLI and Session Manager plugin)",
            )?,
            endpoint: format!("tcp://127.0.0.1:{local}"),
        };
        let mut stdout = BufReader::new(
            tunnel
                .process
                .stdout
                .take()
                .context("opening Session Manager stdout")?,
        );
        timeout(Duration::from_secs(15), async {
            let mut line = String::new();
            let ready = format!("Port {local} opened ");
            loop {
                ensure!(
                    stdout.read_line(&mut line).await? > 0,
                    "SSM tunnel exited before opening port {local}"
                );
                if line.contains(&ready) {
                    return Ok::<_, anyhow::Error>(());
                }
                line.clear();
            }
        })
        .await
        .context("waiting for the SSM tunnel")??;
        tunnel.process.stdout = Some(stdout.into_inner());
        Ok(tunnel)
    }
}

impl Drop for Tunnel {
    fn drop(&mut self) {
        if let Some(id) = self.process.id()
            && let Ok(group) = libc::pid_t::try_from(id)
            && matches!(self.process.try_wait(), Ok(None))
        {
            // The child was started in a new process group, which includes the
            // Session Manager plugin. The ID belongs to our running child.
            unsafe {
                libc::killpg(group, libc::SIGTERM);
            }
        }
    }
}
