//! The one place that loads AWS settings and credentials from the machine.
//! `clippy.toml` rejects the loaders of `aws_config` anywhere else.
use aws_config::{BehaviorVersion, Region, SdkConfig, timeout::TimeoutConfig};

/// The SDK configuration for `region`, with the credentials of `profile` or
/// of the environment. Every client in this crate is built from it.
///
/// # Panics
///
/// In this crate's unit tests, always: a test that gets here would act on the
/// AWS account of whoever runs it.
#[expect(
    clippy::disallowed_methods,
    reason = "the only loader, closed to unit tests"
)]
pub(crate) async fn load(
    region: &str,
    profile: Option<&str>,
    timeouts: Option<TimeoutConfig>,
) -> SdkConfig {
    if cfg!(test) {
        panic!(
            "this test reached AWS in {region}. Unit tests never load AWS credentials: give the \
             pool an inventory that stays current (`Inventory::fixture` with `ALWAYS_CURRENT`), \
             or test the code that takes the AWS answer as an argument"
        );
    }
    let mut loader =
        aws_config::defaults(BehaviorVersion::latest()).region(Region::new(region.to_owned()));
    if let Some(timeouts) = timeouts {
        loader = loader.timeout_config(timeouts);
    }
    if let Some(profile) = profile {
        loader = loader.profile_name(profile);
    }
    loader.load().await
}
