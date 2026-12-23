//! What a configuration file holds beyond the pool: settings that only the
//! engine reads. A build without it still parses and validates them.
use super::Config;
use serde::Deserialize;
use std::path::PathBuf;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EgressSettings {
    pub(crate) signing_key: PathBuf,
    #[serde(default = "egress_proxy")]
    pub(crate) proxy: String,
}

/// A pull agent's trust for leased AWS slots: the controller's egress public
/// key (standard base64 Ed25519) and the workers' proxy. Public values only.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LeasedEgressSettings {
    pub(crate) public_key: String,
    #[serde(default = "egress_proxy")]
    pub(crate) proxy: String,
}

pub(crate) struct FileSettings {
    pub(crate) pool: Config,
    pub(crate) egress: Option<EgressSettings>,
    pub(crate) leased_egress: Option<LeasedEgressSettings>,
    pub(crate) source_file_cache: bool,
    pub(crate) storage: Option<StorageSettings>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StorageSettings {
    pub(crate) bucket: String,
    pub(crate) region: String,
    pub(crate) profile: Option<String>,
    pub(crate) input_prefix: String,
    pub(crate) output_prefix: String,
    pub(crate) object_cache: Option<ObjectCacheSettings>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ObjectCacheSettings {
    pub(crate) prefix: String,
    pub(crate) read_role: String,
}

fn egress_proxy() -> String {
    "http://10.87.0.1:3128".to_owned()
}
