use crate::{
    Network,
    aws::sdk,
    config::StorageSettings,
    controller::{StorageFormat, StorageOutput, StorageSource},
    egress::{Egress, ProxyAccess},
};
use anyhow::{Context, Result, ensure};
use aws_config::SdkConfig;
use aws_credential_types::{Credentials, provider::ProvideCredentials};
use aws_sigv4::{
    http_request::{
        PercentEncodingMode, SignableBody, SignableRequest, SignatureLocation, SigningSettings,
        UriPathNormalizationMode, sign,
    },
    sign::v4,
};
use serde_json::{Value, json};
use std::time::{Duration, SystemTime};
use tokio::sync::OnceCell;

pub(crate) const MAX_TIMEOUT: Duration = Duration::from_secs(3_600);
const URL_LIFETIME: Duration = Duration::from_secs(5 * 60);
const OUTPUT_HEADERS: [(&str, &str); 2] = [
    ("if-none-match", "*"),
    ("x-amz-server-side-encryption", "AES256"),
];

pub(crate) struct Storage {
    settings: StorageSettings,
    host: String,
    sdk: OnceCell<SdkConfig>,
}

pub(crate) struct Transfer<'a> {
    pub(crate) storage: &'a Storage,
    pub(crate) source: &'a StorageSource,
    pub(crate) output: Option<&'a StorageOutput>,
    pub(crate) attempt_scoped_output: bool,
}

pub(crate) struct TransferAccess<'a> {
    pub(crate) source: &'a StorageSource,
    pub(crate) output: Option<StorageOutput>,
    pub(crate) attempt_scoped_output: bool,
    pub(crate) proxy: ProxyAccess,
    storage: &'a Storage,
}

fn label(value: &str) -> bool {
    !value.is_empty()
        && !value.starts_with('-')
        && !value.ends_with('-')
        && value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}

fn object_key(value: &str) -> bool {
    value.len() <= 1024
        && value.split('/').all(|part| {
            !matches!(part, "" | "." | "..")
                && part.bytes().all(|byte| {
                    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~')
                })
        })
}

fn within(key: &str, prefix: &str) -> bool {
    key.strip_prefix(prefix)
        .is_some_and(|suffix| suffix.starts_with('/'))
}

fn disjoint(left: &str, right: &str) -> bool {
    left != right && !within(left, right) && !within(right, left)
}

impl Storage {
    pub(crate) fn new(settings: StorageSettings) -> Result<Self> {
        ensure!(
            (3..=63).contains(&settings.bucket.len()) && label(&settings.bucket),
            "storage bucket must be a lowercase S3 bucket name without dots"
        );
        ensure!(
            (5..=32).contains(&settings.region.len())
                && label(&settings.region)
                && !["cn-", "us-gov-", "us-iso", "eu-iso", "eusc-"]
                    .iter()
                    .any(|partition| settings.region.starts_with(partition)),
            "storage requires a region in the commercial AWS partition"
        );
        ensure!(
            object_key(&settings.input_prefix)
                && object_key(&settings.output_prefix)
                && disjoint(&settings.input_prefix, &settings.output_prefix),
            "storage must have distinct, disjoint input and output key prefixes"
        );
        if let Some(cache) = &settings.object_cache {
            ensure!(
                object_key(&cache.prefix)
                    && disjoint(&cache.prefix, &settings.input_prefix)
                    && disjoint(&cache.prefix, &settings.output_prefix),
                "storage blob prefix must be disjoint from input and output"
            );
            ensure!(
                cache.read_role.starts_with("arn:aws:iam::") && cache.read_role.contains(":role/"),
                "storage blob reader must be an IAM role ARN"
            );
        }
        let host = format!("{}.s3.{}.amazonaws.com", settings.bucket, settings.region);
        Ok(Self {
            settings,
            host,
            sdk: OnceCell::new(),
        })
    }

    pub(crate) fn validate(
        &self,
        source: &StorageSource,
        output: Option<&StorageOutput>,
    ) -> Result<()> {
        ensure!(
            object_key(&source.key) && within(&source.key, &self.settings.input_prefix),
            "source object key must be under the configured storage input prefix"
        );
        ensure!(
            source.revision.len() == 40
                && source
                    .revision
                    .bytes()
                    .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f')),
            "source revision must be a full lowercase Git SHA-1"
        );
        if let Some(output) = output {
            ensure!(
                object_key(&output.key) && within(&output.key, &self.settings.output_prefix),
                "output object key must be under the configured storage output prefix"
            );
        }
        match source.format {
            StorageFormat::Pack => ensure!(
                source.generation.is_none(),
                "pack sources do not use a blob generation"
            ),
            StorageFormat::GitObjects => {
                ensure!(
                    self.settings.object_cache.is_some(),
                    "git-objects requires a configured storage object cache"
                );
                ensure!(
                    source
                        .generation
                        .as_deref()
                        .is_some_and(|value| value.len() <= 32 && label(value)),
                    "git-objects requires a lowercase blob generation name"
                );
            }
        }
        Ok(())
    }

    async fn sdk(&self) -> &SdkConfig {
        self.sdk
            .get_or_init(|| {
                sdk::load(
                    &self.settings.region,
                    self.settings.profile.as_deref(),
                    None,
                )
            })
            .await
    }

    async fn credentials(&self) -> Result<Credentials> {
        self.sdk()
            .await
            .credentials_provider()
            .context("storage credentials provider is unavailable")?
            .provide_credentials()
            .await
            .context("loading storage credentials")
    }

    async fn signed_url(
        &self,
        method: &str,
        key: &str,
        headers: &[(&str, &str)],
    ) -> Result<String> {
        let credentials = self.credentials().await?;
        let ttl = credentials
            .expiry()
            .map_or(Ok(URL_LIFETIME), |expiry| {
                expiry
                    .duration_since(SystemTime::now())
                    .map(|remaining| remaining.min(URL_LIFETIME))
            })
            .context("storage credentials have expired")?;
        ensure!(ttl.as_secs() > 0, "storage credentials have expired");
        self.presign(&credentials, method, key, headers, ttl)
            .context("signing a worker storage request")
    }

    fn presign(
        &self,
        credentials: &Credentials,
        method: &str,
        key: &str,
        headers: &[(&str, &str)],
        seconds: Duration,
    ) -> Result<String> {
        let identity = credentials.clone().into();
        let mut settings = SigningSettings::default();
        settings.signature_location = SignatureLocation::QueryParams;
        settings.expires_in = Some(seconds);
        settings.percent_encoding_mode = PercentEncodingMode::Single;
        settings.uri_path_normalization_mode = UriPathNormalizationMode::Disabled;
        let params = v4::SigningParams::builder()
            .identity(&identity)
            .region(&self.settings.region)
            .name("s3")
            .time(SystemTime::now())
            .settings(settings)
            .build()?
            .into();
        let url = format!("https://{}/{key}", self.host);
        let request = SignableRequest::new(
            method,
            &url,
            headers.iter().copied(),
            SignableBody::UnsignedPayload,
        )?;
        let (instructions, _) = sign(request, &params)?.into_parts();
        let mut request = http::Request::builder().method(method).uri(url).body(())?;
        instructions.apply_to_request_http1x(&mut request);
        Ok(request.uri().to_string())
    }
}

impl<'a> Transfer<'a> {
    pub(crate) fn output_key(&self, job: &str, attempt: u16) -> Option<String> {
        self.output.map(|output| {
            if self.attempt_scoped_output {
                format!("{}.job-{job}.attempt-{attempt}", output.key)
            } else {
                output.key.clone()
            }
        })
    }

    pub(crate) fn authorize(
        &self,
        egress: &Egress,
        job: &str,
        attempt: u16,
        timeout: Duration,
    ) -> Result<TransferAccess<'a>> {
        let proxy = egress.issue_transfer(
            &Network::Allow {
                hosts: vec![self.storage.host.clone()],
            },
            job,
            attempt,
            timeout,
        )?;
        Ok(TransferAccess {
            source: self.source,
            output: self
                .output
                .zip(self.output_key(job, attempt))
                .map(|(output, key)| StorageOutput {
                    path: output.path.clone(),
                    key,
                }),
            attempt_scoped_output: self.attempt_scoped_output,
            proxy,
            storage: self.storage,
        })
    }
}

impl TransferAccess<'_> {
    pub(crate) fn cache_identity(&self) -> String {
        format!("{}/{}", self.storage.settings.bucket, self.source.key)
    }

    pub(crate) async fn input_url(&self) -> Result<String> {
        self.storage.signed_url("GET", &self.source.key, &[]).await
    }

    pub(crate) async fn output_url(&self, output: &StorageOutput) -> Result<String> {
        self.storage
            .signed_url("PUT", &output.key, &OUTPUT_HEADERS)
            .await
    }

    pub(crate) async fn blob_access(&self) -> Result<(String, Value)> {
        let storage = self.storage;
        let cache = storage
            .settings
            .object_cache
            .as_ref()
            .context("storage object cache is unavailable")?;
        let generation = self
            .source
            .generation
            .as_deref()
            .context("storage blob generation is missing")?;
        let prefix = format!("{}/{generation}", cache.prefix);
        let policy = json!({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Action": "s3:GetObject",
                "Resource": format!("arn:aws:s3:::{}/{prefix}/*", storage.settings.bucket)
            }]
        })
        .to_string();
        let response = aws_sdk_sts::Client::new(storage.sdk().await)
            .assume_role()
            .role_arn(&cache.read_role)
            .role_session_name("buildpool-source")
            .policy(policy)
            .duration_seconds(900)
            .send()
            .await
            .context("assuming the storage blob reader role")?;
        let credentials = response
            .credentials()
            .context("no credentials for the storage blob reader")?;
        Ok((
            format!("{}/{prefix}", storage.host),
            json!({
                "base": format!("https://{}/{prefix}", storage.host),
                "region": storage.settings.region,
                "access": credentials.access_key_id(),
                "secret": credentials.secret_access_key(),
                "token": credentials.session_token(),
            }),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[should_panic(expected = "this test reached AWS in us-east-2")]
    async fn a_unit_test_cannot_load_real_storage_credentials() {
        let storage = Storage::new(StorageSettings {
            bucket: "example-buildpool-ci".into(),
            region: "us-east-2".into(),
            profile: None,
            input_prefix: "inputs/ci".into(),
            output_prefix: "results/ci".into(),
            object_cache: None,
        })
        .unwrap();
        let _ = storage.credentials().await;
    }
}
