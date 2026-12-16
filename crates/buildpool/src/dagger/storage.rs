use super::{ImportedSource, Session};
use crate::{
    Timing, Worker,
    controller::{StorageFormat, StorageOutput},
    storage::TransferAccess,
};
use anyhow::{Context, Result};
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::path::Path;

// Docker Official Image with Python, Git and curl, pinned to a multi-arch manifest.
const HELPER: &str = "docker.io/library/python:3.13-bookworm@sha256:24350ce1cdf71fde4eb3d42047cb2e822b461d9ec32308138e0fec7d450c4135";
const SCRIPT: &str = include_str!("storage_transfer.py");

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TransferResult {
    id: String,
    exit_code: u8,
    stdout: String,
}

impl TransferResult {
    fn check(&self, operation: &str) -> Result<()> {
        if self.exit_code == 0 {
            return Ok(());
        }
        if let Ok(status) = serde_json::from_str::<TransferFailure>(&self.stdout) {
            anyhow::bail!(
                "worker could not {operation} (stage {}, HTTP {}, curl {})",
                self.exit_code,
                status.http_status,
                status.curl_status
            );
        }
        anyhow::bail!("worker could not {operation} (stage {})", self.exit_code)
    }
}

#[derive(Deserialize)]
struct TransferFailure {
    curl_status: u8,
    http_status: u16,
}

#[derive(Deserialize)]
struct Download {
    bytes: u64,
    hits: Option<u64>,
    misses: Option<u64>,
    reused_bytes: Option<u64>,
}

impl Session {
    async fn transfer_secret(&self, name: &str, value: &str) -> Result<String> {
        self.query_variables(
            "query($name: String!, $value: String!) { setSecret(name: $name, plaintext: $value) { id } }",
            "/setSecret/id",
            &json!({"name": name, "value": value}),
        )
        .await
        .map_err(|_| anyhow::anyhow!("could not register the worker storage secret"))
    }

    async fn transfer_container(
        &self,
        worker: &Worker,
        access: &TransferAccess<'_>,
        url: &str,
        name: &str,
    ) -> Result<String> {
        let proxy = self
            .transfer_secret("storage-proxy", access.proxy.url())
            .await?;
        let url = self.transfer_secret(name, url).await?;
        self.query_variables(
            r#"query($platform: Platform!, $image: String!, $proxy: ID!, $url: ID!, $script: String!) {
                container(platform: $platform) { from(address: $image) {
                    withNewFile(path: "/transfer.py", contents: $script) {
                        withSecretVariable(name: "https_proxy", secret: $proxy) {
                            withSecretVariable(name: "BUILDPOOL_STORAGE_URL", secret: $url) { id }
                        }
                    }
                } }
            }"#,
            "/container/from/withNewFile/withSecretVariable/withSecretVariable/id",
            &json!({"platform": worker.platform, "image": HELPER, "proxy": proxy, "url": url, "script": SCRIPT}),
        )
        .await
        .map_err(|_| anyhow::anyhow!("could not prepare the worker storage container"))
    }

    pub(super) async fn download_source(
        &self,
        worker: &Worker,
        access: &TransferAccess<'_>,
        excludes: &[String],
        fields: &str,
        timing: &mut Timing,
    ) -> Result<ImportedSource> {
        let url = access.input_url().await?;
        let mut container = self
            .transfer_container(worker, access, &url, "storage-input")
            .await?;
        if access.source.format == StorageFormat::GitObjects {
            container = self.with_blob_cache(&container, access).await?;
        }
        // Observe each transfer. The warm-cache savings come from the Git object
        // cache, independent of whether Dagger memoized an earlier container.
        let nonce = tempfile::Builder::new()
            .prefix("buildpool-storage-")
            .tempdir()?;
        let nonce = nonce
            .path()
            .file_name()
            .and_then(|path| path.to_str())
            .context("invalid transfer nonce")?;
        let result = self
            .transfer_exec(&container, &["fetch", &access.source.revision, nonce])
            .await?;
        result.check("download and verify the source pack")?;
        let stats: Download = serde_json::from_str(&result.stdout)
            .context("reading worker source transfer metrics")?;
        timing.source_downloaded_bytes = Some(stats.bytes);
        timing.source_blob_hits = stats.hits;
        timing.source_blob_misses = stats.misses;
        timing.source_blob_reused_bytes = stats.reused_bytes;
        let id: String = self
            .query_variables(
                "query($result: ContainerID!) { loadContainerFromID(id: $result) { directory(path: \"/transfer/workspace\") { id } } }",
                "/loadContainerFromID/directory/id",
                &json!({"result": result.id}),
            )
            .await
            .map_err(|_| anyhow::anyhow!("could not open the verified worker source tree"))?;
        self.query_variables(
            &format!(
                "query($tree: ID!, $exclude: [String!]!) {{ directory {{ withDirectory(path: \".\", source: $tree, exclude: $exclude) {{ {fields} }} }} }}"
            ),
            "/directory/withDirectory",
            &json!({"tree": id, "exclude": excludes}),
        )
        .await
        .map_err(|_| anyhow::anyhow!("could not filter the verified worker source tree"))
    }

    async fn with_blob_cache(
        &self,
        container: &str,
        access: &TransferAccess<'_>,
    ) -> Result<String> {
        let (namespace, credentials) = access.blob_access().await?;
        let cache = format!(
            "buildpool-storage-{}",
            crate::digest_hex(&Sha256::digest(namespace))
        );
        let volume: String = self
            .query_variables(
                "query($key: String!) { cacheVolume(key: $key) { id } }",
                "/cacheVolume/id",
                &json!({"key": cache}),
            )
            .await?;
        let secret = self
            .transfer_secret("storage-blobs", &credentials.to_string())
            .await?;
        self.query_variables(
            r#"query($container: ContainerID!, $volume: ID!, $secret: ID!) {
                loadContainerFromID(id: $container) {
                    withMountedCache(path: "/blobs", cache: $volume, sharing: LOCKED) {
                        withSecretVariable(name: "BUILDPOOL_BLOBS", secret: $secret) { id }
                    }
                }
            }"#,
            "/loadContainerFromID/withMountedCache/withSecretVariable/id",
            &json!({"container": container, "volume": volume, "secret": secret}),
        )
        .await
        .map_err(|_| anyhow::anyhow!("could not mount the worker Git object cache"))
    }

    pub(super) async fn upload_output(
        &self,
        worker: &Worker,
        access: &TransferAccess<'_>,
        result: &str,
        output: &StorageOutput,
    ) -> Result<()> {
        let source = Path::new("/workspace").join(&output.path);
        self.require_output(result, &source).await?;
        let file: String = self
            .query_variables(
                "query($result: ContainerID!, $path: String!) { loadContainerFromID(id: $result) { file(path: $path) { id } } }",
                "/loadContainerFromID/file/id",
                &json!({"result": result, "path": source}),
            )
            .await
            .context("opening the job output on the worker")?;
        let url = access.output_url(output).await?;
        let container = self
            .transfer_container(worker, access, &url, "storage-output")
            .await?;
        let container: String = self
            .query_variables(
                "query($container: ContainerID!, $file: ID!) { loadContainerFromID(id: $container) { withMountedFile(path: \"/artifact\", source: $file) { id } } }",
                "/loadContainerFromID/withMountedFile/id",
                &json!({"container": container, "file": file}),
            )
            .await
            .map_err(|_| anyhow::anyhow!("could not stage the worker output"))?;
        // Uploads are observable side effects. Use a unique exec argument even
        // when an identical command or artifact was previously cached by Dagger.
        let nonce = tempfile::Builder::new()
            .prefix("buildpool-storage-")
            .tempdir()?;
        let nonce = nonce
            .path()
            .file_name()
            .and_then(|path| path.to_str())
            .context("invalid transfer nonce")?;
        let result = self.transfer_exec(&container, &["publish", nonce]).await?;
        result.check("publish the output")
    }

    async fn transfer_exec(&self, container: &str, args: &[&str]) -> Result<TransferResult> {
        let mut command = vec!["python3", "-I", "/transfer.py"];
        command.extend_from_slice(args);
        self.query_variables(
                "query($container: ContainerID!, $args: [String!]!) { loadContainerFromID(id: $container) { withExec(args: $args, expect: ANY) { id exitCode stdout } } }",
                "/loadContainerFromID/withExec",
                &json!({"container": container, "args": command}),
            )
            .await
            .map_err(|_| anyhow::anyhow!("worker storage operation did not finish"))
    }
}
