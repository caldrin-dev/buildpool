//! Builds a pool: from worker settings alone, from a config file, or for a
//! controller.
use super::{Pool, close, inventory, line, readiness, start, tart};
use crate::egress::{self, Egress};
use crate::slots::Slots;
use crate::source_files::SourceFiles;
use crate::storage::Storage;
use crate::{Config, Worker, controller};
use anyhow::{Context, Result, ensure};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::sync::OnceCell;

impl Pool {
    pub fn new(config: Config, state: &Path, dagger: PathBuf) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            config,
            readiness: None,
            egress: None,
            leased_egress: None,
            slots: Slots::open(state)?,
            line: line::Line::default(),
            source_files: None,
            storage: None,
            dagger,
            aws: Arc::new(OnceCell::new()),
            refreshes: inventory::Refreshes::default(),
            tart: tart::Host::default(),
            start: start::Start::default(),
            occupancy: super::occupancy::Occupancy::default(),
            closing: close::Closing::default(),
        })
    }

    /// Dial `address` wherever a lease names an engine.
    #[cfg(test)]
    pub(crate) fn dial_leased_engines(&mut self, address: String) {
        self.start.dial = Some(address);
    }

    /// Give up on a leased engine that does not answer one probe this long.
    #[cfg(test)]
    pub(crate) fn probe_leased_engines_once(&mut self, probe: std::time::Duration) {
        self.start.probe_once(probe);
    }

    /// Give the session of a stopped job `stop` to close, and that of a
    /// finished one `finished`.
    #[cfg(test)]
    pub(crate) fn limit_closing(
        &mut self,
        stop: std::time::Duration,
        finished: std::time::Duration,
    ) {
        self.closing = close::Closing { stop, finished };
    }

    /// Point Tart work at a test home and binary instead of the host's.
    #[cfg(test)]
    pub(crate) fn with_tart(mut self, home: PathBuf, binary: PathBuf) -> Self {
        self.tart = tart::Host::new(home, binary);
        self
    }

    /// Load worker settings and the optional egress signer from a config file.
    pub fn from_config_file(path: &Path, state: &Path, dagger: PathBuf) -> Result<Self> {
        let contents =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let config = Config::parse_file(&contents)
            .with_context(|| format!("validating {}", path.display()))?;
        let mut pool = Self::new(config.pool, state, dagger)?;
        pool.egress = config.egress.map(Egress::load).transpose()?;
        pool.leased_egress = config
            .leased_egress
            .as_ref()
            .map(egress::Pinned::load)
            .transpose()?;
        Ok(pool)
    }

    pub(crate) fn managed(
        contents: &str,
        database: controller::Database,
        dagger: PathBuf,
        workspace_root: &Path,
    ) -> Result<Self> {
        let config = Config::parse_file(contents)?;
        ensure!(
            !config.pool.workers.iter().any(Worker::leases_aws),
            "tailscale:// workers belong in a pull agent config, not a controller config"
        );
        let egress = config.egress.map(Egress::load).transpose()?;
        let storage = config.storage.map(Storage::new).transpose()?;
        ensure!(
            storage.is_none() || egress.is_some(),
            "controller storage requires an egress signing key"
        );
        if let Some(signer) = &egress {
            signer.ensure_key_outside(workspace_root)?;
        }
        let source_files = if config.source_file_cache {
            match SourceFiles::new(workspace_root) {
                Ok(cache) => Some(cache),
                Err(error) => {
                    crate::log_line!("buildpool: source file cache unavailable: {error:#}");
                    None
                }
            }
        } else {
            None
        };
        Ok(Self {
            readiness: readiness::Readiness::load(&config.pool, workspace_root)?,
            config: config.pool,
            egress,
            leased_egress: None,
            slots: Slots::Sqlite(database),
            line: line::Line::default(),
            source_files,
            storage,
            dagger,
            aws: Arc::new(OnceCell::new()),
            refreshes: inventory::Refreshes::default(),
            tart: tart::Host::default(),
            start: start::Start::default(),
            occupancy: super::occupancy::Occupancy::default(),
            closing: close::Closing::default(),
        })
    }
}
