use super::{ExecResult, Session};
use crate::{controller::Database, egress::JobEgress};
use anyhow::{Result, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::Value;
use std::{io::Read, path::Path, time::Duration};
use tokio::time::timeout;

const LIMIT: usize = 2 * 1024 * 1024;
const STREAMS: [&str; 2] = ["stdout", "stderr"];

/// Where an attempt's live output is persisted.
#[derive(Clone, Copy)]
pub(crate) enum LogTarget<'a> {
    /// The controller database, fenced by the job's terminal status.
    Database(&'a Database, i64, u16),
    /// The submitter's private spool on the pull worker's machine.
    Spool(&'a Path, u16),
}

impl LogTarget<'_> {
    /// Record output that arrives only when the command finishes, such as a
    /// macOS guest's, under the limits of live capture.
    pub(crate) fn record_finished(self, stdout: &str, stderr: &str) -> Result<()> {
        // A macOS guest is offline, so its output holds no egress credential.
        let auth = JobEgress::default();
        Capture {
            target: self,
            auth: &auth,
            trace: String::new(),
            pending: Default::default(),
            written: Default::default(),
            remaining: LIMIT,
            records: 0,
            truncated: false,
        }
        .finish(stdout, stderr)
    }

    fn append(self, rows: &[(&str, String)]) -> Result<()> {
        match self {
            Self::Database(database, job, attempt) => database.append_logs(job, attempt, rows),
            Self::Spool(path, attempt) => crate::controller::agent::append_log(path, attempt, rows),
        }
    }
}

struct Capture<'a> {
    target: LogTarget<'a>,
    auth: &'a JobEgress,
    trace: String,
    pending: [String; 2],
    written: [String; 2],
    remaining: usize,
    records: usize,
    truncated: bool,
}

impl Capture<'_> {
    fn append(&mut self, index: usize, text: &str, rows: &mut Vec<(&'static str, String)>) {
        if self.truncated || text.is_empty() {
            return;
        }
        if text.len() > self.remaining || self.records >= 8192 {
            self.truncated = true;
            rows.push((
                "notice",
                "Live log limit reached. Use the finished job result for full output.\n".into(),
            ));
            return;
        }
        self.remaining -= text.len();
        self.records += 1;
        rows.push((STREAMS[index], text.to_owned()));
    }

    fn ingest(&mut self, data: &[u8]) -> Result<()> {
        let budget = (self.remaining, self.records, self.truncated);
        let result = self.ingest_batch(data);
        if result.is_err() {
            // Reception stops on error. Reconcile with the last committed prefix.
            (self.remaining, self.records, self.truncated) = budget;
        }
        result
    }

    fn ingest_batch(&mut self, data: &[u8]) -> Result<()> {
        let batch: Value = serde_json::from_slice(data)?;
        let mut rows = Vec::new();
        for resource in batch["resourceLogs"].as_array().into_iter().flatten() {
            for scope in resource["scopeLogs"].as_array().into_iter().flatten() {
                // Dagger also echoes query results in its core scope.
                if scope["scope"]["name"] != "dagger.io/engine.buildkit" {
                    continue;
                }
                for record in scope["logRecords"].as_array().into_iter().flatten() {
                    if record["traceId"].as_str() != Some(self.trace.as_str()) {
                        continue;
                    }
                    let stream = record["attributes"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .find(|a| a["key"] == "stdio.stream")
                        .and_then(|a| a["value"]["intValue"].as_str());
                    let index = match stream {
                        Some("1") => 0,
                        Some("2") => 1,
                        _ => continue,
                    };
                    let Some(text) = record["body"]["stringValue"].as_str() else {
                        continue;
                    };
                    // Egress credentials may straddle two records. Never publish a partial line
                    // when proxy credentials are present, even on cancellation.
                    if self.auth.needs_proxy() {
                        let pending = &mut self.pending[index];
                        ensure!(pending.len() + text.len() <= LIMIT, "oversized log line");
                        pending.push_str(text);
                        if let Some(end) = pending.rfind('\n') {
                            let line = self.auth.redact(pending.drain(..=end).collect());
                            self.append(index, &line, &mut rows);
                        }
                    } else {
                        self.append(index, text, &mut rows);
                    }
                }
            }
        }
        self.target.append(&rows)?;
        for (stream, text) in rows {
            if let Some(index) = STREAMS.iter().position(|s| *s == stream) {
                self.written[index].push_str(&text);
            }
        }
        Ok(())
    }

    async fn receive(&mut self, mut response: reqwest::Response) -> Result<()> {
        let mut buffer = Vec::new();
        while let Some(bytes) = response.chunk().await? {
            for part in bytes.split_inclusive(|b| *b == b'\n') {
                ensure!(buffer.len() + part.len() <= LIMIT, "oversized log event");
                buffer.extend_from_slice(part);
                if part.ends_with(b"\n") {
                    if let Some(data) = buffer.strip_prefix(b"data: ") {
                        self.ingest(data)?;
                        if self.truncated {
                            return Ok(());
                        }
                    }
                    buffer.clear();
                }
            }
        }
        Ok(())
    }

    fn finish(&mut self, stdout: &str, stderr: &str) -> Result<()> {
        let mut rows = Vec::new();
        for (index, full) in [stdout, stderr].into_iter().enumerate() {
            if self.truncated {
                break;
            }
            let safe = self.auth.redact(full.to_owned());
            if let Some(tail) = safe.strip_prefix(&self.written[index]) {
                self.append(index, tail, &mut rows);
            } else if !self.truncated {
                rows.push((
                    "notice",
                    format!(
                        "{} stream incomplete. Check the job result.\n",
                        STREAMS[index]
                    ),
                ));
            }
        }
        self.target.append(&rows)
    }
}

impl Session {
    fn normalize_execution(&self, result: Result<ExecResult>, key: &str) -> Result<ExecResult> {
        result.or_else(|error| {
            error
                .downcast_ref::<super::QueryError>()
                .and_then(|error| error.command_failure(key))
                .ok_or_else(|| anyhow::anyhow!(self.authorization.redact(format!("{error:#}"))))
        })
    }

    pub(super) async fn execute_logged(
        &self,
        query: &str,
        key: &str,
        target: Option<LogTarget<'_>>,
    ) -> Result<ExecResult> {
        let Some(target) = target else {
            return self
                .normalize_execution(self.client.query(query, key, &Value::Null).await, key);
        };
        let mut bytes = [0_u8; 24];
        std::fs::File::open("/dev/urandom")?.read_exact(&mut bytes)?;
        let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
        let trace = format!("00-{}-{}-01", &hex[..32], &hex[32..]);
        let mut capture = Capture {
            target,
            auth: &self.authorization,
            trace: STANDARD.encode(&bytes[..16]),
            written: Default::default(),
            pending: Default::default(),
            remaining: LIMIT,
            records: 0,
            truncated: false,
        };
        // Subscribe before executing. A telemetry outage must never cause command replay.
        let stream = timeout(
            Duration::from_secs(2),
            self.client
                .http
                .get(self.client.endpoint.replace("/query", "/v1/logs"))
                .header(
                    reqwest::header::AUTHORIZATION,
                    self.client.authorization.clone(),
                )
                .header("traceparent", &trace)
                .header("accept", "text/event-stream")
                .send(),
        )
        .await;
        let execution = self
            .client
            .query_with_trace(query, key, &Value::Null, Some(&trace));
        let result = match stream {
            Ok(Ok(response)) if response.status().is_success() => {
                let receive = capture.receive(response);
                tokio::pin!(execution, receive);
                tokio::select! {
                    value=&mut execution=>value,
                    _=&mut receive=>execution.await,
                }
            }
            _ => execution.await,
        };
        let result = self.normalize_execution(result, key);
        if let Ok(output) = &result
            && capture.finish(&output.stdout, &output.stderr).is_err()
        {
            eprintln!("buildpool: could not persist live job logs");
        }
        result
    }
}
