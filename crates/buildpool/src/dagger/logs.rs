use super::{ExecResult, Session};
use crate::{controller::Database, egress::JobEgress};
use anyhow::{Result, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::Value;
use std::{future::pending, io::Read, path::Path, time::Duration};
use tokio::time::{Instant, sleep, timeout};

const LIMIT: usize = 2 * 1024 * 1024;
/// Live output waits this long for more to share its write. Each write to the
/// controller database is a durable commit on the thread that runs all jobs.
const BATCH_WINDOW: Duration = Duration::from_millis(250);
/// A batch this large is written without waiting.
const BATCH_LIMIT: usize = 256 * 1024;
/// The longest pause after a failed write; see [`retry_pause`].
const RETRY_LIMIT: Duration = Duration::from_secs(30);
const STREAMS: [&str; 2] = ["stdout", "stderr"];

/// The pause after a write that failed after `took`: [`BATCH_WINDOW`], doubled
/// with each further failure. A write to a locked database holds up all jobs
/// for seconds before it fails, so the pause is also at least eight times as
/// long as the failed try.
pub(crate) fn retry_pause(previous: Option<Duration>, took: Duration) -> Duration {
    previous
        .map_or(BATCH_WINDOW, |pause| pause * 2)
        .max(took.saturating_mul(8))
        .min(RETRY_LIMIT)
}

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
    /// macOS guest's, within the size limit of captured logs. A macOS guest
    /// is offline, so its output holds no egress credential to redact.
    pub(crate) fn record_finished(self, stdout: &str, stderr: &str) -> Result<()> {
        self.append(&finished_rows(stdout, stderr, LIMIT))
    }

    /// How many bytes of live output to gather before a write. The spool is
    /// written without a disk flush, so waiting would save nothing.
    fn batch_limit(self) -> usize {
        match self {
            Self::Database(..) => BATCH_LIMIT,
            Self::Spool(..) => 0,
        }
    }

    fn append(self, rows: &[(&str, String)]) -> Result<()> {
        match self {
            Self::Database(database, job, attempt) => database.append_logs(job, attempt, rows),
            Self::Spool(path, attempt) => crate::controller::agent::append_log(path, attempt, rows),
        }
    }
}

/// Keeps the start of each stream within `limit` bytes in all. Stderr keeps
/// up to half of the limit however long stdout is, and either stream may use
/// what the other leaves.
fn finished_rows(stdout: &str, stderr: &str, limit: usize) -> Vec<(&'static str, String)> {
    let out = stdout.floor_char_boundary(limit - stderr.len().min(limit / 2));
    let err = stderr.floor_char_boundary(limit - out);
    let mut rows: Vec<_> = [(STREAMS[0], &stdout[..out]), (STREAMS[1], &stderr[..err])]
        .into_iter()
        .filter(|(_, text)| !text.is_empty())
        .map(|(stream, text)| (stream, text.to_owned()))
        .collect();
    if out < stdout.len() || err < stderr.len() {
        rows.push((
            "notice",
            "Log limit reached. Use the finished job result for full output.\n".into(),
        ));
    }
    rows
}

struct Capture<'a> {
    target: LogTarget<'a>,
    auth: &'a JobEgress,
    trace: String,
    pending: [String; 2],
    /// The output of each stream that is written or in the batch.
    recorded: [String; 2],
    /// Rows for the next write, in the order they arrived.
    batch: Vec<(&'static str, String)>,
    batch_bytes: usize,
    remaining: usize,
    records: usize,
    truncated: bool,
}

impl<'a> Capture<'a> {
    fn new(target: LogTarget<'a>, auth: &'a JobEgress, trace: String) -> Self {
        Self {
            target,
            auth,
            trace,
            pending: Default::default(),
            recorded: Default::default(),
            batch: Vec::new(),
            batch_bytes: 0,
            remaining: LIMIT,
            records: 0,
            truncated: false,
        }
    }

    fn push(&mut self, stream: &'static str, text: String) {
        self.batch_bytes += text.len();
        self.batch.push((stream, text));
    }

    fn append(&mut self, index: usize, text: &str) {
        if self.truncated || text.is_empty() {
            return;
        }
        if text.len() > self.remaining || self.records >= 8192 {
            self.truncated = true;
            self.push(
                "notice",
                "Live log limit reached. Use the finished job result for full output.\n".into(),
            );
            return;
        }
        self.remaining -= text.len();
        self.records += 1;
        self.recorded[index].push_str(text);
        self.push(STREAMS[index], text.to_owned());
    }

    fn ingest(&mut self, data: &[u8]) -> Result<()> {
        let event: Value = serde_json::from_slice(data)?;
        for resource in event["resourceLogs"].as_array().into_iter().flatten() {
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
                            self.append(index, &line);
                        }
                    } else {
                        self.append(index, text);
                    }
                }
            }
        }
        Ok(())
    }

    /// Takes the events that `bytes` completes. `buffer` keeps the start of
    /// an unfinished one.
    fn ingest_chunk(&mut self, buffer: &mut Vec<u8>, bytes: &[u8]) -> Result<()> {
        for part in bytes.split_inclusive(|b| *b == b'\n') {
            ensure!(buffer.len() + part.len() <= LIMIT, "oversized log event");
            buffer.extend_from_slice(part);
            if part.ends_with(b"\n") {
                if let Some(data) = buffer.strip_prefix(b"data: ") {
                    self.ingest(data)?;
                }
                buffer.clear();
            }
        }
        Ok(())
    }

    /// Writes the batch. If that fails, the batch stays for the next write.
    fn flush(&mut self) -> Result<()> {
        self.target.append(&self.batch)?;
        self.batch.clear();
        self.batch_bytes = 0;
        Ok(())
    }

    /// Records live output until the stream ends or breaks, or the limit is
    /// reached, and all of it is written. The limit also bounds what failed
    /// writes hold back. The response is dropped as soon as reception ends, so
    /// the engine never waits for output that nothing reads.
    async fn receive(&mut self, response: reqwest::Response) {
        let mut buffer = Vec::new();
        let mut response = Some(response);
        // The pause that a failed write started.
        let mut retry = None;
        let window = sleep(BATCH_WINDOW);
        tokio::pin!(window);
        while response.is_some() || !self.batch.is_empty() {
            let due = tokio::select! {
                // The window comes first, so steady output cannot hold it off.
                biased;
                () = &mut window, if !self.batch.is_empty() => true,
                chunk = async {
                    match &mut response {
                        Some(response) => response.chunk().await,
                        None => pending().await,
                    }
                } => {
                    if self.batch.is_empty() {
                        window.as_mut().reset(Instant::now() + BATCH_WINDOW);
                    }
                    let open = match chunk {
                        Ok(Some(bytes)) => {
                            self.ingest_chunk(&mut buffer, &bytes).is_ok() && !self.truncated
                        }
                        _ => false,
                    };
                    if !open {
                        response = None;
                    }
                    let full = self.batch_bytes >= self.target.batch_limit();
                    retry.is_none() && (full || !open)
                }
            };
            if !due {
                continue;
            }
            let started = Instant::now();
            retry = match self.flush() {
                Ok(()) => None,
                Err(_) => Some(retry_pause(retry, started.elapsed())),
            };
            if let Some(pause) = retry {
                window.as_mut().reset(Instant::now() + pause);
            }
        }
    }

    /// Records what the live stream did not deliver of a finished command.
    fn finish(&mut self, result: &ExecResult) {
        for (index, full) in [&result.stdout, &result.stderr].into_iter().enumerate() {
            if self.truncated {
                break;
            }
            let safe = self.auth.redact(full.clone());
            if let Some(tail) = safe.strip_prefix(&self.recorded[index]) {
                self.append(index, tail);
            } else {
                self.push(
                    "notice",
                    format!(
                        "{} stream incomplete. Check the job result.\n",
                        STREAMS[index]
                    ),
                );
            }
        }
    }

    /// Runs `execution` and records its output, live if there is a `response`.
    /// Everything recorded is written before this returns or is dropped.
    async fn follow(
        mut self,
        response: Option<reqwest::Response>,
        execution: impl Future<Output = Result<ExecResult>>,
    ) -> Result<ExecResult> {
        let result = if let Some(response) = response {
            let receive = self.receive(response);
            tokio::pin!(execution, receive);
            tokio::select! {
                result = &mut execution => result,
                () = &mut receive => execution.await,
            }
        } else {
            execution.await
        };
        if let Ok(output) = &result {
            self.finish(output);
        }
        result
    }
}

/// The last write of an attempt, however it ends: a cancellation, a timeout
/// and a stopping controller drop the capture with the attempt. The job
/// becomes terminal only after that, and then takes no more output.
impl Drop for Capture<'_> {
    fn drop(&mut self) {
        if self.flush().is_err() {
            crate::log_line!("buildpool: could not persist live job logs");
        }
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
        let capture = Capture::new(target, &self.authorization, STANDARD.encode(&bytes[..16]));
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
        let response = match stream {
            Ok(Ok(response)) if response.status().is_success() => Some(response),
            _ => None,
        };
        let execution = async {
            let result = self
                .client
                .query_with_trace(query, key, &Value::Null, Some(&trace))
                .await;
            self.normalize_execution(result, key)
        };
        capture.follow(response, execution).await
    }
}

#[cfg(test)]
mod tests;
