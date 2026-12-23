use anyhow::Result;
use buildpool::controller::{Client, LogEntry, LogPage, agent::PullJob, pull::PullClient};
use std::{
    collections::VecDeque,
    io::{self, Write},
    time::Duration,
};

/// Where a job's log pages come from: the controller or the local pull spool.
pub(super) enum Source<'a> {
    Controller(&'a Client),
    Pull(&'a PullClient, PullJob),
}

impl Source<'_> {
    async fn page(&self, id: i64, after: i64, follow: bool) -> Result<LogPage> {
        match self {
            Self::Controller(client) => client.logs(id, after).await,
            Self::Pull(client, job) if follow => job.follow(client, after).await,
            Self::Pull(client, job) => job.logs(client, after).await,
        }
    }

    async fn error(&self, id: i64, status: &str) -> Result<Option<String>> {
        match self {
            Self::Controller(client) => Ok(client.job(id).await?.error),
            Self::Pull(client, job) => job.error(client, status).await,
        }
    }
}

/// `logs` on the controller, or on this machine's pull spool.
#[derive(clap::Args)]
pub(super) struct Local {
    #[command(flatten)]
    pub(super) options: Options,
    /// Read a detached pull job's output from this machine's spool.
    #[arg(long)]
    pub(super) pull: bool,
}

#[derive(clap::Args)]
pub(super) struct Options {
    #[arg(value_parser=clap::value_parser!(i64).range(1..))]
    pub(super) id: i64,
    /// Keep reading until the job reaches a terminal state.
    #[arg(long, short)]
    follow: bool,
    /// Resume after a cursor from a previous JSON event.
    #[arg(long,default_value_t=0,value_parser=clap::value_parser!(i64).range(0..))]
    after: i64,
    /// Emit newline-delimited JSON with cursor, attempt, stream and text.
    #[arg(long)]
    json: bool,
    /// Show only the final diagnostic lines on failure.
    #[arg(long)]
    failed: bool,
}

fn emit(entry: &LogEntry, json: bool) -> Result<()> {
    if json {
        let mut out = io::stdout().lock();
        serde_json::to_writer(&mut out, entry)?;
        writeln!(out)?;
        out.flush()?;
    } else if entry.stream == "stdout" {
        let mut out = io::stdout().lock();
        out.write_all(entry.text.as_bytes())?;
        out.flush()?;
    } else {
        io::stderr().lock().write_all(entry.text.as_bytes())?;
    }
    Ok(())
}

pub(super) async fn run(source: &Source<'_>, options: Options) -> Result<u8> {
    let mut cursor = options.after;
    let mut tail = VecDeque::new();
    loop {
        let page = source.page(options.id, cursor, options.follow).await?;
        let more = page.entries.len() == 64;
        for entry in page.entries {
            anyhow::ensure!(entry.cursor > cursor, "non-advancing log cursor");
            cursor = entry.cursor;
            if options.failed {
                for line in entry.text.split_inclusive('\n') {
                    if tail.len() == 40 {
                        tail.pop_front();
                    }
                    tail.push_back(LogEntry {
                        cursor,
                        attempt: entry.attempt,
                        stream: entry.stream.clone(),
                        text: line.chars().take(1024).collect(),
                    });
                }
            } else {
                emit(&entry, options.json)?;
            }
        }
        if page.complete {
            if page.status == "succeeded" {
                return Ok(0);
            }
            while let Some(mut entry) = tail.pop_front() {
                while let Some(next) = tail.pop_front_if(|next| next.cursor == entry.cursor) {
                    entry.text.push_str(&next.text);
                }
                emit(&entry, options.json)?;
            }
            if let Some(error) = source.error(options.id, &page.status).await? {
                eprintln!("{error}");
            }
            return Ok(match page.status.as_str() {
                "cancelled" => 130,
                "failed" => 1,
                _ => 125,
            });
        }
        if !more {
            if !options.follow {
                return Ok(0);
            }
            tokio::time::sleep(Duration::from_millis(350)).await;
        }
    }
}
