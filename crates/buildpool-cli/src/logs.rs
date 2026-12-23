use anyhow::{Result, anyhow};
use buildpool::controller::{
    Client, LogEntry, LogPage,
    agent::{Link, PullJob},
    pull::PullClient,
};
use std::{
    collections::VecDeque,
    io::{self, Write},
    pin::pin,
    time::Duration,
};
use tokio::time::sleep;

/// The pause between two looks at a job that is still writing.
const PAUSE: Duration = Duration::from_millis(350);

/// Where a job's log pages come from: the controller or the local pull spool.
pub(super) enum Source<'a> {
    Controller(&'a Client),
    Pull(&'a PullClient, PullJob),
}

impl Source<'_> {
    /// The next page, for a reader that follows also through an outage.
    async fn page(&self, options: &Options, printer: &mut Printer) -> Result<LogPage> {
        let (id, after) = (options.id, printer.cursor);
        match self {
            Self::Controller(client) if options.follow => Link::new(*client).logs(id, after).await,
            Self::Controller(client) => client.logs(id, after).await,
            Self::Pull(client, job) if options.follow => follow(client, job, printer).await,
            Self::Pull(client, job) => job.logs(client, after).await,
        }
    }

    async fn error(&self, options: &Options, status: &str) -> Result<Option<String>> {
        let id = options.id;
        match self {
            Self::Controller(client) if options.follow => {
                Ok(Link::new(*client).job(id).await?.error)
            }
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

/// Prints each entry once, or with `--failed` keeps the last lines for the end.
struct Printer {
    cursor: i64,
    json: bool,
    failed: bool,
    tail: VecDeque<LogEntry>,
}

impl Printer {
    fn print(&mut self, entries: Vec<LogEntry>) -> Result<()> {
        for entry in entries {
            anyhow::ensure!(entry.cursor > self.cursor, "non-advancing log cursor");
            self.cursor = entry.cursor;
            if !self.failed {
                emit(&entry, self.json)?;
                continue;
            }
            for line in entry.text.split_inclusive('\n') {
                if self.tail.len() == 40 {
                    self.tail.pop_front();
                }
                self.tail.push_back(LogEntry {
                    cursor: entry.cursor,
                    attempt: entry.attempt,
                    stream: entry.stream.clone(),
                    text: line.chars().take(1024).collect(),
                });
            }
        }
        Ok(())
    }

    /// Prints all that the job has written on this machine so far.
    fn print_written(&mut self, job: &PullJob) -> Result<()> {
        loop {
            let entries = job.written(self.cursor)?;
            if entries.is_empty() {
                return Ok(());
            }
            self.print(entries)?;
        }
    }

    fn print_tail(&mut self) -> Result<()> {
        while let Some(mut entry) = self.tail.pop_front() {
            while let Some(next) = self.tail.pop_front_if(|next| next.cursor == entry.cursor) {
                entry.text.push_str(&next.text);
            }
            emit(&entry, self.json)?;
        }
        Ok(())
    }
}

/// The next page of a pull job. Only its status comes from the controller, so
/// the output is printed while the answer is awaited, and also if none comes.
async fn follow(client: &PullClient, job: &PullJob, printer: &mut Printer) -> Result<LogPage> {
    let mut asked = pin!(job.follow(client, printer.cursor));
    let answer = loop {
        tokio::select! {
            biased;
            answer = &mut asked => break answer,
            () = sleep(PAUSE) => printer.print_written(job)?,
        }
    };
    match answer {
        Ok(mut page) => {
            // The page starts where the output stood when it was asked for.
            page.entries.retain(|entry| entry.cursor > printer.cursor);
            Ok(page)
        }
        // All the output so far is here, so its last lines are known even if
        // the job goes on.
        Err(error) => match printer
            .print_written(job)
            .and_then(|()| printer.print_tail())
        {
            Ok(()) => Err(error),
            // The page of a job that did get its answer is read here too, and
            // then both are the same error.
            Err(unread) if unread.to_string() == error.to_string() => Err(error),
            Err(unread) => Err(anyhow!(
                "{error:#}; the output of the job could not be printed to its end: {unread:#}"
            )),
        },
    }
}

pub(super) async fn run(source: &Source<'_>, options: Options) -> Result<u8> {
    let mut printer = Printer {
        cursor: options.after,
        json: options.json,
        failed: options.failed,
        tail: VecDeque::new(),
    };
    loop {
        let page = source.page(&options, &mut printer).await?;
        let more = page.entries.len() == 64;
        printer.print(page.entries)?;
        if page.complete {
            if page.status == "succeeded" {
                return Ok(0);
            }
            printer.print_tail()?;
            if let Some(error) = source.error(&options, &page.status).await? {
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
            sleep(PAUSE).await;
        }
    }
}
