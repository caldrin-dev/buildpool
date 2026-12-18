use anyhow::{Context, Result, ensure};
use buildpool::controller::{
    Client,
    ci::{Action, Run, State, Target},
};
use std::{io::Write, num::NonZeroU64, time::Duration};

#[derive(clap::Args)]
pub(super) struct Options {
    /// GitHub owner/name. Defaults to the origin remote.
    #[arg(long)]
    repo: Option<String>,
    #[arg(long, conflicts_with_all=["branch","run"])]
    pr: Option<NonZeroU64>,
    #[arg(long, conflicts_with = "run")]
    branch: Option<String>,
    /// Select an immutable CI run instead of resolving a branch or PR.
    #[arg(long)]
    run: Option<NonZeroU64>,
    /// Emit one JSON record for each observed change.
    #[arg(long)]
    json: bool,
}

#[derive(clap::Subcommand)]
pub(super) enum Command {
    /// Resolve the latest CI run.
    Status(Options),
    /// Follow the selected run through completion.
    Watch(Options),
    /// Queue a fresh run of the same revision.
    Retry(Options),
    /// Request cancellation of this run.
    Cancel(Options),
    /// Read output from a job visible to the CI credential.
    Logs(super::logs::Options),
}

fn git(args: &[&str]) -> Result<String> {
    let output = std::process::Command::new("git").args(args).output()?;
    ensure!(
        output.status.success(),
        "cannot infer CI target, specify --repo and --pr, --branch or --run"
    );
    Ok(String::from_utf8(output.stdout)?
        .trim_end_matches(['\r', '\n'])
        .to_owned())
}

fn origin() -> Result<String> {
    let remote = git(&["remote", "get-url", "origin"])?;
    let path = [
        "https://github.com/",
        "git@github.com:",
        "ssh://git@github.com/",
    ]
    .iter()
    .find_map(|prefix| remote.strip_prefix(prefix))
    .context("specify --repo owner/name for this remote")?
    .trim_end_matches('/');
    Ok(path.strip_suffix(".git").unwrap_or(path).to_owned())
}

fn show(run: &Run, json: bool) -> Result<()> {
    let mut out = std::io::stdout().lock();
    if json {
        serde_json::to_writer(&mut out, run)?;
        writeln!(out)?;
    } else {
        writeln!(
            out,
            "{}  run {}  {}  {:?}",
            run.repository, run.run, run.revision, run.status
        )?;
        for check in &run.jobs {
            write!(out, "  {:?}  {:?}", check.name, check.status)?;
            if let Some(job) = check.job {
                write!(out, "  job {job}")?;
            }
            writeln!(out)?;
        }
    }
    out.flush()?;
    Ok(())
}

pub(super) async fn run(command: Command) -> Result<u8> {
    let endpoint = std::env::var("BUILDPOOL_CI_SERVER").context("set BUILDPOOL_CI_SERVER")?;
    let token = std::env::var("BUILDPOOL_CI_TOKEN").context("set BUILDPOOL_CI_TOKEN")?;
    let client = Client::ci_gateway(&endpoint, token)?;
    let (options, watch, action) = match command {
        Command::Logs(options) => {
            anyhow::ensure!(!options.pull, "CI jobs have no pull spool");
            return super::logs::run(&super::logs::Source::Controller(&client), options).await;
        }
        Command::Status(o) => (o, false, None),
        Command::Watch(o) => (o, true, None),
        Command::Retry(o) => (o, false, Some(Action::Retry)),
        Command::Cancel(o) => (o, false, Some(Action::Cancel)),
    };
    let repository = match options.repo {
        Some(repo) => repo,
        None => origin()?,
    };
    let target = if let Some(id) = options.run {
        Target::Run(id)
    } else if let Some(pr) = options.pr {
        Target::Pr(pr)
    } else {
        Target::Branch(match options.branch {
            Some(branch) => branch,
            None => git(&["symbolic-ref", "--quiet", "HEAD"])?
                .strip_prefix("refs/heads/")
                .context("HEAD is not a local branch")?
                .to_owned(),
        })
    };
    let mut run = client.ci_status(&repository, &target).await?;
    if let Some(action) = action {
        show(&client.ci_action(&run, action).await?, options.json)?;
        return Ok(0);
    }
    show(&run, options.json)?;
    if !watch {
        return Ok(0);
    }
    loop {
        match run.status {
            State::Succeeded => return Ok(0),
            State::Failed => return Ok(1),
            State::Cancelled => return Ok(130),
            State::Interrupted => return Ok(125),
            State::Running | State::Queued | State::Cancelling => {}
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
        let next = client.ci_status(&repository, &Target::Run(run.run)).await?;
        ensure!(
            next.revision == run.revision,
            "CI revision changed during watch"
        );
        if next != run {
            show(&next, options.json)?;
            run = next;
        }
    }
}
