use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result};
use buildpool_egress::proxy::{Limits, Proxy, SystemResolver, TcpConnector};
use buildpool_egress::{Claims, sign, signing_key_from_pem, unix_now, verifying_key_from_pem};
use clap::{Parser, Subcommand, builder::NonEmptyStringValueParser};
use tokio::net::TcpListener;

/// The egress proxy and its token signer.
#[derive(Parser)]
#[command(version)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the proxy until it is stopped.
    Serve {
        /// Address to listen on, for example 10.87.0.1:3128.
        #[arg(long)]
        listen: SocketAddr,
        /// The controller's Ed25519 public key (PEM) that tokens must verify against.
        #[arg(long)]
        public_key: PathBuf,
        /// The EC2 instance ID of this worker. Without it, tokens bound to a worker are refused.
        // From the environment, so that the bootstrap can set it for a release that ignores it.
        #[arg(long, env = "BUILDPOOL_EGRESS_WORKER", value_parser = NonEmptyStringValueParser::new())]
        worker: Option<String>,
    },
    /// Print a signed token, for checking a worker by hand.
    Token {
        /// The Ed25519 PKCS#8 private key (PEM).
        #[arg(long)]
        key: PathBuf,
        /// A host the token allows; repeat for several.
        #[arg(long = "host", required = true)]
        hosts: Vec<String>,
        /// Seconds until the token expires.
        #[arg(long, default_value_t = 3600)]
        ttl: u64,
        /// The EC2 instance ID of the only worker that may honour the token; any worker if omitted.
        #[arg(long, value_parser = NonEmptyStringValueParser::new())]
        worker: Option<String>,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    match Cli::parse().command {
        Command::Serve {
            listen,
            public_key,
            worker,
        } => {
            let pem = std::fs::read_to_string(&public_key)
                .with_context(|| format!("read public key {}", public_key.display()))?;
            let key = verifying_key_from_pem(&pem).context("parse the public key")?;
            let listener = TcpListener::bind(listen)
                .await
                .with_context(|| format!("listen on {listen}"))?;
            match &worker {
                Some(id) => eprintln!("buildpool-egress: honouring bound tokens for {id} only"),
                None => eprintln!("buildpool-egress: no worker ID, so refusing every bound token"),
            }
            let proxy = Proxy::new(
                key,
                worker,
                SystemResolver,
                TcpConnector,
                Limits::default(),
                unix_now,
            )
            .context("compute the public key fingerprint")?;
            match Arc::new(proxy).serve(listener).await {}
        }
        Command::Token {
            key,
            hosts,
            ttl,
            worker,
        } => {
            let pem = std::fs::read_to_string(&key)
                .with_context(|| format!("read signing key {}", key.display()))?;
            let key = signing_key_from_pem(&pem).context("parse the signing key")?;
            let now = unix_now().context("the system clock reads before the Unix epoch")?;
            let claims = Claims {
                job: "manual".to_owned(),
                attempt: 0,
                hosts,
                expires_at: now.as_secs().saturating_add(ttl),
                worker,
            };
            println!("{}", sign(&claims, &key));
            Ok(())
        }
    }
}
