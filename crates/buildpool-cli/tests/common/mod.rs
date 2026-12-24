use std::{path::Path, process::Command};

/// The access key the binary finds in its environment.
pub const ACCESS_KEY: &str = "unusable-in-tests";

/// The `buildpool` binary, without the caller's environment. Nothing of the
/// developer's AWS access is left: no variables, no home directory to hold
/// `~/.aws`, no instance metadata and no `aws` on the PATH. AWS calls go to a
/// local port where nothing listens.
///
/// Every test starts the binary here. `aws.rs` checks that.
pub fn buildpool() -> Command {
    let home = Path::new(env!("CARGO_TARGET_TMPDIR")).join("empty-home");
    let mut command = Command::new(env!("CARGO_BIN_EXE_buildpool"));
    command
        .env_clear()
        .env("HOME", &home)
        .env("PATH", &home)
        .env("AWS_CONFIG_FILE", "/dev/null")
        .env("AWS_SHARED_CREDENTIALS_FILE", "/dev/null")
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .env("AWS_ACCESS_KEY_ID", ACCESS_KEY)
        .env("AWS_SECRET_ACCESS_KEY", ACCESS_KEY)
        .env("AWS_ENDPOINT_URL", "http://127.0.0.1:9");
    // A sandbox that closes the Keychain leaves this as the only way to find root certificates.
    if let Some(certificates) = std::env::var_os("SSL_CERT_FILE") {
        command.env("SSL_CERT_FILE", certificates);
    }
    command
}
