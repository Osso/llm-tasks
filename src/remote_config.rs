//! Address and token of the shared server, from the secrets-broker record `lt`.
//!
//! The address belongs to the secret: a caller that could choose the address would
//! receive the token.

use anyhow::{Context, Result};
use secrets_broker_client::cli::{CliSecret, SOCKET_PATH};
use serde::Deserialize;
use std::path::{Path, PathBuf};

const SECRET: &str = "lt";
/// Another broker socket, for tests. A false broker can only supply its own token.
const SOCKET_VARIABLE: &str = "LT_BROKER_SOCKET";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteConfig {
    pub url: String,
    pub token: String,
    /// The only CA that is trusted for `url`; without it, the trust store of the host.
    pub ca_file: Option<PathBuf>,
}

impl RemoteConfig {
    pub fn new(url: &str, token: &str) -> Self {
        Self {
            url: url.to_owned(),
            token: token.to_owned(),
            ca_file: None,
        }
    }
}

pub fn read_remote_config() -> Result<RemoteConfig> {
    let socket = std::env::var_os(SOCKET_VARIABLE);
    let socket = socket.as_deref().map_or(Path::new(SOCKET_PATH), Path::new);
    let secret = CliSecret::at(SECRET, socket)
        .read()
        .context("cannot read the shared server settings (use --db for a local database)")?;
    // The parser error would quote the line, which can be the token.
    toml::from_str(&secret).map_err(|_| anyhow::anyhow!("the broker record {SECRET} is not valid"))
}
