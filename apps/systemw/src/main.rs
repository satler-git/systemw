//! `systemw` — development, deployment, and operations CLI scaffold
//! (systemw.md §3.6).
//!
//! Command parsing and the `status` query over the local management API are
//! functional. The remaining subcommands are wired into the CLI grammar and
//! return a clear "not implemented in this scaffold" error until the
//! corresponding implementation steps land.

use std::path::PathBuf;

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use systemw_client::AdminClient;
use systemw_protocol::admin::{AdminResponse, resolve_control_socket};

#[derive(Debug, Parser)]
#[command(name = "systemw", version, about = "systemw CLI (scaffold)")]
struct Cli {
    /// Path to the systemwd control socket.
    #[arg(long, global = true)]
    socket: Option<PathBuf>,

    /// Subcommand.
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Show node status via the local management API.
    Status,

    /// Run an instance locally without a cluster (in-memory KV, hot reload).
    Dev {
        /// Instance manifest to load.
        #[arg(long)]
        instance: Option<PathBuf>,
    },

    /// Build and publish App definitions.
    App {
        /// App subcommand.
        #[command(subcommand)]
        command: AppCommand,
    },

    /// Apply and operate instances.
    Instance {
        /// Instance subcommand.
        #[command(subcommand)]
        command: InstanceCommand,
    },

    /// Manage node-local secrets.
    Secret {
        /// Secret subcommand.
        #[command(subcommand)]
        command: SecretCommand,
    },
}

#[derive(Debug, Subcommand)]
enum AppCommand {
    /// Build the App declared in `systemw-app.toml` and validate WIT metadata.
    Build {
        /// Path to `systemw-app.toml`.
        #[arg(long, default_value = "systemw-app.toml")]
        manifest: PathBuf,
    },
    /// Build (unless --no-build) and publish a new App revision.
    Publish {
        /// Path to `systemw-app.toml`.
        #[arg(long, default_value = "systemw-app.toml")]
        manifest: PathBuf,
        /// Skip the `[build].command` step and publish existing artifacts.
        #[arg(long)]
        no_build: bool,
    },
}

#[derive(Debug, Subcommand)]
enum InstanceCommand {
    /// Apply an `instance.toml` definition.
    Apply {
        /// Path to `instance.toml`.
        path: PathBuf,
    },
    /// List instances and their current owner node.
    Ps,
    /// Follow logs of an instance.
    Logs {
        /// Instance identifier.
        instance: String,
    },
    /// Manually run a named oneshot trigger.
    Run {
        /// Instance identifier.
        instance: String,
        /// Named oneshot trigger.
        #[arg(long)]
        trigger: String,
    },
    /// Request graceful handoff of an instance.
    Handoff {
        /// Instance identifier.
        instance: String,
        /// Target node (defaults to scheduler choice).
        #[arg(long)]
        to: Option<String>,
    },
    /// Stop an instance.
    Stop {
        /// Instance identifier.
        instance: String,
    },
    /// Dump or inspect an instance's KV state.
    Kv {
        /// Instance identifier.
        instance: String,
        /// Optional single key to read.
        #[arg(long)]
        key: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
enum SecretCommand {
    /// Register or rotate a node-local secret (value read without echoing).
    Set {
        /// Secret reference name.
        name: String,
    },
    /// List secret names (never values).
    List,
    /// Remove a node-local secret.
    Rm {
        /// Secret reference name.
        name: String,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Command::Status => status(cli.socket).await,
        Command::Dev { .. } => {
            not_implemented("dev (Step 2: runtime guest bindings and dev runner)")
        }
        Command::App { .. } => {
            not_implemented("app build/publish (Step 1: WIT metadata validation, Step 3: node API)")
        }
        Command::Instance { command } => {
            let name = match command {
                InstanceCommand::Apply { .. } => "instance apply",
                InstanceCommand::Ps => "instance ps",
                InstanceCommand::Logs { .. } => "instance logs",
                InstanceCommand::Run { .. } => "instance run",
                InstanceCommand::Handoff { .. } => "instance handoff",
                InstanceCommand::Stop { .. } => "instance stop",
                InstanceCommand::Kv { .. } => "instance kv",
            };
            not_implemented(&format!("{name} (Step 3: node service and store)"))
        }
        Command::Secret { command } => {
            let name = match command {
                SecretCommand::Set { .. } => "secret set",
                SecretCommand::List => "secret list",
                SecretCommand::Rm { .. } => "secret rm",
            };
            not_implemented(&format!("{name} (Step 3: node-local secret store)"))
        }
    }
}

fn not_implemented(command: &str) -> Result<()> {
    bail!(
        "`systemw {command}` is not implemented in this scaffold yet; see docs/architecture.md for the implementation order"
    )
}

async fn status(socket: Option<PathBuf>) -> Result<()> {
    let socket = resolve_control_socket(socket).ok_or_else(|| {
        anyhow::anyhow!(
            "no control socket path available: pass --socket or set SYSTEMW_CONTROL_SOCKET / XDG_RUNTIME_DIR"
        )
    })?;
    let mut client = AdminClient::connect(&socket)
        .await
        .with_context(|| format!("failed to connect to {}", socket.display()))?;
    let response = client
        .node_status()
        .await
        .context("node_status request failed")?;
    match response {
        AdminResponse::NodeStatus { status } => {
            println!("{}", serde_json::to_string_pretty(&status)?);
            Ok(())
        }
        other => bail!("unexpected response: {other:?}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_documented_cli_commands() {
        let cli = Cli::try_parse_from(["systemw", "status"]).unwrap();
        assert!(matches!(cli.command, Command::Status));

        let cli = Cli::try_parse_from(["systemw", "app", "build", "--manifest", "x.toml"]).unwrap();
        match cli.command {
            Command::App {
                command: AppCommand::Build { manifest },
            } => assert_eq!(manifest, PathBuf::from("x.toml")),
            other => panic!("unexpected parse: {other:?}"),
        }

        let cli = Cli::try_parse_from([
            "systemw",
            "instance",
            "run",
            "mote-to-anki",
            "--trigger",
            "reseed",
        ])
        .unwrap();
        match cli.command {
            Command::Instance {
                command: InstanceCommand::Run { instance, trigger },
            } => {
                assert_eq!(instance, "mote-to-anki");
                assert_eq!(trigger, "reseed");
            }
            other => panic!("unexpected parse: {other:?}"),
        }

        let cli =
            Cli::try_parse_from(["systemw", "--socket", "/tmp/x.sock", "secret", "list"]).unwrap();
        assert_eq!(cli.socket, Some(PathBuf::from("/tmp/x.sock")));
        assert!(matches!(
            cli.command,
            Command::Secret {
                command: SecretCommand::List
            }
        ));
    }
}
