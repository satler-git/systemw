//! `systemw` — development, deployment, and operations CLI (systemw.md §3.6).
//!
//! Builds and validates App components, publishes them to a daemon, applies and
//! operates instances (run, logs, KV, handoff, stop, forced handoff release),
//! manages node-local Secrets, inspects cluster membership, and drives
//! extension-specific operations through the generic management envelope.

use std::collections::BTreeSet;
use std::io::{IsTerminal, Read, Write};
use std::path::{Path, PathBuf};
use std::process::Command as ProcessCommand;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use sha2::{Digest, Sha256};
use systemw_client::AdminClient;
use systemw_domain::{InstanceId, NodeId, TriggerName};
use systemw_ext_harmion::EXTENSION_ID;
use systemw_ext_harmion::admin as harmion_admin;
use systemw_node::{Node, NodeConfig};
use systemw_protocol::admin::{
    AdminRequest, AdminResponse, ArtifactRef, CapabilityApproval, resolve_control_socket,
};
use systemw_protocol::digest::{BlobId, ContentDigest, compute_revision_id};
use systemw_protocol::manifest::{AppManifest, parse_app_manifest};
use systemw_protocol::wit::{
    WitContract, WitInterfaceRef, WitPolicy, WitPolicyError, validate_component_wit,
};
use systemw_runtime::{Runtime, RuntimeConfig};

#[derive(Debug, Parser)]
#[command(name = "systemw", version, about = "systemw CLI")]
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

    /// Cluster utilities (endpoint identity for Phase 3).
    Cluster {
        /// Cluster subcommand.
        #[command(subcommand)]
        command: ClusterCommand,
    },

    /// Run an instance locally without a cluster (ephemeral KV store).
    Dev {
        /// Instance manifest to load (defaults to `instance.toml`).
        #[arg(long)]
        instance: Option<PathBuf>,
        /// App manifest (defaults to `systemw-app.toml` next to the instance
        /// manifest, then the current directory).
        #[arg(long)]
        app_manifest: Option<PathBuf>,
        /// Named trigger to invoke once (defaults to the first enabled
        /// oneshot, then the first enabled scheduled trigger). Dev mode
        /// auto-approves capabilities and reads mapped secrets from
        /// `SYSTEMW_SECRET_<REF>` environment variables.
        #[arg(long)]
        trigger: Option<String>,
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

    /// Manage the optional Harmion integration.
    Harmion {
        /// Harmion subcommand.
        #[command(subcommand)]
        command: HarmionCommand,
    },
}

#[derive(Debug, Subcommand)]
enum AppCommand {
    /// Build the App declared in `systemw-app.toml` and validate WIT metadata.
    Build {
        /// Path to `systemw-app.toml`.
        #[arg(long, default_value = "systemw-app.toml")]
        manifest: PathBuf,
        /// Bundled Extension to allow when validating the component
        /// (repeatable). Defaults to every Extension the target daemon
        /// registers, or every bundled Extension when it is unreachable.
        #[arg(long = "allow-extension")]
        allow_extension: Vec<String>,
    },
    /// Build (unless --no-build) and publish a new App revision.
    Publish {
        /// Path to `systemw-app.toml`.
        #[arg(long, default_value = "systemw-app.toml")]
        manifest: PathBuf,
        /// Skip the `[build].command` step and publish existing artifacts.
        #[arg(long)]
        no_build: bool,
        /// Bundled Extension to allow when validating the component
        /// (repeatable). Defaults to every Extension the target daemon
        /// registers, or every bundled Extension when it is unreachable.
        #[arg(long = "allow-extension")]
        allow_extension: Vec<String>,
    },
}

#[derive(Debug, Subcommand)]
enum ClusterCommand {
    /// Derive the Iroh endpoint id for a 64-hex-character secret key.
    EndpointId {
        /// 32-byte Iroh secret key as 64 hex characters.
        #[arg(long)]
        secret_key: String,
    },
    /// Show cluster role, leader, Active Membership and known peers.
    Status {
        /// Print the full status snapshot as JSON.
        #[arg(long)]
        json: bool,
    },
    /// List cluster members and their Active Membership state.
    Members {
        /// Print the full status snapshot as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Hand off owned instances and leave the Active Membership.
    Leave,
}

#[derive(Debug, Subcommand)]
enum InstanceCommand {
    /// Apply an `instance.toml` definition.
    Apply {
        /// Path to `instance.toml`.
        path: PathBuf,
        /// Approve capability expansions without prompting (non-interactive).
        #[arg(long)]
        yes: bool,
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
    /// Remove a stopped instance and its node-local state (KV, alarms, logs,
    /// approvals, baseline). Committed ownership is left to the cluster.
    Rm {
        /// Instance identifier.
        instance: String,
    },
    /// Committed のまま停止した handoff を、ターゲット喪失時に強制的に解放して所有権を戻す。ターゲットは epoch でフェンスされる。
    ForceRelease {
        /// Instance identifier.
        instance: String,
        /// New owner (defaults to the handoff source, then any Active member).
        #[arg(long)]
        to: Option<String>,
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

#[derive(Debug, Subcommand)]
enum HarmionCommand {
    /// Show Harmion extension health and any pending connection.
    Status,
    /// Start or resume the owner-approved Harmion connection flow.
    Connect {
        /// Harmion node directory containing `connection.json`.
        #[arg(long)]
        harmion_dir: Option<PathBuf>,
        /// OAuth root certificate (PEM) for token refresh.
        #[arg(long)]
        oauth_root: Option<PathBuf>,
        /// Start a new request instead of resuming a pending one.
        #[arg(long)]
        new: bool,
        /// Override how long to wait for owner approval, in seconds.
        ///
        /// Defaults to the request expiry the daemon reports
        /// (`expires_at_micros`), capped by the daemon's expiry when it is
        /// sooner.
        #[arg(long, value_name = "SECS")]
        timeout_secs: Option<u64>,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Command::Status => status(cli.socket).await,
        Command::Cluster { command } => match command {
            ClusterCommand::EndpointId { secret_key } => {
                if secret_key.len() != 64 {
                    bail!("--secret-key must be 64 hex characters");
                }
                let mut key = [0u8; 32];
                for (index, chunk) in secret_key.as_bytes().chunks(2).enumerate() {
                    let text = std::str::from_utf8(chunk).context("invalid secret key hex")?;
                    key[index] = u8::from_str_radix(text, 16).context("invalid secret key hex")?;
                }
                println!("{}", systemw_cluster::endpoint_id_from_secret(&key));
                Ok(())
            }
            ClusterCommand::Status { json } => cluster_status(cli.socket, json).await,
            ClusterCommand::Members { json } => cluster_members(cli.socket, json).await,
            ClusterCommand::Leave => cluster_leave(cli.socket).await,
        },
        Command::Dev {
            instance,
            app_manifest,
            trigger,
        } => dev(instance, app_manifest, trigger).await,
        Command::App { command } => match command {
            AppCommand::Build {
                manifest,
                allow_extension,
            } => {
                let allowlist = resolve_extension_allowlist(cli.socket, &allow_extension).await?;
                let built = build_app(&manifest, true, &allowlist)?;
                println!(
                    "built app `{}` ({}) digest {}",
                    built.app.app.id,
                    manifest.display(),
                    built.digest
                );
                Ok(())
            }
            AppCommand::Publish {
                manifest,
                no_build,
                allow_extension,
            } => {
                let allowlist =
                    resolve_extension_allowlist(cli.socket.clone(), &allow_extension).await?;
                app_publish(cli.socket, &manifest, !no_build, &allowlist).await
            }
        },
        Command::Instance { command } => instance_command(cli.socket, command).await,
        Command::Secret { command } => secret_command(cli.socket, command).await,
        Command::Harmion { command } => harmion_command(cli.socket, command).await,
    }
}

fn now_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

async fn connect_client(socket: Option<PathBuf>) -> Result<AdminClient> {
    let socket = resolve_control_socket(socket).ok_or_else(|| {
        anyhow::anyhow!(
            "no control socket path available: pass --socket or set SYSTEMW_CONTROL_SOCKET / XDG_RUNTIME_DIR"
        )
    })?;
    AdminClient::connect(&socket)
        .await
        .with_context(|| format!("failed to connect to {}", socket.display()))
}

fn print_response(response: AdminResponse) -> Result<()> {
    match response {
        AdminResponse::Ack { message } => println!("{message}"),
        other => println!("{}", serde_json::to_string_pretty(&other)?),
    }
    Ok(())
}

struct BuiltApp {
    app: AppManifest,
    manifest_toml: String,
    manifest_dir: PathBuf,
    wasm: Vec<u8>,
    digest: ContentDigest,
}

/// One Extension bundled into this CLI build and its declared WIT interfaces.
struct BundledExtension {
    id: &'static str,
    imports: Vec<String>,
    exports: Vec<String>,
}

/// Every Extension bundled into this CLI build.
///
/// Adding an Extension here is all the CLI needs: it reuses the Extension's own
/// [`declared_wit`](systemw_ext_harmion::declared_wit) instead of keeping a
/// second hardcoded interface list that can drift from the node.
fn bundled_extensions() -> Vec<BundledExtension> {
    let (imports, exports) = systemw_ext_harmion::declared_wit();
    vec![BundledExtension {
        id: systemw_ext_harmion::EXTENSION_ID,
        imports,
        exports,
    }]
}

/// Extension WIT interfaces allowed by one `app build` / `app publish` run.
///
/// The allowlist is passed into [`validate_app_component`] explicitly, so the
/// policy is visible at the call site rather than hardcoded in the validator.
#[derive(Debug)]
struct ExtensionAllowlist {
    imports: BTreeSet<WitInterfaceRef>,
    exports: BTreeSet<WitInterfaceRef>,
    /// Bundled Extensions whose declarations are allowed.
    included: Vec<&'static str>,
    /// Bundled Extensions excluded because the target daemon does not register
    /// them.
    excluded: Vec<&'static str>,
    /// Provenance of the policy, for diagnostics.
    origin: String,
}

impl ExtensionAllowlist {
    fn new(
        included: Vec<&BundledExtension>,
        excluded: Vec<&BundledExtension>,
        origin: String,
    ) -> Result<Self> {
        let mut imports = BTreeSet::new();
        let mut exports = BTreeSet::new();
        for extension in &included {
            imports.extend(parse_declared_wit(extension.id, &extension.imports)?);
            exports.extend(parse_declared_wit(extension.id, &extension.exports)?);
        }
        Ok(Self {
            imports,
            exports,
            included: included.iter().map(|extension| extension.id).collect(),
            excluded: excluded.iter().map(|extension| extension.id).collect(),
            origin,
        })
    }

    /// The valid Extension interface sets, for an error message.
    fn allowed_interfaces(&self) -> String {
        let imports: Vec<String> = self.imports.iter().map(ToString::to_string).collect();
        let exports: Vec<String> = self.exports.iter().map(ToString::to_string).collect();
        format!(
            "allowed Extension imports: [{}]; allowed Extension exports: [{}] (allowed Extensions: [{}]; {})",
            imports.join(", "),
            exports.join(", "),
            self.included.join(", "),
            self.origin
        )
    }

    /// Turns a WIT policy violation into an actionable error: which interface
    /// was rejected, why, and which Extension set was valid.
    fn explain(&self, error: WitPolicyError) -> anyhow::Error {
        let interface = match &error {
            WitPolicyError::DisallowedImport(interface)
            | WitPolicyError::DisallowedExport(interface) => Some(interface),
            _ => None,
        };
        let mut message = format!("WIT policy violation: {error}");
        if let Some(interface) = interface {
            match bundled_interface_owner(interface) {
                Some(owner) if self.excluded.contains(&owner) => message.push_str(&format!(
                    "\n  `{interface}` is declared by bundled Extension `{owner}`, which the target daemon does not register."
                )),
                Some(owner) if !self.included.contains(&owner) => message.push_str(&format!(
                    "\n  `{interface}` is declared by bundled Extension `{owner}`, which this build does not allow."
                )),
                _ => {}
            }
            message.push_str(&format!("\n  {}", self.allowed_interfaces()));
        }
        anyhow::anyhow!(message)
    }
}

fn parse_declared_wit(owner: &str, names: &[String]) -> Result<BTreeSet<WitInterfaceRef>> {
    names
        .iter()
        .map(|name| {
            WitInterfaceRef::parse(name).map_err(|e| {
                anyhow::anyhow!(
                    "bundled Extension `{owner}` declares an invalid WIT interface `{name}`: {e}"
                )
            })
        })
        .collect()
}

/// Bundled Extension that declares `interface`, if any.
fn bundled_interface_owner(interface: &WitInterfaceRef) -> Option<&'static str> {
    bundled_extensions().into_iter().find_map(|extension| {
        let declares = extension
            .imports
            .iter()
            .chain(extension.exports.iter())
            .any(|name| matches!(WitInterfaceRef::parse(name).as_ref(), Ok(parsed) if parsed == interface));
        declares.then_some(extension.id)
    })
}

/// Resolves the Extension WIT allowlist for `app build` / `app publish`.
///
/// - `requested` names bundled Extensions explicitly (empty = every bundled
///   Extension).
/// - A reachable daemon is authoritative: only Extensions it registers are
///   allowed, so a component the daemon would reject at resolve time fails the
///   build instead of passing and failing later.
/// - When the daemon is unreachable the bundled declarations are assumed and
///   the user is told that the final validation happens at publish/apply time.
async fn resolve_extension_allowlist(
    socket: Option<PathBuf>,
    requested: &[String],
) -> Result<ExtensionAllowlist> {
    let bundled = bundled_extensions();
    let selected: Vec<&BundledExtension> = if requested.is_empty() {
        bundled.iter().collect()
    } else {
        let mut selected = Vec::new();
        for id in requested {
            let extension = bundled
                .iter()
                .find(|extension| extension.id == id)
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "unknown bundled Extension `{id}`; this CLI bundles: [{}]",
                        bundled
                            .iter()
                            .map(|extension| extension.id)
                            .collect::<Vec<_>>()
                            .join(", ")
                    )
                })?;
            if !selected
                .iter()
                .any(|chosen: &&BundledExtension| chosen.id == extension.id)
            {
                selected.push(extension);
            }
        }
        selected
    };

    // `app build` is a local operation: probing the daemon must never make it
    // hang. A live but unresponsive daemon (or a stale socket) falls back to the
    // bundled declarations after this budget, exactly like "no daemon".
    const DAEMON_PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);
    let probe = tokio::time::timeout(DAEMON_PROBE_TIMEOUT, async {
        let mut client = connect_client(socket).await?;
        let response = client.request_ok(&AdminRequest::NodeStatus).await?;
        Ok::<AdminResponse, anyhow::Error>(response)
    })
    .await;
    match probe {
        Ok(Ok(AdminResponse::NodeStatus { status })) => {
            let registered: BTreeSet<String> = status.extensions.into_iter().collect();
            let (included, excluded): (Vec<&BundledExtension>, Vec<&BundledExtension>) = selected
                .into_iter()
                .partition(|extension| registered.contains(extension.id));
            if !excluded.is_empty() {
                eprintln!(
                    "note: the daemon registers [{}]; bundled Extension(s) [{}] are not registered and their interfaces are not allowed",
                    registered.iter().cloned().collect::<Vec<_>>().join(", "),
                    excluded
                        .iter()
                        .map(|extension| extension.id)
                        .collect::<Vec<_>>()
                        .join(", ")
                );
            }
            ExtensionAllowlist::new(
                included,
                excluded,
                format!(
                    "daemon registers [{}]",
                    registered.iter().cloned().collect::<Vec<_>>().join(", ")
                ),
            )
        }
        Ok(Ok(other)) => {
            eprintln!(
                "note: unexpected daemon reply to NodeStatus ({other:?}); assuming the bundled Extensions are valid"
            );
            bundled_allowlist(selected)
        }
        Ok(Err(error)) => {
            eprintln!(
                "note: failed to query the daemon for its registered Extensions ({error}); assuming the bundled Extensions are valid"
            );
            bundled_allowlist(selected)
        }
        Err(_) => {
            eprintln!(
                "note: the daemon did not answer within {DAEMON_PROBE_TIMEOUT:?}; assuming the bundled Extensions [{}] are valid. Final validation happens at publish/apply time.",
                selected
                    .iter()
                    .map(|extension| extension.id)
                    .collect::<Vec<_>>()
                    .join(", ")
            );
            bundled_allowlist(selected)
        }
    }
}

/// Allowlist from bundled declarations alone (daemon not consulted).
fn bundled_allowlist(selected: Vec<&BundledExtension>) -> Result<ExtensionAllowlist> {
    ExtensionAllowlist::new(
        selected,
        Vec::new(),
        "bundled Extension declarations (daemon not consulted)".to_owned(),
    )
}

fn validate_app_component(
    app: &AppManifest,
    wasm: &[u8],
    allowlist: &ExtensionAllowlist,
) -> Result<()> {
    let runtime = Runtime::new(RuntimeConfig::default())
        .map_err(|e| anyhow::anyhow!("runtime initialization failed: {e}"))?;
    let interfaces = runtime
        .inspect_component(wasm)
        .map_err(|e| anyhow::anyhow!("invalid component: {e}"))?;
    let parse = |names: &[String]| -> Result<Vec<WitInterfaceRef>> {
        names
            .iter()
            .map(|name| {
                WitInterfaceRef::parse(name)
                    .map_err(|e| anyhow::anyhow!("component interface outside allowlist: {e}"))
            })
            .collect()
    };
    let contract = WitContract {
        imports: parse(&interfaces.imports)?,
        exports: parse(&interfaces.exports)?,
    };
    let policy = WitPolicy {
        http_outgoing_enabled: !app.capabilities.http_outgoing.is_empty(),
        allowed_extension_imports: allowlist.imports.clone(),
        allowed_extension_exports: allowlist.exports.clone(),
        ..WitPolicy::default()
    };
    validate_component_wit(&contract, &policy).map_err(|error| allowlist.explain(error))?;
    Ok(())
}

fn build_app(
    manifest_path: &Path,
    run_build: bool,
    allowlist: &ExtensionAllowlist,
) -> Result<BuiltApp> {
    let manifest_toml = std::fs::read_to_string(manifest_path)
        .with_context(|| format!("failed to read {}", manifest_path.display()))?;
    let app = parse_app_manifest(&manifest_toml)
        .map_err(|e| anyhow::anyhow!("invalid App manifest: {e}"))?;
    let manifest_dir = manifest_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));
    if run_build && let Some(build) = &app.build {
        let status = ProcessCommand::new("sh")
            .arg("-c")
            .arg(&build.command)
            .current_dir(&manifest_dir)
            .status()
            .with_context(|| format!("failed to run build command `{}`", build.command))?;
        if !status.success() {
            bail!("build command failed with status {status}");
        }
    }
    let wasm_path = manifest_dir.join(&app.app.wasm);
    let wasm = std::fs::read(&wasm_path)
        .with_context(|| format!("failed to read built component {}", wasm_path.display()))?;
    validate_app_component(&app, &wasm, allowlist)?;
    let digest = sha256_digest(&wasm)?;
    Ok(BuiltApp {
        app,
        manifest_toml,
        manifest_dir,
        wasm,
        digest,
    })
}

fn pack_assets(dir: &Path) -> Result<Vec<u8>> {
    let mut builder = tar::Builder::new(Vec::new());
    builder
        .append_dir_all("assets", dir)
        .with_context(|| format!("failed to archive assets at {}", dir.display()))?;
    Ok(builder.into_inner()?)
}

fn artifact_ref(digest: &ContentDigest, bytes: &[u8]) -> Result<ArtifactRef> {
    Ok(ArtifactRef {
        digest: digest.clone(),
        blob: BlobId::parse(digest.to_string())?,
        size_bytes: bytes.len() as u64,
    })
}

async fn upload_blob(client: &mut AdminClient, digest: &ContentDigest, bytes: &[u8]) -> Result<()> {
    match client.put_blob(digest, bytes).await? {
        AdminResponse::Ack { .. } => Ok(()),
        AdminResponse::Error { error } => {
            bail!("blob upload failed ({}): {}", error.code, error.message)
        }
        other => bail!("unexpected blob upload response: {other:?}"),
    }
}

async fn app_publish(
    socket: Option<PathBuf>,
    manifest: &Path,
    run_build: bool,
    allowlist: &ExtensionAllowlist,
) -> Result<()> {
    let built = build_app(manifest, run_build, allowlist)?;
    let mut client = connect_client(socket).await?;
    upload_blob(&mut client, &built.digest, &built.wasm).await?;
    let wasm_ref = artifact_ref(&built.digest, &built.wasm)?;
    let assets = match &built.app.app.assets {
        Some(rel) => {
            let dir = built.manifest_dir.join(rel);
            let bytes = pack_assets(&dir)?;
            let digest = sha256_digest(&bytes)?;
            upload_blob(&mut client, &digest, &bytes).await?;
            Some(artifact_ref(&digest, &bytes)?)
        }
        None => None,
    };
    let assets_digest = assets.as_ref().map(|artifact| artifact.digest.clone());
    let revision_id =
        compute_revision_id(&built.manifest_toml, &built.digest, assets_digest.as_ref());
    let request = AdminRequest::PublishApp {
        manifest_toml: built.manifest_toml,
        revision_id,
        wasm: wasm_ref,
        assets,
    };
    let response = client.request_ok(&request).await?;
    print_response(response)
}

async fn instance_command(socket: Option<PathBuf>, command: InstanceCommand) -> Result<()> {
    match command {
        InstanceCommand::Apply { path, yes } => {
            let toml = std::fs::read_to_string(&path)
                .with_context(|| format!("failed to read {}", path.display()))?;
            let mut client = connect_client(socket).await?;
            let plan_response = client
                .request_ok(&AdminRequest::PlanInstance { toml: toml.clone() })
                .await?;
            let AdminResponse::InstancePlan { plan } = plan_response else {
                bail!("unexpected plan response: {plan_response:?}");
            };
            println!("capability diff for instance `{}`:", plan.instance_id);
            println!("{}", serde_json::to_string_pretty(&plan.capability_diff)?);
            println!("fingerprint: {}", plan.capability_fingerprint);
            let approval = if plan.requires_approval {
                if !yes {
                    print!(
                        "Approve expanded capabilities for `{}`? [y/N] ",
                        plan.instance_id
                    );
                    std::io::stdout().flush()?;
                    let mut answer = String::new();
                    std::io::stdin().read_line(&mut answer)?;
                    let answer = answer.trim().to_ascii_lowercase();
                    if answer != "y" && answer != "yes" {
                        bail!("capability approval declined");
                    }
                }
                Some(CapabilityApproval {
                    fingerprint: plan.capability_fingerprint.clone(),
                    approved_by: std::env::var("USER").unwrap_or_else(|_| "owner".to_owned()),
                    approved_at_micros: now_micros(),
                })
            } else {
                None
            };
            let response = client
                .request_ok(&AdminRequest::ApplyInstance { toml, approval })
                .await?;
            print_response(response)
        }
        InstanceCommand::Ps => {
            let mut client = connect_client(socket).await?;
            let response = client.request_ok(&AdminRequest::InstancePs).await?;
            print_response(response)
        }
        InstanceCommand::Logs { instance } => {
            let instance_id = InstanceId::parse(instance.as_str())?;
            let mut client = connect_client(socket).await?;
            let response = client
                .request_ok(&AdminRequest::InstanceLogs {
                    instance: instance_id,
                    tail: Some(200),
                })
                .await?;
            match response {
                AdminResponse::LogEntries { entries } => {
                    for entry in entries {
                        println!(
                            "{} {} {}",
                            entry.timestamp_micros,
                            sanitize_terminal_text(&entry.level),
                            sanitize_terminal_text(&entry.message)
                        );
                    }
                    Ok(())
                }
                other => {
                    print_response(other)?;
                    Ok(())
                }
            }
        }
        InstanceCommand::Run { instance, trigger } => {
            let instance_id = InstanceId::parse(instance.as_str())?;
            let trigger = TriggerName::parse(trigger.as_str())?;
            let mut client = connect_client(socket).await?;
            let response = client
                .request_ok(&AdminRequest::RunTrigger {
                    instance: instance_id,
                    trigger,
                })
                .await?;
            print_response(response)
        }
        InstanceCommand::Handoff { instance, to } => {
            let instance_id = InstanceId::parse(instance.as_str())?;
            let target = match to {
                Some(node) => Some(NodeId::new(node)?),
                None => None,
            };
            let mut client = connect_client(socket).await?;
            let response = client
                .request_ok(&AdminRequest::HandoffInstance {
                    instance: instance_id,
                    target,
                })
                .await?;
            print_response(response)
        }
        InstanceCommand::Stop { instance } => {
            let instance_id = InstanceId::parse(instance.as_str())?;
            let mut client = connect_client(socket).await?;
            let response = client
                .request_ok(&AdminRequest::StopInstance {
                    instance: instance_id,
                })
                .await?;
            print_response(response)
        }

        InstanceCommand::Rm { instance } => {
            let instance_id = InstanceId::parse(instance.as_str())?;
            let mut client = connect_client(socket).await?;
            let response = client
                .request_ok(&AdminRequest::RemoveInstance {
                    instance: instance_id,
                })
                .await?;
            print_response(response)
        }
        InstanceCommand::ForceRelease { instance, to } => {
            let instance_id = InstanceId::parse(instance.as_str())?;
            let target = match to {
                Some(node) => Some(NodeId::new(node)?),
                None => None,
            };
            let mut client = connect_client(socket).await?;
            let response = client
                .request_ok(&AdminRequest::ForceReleaseInstance {
                    instance: instance_id,
                    target,
                })
                .await?;
            print_response(response)
        }
        InstanceCommand::Kv { instance, key } => {
            let instance_id = InstanceId::parse(instance.as_str())?;
            let mut client = connect_client(socket).await?;
            if let Some(key) = key {
                let response = client
                    .request_ok(&AdminRequest::KvGet {
                        instance: instance_id,
                        key: key.clone(),
                    })
                    .await?;
                match response {
                    AdminResponse::KvValue { value, .. } => {
                        match value {
                            Some(bytes) => println!("{}", render_bytes(&bytes)),
                            None => println!("(missing)"),
                        }
                        Ok(())
                    }
                    other => {
                        print_response(other)?;
                        Ok(())
                    }
                }
            } else {
                let mut keys = Vec::new();
                let mut cursor = None;
                loop {
                    let response = client
                        .request_ok(&AdminRequest::KvListKeys {
                            instance: instance_id.clone(),
                            cursor,
                            limit: Some(1000),
                        })
                        .await?;
                    let AdminResponse::KvKeys {
                        keys: page,
                        cursor: next,
                    } = response
                    else {
                        bail!("unexpected kv list response: {response:?}");
                    };
                    keys.extend(page);
                    match next {
                        Some(next) => cursor = Some(next),
                        None => break,
                    }
                }
                let mut map = serde_json::Map::new();
                for key in keys {
                    let response = client
                        .request_ok(&AdminRequest::KvGet {
                            instance: instance_id.clone(),
                            key: key.clone(),
                        })
                        .await?;
                    if let AdminResponse::KvValue { value, .. } = response {
                        let rendered = match value {
                            Some(bytes) => render_bytes(&bytes),
                            None => "(missing)".to_owned(),
                        };
                        map.insert(key, serde_json::Value::String(rendered));
                    }
                }
                println!("{}", serde_json::to_string_pretty(&map)?);
                Ok(())
            }
        }
    }
}

fn render_bytes(bytes: &[u8]) -> String {
    match String::from_utf8(bytes.to_vec()) {
        Ok(text)
            if !text
                .chars()
                .any(|c| c.is_control() && c != '\n' && c != '\t') =>
        {
            text
        }
        _ => format!("hex:{}", hex_encode(bytes)),
    }
}

/// Escapes control characters before guest- or daemon-controlled text is
/// written to the terminal, so log messages and scopes cannot inject escape
/// sequences, clear the screen, or forge extra output lines.
fn sanitize_terminal_text(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            ch if ch.is_control() => {
                use std::fmt::Write as _;
                let _ = write!(&mut out, "\\u{{{:x}}}", ch as u32);
            }
            ch => out.push(ch),
        }
    }
    out
}

fn trim_line_ending(mut bytes: Vec<u8>) -> Vec<u8> {
    if bytes.last() == Some(&b'\n') {
        bytes.pop();
    }
    if bytes.last() == Some(&b'\r') {
        bytes.pop();
    }
    bytes
}

/// Set by the `SIGINT` handler when the operator interrupts a secret prompt.
/// The handler itself only stores this flag and writes a newline, so it stays
/// async-signal-safe; the terminal is restored by [`EchoOffGuard::drop`] on the
/// interrupted thread.
static SECRET_ECHO_INTERRUPTED: AtomicBool = AtomicBool::new(false);

/// `libc::termios` is a plain byte blob. Sharing it between the signal handler
/// and the guard through `static mut` was a data race; pack it into atomics
/// instead and rebuild the value on read. Loading/storing atomics is
/// async-signal-safe.
const SAVED_TERMIOS_WORDS: usize = std::mem::size_of::<libc::termios>().div_ceil(8);
static SAVED_TERMIOS: [AtomicU64; SAVED_TERMIOS_WORDS] =
    [const { AtomicU64::new(0) }; SAVED_TERMIOS_WORDS];

fn save_termios(saved: &libc::termios) {
    // SAFETY: `saved` is a live `libc::termios`; we only read its bytes.
    let bytes = unsafe {
        std::slice::from_raw_parts(
            (saved as *const libc::termios).cast::<u8>(),
            std::mem::size_of::<libc::termios>(),
        )
    };
    for (word, chunk) in SAVED_TERMIOS.iter().zip(bytes.chunks(8)) {
        let mut buffer = [0u8; 8];
        buffer[..chunk.len()].copy_from_slice(chunk);
        word.store(u64::from_ne_bytes(buffer), Ordering::SeqCst);
    }
}

fn load_termios() -> libc::termios {
    let mut termios = std::mem::MaybeUninit::<libc::termios>::uninit();
    // SAFETY: `termios` is uninitialized storage for exactly one `termios`;
    // every byte is written below before it is assumed initialized.
    let bytes = unsafe {
        std::slice::from_raw_parts_mut(
            termios.as_mut_ptr().cast::<u8>(),
            std::mem::size_of::<libc::termios>(),
        )
    };
    for (word, chunk) in SAVED_TERMIOS.iter().zip(bytes.chunks_mut(8)) {
        let stored = word.load(Ordering::SeqCst).to_ne_bytes();
        chunk.copy_from_slice(&stored[..chunk.len()]);
    }
    // SAFETY: every byte was initialized from the atomic storage above.
    unsafe { termios.assume_init() }
}

/// Signals that abort a secret prompt. The handler must be installed before
/// echo is disabled so a signal in that window still runs the guard instead
/// of terminating with the terminal left quiet.
const SECRET_PROMPT_SIGNALS: [libc::c_int; 3] = [libc::SIGINT, libc::SIGTERM, libc::SIGHUP];

extern "C" fn handle_secret_sigint(_signal: libc::c_int) {
    // Async-signal-safe only: one atomic store plus `write(2)`. The terminal
    // is restored by the guard on the main thread once the interrupted `read`
    // returns `EINTR` (or the short poll timeout expires).
    SECRET_ECHO_INTERRUPTED.store(true, Ordering::SeqCst);
    // SAFETY: `write` is async-signal-safe and the buffer is static.
    unsafe {
        let _ = libc::write(2, b"\n".as_ptr().cast(), 1);
    }
}

struct EchoOffGuard {
    active: bool,
    saved_actions: [libc::sigaction; SECRET_PROMPT_SIGNALS.len()],
}

impl Drop for EchoOffGuard {
    fn drop(&mut self) {
        if self.active {
            let saved = load_termios();
            // SAFETY: the fd is the process's stdin and `saved` came from
            // `tcgetattr` on that same fd.
            unsafe {
                let _ = libc::tcsetattr(0, libc::TCSANOW, &raw const saved);
                // Restore every disposition we replaced, so the temporary
                // handler cannot outlive the prompt.
                for (signal, action) in SECRET_PROMPT_SIGNALS.iter().zip(&self.saved_actions) {
                    let _ = libc::sigaction(*signal, action, std::ptr::null_mut());
                }
            }
        }
    }
}

/// Reads one line from stdin without letting the standard library retry an
/// interrupted `read`. A `SIGINT` therefore returns `EINTR`, so the caller can
/// restore the terminal before exiting.
fn read_line_interruptible(line: &mut Vec<u8>) -> std::io::Result<()> {
    let mut byte = [0u8; 1];
    loop {
        // A signal delivered just before this loop iteration sets the flag
        // without interrupting a `read`; observe it before blocking again.
        if SECRET_ECHO_INTERRUPTED.load(Ordering::SeqCst) {
            return Ok(());
        }
        // Wait for input in short slices so a signal delivered outside `read`
        // is still noticed promptly instead of blocking with echo disabled.
        let mut pollfd = libc::pollfd {
            fd: 0,
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: `pollfd` is a live one-element array and fd 0 is stdin.
        let ready = unsafe { libc::poll(&mut pollfd, 1, 100) };
        if ready == 0 {
            continue;
        }
        if ready < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        // SAFETY: `byte` is a live one-byte buffer and fd 0 is stdin.
        let read = unsafe { libc::read(0, byte.as_mut_ptr().cast(), 1) };
        if read == 1 {
            if byte[0] == b'\n' {
                return Ok(());
            }
            line.push(byte[0]);
            continue;
        }
        if read == 0 {
            return Ok(());
        }
        let err = std::io::Error::last_os_error();
        if err.kind() == std::io::ErrorKind::Interrupted {
            if SECRET_ECHO_INTERRUPTED.load(Ordering::SeqCst) {
                return Ok(());
            }
            continue;
        }
        return Err(err);
    }
}

fn disable_terminal_echo() -> Option<EchoOffGuard> {
    // SAFETY: `saved` is initialized by `tcgetattr` before use below.
    unsafe {
        let mut saved = std::mem::MaybeUninit::<libc::termios>::uninit();
        if libc::tcgetattr(0, saved.as_mut_ptr()) != 0 {
            return None;
        }
        let saved = saved.assume_init();
        SECRET_ECHO_INTERRUPTED.store(false, Ordering::SeqCst);

        let mut action: libc::sigaction = std::mem::zeroed();
        action.sa_sigaction = handle_secret_sigint as *const () as libc::sighandler_t;
        // No `SA_RESTART`: the blocked `read` must return `EINTR` so the
        // terminal is restored promptly instead of after the next newline.
        action.sa_flags = 0;
        libc::sigemptyset(&mut action.sa_mask);
        let mut saved_actions: [libc::sigaction; SECRET_PROMPT_SIGNALS.len()] = std::mem::zeroed();
        let mut installed = 0usize;
        for signal in SECRET_PROMPT_SIGNALS {
            if libc::sigaction(signal, &action, &mut saved_actions[installed]) != 0 {
                for (restore_signal, saved_action) in SECRET_PROMPT_SIGNALS[..installed]
                    .iter()
                    .zip(&saved_actions[..installed])
                {
                    let _ = libc::sigaction(*restore_signal, saved_action, std::ptr::null_mut());
                }
                return None;
            }
            installed += 1;
        }
        // Install the handlers before changing termios, and restore both if
        // the mode change fails.
        let mut quiet = saved;
        quiet.c_lflag &= !libc::ECHO;
        if libc::tcsetattr(0, libc::TCSANOW, &quiet) != 0 {
            for (signal, saved_action) in SECRET_PROMPT_SIGNALS.iter().zip(&saved_actions) {
                let _ = libc::sigaction(*signal, saved_action, std::ptr::null_mut());
            }
            return None;
        }
        save_termios(&saved);
        Some(EchoOffGuard {
            active: true,
            saved_actions,
        })
    }
}

fn read_secret_value(prompt: &str) -> Result<Vec<u8>> {
    if std::io::stdin().is_terminal() {
        eprint!("{prompt}");
        std::io::stderr().flush()?;
        // Fail closed: if the terminal cannot be put into no-echo mode we must
        // not fall through to a plain `read_to_end` with echo still enabled.
        let guard = disable_terminal_echo()
            .ok_or_else(|| anyhow::anyhow!("failed to configure terminal for secret input"))?;
        let mut line = Vec::new();
        let result = read_line_interruptible(&mut line);
        // Restore the terminal before printing the trailing newline and
        // before deciding whether to exit.
        drop(guard);
        eprintln!();
        result?;
        if SECRET_ECHO_INTERRUPTED.load(Ordering::SeqCst) {
            std::process::exit(130);
        }
        return Ok(trim_line_ending(line));
    }
    let mut buffer = Vec::new();
    std::io::stdin().read_to_end(&mut buffer)?;
    Ok(trim_line_ending(buffer))
}

async fn secret_command(socket: Option<PathBuf>, command: SecretCommand) -> Result<()> {
    match command {
        SecretCommand::Set { name } => {
            let mut value = read_secret_value(&format!("secret `{name}` value: "))?;
            let mut client = connect_client(socket).await?;
            let result = client.secret_set(&name, &value).await;
            value.fill(0);
            match result? {
                AdminResponse::Ack { message } => {
                    println!("{message}");
                    Ok(())
                }
                AdminResponse::Error { error } => {
                    bail!("secret set failed ({}): {}", error.code, error.message)
                }
                other => bail!("unexpected secret set response: {other:?}"),
            }
        }
        SecretCommand::List => {
            let mut client = connect_client(socket).await?;
            match client.request_ok(&AdminRequest::SecretList).await? {
                AdminResponse::SecretNames { names } => {
                    for name in names {
                        println!("{name}");
                    }
                    Ok(())
                }
                other => {
                    print_response(other)?;
                    Ok(())
                }
            }
        }
        SecretCommand::Rm { name } => {
            let mut client = connect_client(socket).await?;
            let response = client
                .request_ok(&AdminRequest::SecretRemove { name })
                .await?;
            print_response(response)
        }
    }
}

fn default_harmion_dir() -> Result<PathBuf> {
    if let Some(dir) = std::env::var_os("HARMION_NODE_DIR").filter(|value| !value.is_empty()) {
        return Ok(PathBuf::from(dir));
    }
    if let Some(root) = std::env::var_os("HARMION_NODE_ROOT").filter(|value| !value.is_empty()) {
        return Ok(PathBuf::from(root).join("main"));
    }
    let home = std::env::var_os("HOME")
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            anyhow::anyhow!("cannot locate Harmion node directory: pass --harmion-dir")
        })?;
    Ok(PathBuf::from(home).join(".local/share/harmion/main"))
}

fn read_file_limited(path: &Path, max: usize, what: &str) -> Result<Vec<u8>> {
    let bytes = std::fs::read(path)
        .with_context(|| format!("failed to read {what} at {}", path.display()))?;
    if bytes.len() > max {
        bail!("{what} at {} exceeds {max} bytes", path.display());
    }
    Ok(bytes)
}

fn find_oauth_root(
    explicit: Option<&Path>,
    harmion_dir: &Path,
    required: bool,
) -> Result<Option<String>> {
    let candidate = if let Some(path) = explicit {
        Some(path.to_path_buf())
    } else if let Some(path) =
        std::env::var_os("HARMION_OAUTH_ROOT").filter(|value| !value.is_empty())
    {
        Some(PathBuf::from(path))
    } else {
        let candidates = [
            harmion_dir.join("oauth-root.pem"),
            harmion_dir.join("harmion-oauth-root.pem"),
            harmion_dir.join("../harmion-oauth-root.pem"),
            std::env::var_os("HOME")
                .map(|home| PathBuf::from(home).join("harmion-oauth-root.pem"))
                .unwrap_or_default(),
        ];
        candidates.into_iter().find(|path| path.is_file())
    };
    let Some(path) = candidate else {
        if required {
            bail!(
                "OAuth root certificate not found; pass --oauth-root PATH (generate it with `harmiond oauth-root {}`)",
                harmion_dir.display()
            );
        }
        return Ok(None);
    };
    let bytes = read_file_limited(&path, 128 * 1024, "OAuth root certificate")?;
    let text = String::from_utf8(bytes).map_err(|_| {
        anyhow::anyhow!(
            "OAuth root certificate at {} is not UTF-8 PEM",
            path.display()
        )
    })?;
    Ok(Some(text))
}

/// Invokes one extension-specific management operation and returns its JSON
/// payload.
///
/// The core API carries `op` and the payload opaquely, so the CLI decodes the
/// reply with the extension's own DTOs.
async fn extension_call(
    client: &mut AdminClient,
    extension: &str,
    op: &str,
    payload: Option<String>,
) -> Result<String> {
    let response = client
        .request_ok(&AdminRequest::ExtensionCall {
            extension: Some(extension.to_owned()),
            op: op.to_owned(),
            payload,
        })
        .await?;
    match response {
        AdminResponse::ExtensionResult { payload, .. } => payload.ok_or_else(|| {
            anyhow::anyhow!("extension `{extension}` returned no payload for `{op}`")
        }),
        other => bail!("unexpected extension response for `{op}`: {other:?}"),
    }
}

/// Fallback wait when the daemon reports no connection expiry.
const HARMION_CONNECT_DEFAULT_WAIT_SECS: u64 = 16 * 60;
/// Upper bound on any wait, so an absurd `expires_at_micros` or `--timeout-secs`
/// cannot overflow the deadline arithmetic.
const HARMION_CONNECT_MAX_WAIT_SECS: u64 = 7 * 24 * 60 * 60;
/// Most bytes read from a loopback callback request head.
const CALLBACK_REQUEST_MAX_BYTES: usize = 8 * 1024;
/// Bound on reading and answering one callback request, so a loopback client
/// that connects and stalls cannot hold the wait loop past its deadline.
const CALLBACK_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
/// Maximum callback requests handled concurrently; excess connections are
/// dropped so a local flood cannot consume unbounded tasks or memory.
const CALLBACK_MAX_INFLIGHT: usize = 8;

/// How long to wait for owner approval, in microseconds from `now_micros`.
///
/// The daemon's `expires_at_micros` is authoritative: an expiry that has
/// already passed yields `None` (the caller must fail immediately), and an
/// explicit `--timeout-secs` override never extends past it. Without an expiry
/// the fallback is [`HARMION_CONNECT_DEFAULT_WAIT_SECS`].
fn connect_wait_micros(
    expires_at_micros: Option<i64>,
    now_micros: i64,
    timeout_secs: Option<u64>,
) -> Option<i64> {
    let server_budget = match expires_at_micros {
        Some(expires) => {
            if expires <= now_micros {
                return None;
            }
            Some(expires.saturating_sub(now_micros))
        }
        None => None,
    };
    let requested = timeout_secs
        .map(|secs| {
            i64::try_from(secs)
                .unwrap_or(i64::MAX)
                .saturating_mul(1_000_000)
        })
        .or(server_budget)
        .unwrap_or_else(|| {
            i64::try_from(HARMION_CONNECT_DEFAULT_WAIT_SECS)
                .unwrap_or(i64::MAX)
                .saturating_mul(1_000_000)
        });
    let requested = match (timeout_secs, server_budget) {
        (Some(_), Some(server)) => requested.min(server),
        _ => requested,
    };
    let max = i64::try_from(HARMION_CONNECT_MAX_WAIT_SECS)
        .unwrap_or(i64::MAX)
        .saturating_mul(1_000_000);
    Some(requested.clamp(0, max))
}

/// Binds the loopback callback listener and returns its redirect URI.
///
/// The listener is deliberately loopback-only so an off-host peer can never
/// reach the OAuth callback. The returned URI is what the connection offer
/// registers with Harmion.
async fn bind_loopback_callback_listener() -> Result<(tokio::net::TcpListener, String)> {
    let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .context("failed to bind loopback callback listener")?;
    let addr = listener
        .local_addr()
        .context("callback listener has no local address")?;
    if !addr.ip().is_loopback() {
        bail!("refusing to listen for Harmion callbacks on non-loopback address {addr}");
    }
    Ok((listener, format!("http://{addr}/callback")))
}

/// What a loopback callback request turned out to be.
///
/// The query is attacker-controlled: any local process can connect to the
/// loopback listener. It is therefore never authoritative about approval or
/// denial; a `/callback` request only wakes the wait loop so the daemon's
/// connect-poll can decide. Code, error, and state values are never retained
/// or printed.
#[derive(Debug, Clone, PartialEq, Eq)]
enum CallbackOutcome {
    /// A request for the `/callback` path that should trigger an immediate poll.
    CallbackHint,
    /// A request that is not a usable callback hint.
    Unrelated,
}

/// Classifies an HTTP request target such as `/callback?code=…&state=…`.
///
/// Only the exact `/callback` path is considered. When the pending OAuth
/// state is known, a mismatched or missing `state` makes the request
/// unrelated; when it is not known the request is still only a hint.
fn classify_callback_target(target: &str, expected_state: Option<&str>) -> CallbackOutcome {
    let (path, query) = match target.split_once('?') {
        Some((path, query)) => (path, query),
        None => (target, ""),
    };
    if path != "/callback" {
        return CallbackOutcome::Unrelated;
    }
    let mut state = None;
    let mut has_callback_param = false;
    for pair in query.split('&') {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        match key {
            "state" => state = Some(value),
            "code" | "error" if !value.is_empty() => has_callback_param = true,
            _ => {}
        }
    }
    if let Some(expected) = expected_state {
        if state != Some(expected) {
            return CallbackOutcome::Unrelated;
        }
        return CallbackOutcome::CallbackHint;
    }
    if has_callback_param {
        CallbackOutcome::CallbackHint
    } else {
        CallbackOutcome::Unrelated
    }
}

/// Reads one callback request head and answers it, returning what it carried.
async fn serve_callback(
    mut stream: tokio::net::TcpStream,
    expected_state: Option<&str>,
) -> std::io::Result<CallbackOutcome> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut buf = Vec::with_capacity(1024);
    let mut chunk = [0u8; 1024];
    loop {
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..read]);
        if buf.windows(4).any(|window| window == b"\r\n\r\n")
            || buf.len() >= CALLBACK_REQUEST_MAX_BYTES
        {
            break;
        }
    }
    let head = String::from_utf8_lossy(&buf);
    let target = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .unwrap_or_default();
    let outcome = classify_callback_target(target, expected_state);
    let body = match &outcome {
        CallbackOutcome::CallbackHint => {
            "Harmion callback received. Return to the terminal for the result.\n"
        }
        CallbackOutcome::Unrelated => "Nothing to do here.\n",
    };
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await?;
    stream.flush().await?;
    Ok(outcome)
}

async fn harmion_command(socket: Option<PathBuf>, command: HarmionCommand) -> Result<()> {
    match command {
        HarmionCommand::Status => {
            let mut client = connect_client(socket).await?;
            let payload =
                extension_call(&mut client, EXTENSION_ID, harmion_admin::OP_STATUS, None).await?;
            let status: harmion_admin::HarmionStatus =
                serde_json::from_str(&payload).context("invalid Harmion status payload")?;
            println!("{}", serde_json::to_string_pretty(&status)?);
            Ok(())
        }
        HarmionCommand::Connect {
            harmion_dir,
            oauth_root,
            new,
            timeout_secs,
        } => {
            let harmion_dir = harmion_dir.unwrap_or(default_harmion_dir()?);
            let connection_bytes = read_file_limited(
                &harmion_dir.join("connection.json"),
                150_000,
                "Harmion connection.json",
            )?;
            let connection_json = String::from_utf8(connection_bytes)
                .map_err(|_| anyhow::anyhow!("connection.json is not valid UTF-8"))?;
            let parsed: serde_json::Value = serde_json::from_str(&connection_json)
                .map_err(|_| anyhow::anyhow!("connection.json is not valid JSON"))?;
            let oauth_configured = parsed
                .get("oauth_origin")
                .is_some_and(|value| !value.is_null());
            let oauth_root_pem =
                find_oauth_root(oauth_root.as_deref(), &harmion_dir, oauth_configured)?;

            // Prepare a loopback callback listener for this flow. The
            // integrated connection flow is normally approved through Harmion's
            // owner UI/CLI, but when the owner approves through a browser
            // Harmion redirects it here. The listener therefore accepts a
            // request and uses it to end the wait early; it is bound to
            // 127.0.0.1 only, so nothing off-host can reach it.
            let (callback_listener, redirect_uri) = bind_loopback_callback_listener().await?;

            let mut client = connect_client(socket).await?;
            let start_payload =
                serde_json::to_string(&harmion_admin::HarmionConnectStartRequest {
                    connection_json,
                    oauth_root_pem,
                    redirect_uri,
                    force_new: new,
                })?;
            let started: harmion_admin::HarmionConnectStarted = serde_json::from_str(
                &extension_call(
                    &mut client,
                    EXTENSION_ID,
                    harmion_admin::OP_CONNECT_START,
                    Some(start_payload),
                )
                .await?,
            )
            .context("invalid Harmion connect-start payload")?;
            println!("Harmion connection `{}` started.", started.connection_id);
            if let Some(url) = &started.verification_url {
                println!("Approve in the Harmion owner UI: {url}");
            } else {
                println!(
                    "Ask the Harmion owner to approve connection `{}` (for example `harmion connect-approve {}`).",
                    started.connection_id, started.connection_id
                );
            }
            if let Some(expires) = started.expires_at_micros {
                println!("Connection request expires at Unix microseconds {expires}.");
            }
            println!("Waiting for owner approval...");

            let expires_label = started
                .expires_at_micros
                .map_or_else(|| "unknown".to_owned(), |value| value.to_string());
            let wait_micros =
                connect_wait_micros(started.expires_at_micros, now_micros(), timeout_secs)
                    .ok_or_else(|| {
                        anyhow::anyhow!(
                            "Harmion connection request is already expired (expires_at_micros {expires_label}); run the command again with --new"
                        )
                    })?;
            let deadline =
                Instant::now() + Duration::from_micros(u64::try_from(wait_micros).unwrap_or(0));
            let deadline_sleep = tokio::time::sleep_until(deadline.into());
            tokio::pin!(deadline_sleep);

            let mut poll_tick = tokio::time::interval(Duration::from_secs(1));
            poll_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            // Callback requests are handled in spawned tasks and only wake the
            // loop; the daemon's connect-poll below is the sole authority on
            // approval, denial, and expiry.
            let (wake_tx, mut wake_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
            let mut callback_tasks: Vec<tokio::task::JoinHandle<()>> = Vec::new();

            loop {
                let poll_now = tokio::select! {
                    // The daemon's expiry (or `--timeout-secs`) elapsed without
                    // an approval: say so explicitly, since this is the
                    // "expired" outcome rather than an approval failure.
                    _ = &mut deadline_sleep => {
                        bail!(
                            "stopped waiting for Harmion owner approval: the connection request expired (expires_at_micros {expires_label}); run the command again with --new"
                        );
                    }
                    accepted = callback_listener.accept() => {
                        match accepted {
                            Ok((stream, peer)) => {
                                // Defense in depth: the listener is loopback-only,
                                // so a non-loopback peer is unexpected; ignore it.
                                if peer.ip().is_loopback() {
                                    callback_tasks.retain(|task| !task.is_finished());
                                    if callback_tasks.len() < CALLBACK_MAX_INFLIGHT {
                                        let wake_tx = wake_tx.clone();
                                        callback_tasks.push(tokio::spawn(async move {
                                            // The pending OAuth state lives in the
                                            // daemon's credential store and is not
                                            // exposed by connect-start, so it is not
                                            // available here; the callback remains a
                                            // hint either way.
                                            match tokio::time::timeout(
                                                CALLBACK_REQUEST_TIMEOUT,
                                                serve_callback(stream, None),
                                            )
                                            .await
                                            {
                                                Ok(Ok(CallbackOutcome::CallbackHint)) => {
                                                    let _ = wake_tx.send(());
                                                }
                                                Ok(Ok(CallbackOutcome::Unrelated)) => {}
                                                Ok(Err(error)) => {
                                                    eprintln!(
                                                        "ignoring malformed callback request: {error}"
                                                    );
                                                }
                                                Err(_) => {
                                                    eprintln!(
                                                        "ignoring stalled callback request"
                                                    );
                                                }
                                            }
                                        }));
                                    }
                                }
                            }
                            Err(error) => return Err(error).context("callback listener failed"),
                        }
                        false
                    }
                    _ = wake_rx.recv() => true,
                    _ = poll_tick.tick() => true,
                };
                if !poll_now {
                    continue;
                }
                let poll: harmion_admin::HarmionConnectPoll = serde_json::from_str(
                    &extension_call(
                        &mut client,
                        EXTENSION_ID,
                        harmion_admin::OP_CONNECT_POLL,
                        None,
                    )
                    .await?,
                )
                .context("invalid Harmion connect-poll payload")?;
                match poll.status.as_str() {
                    "pending" => {}
                    "approved" => break,
                    "denied" => bail!("Harmion owner denied the connection request"),
                    "expired" => bail!(
                        "Harmion connection request expired before owner approval; run the command again with --new"
                    ),
                    // Harmion keeps the completed grant for a short
                    // completion cache; proceed to `connect-complete` to
                    // recover credentials after a lost response/restart.
                    "completed" => break,
                    other => bail!("unexpected Harmion connection status `{other}`"),
                }
            }

            let complete: harmion_admin::HarmionConnectComplete = serde_json::from_str(
                &extension_call(
                    &mut client,
                    EXTENSION_ID,
                    harmion_admin::OP_CONNECT_COMPLETE,
                    None,
                )
                .await?,
            )
            .context("invalid Harmion connect-complete payload")?;
            println!(
                "Harmion connection `{}` complete (client_id {}, scope `{}`, health {}).",
                complete.connection_id,
                complete.client_id,
                sanitize_terminal_text(&complete.scope),
                complete.health_code
            );
            Ok(())
        }
    }
}

fn sha256_digest(bytes: &[u8]) -> Result<ContentDigest> {
    let digest = Sha256::digest(bytes);
    let mut hex = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        write!(&mut hex, "{byte:02x}")?;
    }
    Ok(ContentDigest::parse(format!("sha256:{hex}"))?)
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

async fn dev(
    instance_path: Option<PathBuf>,
    app_manifest_path: Option<PathBuf>,
    trigger: Option<String>,
) -> Result<()> {
    let instance_path = instance_path.unwrap_or_else(|| PathBuf::from("instance.toml"));
    let instance_toml = std::fs::read_to_string(&instance_path)
        .with_context(|| format!("failed to read {}", instance_path.display()))?;
    let instance_dir = instance_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));
    let app_manifest_path = app_manifest_path
        .or_else(|| {
            let sibling = instance_dir.join("systemw-app.toml");
            sibling.exists().then_some(sibling)
        })
        .unwrap_or_else(|| PathBuf::from("systemw-app.toml"));
    let app_toml = std::fs::read_to_string(&app_manifest_path)
        .with_context(|| format!("failed to read {}", app_manifest_path.display()))?;
    let app =
        parse_app_manifest(&app_toml).map_err(|e| anyhow::anyhow!("invalid App manifest: {e}"))?;
    let app_dir = app_manifest_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));
    let wasm_path = app_dir.join(&app.app.wasm);
    let wasm = std::fs::read(&wasm_path)
        .with_context(|| format!("failed to read {}", wasm_path.display()))?;
    let digest = sha256_digest(&wasm)?;
    let parsed = systemw_protocol::parse_instance_manifest(&instance_toml)
        .map_err(|e| anyhow::anyhow!("invalid instance manifest: {e}"))?;

    let tempdir = tempfile::tempdir()?;
    let config = NodeConfig::new(NodeId::new("dev-node")?, tempdir.path());
    let node = Node::open(config).context("failed to open dev node")?;
    // Dev-only secret source: `SYSTEMW_SECRET_<REF>` environment variables
    // populate the ephemeral Secret Store for references mapped by the
    // instance. Production nodes use `systemw secret set` instead.
    for reference in parsed.secrets.values() {
        let env_key = format!(
            "SYSTEMW_SECRET_{}",
            reference
                .chars()
                .map(|c| if c.is_ascii_alphanumeric() {
                    c.to_ascii_uppercase()
                } else {
                    '_'
                })
                .collect::<String>()
        );
        if let Ok(value) = std::env::var(&env_key) {
            node.secret_set(reference, value.as_bytes())
                .map_err(|e| anyhow::anyhow!("failed to load dev secret: {e}"))?;
        }
    }
    node.put_blob(&digest, &wasm)
        .map_err(|e| anyhow::anyhow!("failed to stage wasm: {e}"))?;
    let blob = BlobId::parse(digest.to_string())?;
    let wasm_ref = ArtifactRef {
        digest: digest.clone(),
        blob,
        size_bytes: wasm.len() as u64,
    };
    let assets = match &app.app.assets {
        Some(rel) => {
            let bytes = pack_assets(&app_dir.join(rel))?;
            let assets_digest = sha256_digest(&bytes)?;
            node.put_blob(&assets_digest, &bytes)
                .map_err(|e| anyhow::anyhow!("failed to stage assets: {e}"))?;
            Some(artifact_ref(&assets_digest, &bytes)?)
        }
        None => None,
    };
    let assets_digest = assets.as_ref().map(|artifact| artifact.digest.clone());
    let revision_id = compute_revision_id(&app_toml, &digest, assets_digest.as_ref());
    // Dev mode validates the App manifest against the component just like
    // publish; a build section is not executed here (run `systemw app build`
    // first).
    node.publish_app(&app_toml, revision_id, wasm_ref, assets)
        .map_err(|e| anyhow::anyhow!("failed to publish dev App: {e}"))?;
    let plan = node
        .plan_instance(&instance_toml)
        .map_err(|e| anyhow::anyhow!("failed to plan dev instance: {e}"))?;
    let approval = plan.requires_approval.then(|| CapabilityApproval {
        fingerprint: plan.capability_fingerprint.clone(),
        approved_by: std::env::var("USER").unwrap_or_else(|_| "dev-owner".to_owned()),
        approved_at_micros: now_micros(),
    });
    node.apply_instance(&instance_toml, approval)
        .await
        .map_err(|e| anyhow::anyhow!("failed to apply dev instance: {e}"))?;
    if plan.requires_approval {
        println!(
            "dev: auto-approved capability set {}",
            plan.capability_fingerprint
        );
    }

    let instance_id = parsed.instance.id.clone();
    let summary = if let Some(name) = trigger.as_deref() {
        let name = TriggerName::parse(name)?;
        if parsed.triggers.oneshot.contains_key(name.as_str()) {
            node.run_oneshot(&instance_id, &name).await
        } else if parsed.triggers.scheduled.contains_key(name.as_str()) {
            node.run_scheduled(&instance_id, &name).await
        } else {
            bail!("trigger `{name}` is not defined in the instance manifest");
        }
    } else if let Some((name, _cfg)) = parsed.triggers.oneshot.iter().find(|(_, cfg)| cfg.enabled) {
        let name = TriggerName::parse(name)?;
        node.run_oneshot(&instance_id, &name).await
    } else if let Some((name, _cfg)) = parsed
        .triggers
        .scheduled
        .iter()
        .find(|(_, cfg)| cfg.enabled)
    {
        let name = TriggerName::parse(name)?;
        node.run_scheduled(&instance_id, &name).await
    } else {
        bail!(
            "no runnable oneshot/scheduled trigger found; pass --trigger <name> (simple/http triggers need the daemon)"
        );
    };
    let summary = match summary {
        Ok(summary) => summary,
        Err(err) => {
            if let Ok(logs) = node.instance_logs(&instance_id, Some(200)) {
                for log in logs {
                    println!(
                        "[{}] {}",
                        sanitize_terminal_text(&log.level),
                        sanitize_terminal_text(&log.message)
                    );
                }
            }
            return Err(anyhow::anyhow!("dev trigger failed: {err}"));
        }
    };
    for log in &summary.logs {
        println!(
            "[{}] {}",
            sanitize_terminal_text(&log.level),
            sanitize_terminal_text(&log.message)
        );
    }
    let keys = node
        .kv_list_keys(&instance_id, None, None)
        .map_err(|e| anyhow::anyhow!("failed to list KV: {e}"))?;
    let mut kv_json = serde_json::Map::new();
    for key in keys.0 {
        let value = node
            .kv_get(&instance_id, &key)
            .map_err(|e| anyhow::anyhow!("failed to read KV: {e}"))?
            .unwrap_or_default();
        let rendered = match String::from_utf8(value.clone()) {
            Ok(text) => serde_json::Value::String(text),
            Err(_) => serde_json::Value::String(format!("hex:{}", hex_encode(&value))),
        };
        kv_json.insert(key, rendered);
    }
    println!(
        "dev: trigger completed (checkpoints={})\n{}",
        summary.checkpoints,
        serde_json::to_string_pretty(&kv_json)?
    );
    Ok(())
}

async fn fetch_cluster_status(
    socket: Option<PathBuf>,
) -> Result<systemw_protocol::admin::ClusterStatusInfo> {
    let mut client = connect_client(socket).await?;
    match client.request_ok(&AdminRequest::ClusterStatus).await? {
        AdminResponse::ClusterStatus { status } => Ok(status),
        other => bail!("unexpected cluster status response: {other:?}"),
    }
}

async fn cluster_status(socket: Option<PathBuf>, json: bool) -> Result<()> {
    let status = fetch_cluster_status(socket).await?;
    if json {
        println!("{}", serde_json::to_string_pretty(&status)?);
        return Ok(());
    }
    println!("node: {} (endpoint {})", status.node_id, status.endpoint_id);
    println!("role: {}", status.role);
    println!(
        "leader: {}",
        status
            .leader
            .as_ref()
            .map(ToString::to_string)
            .unwrap_or_else(|| "-".to_owned())
    );
    println!(
        "active members: {}",
        status
            .active_members
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ")
    );
    println!("known peers:");
    for peer in &status.peers {
        println!(
            "  {} active={} self={} endpoint={} addrs={}",
            peer.node_id,
            peer.active,
            peer.is_self,
            peer.endpoint_id,
            if peer.direct_addrs.is_empty() {
                "-".to_owned()
            } else {
                peer.direct_addrs.join(",")
            }
        );
    }
    Ok(())
}

async fn cluster_members(socket: Option<PathBuf>, json: bool) -> Result<()> {
    let status = fetch_cluster_status(socket).await?;
    if json {
        println!("{}", serde_json::to_string_pretty(&status)?);
        return Ok(());
    }
    println!("NODE\tACTIVE\tSELF\tENDPOINT\tADDRESSES");
    for peer in &status.peers {
        println!(
            "{}\t{}\t{}\t{}\t{}",
            peer.node_id,
            peer.active,
            peer.is_self,
            peer.endpoint_id,
            if peer.direct_addrs.is_empty() {
                "-".to_owned()
            } else {
                peer.direct_addrs.join(",")
            }
        );
    }
    Ok(())
}

async fn cluster_leave(socket: Option<PathBuf>) -> Result<()> {
    let mut client = connect_client(socket).await?;
    match client.request_ok(&AdminRequest::ClusterLeave).await? {
        AdminResponse::Ack { message } => {
            println!("{message}");
            Ok(())
        }
        other => bail!("unexpected cluster leave response: {other:?}"),
    }
}

async fn status(socket: Option<PathBuf>) -> Result<()> {
    let mut client = connect_client(socket).await?;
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
    fn parses_cluster_commands() {
        let cli = Cli::try_parse_from(["systemw", "cluster", "status", "--json"]).unwrap();
        match cli.command {
            Command::Cluster {
                command: ClusterCommand::Status { json },
            } => assert!(json),
            other => panic!("unexpected parse: {other:?}"),
        }
        let cli = Cli::try_parse_from(["systemw", "cluster", "members"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Cluster {
                command: ClusterCommand::Members { json: false }
            }
        ));
        let cli = Cli::try_parse_from(["systemw", "cluster", "leave"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Cluster {
                command: ClusterCommand::Leave
            }
        ));
    }

    #[test]
    fn parses_documented_cli_commands() {
        let cli = Cli::try_parse_from(["systemw", "status"]).unwrap();
        assert!(matches!(cli.command, Command::Status));

        let cli = Cli::try_parse_from(["systemw", "app", "build", "--manifest", "x.toml"]).unwrap();
        match cli.command {
            Command::App {
                command:
                    AppCommand::Build {
                        manifest,
                        allow_extension,
                    },
            } => {
                assert_eq!(manifest, PathBuf::from("x.toml"));
                assert!(allow_extension.is_empty());
            }
            other => panic!("unexpected parse: {other:?}"),
        }

        let cli = Cli::try_parse_from([
            "systemw",
            "app",
            "publish",
            "--allow-extension",
            "harmion",
            "--allow-extension",
            "other",
        ])
        .unwrap();
        match cli.command {
            Command::App {
                command:
                    AppCommand::Publish {
                        allow_extension, ..
                    },
            } => assert_eq!(
                allow_extension,
                vec!["harmion".to_owned(), "other".to_owned()]
            ),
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

    #[test]
    fn saved_termios_round_trips_through_atomics() {
        // Regression: the saved termios used to live in a `static mut` shared
        // with the SIGINT handler. Storing/loading through the atomics must
        // preserve every byte, otherwise the guard restores a corrupted mode.
        let mut original = unsafe { std::mem::zeroed::<libc::termios>() };
        original.c_iflag = 0x1234_5678;
        original.c_oflag = 0x9abc_def0;
        original.c_cflag = 0x0f0f_f0f0;
        original.c_lflag = 0xdead_beef;
        original.c_line = 7;
        for (index, value) in original.c_cc.iter_mut().enumerate() {
            *value = index as libc::cc_t;
        }
        original.c_ispeed = 115_200;
        original.c_ospeed = 38_400;
        save_termios(&original);
        let loaded = load_termios();
        let bytes = |termios: &libc::termios| unsafe {
            std::slice::from_raw_parts(
                (termios as *const libc::termios).cast::<u8>(),
                std::mem::size_of::<libc::termios>(),
            )
        };
        assert_eq!(bytes(&original), bytes(&loaded));
    }

    #[test]
    fn terminal_echo_is_left_alone_without_a_tty() {
        if std::io::stdin().is_terminal() {
            return;
        }
        // Without a terminal `tcgetattr` fails, so no guard is created and the
        // SIGINT handler is never installed.
        assert!(disable_terminal_echo().is_none());
    }

    #[test]
    fn read_line_interruptible_observes_a_pending_interrupt_without_blocking() {
        // A signal delivered just before the read loop sets the flag without
        // interrupting `read`; the loop must notice it instead of blocking
        // forever with echo disabled.
        SECRET_ECHO_INTERRUPTED.store(true, Ordering::SeqCst);
        let mut line = Vec::new();
        let started = Instant::now();
        let result = read_line_interruptible(&mut line);
        SECRET_ECHO_INTERRUPTED.store(false, Ordering::SeqCst);
        assert!(result.is_ok());
        assert!(line.is_empty());
        assert!(started.elapsed() < Duration::from_secs(1));
    }

    #[test]
    fn terminal_text_escapes_control_characters() {
        assert_eq!(sanitize_terminal_text("plain"), "plain");
        assert_eq!(sanitize_terminal_text("a\x1b[31mred"), "a\\u{1b}[31mred");
        assert_eq!(sanitize_terminal_text("a\nb\rc\td"), "a\\nb\\rc\\td");
        assert_eq!(sanitize_terminal_text("a\u{9b}2Jb"), "a\\u{9b}2Jb");
        assert_eq!(sanitize_terminal_text("a\u{7f}b"), "a\\u{7f}b");
    }

    #[test]
    fn bundled_allowlist_comes_from_the_extension_declaration() {
        let bundled = bundled_extensions();
        let allowlist =
            ExtensionAllowlist::new(bundled.iter().collect(), Vec::new(), "test".to_owned())
                .unwrap();
        let (imports, exports) = systemw_ext_harmion::declared_wit();
        assert_eq!(
            allowlist
                .imports
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            imports
        );
        assert_eq!(
            allowlist
                .exports
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            exports
        );
        assert_eq!(
            bundled_interface_owner(&WitInterfaceRef::parse(&imports[0]).unwrap()),
            Some(systemw_ext_harmion::EXTENSION_ID)
        );
        assert_eq!(
            bundled_interface_owner(&WitInterfaceRef::parse("unknown:thing/iface@1.0.0").unwrap()),
            None
        );
    }

    #[test]
    fn a_rejected_extension_interface_names_the_reason_and_the_valid_set() {
        let bundled = bundled_extensions();
        let interface = WitInterfaceRef::parse("other:thing/iface@1.0.0").unwrap();
        let allowed =
            ExtensionAllowlist::new(bundled.iter().collect(), Vec::new(), "test".to_owned())
                .unwrap();
        let message = allowed
            .explain(WitPolicyError::DisallowedImport(interface))
            .to_string();
        assert!(message.contains("other:thing/iface@1.0.0"));
        assert!(message.contains("allowed Extension imports"));
        assert!(message.contains(systemw_ext_harmion::config::CONTENT_INTERFACE));

        // A bundled Extension the daemon does not register is called out by
        // name instead of only being missing from the allowed set.
        let harmion_import =
            WitInterfaceRef::parse(systemw_ext_harmion::config::CONTENT_INTERFACE).unwrap();
        let filtered =
            ExtensionAllowlist::new(Vec::new(), bundled.iter().collect(), "test".to_owned())
                .unwrap();
        let message = filtered
            .explain(WitPolicyError::DisallowedImport(harmion_import))
            .to_string();
        assert!(message.contains(systemw_ext_harmion::EXTENSION_ID));
        assert!(message.contains("does not register"));
    }

    #[tokio::test]
    async fn an_unreachable_daemon_falls_back_to_the_bundled_declarations() {
        let allowlist = resolve_extension_allowlist(
            Some(PathBuf::from("/nonexistent/systemw-control.sock")),
            &[],
        )
        .await
        .unwrap();
        assert!(
            allowlist
                .included
                .contains(&systemw_ext_harmion::EXTENSION_ID)
        );
        assert!(allowlist.excluded.is_empty());
        assert!(allowlist.imports.contains(
            &WitInterfaceRef::parse(systemw_ext_harmion::config::CONTENT_INTERFACE).unwrap()
        ));
    }

    #[tokio::test]
    async fn an_unknown_requested_extension_is_rejected() {
        let error = resolve_extension_allowlist(None, &["nope".to_owned()])
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("unknown bundled Extension `nope`"));
        assert!(error.contains(systemw_ext_harmion::EXTENSION_ID));
    }

    #[test]
    fn connect_wait_follows_the_daemon_expiry() {
        let now = 1_000_000;
        assert_eq!(
            connect_wait_micros(Some(now + 60_000_000), now, None),
            Some(60_000_000)
        );
    }

    #[test]
    fn connect_wait_rejects_an_already_expired_request() {
        let now = 1_000_000;
        assert_eq!(connect_wait_micros(Some(now), now, None), None);
        assert_eq!(connect_wait_micros(Some(now - 1), now, None), None);
        // Even an explicit override must not revive a dead request.
        assert_eq!(connect_wait_micros(Some(now - 1), now, Some(600)), None);
    }

    #[test]
    fn connect_wait_override_never_extends_past_the_daemon_expiry() {
        let now = 1_000_000;
        // A long override is capped by the daemon's nearer expiry.
        assert_eq!(
            connect_wait_micros(Some(now + 10_000_000), now, Some(600)),
            Some(10_000_000)
        );
        // A short override still wins over a later expiry.
        assert_eq!(
            connect_wait_micros(Some(now + 10_000_000), now, Some(3)),
            Some(3_000_000)
        );
        // Without an expiry the override is used verbatim.
        assert_eq!(connect_wait_micros(None, now, Some(30)), Some(30_000_000));
    }

    #[test]
    fn connect_wait_falls_back_and_is_bounded() {
        let now = 1_000_000;
        assert_eq!(
            connect_wait_micros(None, now, None),
            Some(i64::try_from(HARMION_CONNECT_DEFAULT_WAIT_SECS).unwrap() * 1_000_000)
        );
        // An absurd expiry cannot overflow the deadline arithmetic.
        let bounded = connect_wait_micros(Some(i64::MAX), now, None).unwrap();
        assert_eq!(
            bounded,
            i64::try_from(HARMION_CONNECT_MAX_WAIT_SECS).unwrap() * 1_000_000
        );
    }

    #[test]
    fn callback_classification_is_only_a_poll_hint() {
        // A fake code or error in the query must never be treated as an
        // authoritative approval or denial; the daemon poll decides.
        assert_eq!(
            classify_callback_target("/callback?code=super-secret-code&state=abc", None),
            CallbackOutcome::CallbackHint
        );
        assert_eq!(
            classify_callback_target("/callback?code=super-secret-code", None),
            CallbackOutcome::CallbackHint
        );
        assert_eq!(
            classify_callback_target("/callback?error=access_denied", None),
            CallbackOutcome::CallbackHint
        );
        // Control bytes in the query are not retained or echoed.
        assert_eq!(
            classify_callback_target("/callback?error=%3Cscript%3E", None),
            CallbackOutcome::CallbackHint
        );
    }

    #[test]
    fn callback_classification_validates_path_and_state_when_available() {
        assert_eq!(
            classify_callback_target("/callback?state=only", None),
            CallbackOutcome::Unrelated
        );
        assert_eq!(
            classify_callback_target("/callback", None),
            CallbackOutcome::Unrelated
        );
        assert_eq!(
            classify_callback_target("/favicon.ico", None),
            CallbackOutcome::Unrelated
        );
        // A code or error on another path must not wake or approve anything.
        assert_eq!(
            classify_callback_target("/other?code=abc&state=abc", None),
            CallbackOutcome::Unrelated
        );
        // When the pending state is known it must match exactly.
        assert_eq!(
            classify_callback_target("/callback?code=abc&state=expected", Some("expected")),
            CallbackOutcome::CallbackHint
        );
        assert_eq!(
            classify_callback_target("/callback?code=abc&state=wrong", Some("expected")),
            CallbackOutcome::Unrelated
        );
        assert_eq!(
            classify_callback_target("/callback?code=abc", Some("expected")),
            CallbackOutcome::Unrelated
        );
        assert_eq!(
            classify_callback_target(
                "/callback?error=access_denied&state=expected",
                Some("expected")
            ),
            CallbackOutcome::CallbackHint
        );
    }
}
