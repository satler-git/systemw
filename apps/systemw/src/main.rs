//! `systemw` — development, deployment, and operations CLI scaffold
//! (systemw.md §3.6).
//!
//! Command parsing and the `status` query over the local management API are
//! functional. The remaining subcommands are wired into the CLI grammar and
//! return a clear "not implemented in this scaffold" error until the
//! corresponding implementation steps land.

use std::io::{IsTerminal, Read, Write};
use std::path::{Path, PathBuf};
use std::process::Command as ProcessCommand;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use sha2::{Digest, Sha256};
use systemw_client::AdminClient;
use systemw_domain::{InstanceId, NodeId, TriggerName};
use systemw_node::{Node, NodeConfig};
use systemw_protocol::admin::{
    AdminRequest, AdminResponse, ArtifactRef, CapabilityApproval, resolve_control_socket,
};
use systemw_protocol::digest::{BlobId, ContentDigest, compute_revision_id};
use systemw_protocol::manifest::{AppManifest, parse_app_manifest};
use systemw_protocol::wit::{WitContract, WitInterfaceRef, WitPolicy, validate_component_wit};
use systemw_runtime::{Runtime, RuntimeConfig};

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
        Command::Dev {
            instance,
            app_manifest,
            trigger,
        } => dev(instance, app_manifest, trigger).await,
        Command::App { command } => match command {
            AppCommand::Build { manifest } => {
                let built = build_app(&manifest, true)?;
                println!(
                    "built app `{}` ({}) digest {}",
                    built.app.app.id,
                    manifest.display(),
                    built.digest
                );
                Ok(())
            }
            AppCommand::Publish { manifest, no_build } => {
                app_publish(cli.socket, &manifest, !no_build).await
            }
        },
        Command::Instance { command } => instance_command(cli.socket, command).await,
        Command::Secret { command } => secret_command(cli.socket, command).await,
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

fn validate_app_component(app: &AppManifest, wasm: &[u8]) -> Result<()> {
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
        ..WitPolicy::default()
    };
    validate_component_wit(&contract, &policy)
        .map_err(|e| anyhow::anyhow!("WIT policy violation: {e}"))?;
    Ok(())
}

fn build_app(manifest_path: &Path, run_build: bool) -> Result<BuiltApp> {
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
    validate_app_component(&app, &wasm)?;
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

async fn app_publish(socket: Option<PathBuf>, manifest: &Path, run_build: bool) -> Result<()> {
    let built = build_app(manifest, run_build)?;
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
                            entry.timestamp_micros, entry.level, entry.message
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

fn trim_line_ending(mut bytes: Vec<u8>) -> Vec<u8> {
    if bytes.last() == Some(&b'\n') {
        bytes.pop();
    }
    if bytes.last() == Some(&b'\r') {
        bytes.pop();
    }
    bytes
}

static SECRET_ECHO_OFF: AtomicBool = AtomicBool::new(false);
static mut SECRET_SAVED_TERMIOS: libc::termios = unsafe { std::mem::zeroed() };

extern "C" fn restore_echo_on_sigint(_signal: libc::c_int) {
    unsafe {
        if SECRET_ECHO_OFF.load(Ordering::SeqCst) {
            let _ = libc::tcsetattr(0, libc::TCSANOW, &raw const SECRET_SAVED_TERMIOS);
            let _ = libc::write(2, b"\n".as_ptr().cast(), 1);
        }
        libc::_exit(130);
    }
}

struct EchoOffGuard {
    active: bool,
}

impl Drop for EchoOffGuard {
    fn drop(&mut self) {
        if self.active {
            SECRET_ECHO_OFF.store(false, Ordering::SeqCst);
            unsafe {
                let _ = libc::tcsetattr(0, libc::TCSANOW, &raw const SECRET_SAVED_TERMIOS);
            }
        }
    }
}

fn disable_terminal_echo() -> Option<EchoOffGuard> {
    unsafe {
        let mut saved = std::mem::MaybeUninit::<libc::termios>::uninit();
        if libc::tcgetattr(0, saved.as_mut_ptr()) != 0 {
            return None;
        }
        let saved = saved.assume_init();
        let mut quiet = saved;
        quiet.c_lflag &= !libc::ECHO;
        if libc::tcsetattr(0, libc::TCSANOW, &quiet) != 0 {
            return None;
        }
        SECRET_SAVED_TERMIOS = saved;
        SECRET_ECHO_OFF.store(true, Ordering::SeqCst);
        libc::signal(
            libc::SIGINT,
            restore_echo_on_sigint as *const () as libc::sighandler_t,
        );
        Some(EchoOffGuard { active: true })
    }
}

fn read_secret_value(prompt: &str) -> Result<Vec<u8>> {
    if std::io::stdin().is_terminal() {
        eprint!("{prompt}");
        std::io::stderr().flush()?;
        if let Some(_guard) = disable_terminal_echo() {
            let mut line = String::new();
            let result = std::io::stdin().read_line(&mut line);
            eprintln!();
            result?;
            return Ok(trim_line_ending(line.into_bytes()));
        }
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
                    println!("[{}] {}", log.level, log.message);
                }
            }
            return Err(anyhow::anyhow!("dev trigger failed: {err}"));
        }
    };
    for log in &summary.logs {
        println!("[{}] {}", log.level, log.message);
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
