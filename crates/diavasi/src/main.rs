use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Args, Parser, Subcommand, ValueEnum};
use diavasi::control::{
    API_TOKEN_ENV, BackupRequest, ConnectionCreateRequest, GroupCreateRequest, ServeConfig, serve,
};
use diavasi::store::StoreKey;

#[derive(Parser, Debug)]
#[command(name = "diavasi", version, about = "Diavasi consumer-group server")]
struct Cli {
    /// Control plane base URL for the admin commands.
    #[arg(
        long,
        global = true,
        default_value = "http://127.0.0.1:7700",
        env = "DIAVASI_URL"
    )]
    url: String,

    /// Bearer token. `serve` requires it, and so do the admin commands.
    #[arg(long, global = true, env = "DIAVASI_API_TOKEN", hide_env_values = true)]
    token: Option<String>,

    /// Output format.
    #[arg(long, global = true, default_value = "text", value_enum)]
    output: OutputFormat,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum OutputFormat {
    Text,
    Json,
}

/// CLI names for [`diavasi::core::ConsumptionMode`].
#[derive(Clone, Copy, Debug, ValueEnum)]
enum ConsumptionModeArg {
    #[value(name = "best_effort")]
    BestEffort,
    Monotonic,
    Sealed,
    Reconciled,
}

impl ConsumptionModeArg {
    fn to_core(self) -> diavasi::core::ConsumptionMode {
        match self {
            Self::BestEffort => diavasi::core::ConsumptionMode::BestEffort,
            Self::Monotonic => diavasi::core::ConsumptionMode::Monotonic,
            Self::Sealed => diavasi::core::ConsumptionMode::Sealed,
            Self::Reconciled => diavasi::core::ConsumptionMode::Reconciled,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum AdapterName {
    Postgres,
    #[value(alias = "mongo")]
    Mongodb,
    Redis,
    Scylla,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Run the server: the control plane (HTTP) and the data plane (TLS gRPC).
    Serve {
        #[arg(long, default_value = "127.0.0.1:7700")]
        bind: SocketAddr,
        #[arg(long)]
        store: PathBuf,
        /// Optional 64-char hex store master key (else DIAVASI_STORE_KEY / ephemeral).
        #[arg(long)]
        store_key: Option<String>,
        /// TLS gRPC data plane bind address.
        #[arg(long, default_value = "127.0.0.1:7710")]
        data_bind: SocketAddr,
        /// PEM certificate for the data plane. Generated next to the store when omitted.
        #[arg(long)]
        tls_cert: Option<PathBuf>,
        /// PEM private key for the data plane.
        #[arg(long)]
        tls_key: Option<PathBuf>,
        /// Extra DNS name or IP address for the generated data-plane
        /// certificate, besides localhost and 127.0.0.1. Repeat for several.
        #[arg(long = "tls-san")]
        tls_san: Vec<String>,
        /// PEM certificate for the control plane. With --http-tls-key, the
        /// control plane serves HTTPS.
        #[arg(long)]
        http_tls_cert: Option<PathBuf>,
        /// PEM private key for the control plane.
        #[arg(long)]
        http_tls_key: Option<PathBuf>,
        /// Write checkpoints at most once per this many milliseconds. 0 (the
        /// default) writes before each ack is answered. A larger value raises
        /// throughput; a crash can replay up to one interval of acked records.
        #[arg(long, default_value_t = 0, env = "DIAVASI_CHECKPOINT_INTERVAL_MS")]
        checkpoint_interval_ms: u64,
        /// Serve the read-only web console. Off unless this flag is set.
        #[arg(long, default_value_t = false, env = "DIAVASI_CONSOLE")]
        console: bool,
    },
    /// Print the library version.
    Version,
    /// Seed Postgres, MongoDB, Redis, or ScyllaDB, then consume the rows and print throughput.
    ///
    /// Creates a table, collection, or stream named `diavasi_test_<pid>` in the
    /// target database and drops it at the end unless `--keep` is set.
    Test {
        /// `postgres`, `mongo` / `mongodb`, `redis`, or `scylla`.
        adapter: AdapterName,
        /// Records to insert.
        #[arg(short = 'n', long, default_value_t = 10_000)]
        records: u64,
        /// Bytes stored in each payload field.
        #[arg(short = 'b', long, default_value_t = 1024)]
        payload_bytes: usize,
        #[arg(
            long,
            env = "DATABASE_URL",
            default_value = "postgres://diavasi:diavasi@127.0.0.1:5433/diavasi"
        )]
        database_url: String,
        #[arg(long, env = "MONGODB_URL", default_value = "mongodb://127.0.0.1:27017")]
        mongodb_url: String,
        #[arg(long, env = "REDIS_URL", default_value = "redis://127.0.0.1:6379")]
        redis_url: String,
        #[arg(long, env = "SCYLLA_URL", default_value = "127.0.0.1:9042")]
        scylla_url: String,
        /// Leave the seeded table, collection, or stream in place.
        #[arg(long)]
        keep: bool,
    },
    /// Server status.
    Status,
    /// Live dashboard of the control plane.
    Tui,
    /// Add, list, show, and delete database connections.
    #[command(subcommand)]
    Connection(ConnectionCmd),
    /// Create, run, and inspect groups.
    #[command(subcommand)]
    Group(GroupCmd),
    /// List the consumers joined to a group.
    #[command(subcommand)]
    Consumer(ConsumerCmd),
    /// Show a group's stored and live cursors.
    #[command(subcommand)]
    Checkpoint(CheckpointCmd),
    /// Back up the metadata store.
    #[command(subcommand)]
    Store(StoreCmd),
}

/// Environment variable read for the connection secret when no secret flag
/// is given.
const SECRET_ENV: &str = "DIAVASI_CONNECTION_SECRET";

/// Where the connection secret comes from. At most one flag; with none, the
/// secret is read from `DIAVASI_CONNECTION_SECRET`.
#[derive(Args, Debug)]
#[group(multiple = false)]
struct SecretSource {
    /// The secret itself. Visible in the process list and shell history;
    /// prefer --secret-file, --secret-stdin, or DIAVASI_CONNECTION_SECRET.
    #[arg(long)]
    secret: Option<String>,
    /// Read the secret from this file. One trailing newline is removed.
    #[arg(long)]
    secret_file: Option<PathBuf>,
    /// Read the secret from standard input. One trailing newline is removed.
    #[arg(long)]
    secret_stdin: bool,
}

impl SecretSource {
    fn resolve(self) -> Result<String, String> {
        let raw = if let Some(secret) = self.secret {
            secret
        } else if let Some(path) = self.secret_file {
            std::fs::read_to_string(&path)
                .map_err(|err| format!("reading {}: {err}", path.display()))?
        } else if self.secret_stdin {
            let mut buf = String::new();
            std::io::Read::read_to_string(&mut std::io::stdin(), &mut buf)
                .map_err(|err| format!("reading stdin: {err}"))?;
            buf
        } else {
            std::env::var(SECRET_ENV).map_err(|_| {
                format!("give --secret, --secret-file, --secret-stdin, or set {SECRET_ENV}")
            })?
        };
        let secret = raw
            .strip_suffix('\n')
            .map(|rest| rest.strip_suffix('\r').unwrap_or(rest))
            .unwrap_or(&raw);
        Ok(secret.to_string())
    }
}

#[derive(Subcommand, Debug)]
enum ConnectionCmd {
    Add {
        #[arg(long)]
        id: String,
        #[arg(long)]
        kind: String,
        #[arg(long, default_value = "{}")]
        config_json: String,
        #[command(flatten)]
        secret: SecretSource,
    },
    List,
    Show {
        id: String,
    },
    Delete {
        id: String,
    },
}

#[derive(Subcommand, Debug)]
enum GroupCmd {
    Create {
        #[arg(long)]
        group_id: String,
        /// Synthetic groups only: records to generate (default 100).
        #[arg(long, conflicts_with = "connection_id")]
        total_records: Option<u64>,
        /// Synthetic groups only: payload bytes per record (default 64).
        #[arg(long, conflicts_with = "connection_id")]
        payload_size: Option<usize>,
        #[arg(long, default_value_t = 1024)]
        max_buffer_records: usize,
        #[arg(long, default_value_t = 1024 * 1024)]
        max_buffer_bytes: usize,
        #[arg(long, default_value_t = 32)]
        batch_max_records: usize,
        #[arg(long, default_value_t = 100)]
        batch_timeout_ms: u64,
        /// A label stored with the group. Defaults to `synthetic-u64` or the
        /// connection kind.
        #[arg(long)]
        ordering_contract: Option<String>,
        #[arg(long)]
        connection_id: Option<String>,
        /// The adapter source contract (`source_spec`) as JSON.
        #[arg(long)]
        source_json: Option<String>,
        /// Consumption mode: best_effort, monotonic, sealed, or reconciled.
        #[arg(long, value_enum)]
        consumption_mode: Option<ConsumptionModeArg>,
        /// Lookback keys for reconciled mode.
        #[arg(long)]
        lookback_keys: Option<u64>,
        /// How often a reconciled group scans, in milliseconds. At least 100.
        /// The default is 5000 when this flag is omitted.
        #[arg(long)]
        scan_interval_ms: Option<u64>,
    },
    List,
    Show {
        id: String,
    },
    Delete {
        id: String,
    },
    Start {
        id: String,
    },
    Pause {
        id: String,
    },
    Resume {
        id: String,
    },
    Drain {
        id: String,
    },
    Diagnostics {
        id: String,
    },
    /// List durable quarantine rows. One page by default.
    Quarantine {
        id: String,
        /// Opaque cursor from the previous page.
        #[arg(long)]
        after: Option<String>,
        /// Page size. The server caps this at 200.
        #[arg(long, default_value_t = 50)]
        limit: u32,
    },
    /// Redrive a quarantined identity (JSON ordering key).
    Redrive {
        id: String,
        /// Ordering value, for example `[{"I64":42}]`.
        #[arg(long)]
        identity: String,
        /// Report whether the identity is quarantined and change nothing.
        #[arg(long, default_value_t = false)]
        dry_run: bool,
    },
    /// Start or report a reconcile scan (reconciled groups only).
    Reconcile {
        id: String,
        /// Report epoch only; do not schedule a tick.
        #[arg(long, default_value_t = false)]
        dry_run: bool,
    },
}

#[derive(Subcommand, Debug)]
enum ConsumerCmd {
    List { group: String },
}

#[derive(Subcommand, Debug)]
enum CheckpointCmd {
    Show { group: String },
}

#[derive(Subcommand, Debug)]
enum StoreCmd {
    /// Copy the server's metadata store to a new file on the server host.
    Backup {
        /// Absolute path on the server host. Must not exist yet.
        path: String,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(code) => code,
    }
}

mod adapter_test;
mod sources;
mod tui;

fn require_token(token: Option<String>) -> Result<String, ExitCode> {
    token.ok_or_else(|| {
        eprintln!("error: --token or {API_TOKEN_ENV} required");
        ExitCode::from(2)
    })
}

async fn run(cli: Cli) -> Result<(), ExitCode> {
    match cli.command {
        Commands::Version => {
            println!("diavasi {}", diavasi::VERSION);
            Ok(())
        }
        Commands::Serve {
            bind,
            store,
            store_key,
            data_bind,
            tls_cert,
            tls_key,
            tls_san,
            http_tls_cert,
            http_tls_key,
            checkpoint_interval_ms,
            console,
        } => {
            let token = require_token(cli.token)?;
            diavasi::observe::init_serve_tracing();
            let store_key = match store_key {
                Some(hex) => Some(StoreKey::from_hex(&hex).map_err(|e| {
                    eprintln!("error: {e}");
                    ExitCode::from(2)
                })?),
                None => None,
            };
            if let Err(e) = serve(ServeConfig {
                bind,
                data_bind,
                store_path: store,
                api_token: token,
                store_key,
                tls_cert,
                tls_key,
                source_factory: Some(std::sync::Arc::new(sources::RoutingFactory::installed())),
                checkpoint_interval: std::time::Duration::from_millis(checkpoint_interval_ms),
                tls_san,
                http_tls_cert,
                http_tls_key,
                console,
            })
            .await
            {
                eprintln!("error: {e}");
                return Err(ExitCode::FAILURE);
            }
            Ok(())
        }
        Commands::Test {
            adapter,
            records,
            payload_bytes,
            database_url,
            mongodb_url,
            redis_url,
            scylla_url,
            keep,
        } => {
            if let Err(err) = adapter_test::run(adapter_test::AdapterTest {
                adapter: match adapter {
                    AdapterName::Postgres => adapter_test::AdapterKind::Postgres,
                    AdapterName::Mongodb => adapter_test::AdapterKind::Mongodb,
                    AdapterName::Redis => adapter_test::AdapterKind::Redis,
                    AdapterName::Scylla => adapter_test::AdapterKind::Scylla,
                },
                records,
                payload_bytes,
                database_url,
                mongodb_url,
                redis_url,
                scylla_url,
                keep,
                object: format!("diavasi_test_{}", std::process::id()),
                json: matches!(cli.output, OutputFormat::Json),
            })
            .await
            {
                eprintln!("error: {err}");
                return Err(ExitCode::FAILURE);
            }
            Ok(())
        }
        command => {
            let token = require_token(cli.token)?;
            let client = Client {
                base: cli.url.trim_end_matches('/').to_string(),
                token,
                output: cli.output,
                http: reqwest::Client::new(),
            };
            client.dispatch(command).await
        }
    }
}

struct Client {
    base: String,
    token: String,
    output: OutputFormat,
    http: reqwest::Client,
}

impl Client {
    async fn dispatch(&self, cmd: Commands) -> Result<(), ExitCode> {
        match cmd {
            Commands::Serve { .. } | Commands::Version | Commands::Test { .. } => unreachable!(),
            Commands::Tui => tui::run(&self.base, &self.token).await,
            Commands::Status => {
                let v = self.get_json("/v1/status").await?;
                self.print_value(&v, |v| {
                    println!(
                        "version={} schema={} bind={} running={}",
                        v["version"].as_str().unwrap_or("?"),
                        v["schema_version"],
                        v["bind"].as_str().unwrap_or("?"),
                        text(&v["running_groups"])
                    );
                });
                Ok(())
            }
            Commands::Connection(ConnectionCmd::Add {
                id,
                kind,
                config_json,
                secret,
            }) => {
                let config: serde_json::Value =
                    serde_json::from_str(&config_json).map_err(|e| {
                        eprintln!("error: invalid --config-json: {e}");
                        ExitCode::from(2)
                    })?;
                let secret = secret.resolve().map_err(|err| {
                    eprintln!("error: {err}");
                    ExitCode::from(2)
                })?;
                if secret.is_empty() && kind != "s3" && kind != "file" {
                    eprintln!("error: connection secret is empty");
                    return Err(ExitCode::from(2));
                }
                let body = ConnectionCreateRequest {
                    id,
                    kind,
                    config_json: config,
                    secret,
                };
                let v = self.post_json("/v1/connections", &body).await?;
                self.print_value(&v, |v| {
                    println!("connection {} created (secret sealed)", text(&v["id"]));
                });
                Ok(())
            }
            Commands::Connection(ConnectionCmd::List) => {
                let v = self.get_json("/v1/connections").await?;
                self.print_value(&v, |v| {
                    if let Some(arr) = v.as_array() {
                        for c in arr {
                            println!(
                                "{}\t{}\tsealed={}",
                                c["id"].as_str().unwrap_or("?"),
                                c["kind"].as_str().unwrap_or("?"),
                                c["secret_sealed"]
                            );
                        }
                    }
                });
                Ok(())
            }
            Commands::Connection(ConnectionCmd::Show { id }) => {
                let v = self.get_json(&format!("/v1/connections/{id}")).await?;
                self.print_value(&v, |v| {
                    println!(
                        "id={} kind={} sealed={}",
                        v["id"].as_str().unwrap_or("?"),
                        v["kind"].as_str().unwrap_or("?"),
                        v["secret_sealed"]
                    );
                });
                Ok(())
            }
            Commands::Connection(ConnectionCmd::Delete { id }) => {
                self.delete(&format!("/v1/connections/{id}")).await?;
                if matches!(self.output, OutputFormat::Json) {
                    println!("{{\"ok\":true}}");
                } else {
                    println!("deleted connection {id}");
                }
                Ok(())
            }
            Commands::Group(GroupCmd::Create {
                group_id,
                total_records,
                payload_size,
                max_buffer_records,
                max_buffer_bytes,
                batch_max_records,
                batch_timeout_ms,
                ordering_contract,
                connection_id,
                source_json,
                consumption_mode,
                lookback_keys,
                scan_interval_ms,
            }) => {
                let source_spec = match source_json {
                    Some(raw) => Some(serde_json::from_str::<serde_json::Value>(&raw).map_err(
                        |e| {
                            eprintln!("error: invalid --source-json: {e}");
                            ExitCode::from(2)
                        },
                    )?),
                    None => None,
                };
                let consumption_mode = consumption_mode.map(ConsumptionModeArg::to_core);
                let reconcile = if lookback_keys.is_some() || scan_interval_ms.is_some() {
                    let mut policy = diavasi::core::ReconcilePolicy::default();
                    if let Some(n) = lookback_keys {
                        policy.lookback_keys = n;
                    }
                    if let Some(ms) = scan_interval_ms {
                        policy.scan_interval_ms = ms;
                    }
                    Some(policy)
                } else {
                    None
                };
                // Adapter groups take neither synthetic field; the server
                // rejects non-zero values for them.
                let synthetic = connection_id.is_none();
                let body = GroupCreateRequest {
                    group_id,
                    total_records: total_records.unwrap_or(if synthetic { 100 } else { 0 }),
                    payload_size: payload_size.unwrap_or(if synthetic { 64 } else { 0 }),
                    max_buffer_records,
                    max_buffer_bytes,
                    batch_max_records,
                    batch_timeout_ms,
                    ordering_contract: ordering_contract.unwrap_or_default(),
                    connection_id,
                    source_spec,
                    consumption_mode,
                    source_boundary: None,
                    reconcile,
                };
                let v = self.post_json("/v1/groups", &body).await?;
                self.print_value(&v, |v| {
                    println!(
                        "group {} created running={}",
                        v["group_id"].as_str().unwrap_or("?"),
                        v["running"]
                    );
                });
                Ok(())
            }
            Commands::Group(GroupCmd::List) => {
                let v = self.get_json("/v1/groups").await?;
                self.print_value(&v, |v| {
                    if let Some(arr) = v.as_array() {
                        for g in arr {
                            println!(
                                "{}\trunning={}\tlifecycle={}",
                                g["group_id"].as_str().unwrap_or("?"),
                                g["running"],
                                text(&g["lifecycle"])
                            );
                        }
                    }
                });
                Ok(())
            }
            Commands::Group(GroupCmd::Show { id }) => {
                let v = self.get_json(&format!("/v1/groups/{id}")).await?;
                self.print_value(&v, |v| {
                    println!(
                        "group={} running={} lifecycle={} records={} mode={} provenance={} source_mode={} outcome={} fingerprint={}",
                        v["group_id"].as_str().unwrap_or("?"),
                        v["running"],
                        text(&v["lifecycle"]),
                        v["total_records"],
                        text(&v["consumption_mode"]),
                        text(&v["guarantee_provenance"]),
                        text(&v["capabilities"]["source_mode"]),
                        text(&v["run_outcome"]),
                        text(&v["run_fingerprint"]),
                    );
                });
                Ok(())
            }
            Commands::Group(GroupCmd::Delete { id }) => {
                self.delete(&format!("/v1/groups/{id}")).await?;
                if matches!(self.output, OutputFormat::Json) {
                    println!("{{\"ok\":true}}");
                } else {
                    println!("deleted group {id}");
                }
                Ok(())
            }
            Commands::Group(GroupCmd::Start { id }) => self.group_action(&id, "start").await,
            Commands::Group(GroupCmd::Pause { id }) => self.group_action(&id, "pause").await,
            Commands::Group(GroupCmd::Resume { id }) => self.group_action(&id, "resume").await,
            Commands::Group(GroupCmd::Drain { id }) => self.group_action(&id, "drain").await,
            Commands::Group(GroupCmd::Diagnostics { id }) => {
                let v = self
                    .get_json(&format!("/v1/groups/{id}/diagnostics"))
                    .await?;
                self.print_value(&v, |v| {
                    let reason = v["last_stop_reason"].as_str().unwrap_or("");
                    println!(
                        "group={} running={} lifecycle={} lag={} fetched={} acked={} replayed={} disconnects={} restarts={} recovered={} quarantine={} ledger={} reason={}",
                        v["group_id"].as_str().unwrap_or(&id),
                        v["running"],
                        text(&v["lifecycle"]),
                        v["checkpoint_lag"],
                        v["records_fetched"],
                        v["records_acked"],
                        v["records_replayed"],
                        v["consumer_disconnects"],
                        v["restarts"],
                        v["recovered"],
                        v["quarantine_count"],
                        v["ledger_entries"],
                        reason,
                    );
                });
                Ok(())
            }
            Commands::Group(GroupCmd::Quarantine { id, after, limit }) => {
                let mut uri = format!("/v1/groups/{id}/quarantine?limit={limit}");
                if let Some(after) = after {
                    uri.push_str("&after=");
                    uri.push_str(&encode_query(&after));
                }
                let v = self.get_json(&uri).await?;
                self.print_value(&v, |v| {
                    if let Some(arr) = v["entries"].as_array() {
                        for e in arr {
                            println!(
                                "{}\tattempts={}\treason={}",
                                e["identity"],
                                e["attempts"],
                                text(&e["reason"]),
                            );
                        }
                    }
                    if let Some(next) = v["next"].as_str() {
                        println!("next={next}");
                    }
                });
                Ok(())
            }
            Commands::Group(GroupCmd::Redrive {
                id,
                identity,
                dry_run,
            }) => {
                let identity: serde_json::Value =
                    serde_json::from_str(&identity).map_err(|_| ExitCode::from(2u8))?;
                let body = serde_json::json!({ "identity": identity, "dry_run": dry_run });
                let v = self
                    .post_json(&format!("/v1/groups/{id}/quarantine/redrive"), &body)
                    .await?;
                self.print_value(&v, |v| {
                    println!(
                        "group={} identity={} redriven={}",
                        v["group_id"].as_str().unwrap_or("?"),
                        v["identity"],
                        v["redriven"]
                    );
                });
                Ok(())
            }
            Commands::Group(GroupCmd::Reconcile { id, dry_run }) => {
                let body = serde_json::json!({ "dry_run": dry_run });
                let v = self
                    .post_json(&format!("/v1/groups/{id}/reconcile"), &body)
                    .await?;
                self.print_value(&v, |v| {
                    println!(
                        "group={} tick_requested={} epoch={}",
                        v["group_id"].as_str().unwrap_or("?"),
                        v["tick_requested"],
                        text(&v["epoch"]),
                    );
                });
                Ok(())
            }
            Commands::Consumer(ConsumerCmd::List { group }) => {
                let v = self
                    .get_json(&format!("/v1/groups/{group}/consumers"))
                    .await?;
                self.print_value(&v, |v| {
                    if let Some(arr) = v["consumers"].as_array() {
                        for c in arr {
                            println!("{}", c.as_str().unwrap_or("?"));
                        }
                    }
                });
                Ok(())
            }
            Commands::Checkpoint(CheckpointCmd::Show { group }) => {
                let v = self
                    .get_json(&format!("/v1/groups/{group}/checkpoint"))
                    .await?;
                self.print_value(&v, |v| {
                    println!(
                        "group={} durable={} live={} frontier={} mode={}",
                        v["group_id"].as_str().unwrap_or("?"),
                        text(&v["durable_cursor"]),
                        text(&v["live_cursor"]),
                        text(&v["discovery_frontier"]),
                        text(&v["consumption_mode"]),
                    );
                });
                Ok(())
            }
            Commands::Store(StoreCmd::Backup { path }) => {
                let v = self
                    .post_json("/v1/store/backup", &BackupRequest { path })
                    .await?;
                self.print_value(&v, |v| {
                    println!(
                        "backup written to {} ({} connections, {} groups)",
                        text(&v["path"]),
                        v["connections"],
                        v["groups"]
                    );
                });
                Ok(())
            }
        }
    }

    async fn group_action(&self, id: &str, action: &str) -> Result<(), ExitCode> {
        let v = self
            .post_json(&format!("/v1/groups/{id}/{action}"), &serde_json::json!({}))
            .await?;
        self.print_value(&v, |v| {
            println!(
                "group {} {} running={}",
                v["group_id"].as_str().unwrap_or(id),
                action,
                v["running"]
            );
        });
        Ok(())
    }

    fn print_value(&self, v: &serde_json::Value, text: impl FnOnce(&serde_json::Value)) {
        match self.output {
            OutputFormat::Json => println!("{}", serde_json::to_string_pretty(v).unwrap()),
            OutputFormat::Text => text(v),
        }
    }

    async fn get_json(&self, path: &str) -> Result<serde_json::Value, ExitCode> {
        let resp = self
            .http
            .get(format!("{}{path}", self.base))
            .bearer_auth(&self.token)
            .send()
            .await
            .map_err(|e| {
                eprintln!("error: {e}");
                ExitCode::FAILURE
            })?;
        self.json_or_err(resp).await
    }

    async fn post_json(
        &self,
        path: &str,
        body: &impl serde::Serialize,
    ) -> Result<serde_json::Value, ExitCode> {
        let resp = self
            .http
            .post(format!("{}{path}", self.base))
            .bearer_auth(&self.token)
            .json(body)
            .send()
            .await
            .map_err(|e| {
                eprintln!("error: {e}");
                ExitCode::FAILURE
            })?;
        self.json_or_err(resp).await
    }

    async fn delete(&self, path: &str) -> Result<(), ExitCode> {
        let resp = self
            .http
            .delete(format!("{}{path}", self.base))
            .bearer_auth(&self.token)
            .send()
            .await
            .map_err(|e| {
                eprintln!("error: {e}");
                ExitCode::FAILURE
            })?;
        if resp.status().is_success() {
            Ok(())
        } else {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            eprintln!("error: HTTP {status}: {text}");
            Err(ExitCode::from(1))
        }
    }

    async fn json_or_err(&self, resp: reqwest::Response) -> Result<serde_json::Value, ExitCode> {
        let status = resp.status();
        let text = resp.text().await.map_err(|e| {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        })?;
        if !status.is_success() {
            eprintln!("error: HTTP {status}: {text}");
            return Err(ExitCode::from(1));
        }
        if text.is_empty() {
            return Ok(serde_json::json!({"ok": true}));
        }
        serde_json::from_str(&text).map_err(|e| {
            eprintln!("error: invalid json: {e}: {text}");
            ExitCode::FAILURE
        })
    }
}

/// A JSON value for text output: strings without quotes, other values as JSON.
fn encode_query(value: &str) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char)
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

fn text(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::String(text) => text.clone(),
        serde_json::Value::Null => "-".into(),
        other => other.to_string(),
    }
}

#[cfg(test)]
mod cli_coverage {
    use super::*;

    fn http_client() -> reqwest::Client {
        reqwest::Client::builder()
            .timeout(std::time::Duration::from_millis(300))
            .build()
            .unwrap()
    }

    async fn serve() -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 1024];
                    loop {
                        let n = sock.read(&mut chunk).await.unwrap_or(0);
                        if n == 0 {
                            break;
                        }
                        buf.extend_from_slice(&chunk[..n]);
                        if buf.windows(4).any(|window| window == b"\r\n\r\n") || buf.len() > 8192 {
                            break;
                        }
                    }
                    let text = String::from_utf8_lossy(&buf);
                    let line = text.lines().next().unwrap_or("");
                    let mut parts = line.split_whitespace();
                    let method = parts.next().unwrap_or("");
                    let path = parts.next().unwrap_or("/");
                    let path = path.split('?').next().unwrap_or(path);
                    let (status, body) = match (method, path) {
                        ("GET", "/v1/status") => (
                            200,
                            r#"{"version":"0.17.0","schema_version":5,"bind":"127.0.0.1:7700","running_groups":1}"#,
                        ),
                        ("GET", "/v1/groups") => (
                            200,
                            r#"[{"group_id":"g","running":true,"lifecycle":"Running"}]"#,
                        ),
                        ("GET", "/v1/groups/g") => (
                            200,
                            r#"{"group_id":"g","running":true,"lifecycle":"Running","total_records":1,"consumption_mode":"sealed","guarantee_provenance":"declared","capabilities":{"source_mode":"finite"},"run_outcome":null,"run_fingerprint":"abc"}"#,
                        ),
                        ("GET", "/v1/groups/g/diagnostics") => (
                            200,
                            r#"{"group_id":"g","running":true,"lifecycle":"Running","checkpoint_lag":1,"records_fetched":2,"records_acked":1,"records_replayed":0,"consumer_disconnects":0,"restarts":0,"recovered":false,"quarantine_count":1,"ledger_entries":0,"last_stop_reason":""}"#,
                        ),
                        ("GET", "/v1/groups/g/quarantine") => (
                            200,
                            r#"{"entries":[{"identity":1,"attempts":2,"reason":"poison_nack"}],"next":"n"}"#,
                        ),
                        ("GET", "/v1/connections") => (
                            200,
                            r#"[{"id":"c","kind":"postgres","secret_sealed":true}]"#,
                        ),
                        ("GET", "/v1/connections/c") => (200, r#"{"id":"c","kind":"postgres"}"#),
                        ("GET", "/v1/blank") => (200, ""),
                        ("GET", "/v1/junk") => (200, "not-json"),
                        ("GET", "/v1/fail") => (500, "down"),
                        ("POST", "/v1/groups") => (200, r#"{"group_id":"g","running":false}"#),
                        ("POST", "/v1/connections") => (200, r#"{"id":"c"}"#),
                        ("POST", "/v1/fail") => (500, "no"),
                        ("DELETE", "/v1/connections/missing") => (500, "nope"),
                        ("DELETE", _) => (204, ""),
                        _ => (404, "nope"),
                    };
                    let bytes = format!(
                        "HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(bytes.as_bytes()).await;
                });
            }
        });
        format!("http://{addr}")
    }

    async fn cli(url: &str, args: &[&str]) -> Result<(), ExitCode> {
        let mut all = vec!["diavasi", "--token", "t", "--url", url];
        all.extend_from_slice(args);
        let parsed = Cli::try_parse_from(all).unwrap();
        run(parsed).await
    }

    #[test]
    fn text_and_query_encoding() {
        assert_eq!(text(&serde_json::json!("ok")), "ok");
        assert_eq!(text(&serde_json::Value::Null), "-");
        assert_eq!(text(&serde_json::json!(3)), "3");
        assert_eq!(encode_query("a b"), "a%20b");
        assert_eq!(encode_query("ok"), "ok");
    }

    #[tokio::test]
    async fn admin_commands_print_and_errors_come_back() {
        let url = serve().await;
        cli(&url, &["group", "list"]).await.unwrap();
        cli(&url, &["--output", "json", "group", "list"])
            .await
            .unwrap();
        cli(&url, &["group", "show", "g"]).await.unwrap();
        cli(&url, &["group", "diagnostics", "g"]).await.unwrap();
        cli(&url, &["group", "quarantine", "g", "--after", "a b"])
            .await
            .unwrap();
        cli(
            &url,
            &[
                "group",
                "create",
                "--group-id",
                "g",
                "--connection-id",
                "c",
                "--source-json",
                r#"{"table":"t"}"#,
                "--consumption-mode",
                "reconciled",
                "--lookback-keys",
                "3",
                "--scan-interval-ms",
                "200",
            ],
        )
        .await
        .unwrap();
        cli(&url, &["connection", "list"]).await.unwrap();
        cli(&url, &["connection", "show", "c"]).await.unwrap();
        cli(
            &url,
            &[
                "connection",
                "add",
                "--id",
                "c",
                "--kind",
                "postgres",
                "--secret",
                "s",
            ],
        )
        .await
        .unwrap();
        cli(&url, &["status"]).await.unwrap();
        let err = cli(
            &url,
            &["group", "create", "--group-id", "g", "--source-json", "{"],
        )
        .await
        .unwrap_err();
        assert_eq!(err, ExitCode::from(2));
        let err = cli(
            &url,
            &[
                "connection",
                "add",
                "--id",
                "c",
                "--kind",
                "postgres",
                "--secret",
                "",
            ],
        )
        .await
        .unwrap_err();
        assert_eq!(err, ExitCode::from(2));
        let err = cli(&url, &["connection", "delete", "missing"])
            .await
            .unwrap_err();
        assert_eq!(err, ExitCode::from(1));

        let client = Client {
            base: url,
            token: "t".into(),
            output: OutputFormat::Text,
            http: http_client(),
        };
        assert_eq!(
            client.get_json("/v1/blank").await.unwrap(),
            serde_json::json!({"ok": true})
        );
        assert!(client.get_json("/v1/junk").await.is_err());
        assert!(client.get_json("/v1/fail").await.is_err());
        assert!(client.delete("/v1/connections/c").await.is_ok());
        assert!(client.get_json("http://127.0.0.1:1/nope").await.is_err());
    }

    #[tokio::test]
    async fn serve_and_adapter_test_report_setup_errors() {
        let dir = tempfile::tempdir().unwrap();
        let store = dir.path().join("meta.redb");
        let store = store.to_str().unwrap();
        let key = "0123456789abcdef".repeat(4);
        let err = cli(
            "http://127.0.0.1:1",
            &[
                "serve",
                "--store",
                store,
                "--store-key",
                &key,
                "--bind",
                "127.0.0.1:0",
                "--data-bind",
                "127.0.0.1:0",
                "--http-tls-cert",
                "/no/such.pem",
            ],
        )
        .await
        .unwrap_err();
        assert_eq!(err, ExitCode::FAILURE);
        for adapter in ["postgres", "mongodb", "redis", "scylla"] {
            let err = cli("http://127.0.0.1:1", &["test", adapter, "-n", "0"])
                .await
                .unwrap_err();
            assert_eq!(err, ExitCode::FAILURE);
        }
    }
}
