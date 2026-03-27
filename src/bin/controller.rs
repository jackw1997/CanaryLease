use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use clap::Parser;
use tracing::info;
use tracing_subscriber::EnvFilter;

use canarylease::config::ControllerConfig;
use canarylease::controller::Controller;
use canarylease::server;

#[derive(Parser)]
#[command(name = "canarylease-controller", about = "CanaryLease rollout controller")]
struct Cli {
    /// Path to controller config file (TOML).
    #[arg(short, long, default_value = "/etc/canarylease/controller.toml")]
    config: PathBuf,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    let config: ControllerConfig = if cli.config.exists() {
        let contents = std::fs::read_to_string(&cli.config)
            .with_context(|| format!("reading config: {}", cli.config.display()))?;
        toml::from_str(&contents)
            .with_context(|| format!("parsing config: {}", cli.config.display()))?
    } else {
        eprintln!(
            "Config file not found: {}; using defaults",
            cli.config.display()
        );
        ControllerConfig::default()
    };

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new(&config.log_level)),
        )
        .init();

    info!(bind = %config.bind, lease_ttl = config.default_lease_ttl, soak = config.soak_duration, "starting controller");

    // Load persisted state if available
    let ctrl = if let Some(ref persist_path) = config.persist_path {
        if persist_path.exists() {
            info!(path = %persist_path.display(), "loading persisted controller state");
            match Controller::load_from_file(persist_path) {
                Ok(c) => {
                    info!("controller state restored successfully");
                    Arc::new(Mutex::new(c))
                }
                Err(e) => {
                    tracing::warn!(error = %e, "failed to load persisted state, starting fresh");
                    Arc::new(Mutex::new(Controller::new()))
                }
            }
        } else {
            info!("no persisted state found, starting fresh");
            Arc::new(Mutex::new(Controller::new()))
        }
    } else {
        Arc::new(Mutex::new(Controller::new()))
    };

    let app = server::router(ctrl.clone(), config.clone());

    let listener = tokio::net::TcpListener::bind(&config.bind)
        .await
        .with_context(|| format!("binding to {}", config.bind))?;

    info!("CanaryLease controller listening on {}", config.bind);
    axum::serve(listener, app).await?;
    Ok(())
}
