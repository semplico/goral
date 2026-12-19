use clap::{Args, Parser, Subcommand};
use futures::future::try_join_all;
use goral::configuration::{APP_NAME, Configuration};
use goral::google::{SpreadsheetAPI, Storage, get_google_auth};
use goral::storage::AppendableLog;
use goral::{
    Shared, check, collect_messengers, collect_services, setup_general_messenger_channel, welcome,
};
use std::fmt::Debug;
use std::panic;
use std::path::PathBuf;
use std::process;
use std::sync::Arc;
use std::time::Duration;
use tokio::signal;
use tokio::sync::broadcast;
use tracing::Level;
use tracing_subscriber::filter::{EnvFilter, LevelFilter};
use tracing_subscriber::prelude::__tracing_subscriber_SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

#[cfg(unix)]
pub async fn sigterm() -> tokio::io::Result<()> {
    signal::unix::signal(signal::unix::SignalKind::terminate())?
        .recv()
        .await;
    Ok(())
}

#[cfg(not(unix))]
pub async fn sigterm() -> tokio::io::Result<()> {
    std::future::pending::<()>().await;
    Ok(())
}

/// Goral is a modular observability toolkit for small projects.
///
/// Goral is a lightweight daemon process which
/// stores collected data in a Google Spreadsheet so no
/// additional storage required.
/// Any Goral service is easily replaced with enterprise-grade
/// solution like Prometheus, Loki or Zabbix because it scrapes
/// data in common industry formats.
/// https://github.com/semplico/goral#goral
#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
#[command(args_conflicts_with_subcommands = true, subcommand_negates_reqs = true)]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,
    // set if there is no subcommand
    #[command(flatten)]
    daemon: Option<DaemonArgs>,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Check the configuration without starting Goral. Exits with a non-zero code if there are errors
    Check(CheckArgs),
}

#[derive(Args, Debug)]
struct CheckArgs {
    /// Path to TOML configuration file. Environment variables starting with `GORAL__`
    /// overwrite config values in the same way as for the running Goral.
    #[arg(short, long)]
    config: PathBuf,
    /// Host identifier to check (optional)
    #[arg(short, long)]
    id: Option<String>,
    /// Also log in to Google and check that configured spreadsheets can be read.
    /// Nothing is written to spreadsheets or sent to messengers.
    #[arg(long)]
    online: bool,
}

// not a doc comment as it would replace the description of the program
#[derive(Args, Debug)]
struct DaemonArgs {
    /// Path to TOML configuration file. Environment variables starting with `GORAL_`
    /// (e.g. `GORAL__GENERAL__LOG_LEVEL`)
    /// overwrite config values.
    #[arg(short, long)]
    config: PathBuf,
    /// Host identifier (8 characters). Keep this argument persistent for this instance of Goral
    /// to properly identify your apps running at this host.
    /// It should be unique among all your hosts where Gorals observe your apps
    /// as in the case of the same spreadsheet used for several hosts the host id allows
    /// to separate sheets with data coming from different hosts.
    /// If you move your app to another machine and want to keep on using the same
    /// sheets and charts, you just reuse that host id.
    #[arg(short, long)]
    id: String,
    /// Enable JSON log format
    #[arg(short, long)]
    json: bool,
}

async fn start(args: DaemonArgs) -> Result<(), String> {
    let config = Configuration::load(&args.config.display().to_string())?;

    let level = LevelFilter::from_level(config.general.log_level);
    let filter = EnvFilter::new("")
        .add_directive(level.into())
        .add_directive(
            // to prevent logging oauth2 credentials
            "yup_oauth2=info"
                .parse()
                .expect("assert: tracing directive is properly set for yup_oauth2"),
        );

    let (json, plain) = if args.json {
        (
            Some(
                tracing_subscriber::fmt::layer()
                    .with_target(true)
                    .with_line_number(true)
                    .with_file(true)
                    .with_ansi(true)
                    .with_thread_names(true)
                    .json(),
            ),
            None,
        )
    } else if level == Level::INFO {
        (
            None,
            Some(
                tracing_subscriber::fmt::layer()
                    .with_target(false)
                    .with_line_number(false)
                    .with_file(false)
                    .with_ansi(true)
                    .with_thread_names(true),
            ),
        )
    } else {
        (
            None,
            Some(
                tracing_subscriber::fmt::layer()
                    .with_target(true)
                    .with_line_number(true)
                    .with_file(true)
                    .with_ansi(true)
                    .with_thread_names(true),
            ),
        )
    };

    tracing_subscriber::registry()
        .with(filter)
        .with(json)
        .with(plain)
        .init();

    let graceful_shutdown_timeout = config.general.graceful_timeout_secs;
    let (project_id, auth) =
        get_google_auth(&config.general.service_account_credentials_path).await;
    let (tx, rx) = setup_general_messenger_channel();
    let sheets_api = SpreadsheetAPI::new(auth, tx.clone());
    let storage = Arc::new(Storage::new(args.id.to_string(), sheets_api));
    let shared = Shared::new(tx.clone());

    let messengers = collect_messengers(&config);
    let truncation_check = config.check_truncation_limits();
    let mut services = collect_services(config, shared, messengers, rx);

    let (shutdown, _) = broadcast::channel(1);
    let mut tasks = Vec::with_capacity(services.len());
    while let Some(mut service) = services.pop() {
        let storage = storage.clone();
        let shutdown_receiver = shutdown.subscribe();
        let messenger = service.messenger();
        tasks.push(tokio::spawn(async move {
            let log = AppendableLog::new(
                storage,
                service.spreadsheet_id().to_string(),
                service.name().to_string(),
                messenger,
                service.truncate_at(),
            );
            service.run(log, shutdown_receiver).await
        }));
    }

    let goral = try_join_all(tasks);
    tokio::pin!(goral);
    welcome(tx.clone(), project_id, truncation_check).await;
    tracing::info!("{APP_NAME} started with pid {}", process::id());

    tokio::select! {
        biased;

        _ = async { signal::ctrl_c().await.expect("failed to listen for Ctrl+C event") } => {
            let msg = format!("{APP_NAME} has received `Ctrl+C` signal, will try to gracefully shutdown within {graceful_shutdown_timeout} secs");
            tracing::warn!("{}", msg.as_str());
            tx.try_warn(msg);
        }
        _ = async { sigterm().await.expect("failed to listen for Sigterm event") } => {
            let msg = format!("{APP_NAME} has received SIGTERM signal, will try to gracefully shutdown within {graceful_shutdown_timeout} secs");
            tracing::warn!("{}", msg.as_str());
            tx.try_warn(msg);
        }
        res = &mut goral => {
            tracing::error!("main thread terminated unexpectedly: {:?}", res);
            std::process::exit(1);
        }
    }
    shutdown
        .send(graceful_shutdown_timeout)
        .expect("assert: services should run when shutdown signal is sent");

    tokio::select! {
        _ = tokio::time::sleep(Duration::from_secs(graceful_shutdown_timeout.into())) => {
            tracing::error!("{} couldn't gracefully shutdown", APP_NAME);
        },
        _ = &mut goral => {
            tracing::info!("{} has gracefully shutdowned", APP_NAME);
        }
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), String> {
    panic::set_hook(Box::new(|panic_info| {
        let base_message = format!(
            "\nCould you please open an issue https://github.com/semplico/goral/issues with `Bug` label? Thank you for using {APP_NAME}!"
        );
        if let Some(s) = panic_info.payload().downcast_ref::<&str>() {
            if s.starts_with("assert:") {
                println!(
                    "key assumption about {APP_NAME} behaviour is violated: {s:?}{base_message}"
                );
            } else {
                println!("Unexpected error happened: {panic_info}");
            }
        } else {
            println!("Unexpected error happened: {panic_info}");
        }
    }));
    let cli = Cli::parse();
    match (cli.command, cli.daemon) {
        (Some(Command::Check(args)), _) => {
            let config = args.config.display().to_string();
            let report = check::run(&config, args.id.as_deref(), args.online).await;
            print!("{report}");
            std::process::exit(report.has_errors().into());
        }
        (None, Some(args)) => start(args).await?,
        (None, None) => unreachable!("assert: clap requires arguments without a subcommand"),
    }
    // in case we collect logs from stdin - there is no way to cancel the underlying blocking thread
    // so after the shutdown (which ensures proper termination) we exit the whole process
    // main body function is enclosed with braces to run destructors as the `exit` aborts immediately
    std::process::exit(0);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn daemon_arguments() {
        let cli = Cli::try_parse_from(["goral", "-c", "c.toml", "--id", "host", "--json"]).unwrap();
        assert!(cli.command.is_none());
        let args = cli.daemon.unwrap();
        assert_eq!(args.config, PathBuf::from("c.toml"));
        assert_eq!(args.id, "host");
        assert!(args.json);

        assert!(Cli::try_parse_from(["goral"]).is_err());
        assert!(Cli::try_parse_from(["goral", "--json"]).is_err());
        assert!(Cli::try_parse_from(["goral", "-c", "c.toml"]).is_err());
        assert!(Cli::try_parse_from(["goral", "--id", "host"]).is_err());
    }

    #[test]
    fn check_arguments() {
        let cli = Cli::try_parse_from(["goral", "check", "-c", "c.toml"]).unwrap();
        let Some(Command::Check(args)) = cli.command else {
            panic!("check subcommand is expected")
        };
        assert_eq!(args.config, PathBuf::from("c.toml"));
        assert_eq!(args.id, None);
        assert!(!args.online);

        assert!(Cli::try_parse_from(["goral", "check"]).is_err());
        assert!(Cli::try_parse_from(["goral", "-c", "c.toml", "check"]).is_err());
    }
}
