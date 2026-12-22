mod generation;
mod install;
#[path = "../../shared/liveness.rs"]
mod liveness;
#[path = "../../shared/retired_env.rs"]
mod retired_env;
mod supervisor;

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use anyhow::{Context as _, Result, anyhow};
use clap::{Parser, Subcommand};
use kymo_local_runtime_core::artifacts::{SupportedTarget, for_target};
use kymo_local_runtime_core::manifest::RuntimeManifest;
use kymo_local_runtime_core::paths::{
    RuntimePaths, private_dir_exists, validate_confined_regular_file, validate_private_dir,
};
use serde::Serialize;

#[derive(Debug, Parser)]
#[command(name = "kymo", version, about = "Manage the kymo local runtime")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Download and verify the pinned database runtime.
    Install,
    /// Start the local database and server stack if it is not running.
    Start,
    /// Install if needed, start if stopped, and return current client endpoints.
    Ensure {
        #[arg(long)]
        json: bool,
        /// Protect a local InitRun endpoint handoff until this exact id is acknowledged.
        #[arg(long, hide = true)]
        init_hold_id: Option<uuid::Uuid>,
    },
    /// Start the stack, hold it for browser startup, and open the dashboard, a project, or a run.
    Open {
        project_id: Option<String>,
        run_id: Option<String>,
        /// Refuse to open if the durable installation identity changed.
        #[arg(long, hide = true)]
        expected_installation_uuid: Option<uuid::Uuid>,
        /// Print the URL without invoking the operating-system browser helper.
        #[arg(long)]
        no_browser: bool,
    },
    /// Stop the local stack through component-native shutdown paths.
    Stop {
        /// Hold the stack stopped for a backup or restore until interrupted.
        #[arg(long)]
        hold: bool,
    },
    /// Show the pinned dashboard and CDN ports, or replace them while the stack is stopped.
    Ports {
        #[arg(long, requires = "cdn")]
        dashboard: Option<u16>,
        #[arg(long, requires = "dashboard")]
        cdn: Option<u16>,
    },
    /// Report installed runtime state without changing it.
    Status {
        #[arg(long)]
        json: bool,
    },
    /// Validate the local installation without changing it.
    Doctor {
        #[arg(long)]
        json: bool,
    },
    #[command(name = "__supervise", hide = true)]
    Supervise,
}

#[derive(Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum StatusState {
    NotInstalled,
    Invalid,
    Stopped,
    Starting,
    Running,
    Stopping,
    /// Stopped after a failure; the reason is diagnostic and the next start retries.
    Degraded,
}

#[derive(Debug, Serialize)]
struct StatusOutput {
    state: StatusState,
    manifest: Option<RuntimeManifest>,
    detail: String,
}

#[derive(Debug, Serialize)]
struct DoctorOutput {
    healthy: bool,
    checks: Vec<DoctorCheck>,
}

#[derive(Debug, Serialize)]
struct DoctorCheck {
    name: &'static str,
    healthy: bool,
    detail: String,
}

impl DoctorCheck {
    /// A healthy check shows `detail`, a failed one its error.
    fn new<T>(name: &'static str, result: &Result<T>, detail: impl std::fmt::Display) -> Self {
        Self {
            name,
            healthy: result.is_ok(),
            detail: match result {
                Ok(_) => detail.to_string(),
                Err(error) => format!("{error:#}"),
            },
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    match run(Cli::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> Result<()> {
    supervisor::close_inherited_descriptors_on_exec()?;
    validate_environment_namespace()?;
    let paths = RuntimePaths::discover()?;
    match cli.command {
        Command::Install => {
            let manifest = install::install(&paths).await?;
            println!(
                "installed local database runtime for {}",
                manifest.installation_uuid
            );
        }
        Command::Start => {
            let output = supervisor::ensure_running(&paths, None, None).await?;
            println!("local stack is ready at {}", output.dashboard_origin);
        }
        Command::Ensure { json, init_hold_id } => {
            let output = supervisor::ensure_running(&paths, init_hold_id, None).await?;
            if json {
                println!("{}", serde_json::to_string_pretty(&output)?);
            } else {
                println!("local stack is ready at {}", output.dashboard_origin);
            }
        }
        Command::Open {
            project_id,
            run_id,
            expected_installation_uuid,
            no_browser,
        } => {
            if let Some(expected) = expected_installation_uuid {
                let artifacts = for_target(SupportedTarget::current()?)?;
                let manifest = RuntimeManifest::read_validated(
                    &paths,
                    &artifacts,
                    env!("CARGO_PKG_VERSION"),
                )
                .context(
                    "the expected local installation is unavailable; refusing to install a replacement",
                )?;
                anyhow::ensure!(
                    manifest.installation_uuid == expected,
                    "local kymo installation identity changed; refusing to open the dashboard"
                );
            }
            let output =
                supervisor::ensure_running(&paths, None, Some(uuid::Uuid::new_v4())).await?;
            if let Some(expected) = expected_installation_uuid {
                anyhow::ensure!(
                    output.installation_uuid == expected,
                    "local kymo installation identity changed; refusing to open the dashboard"
                );
            }
            let mut url = output.dashboard_origin;
            for segment in [project_id, run_id].into_iter().flatten() {
                url.push('/');
                url.push_str(&encode_path_segment(&segment));
            }
            // Print first: on a headless server the URL is the useful result and a browser helper may be missing.
            println!("{url}");
            if !no_browser && let Err(error) = launch_browser(&url) {
                eprintln!("warning: could not open a browser ({error:#}); open {url} yourself");
            }
        }
        Command::Stop { hold } => supervisor::stop(&paths, hold).await?,
        Command::Ports { dashboard, cdn } => {
            if let (Some(dashboard), Some(cdn)) = (dashboard, cdn) {
                supervisor::set_browser_ports(&paths, dashboard, cdn)?;
            }
            let artifacts = for_target(SupportedTarget::current()?)?;
            let manifest =
                RuntimeManifest::read_validated(&paths, &artifacts, env!("CARGO_PKG_VERSION"))?;
            println!("dashboard: http://127.0.0.1:{}", manifest.dashboard_port);
            println!("CDN: http://127.0.0.1:{}", manifest.cdn_port);
        }
        Command::Status { json } => print_status(status(&paths), json)?,
        Command::Doctor { json } => {
            let output = doctor(&paths)?;
            let healthy = output.healthy;
            print_doctor(output, json)?;
            anyhow::ensure!(healthy, "local runtime has failed checks");
        }
        Command::Supervise => supervisor::run(&paths).await?,
    }
    Ok(())
}

fn validate_environment_namespace() -> Result<()> {
    for (legacy_name, canonical_name) in retired_env::RETIRED_LOCAL_ENV
        .iter()
        .chain(retired_env::RETIRED_HOSTED_ENV)
    {
        anyhow::ensure!(
            std::env::var_os(legacy_name).is_none(),
            "{legacy_name} is no longer supported; use {canonical_name}"
        );
    }
    anyhow::ensure!(
        std::env::var_os("MKDB2_RUN_REAPER_INTERVAL_SECONDS").is_none(),
        "MKDB2_RUN_REAPER_INTERVAL_SECONDS is no longer supported; remove it (the production cadence is fixed at one hour)"
    );
    anyhow::ensure!(
        std::env::var_os("KYMO_RUN_REAPER_INTERVAL_SECONDS").is_none(),
        "KYMO_RUN_REAPER_INTERVAL_SECONDS is not supported; remove it (the production cadence is fixed at one hour)"
    );
    Ok(())
}

fn encode_path_segment(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            encoded.push(char::from(byte));
        } else {
            use std::fmt::Write as _;
            write!(&mut encoded, "%{byte:02X}").expect("writing to a String cannot fail");
        }
    }
    encoded
}

fn launch_browser(url: &str) -> Result<()> {
    #[cfg(target_os = "macos")]
    let command = "open";
    #[cfg(target_os = "linux")]
    let command = "xdg-open";
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    anyhow::bail!("browser launch is unsupported on this platform");

    // Detached, with no inherited output: some xdg-open setups run the browser in the foreground, and a browser holding our stdout or stderr would keep the caller waiting until it exits.
    std::process::Command::new(command)
        .arg(url)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .with_context(|| format!("launch browser with {command}"))?;
    Ok(())
}

fn status(paths: &RuntimePaths) -> StatusOutput {
    inspect_status(paths).unwrap_or_else(|error| StatusOutput {
        state: StatusState::Invalid,
        manifest: None,
        detail: format!("runtime state is invalid: {error:#}"),
    })
}

fn inspect_status(paths: &RuntimePaths) -> Result<StatusOutput> {
    let artifacts = for_target(SupportedTarget::current()?)?;
    let data = private_dir_exists(&paths.data)?;
    let state = private_dir_exists(&paths.state)?;
    // The user may delete the cache at any time, and an uninstall may leave it.
    private_dir_exists(&paths.cache)?;
    if !data && !state {
        return Ok(StatusOutput {
            state: StatusState::NotInstalled,
            manifest: None,
            detail: "local runtime is not installed; run `kymo install`".to_owned(),
        });
    }
    anyhow::ensure!(
        data && state,
        "managed runtime roots are only partially present"
    );
    let manifest =
        RuntimeManifest::read_optional_validated(paths, &artifacts, env!("CARGO_PKG_VERSION"))?
            .context(
                "partial installation has no manifest; run `kymo doctor` before resuming with `kymo install`",
            )?;
    for binary in [
        paths.postgresql_binary(&manifest.postgresql.version),
        paths.clickhouse_binary(&manifest.clickhouse.version),
    ] {
        anyhow::ensure!(
            std::fs::symlink_metadata(&binary).is_ok_and(|metadata| metadata.is_file()),
            "installed binary is missing or non-regular: {}",
            binary.display()
        );
    }
    let (state, detail) = runtime_state(paths, &manifest);
    Ok(StatusOutput {
        state,
        manifest: Some(manifest),
        detail,
    })
}

fn runtime_state(paths: &RuntimePaths, manifest: &RuntimeManifest) -> (StatusState, String) {
    if let Some(running) = &manifest.running {
        let live = running
            .processes()
            .iter()
            .filter(|identity| supervisor::recorded_process_alive(identity))
            .count();
        return match live {
            4 => (
                StatusState::Running,
                format!("local stack is running at {}", running.dashboard_addr),
            ),
            0 => (
                StatusState::Degraded,
                "the recorded local stack exited; the next start recovers it".to_owned(),
            ),
            _ if supervisor::lock_is_held(&paths.start_gate()) => {
                (StatusState::Stopping, "local stack is stopping".to_owned())
            }
            _ => (
                StatusState::Invalid,
                "the recorded local stack is only partly running; run `kymo doctor`".to_owned(),
            ),
        };
    }
    if let Some(launching) = &manifest.launching {
        // The launching supervisor holds the runtime lock; a free lock means that launch was interrupted.
        return if !supervisor::lock_is_held(&paths.runtime_lock()) {
            (
                StatusState::Degraded,
                "a launch was interrupted; the next start retries once its processes are gone"
                    .to_owned(),
            )
        } else if supervisor::launch_is_overdue(launching) {
            (
                StatusState::Invalid,
                "a launch has not finished within its time budget; its supervisor is holding a component it could not stop. Run `kymo doctor`"
                    .to_owned(),
            )
        } else {
            (StatusState::Starting, "local stack is starting".to_owned())
        };
    }
    match &manifest.degraded_reason {
        Some(reason) => (
            StatusState::Degraded,
            format!("local stack stopped after a failure: {reason}; the next start retries"),
        ),
        None if supervisor::lock_is_held(&paths.start_gate()) => (
            StatusState::Stopped,
            "local stack is stopped and held by `kymo stop` or a start in progress".to_owned(),
        ),
        None => (
            StatusState::Stopped,
            "database artifacts are installed and the local stack is stopped".to_owned(),
        ),
    }
}

fn doctor(paths: &RuntimePaths) -> Result<DoctorOutput> {
    let artifacts = for_target(SupportedTarget::current()?)?;
    let platform = install::check_clickhouse_cpu();
    let data_root = validate_private_dir(&paths.data);
    let state_root = validate_private_dir(&paths.state);
    let cache_root = private_dir_exists(&paths.cache);
    let manifest = if data_root.is_ok() && state_root.is_ok() {
        RuntimeManifest::read_validated(paths, &artifacts, env!("CARGO_PKG_VERSION"))
    } else {
        Err(anyhow!("skipped because a managed root is unsafe"))
    };
    let mut checks = vec![
        DoctorCheck::new(
            "platform",
            &platform,
            format_args!(
                "{}-{} is supported",
                std::env::consts::OS,
                std::env::consts::ARCH
            ),
        ),
        DoctorCheck::new("data-root", &data_root, paths.data.display()),
        DoctorCheck::new("state-root", &state_root, paths.state.display()),
        DoctorCheck::new(
            "cache-root",
            &cache_root,
            format_args!(
                "{}{}",
                paths.cache.display(),
                match cache_root {
                    Ok(false) => " is absent and will be recreated on demand",
                    _ => "",
                }
            ),
        ),
        DoctorCheck::new("manifest-identity", &manifest, paths.manifest().display()),
    ];
    if let Ok(manifest) = &manifest {
        // Check the recorded builds even when replacements are pending.
        let postgres = &manifest.postgresql;
        let clickhouse = &manifest.clickhouse;
        checks.push(doctor_binary(
            "postgresql-binary",
            paths,
            paths.postgresql_binary(&postgres.version),
            |binary| install::validate_postgresql(binary, &postgres.version),
        ));
        checks.push(doctor_binary(
            "clickhouse-binary",
            paths,
            paths.clickhouse_binary(&clickhouse.version),
            |binary| install::validate_clickhouse(binary, clickhouse.installed_sha256.as_deref()),
        ));
        let replacements = manifest
            .predecessors(&artifacts)
            .map(|(recorded, catalog)| {
                format!(
                    "{} {} with {}",
                    catalog.product, recorded.version, catalog.version
                )
            })
            .collect::<Vec<_>>()
            .join(" and ");
        if !replacements.is_empty() {
            checks.push(DoctorCheck {
                name: "database-builds",
                healthy: platform.is_ok(),
                detail: if platform.is_ok() {
                    format!("the next start that can install will try to replace {replacements}")
                } else {
                    format!("this host cannot replace {replacements}")
                },
            });
        }
    }
    let runtime = status(paths);
    checks.push(DoctorCheck {
        name: "runtime-state",
        healthy: matches!(
            runtime.state,
            StatusState::Stopped
                | StatusState::Starting
                | StatusState::Running
                | StatusState::Stopping
        ),
        detail: runtime.detail,
    });
    Ok(DoctorOutput {
        healthy: checks.iter().all(|check| check.healthy),
        checks,
    })
}

fn doctor_binary(
    name: &'static str,
    paths: &RuntimePaths,
    binary: PathBuf,
    validate: impl FnOnce(&Path) -> Result<()>,
) -> DoctorCheck {
    let result =
        validate_confined_regular_file(&paths.state, &binary).and_then(|()| validate(&binary));
    DoctorCheck::new(name, &result, binary.display())
}

fn print_status(output: StatusOutput, json: bool) -> Result<()> {
    if json {
        println!("{}", serde_json::to_string_pretty(&output)?);
    } else {
        println!("{}", output.detail);
        if let Some(manifest) = output.manifest {
            println!("installation: {}", manifest.installation_uuid);
            println!("PostgreSQL: {}", manifest.postgresql.version);
            println!("ClickHouse: {}", manifest.clickhouse.version);
        }
    }
    Ok(())
}

fn print_doctor(output: DoctorOutput, json: bool) -> Result<()> {
    if json {
        println!("{}", serde_json::to_string_pretty(&output)?);
    } else {
        for check in output.checks {
            println!(
                "{} {:<20} {}",
                if check.healthy { "ok" } else { "FAIL" },
                check.name,
                check.detail
            );
        }
    }
    Ok(())
}

/// A child forked by a concurrent test briefly shares every open file description, including another test's lock file, so tests that spawn processes and tests that observe lock files take turns.
#[cfg(test)]
pub(crate) fn serialize_process_test() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    /// A stopped installation with a valid manifest but no binaries yet.
    pub(super) fn installed_paths() -> (tempfile::TempDir, RuntimePaths, RuntimeManifest) {
        let temporary = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::under(temporary.path().join("kymo")).unwrap();
        paths.prepare().unwrap();
        let artifacts = for_target(SupportedTarget::current().unwrap()).unwrap();
        let installation_uuid =
            kymo_local_runtime_core::manifest::initialize_installation_uuid(&paths).unwrap();
        let manifest = RuntimeManifest::installed(
            &artifacts,
            installation_uuid,
            env!("CARGO_PKG_VERSION"),
            40_001,
            40_002,
        );
        manifest.write_atomic(&paths.manifest()).unwrap();
        (temporary, paths, manifest)
    }

    #[test]
    fn browser_route_segments_are_utf8_percent_encoded() {
        assert_eq!(encode_path_segment("plain-._~"), "plain-._~");
        assert_eq!(
            encode_path_segment("project/one π"),
            "project%2Fone%20%CF%80"
        );
    }

    #[test]
    fn open_accepts_identities_equal_to_option_names_after_double_dash() {
        let expected = "11111111-1111-4111-8111-111111111111";
        let cli = Cli::try_parse_from([
            "kymo",
            "open",
            "--expected-installation-uuid",
            expected,
            "--",
            "--no-browser",
            "--expected-installation-uuid",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Command::Open {
                project_id: Some(project_id),
                run_id: Some(run_id),
                expected_installation_uuid: Some(installation_uuid),
                no_browser: false,
            } if project_id == "--no-browser"
                && run_id == "--expected-installation-uuid"
                && installation_uuid.to_string() == expected
        ));
    }

    #[test]
    fn open_takes_the_dashboard_a_project_or_a_run() {
        let parse = |args: &[&str]| match Cli::try_parse_from(["kymo", "open"].iter().chain(args))
            .unwrap()
            .command
        {
            Command::Open {
                project_id,
                run_id,
                no_browser,
                ..
            } => (project_id, run_id, no_browser),
            _ => unreachable!(),
        };
        let owned = |value: &str| Some(value.to_owned());
        assert_eq!(parse(&[]), (None, None, false));
        assert_eq!(parse(&["--no-browser"]), (None, None, true));
        assert_eq!(parse(&["demo"]), (owned("demo"), None, false));
        assert_eq!(
            parse(&["demo", "--no-browser"]),
            (owned("demo"), None, true)
        );
        assert_eq!(
            parse(&["--no-browser", "demo", "first run"]),
            (owned("demo"), owned("first run"), true)
        );
        assert_eq!(
            parse(&["demo", "first run", "--no-browser"]),
            (owned("demo"), owned("first run"), true)
        );
        assert!(Cli::try_parse_from(["kymo", "open", "a", "b", "c"]).is_err());
        // A mistyped flag is an error, not a project named after it; names starting with a hyphen go after `--`.
        assert!(Cli::try_parse_from(["kymo", "open", "--no-browsr"]).is_err());
        assert!(Cli::try_parse_from(["kymo", "open", "demo", "--no-browsr"]).is_err());
    }

    #[test]
    fn status_distinguishes_missing_and_invalid_installations() {
        let temporary = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::under(temporary.path().join("kymo")).unwrap();
        assert_eq!(status(&paths).state, StatusState::NotInstalled);
        assert!(!paths.data.exists());

        paths.prepare().unwrap();
        assert_eq!(status(&paths).state, StatusState::Invalid);
        std::fs::write(paths.manifest(), b"invalid manifest").unwrap();
        assert_eq!(status(&paths).state, StatusState::Invalid);

        std::fs::remove_file(paths.manifest()).unwrap();
        std::os::unix::fs::symlink("missing", paths.manifest()).unwrap();
        assert_eq!(status(&paths).state, StatusState::Invalid);

        // An uninstall may leave the cache.
        std::fs::remove_dir_all(&paths.state).unwrap();
        assert_eq!(status(&paths).state, StatusState::Invalid);
        std::fs::remove_dir_all(&paths.data).unwrap();
        assert_eq!(status(&paths).state, StatusState::NotInstalled);
    }

    #[test]
    fn doctor_does_not_execute_binaries_beneath_an_unsafe_root() {
        let _serial = serialize_process_test();
        let (_temporary, paths, manifest) = installed_paths();
        // Doctor executes postgres --version and hashes ClickHouse.
        let postgres = paths.postgresql_binary(&manifest.postgresql.version);
        let marker = postgres.with_extension("executed");
        std::fs::create_dir_all(postgres.parent().unwrap()).unwrap();
        std::fs::write(&postgres, "#!/bin/sh\n: > \"$0.executed\"\n").unwrap();
        std::fs::set_permissions(&postgres, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::set_permissions(&paths.state, std::fs::Permissions::from_mode(0o755)).unwrap();

        let output = doctor(&paths).unwrap();
        assert!(!output.healthy);
        assert!(!marker.exists());
        assert!(
            output
                .checks
                .iter()
                .any(|check| check.name == "manifest-identity" && check.detail.contains("skipped"))
        );
        std::fs::set_permissions(&paths.state, std::fs::Permissions::from_mode(0o700)).unwrap();
        doctor(&paths).unwrap();
        assert!(marker.exists());
    }

    #[test]
    fn runtime_state_reports_starting_and_recoverable_failures() {
        let _serial = serialize_process_test();
        let (_temporary, paths, mut manifest) = installed_paths();
        assert_eq!(runtime_state(&paths, &manifest).0, StatusState::Stopped);

        manifest.degraded_reason = Some("ClickHouse exited unexpectedly".to_owned());
        let (state, detail) = runtime_state(&paths, &manifest);
        assert_eq!(state, StatusState::Degraded);
        assert!(detail.contains("next start retries"));

        manifest.launching = Some(kymo_local_runtime_core::manifest::LaunchIntent {
            supervisor: kymo_local_runtime_core::manifest::ProcessIdentity {
                pid: std::process::id(),
                owner_uid: 0,
                executable: std::env::current_exe().unwrap(),
                start_identity: String::new(),
                stable_start_identity: None,
            },
            started_at_unix_ms: supervisor::unix_time_ms(),
            child_process_groups: Vec::new(),
            child_start_identities: Default::default(),
        });
        assert_eq!(runtime_state(&paths, &manifest).0, StatusState::Degraded);
        assert!(!paths.runtime_lock().exists());
        let lock = supervisor::acquire_runtime_lock(&paths).unwrap();
        assert_eq!(runtime_state(&paths, &manifest).0, StatusState::Starting);
        manifest.launching.as_mut().unwrap().started_at_unix_ms = 0;
        assert_eq!(runtime_state(&paths, &manifest).0, StatusState::Invalid);
        // A concurrent status probe does not count as a supervisor.
        fs2::FileExt::try_lock_shared(&lock).unwrap();
        assert_eq!(runtime_state(&paths, &manifest).0, StatusState::Degraded);
    }

    #[test]
    fn status_requires_both_binaries_but_allows_a_missing_cache() {
        let _serial = serialize_process_test();
        let (_temporary, paths, manifest) = installed_paths();
        for binary in [
            paths.postgresql_binary(&manifest.postgresql.version),
            paths.clickhouse_binary(&manifest.clickhouse.version),
        ] {
            assert_eq!(status(&paths).state, StatusState::Invalid);
            kymo_local_runtime_core::paths::ensure_private_dir(binary.parent().unwrap()).unwrap();
            std::fs::write(binary, b"placeholder").unwrap();
        }
        assert_eq!(status(&paths).state, StatusState::Stopped);

        std::fs::remove_dir_all(&paths.cache).unwrap();
        assert_eq!(status(&paths).state, StatusState::Stopped);
        let output = doctor(&paths).unwrap();
        let cache = output
            .checks
            .iter()
            .find(|check| check.name == "cache-root")
            .unwrap();
        assert!(cache.healthy);
        assert!(cache.detail.contains("recreated on demand"));
        assert!(!paths.start_gate().exists());

        std::os::unix::fs::symlink("missing", &paths.cache).unwrap();
        assert_eq!(status(&paths).state, StatusState::Invalid);
        assert!(
            doctor(&paths)
                .unwrap()
                .checks
                .iter()
                .any(|check| check.name == "cache-root" && !check.healthy)
        );
    }
}
