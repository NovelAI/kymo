use std::fs::{File, OpenOptions};
use std::io::{BufReader, Read, Seek, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use flate2::read::GzDecoder;
use fs2::FileExt;
use kymo_local_runtime_core::artifacts::{
    ArchiveFormat, Artifact, SupportedTarget, TargetArtifacts, for_target,
};
use kymo_local_runtime_core::manifest::{
    RuntimeManifest, allocate_browser_ports, initialize_installation_uuid,
};
use kymo_local_runtime_core::paths::{
    RuntimePaths, ensure_private_dir, sync_dir, validate_confined_regular_file,
    validate_private_file,
};
use ring::digest;
use tar::Archive;

// A replacement delays both start and `kymo stop`. Only downloads yield to the timeout.
const REPLACEMENT_BUDGET: Duration = if cfg!(test) {
    Duration::from_secs(1)
} else {
    Duration::from_secs(120)
};
// Free space a replacement leaves the databases. Tests replace stand-ins of a few bytes, whatever the disk holds.
const REPLACEMENT_HEADROOM: u64 = if cfg!(test) { 0 } else { 1 << 30 };
// Bounds each read, the response headers included, so a stalled server fails the install instead of hanging it.
const DOWNLOAD_IDLE_TIMEOUT: Duration = if cfg!(test) {
    Duration::from_secs(3)
} else {
    Duration::from_secs(60)
};

pub(crate) async fn install(paths: &RuntimePaths) -> Result<RuntimeManifest> {
    let artifacts = for_target(SupportedTarget::current()?)?;
    let _install_lock = prepare_and_lock_installation(paths)?;
    let _runtime_lock = crate::supervisor::acquire_runtime_lock(paths)?;
    let manifest = install_without_fallback(paths, &artifacts).await?;
    remove_unused_artifacts(paths, &manifest, &artifacts);
    Ok(manifest)
}

pub(crate) async fn ensure_installed(
    paths: &RuntimePaths,
    artifacts: &TargetArtifacts,
    allow_install: bool,
) -> Result<()> {
    const NOT_INSTALLED: &str = "local database artifacts are not installed; run `kymo install`";
    // Refuse before creating anything.
    ensure!(allow_install || paths.manifest().exists(), NOT_INSTALLED);
    let _install_lock = prepare_and_lock_installation(paths)?;
    // Recorded builds that are in place run as they are; a start replaces predecessors.
    if let Some(manifest) =
        RuntimeManifest::read_optional_validated(paths, artifacts, env!("CARGO_PKG_VERSION"))?
        && installed_files_present(paths, &manifest)?
    {
        return Ok(());
    }
    ensure!(allow_install, NOT_INSTALLED);
    let _runtime_lock = crate::supervisor::acquire_runtime_lock(paths)?;
    install_without_fallback(paths, artifacts).await?;
    Ok(())
}

/// Explicit install or missing builds. Recheck the manifest under the runtime lock, since a concurrent start may have changed it while we checked the files.
async fn install_without_fallback(
    paths: &RuntimePaths,
    artifacts: &TargetArtifacts,
) -> Result<RuntimeManifest> {
    check_clickhouse_cpu()?;
    let mut existing =
        RuntimeManifest::read_optional_validated(paths, artifacts, env!("CARGO_PKG_VERSION"))?;
    if let Some(manifest) = &mut existing {
        crate::supervisor::clear_stopped_remnants(paths, manifest)?;
    }
    install_and_publish(paths, artifacts, existing.as_ref()).await
}

/// The caller has already validated and stopped `recorded` under the runtime lock. On failure, run those builds and resume the download at the next start.
pub(crate) async fn replace_predecessors(
    paths: &RuntimePaths,
    artifacts: &TargetArtifacts,
    recorded: RuntimeManifest,
) -> RuntimeManifest {
    let replaced = async {
        // Report an unsupported CPU before suggesting the user free space.
        check_clickhouse_cpu()?;
        require_free_space(paths, replacement_space(paths, artifacts))?;
        let install = install_and_publish(paths, artifacts, Some(&recorded));
        match tokio::time::timeout(REPLACEMENT_BUDGET, install).await {
            Ok(installed) => installed,
            Err(_) => bail!(
                "download exceeded {REPLACEMENT_BUDGET:?}. The next start resumes it. \
                 Run `kymo stop` then `kymo install` to resume without a time limit."
            ),
        }
    }
    .await;
    // Delete the archives of the builds it installed. `recorded` keeps the replaced builds until the next start.
    remove_unused_artifacts(paths, &recorded, artifacts);
    replaced.unwrap_or_else(|error| {
        eprintln!("warning: keeping the installed databases; replacing them failed: {error:#}");
        recorded
    })
}

/// The catalog builds still to install.
fn missing_builds<'a>(
    paths: &RuntimePaths,
    artifacts: &'a TargetArtifacts,
) -> impl Iterator<Item = &'a Artifact> {
    let postgres = &artifacts.postgresql;
    let clickhouse = &artifacts.clickhouse;
    [
        (postgres, paths.postgresql_binary(&postgres.version)),
        (clickhouse, paths.clickhouse_binary(&clickhouse.version)),
    ]
    .into_iter()
    .filter_map(|(artifact, binary)| (!binary.is_file()).then_some(artifact))
}

/// Reserve the remaining download and five archive sizes for expansion (macOS ClickHouse grows 4.8×), plus headroom for the databases.
fn replacement_space(paths: &RuntimePaths, artifacts: &TargetArtifacts) -> u64 {
    let mut needed = REPLACEMENT_HEADROOM;
    for artifact in missing_builds(paths, artifacts) {
        let downloaded = download_paths(paths, artifact)
            .iter()
            .find_map(|path| path.metadata().ok())
            .map_or(0, |metadata| metadata.len());
        needed += (6 * artifact.archive_size).saturating_sub(downloaded);
    }
    needed
}

fn require_free_space(paths: &RuntimePaths, needed: u64) -> Result<()> {
    for root in [&paths.data, &paths.state, &paths.cache] {
        let free = fs2::available_space(root)
            .with_context(|| format!("measure free space beside {}", root.display()))?;
        ensure!(
            free >= needed,
            "replacement needs {} MiB free on {}, which has {} MiB available",
            needed.div_ceil(1 << 20),
            root.display(),
            free >> 20
        );
    }
    Ok(())
}

pub(crate) fn local_install_allowed() -> Result<bool> {
    let value = std::env::var_os("KYMO_LOCAL_NO_INSTALL").unwrap_or_default();
    match value.to_string_lossy().trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(false),
        "0" | "false" | "no" | "off" | "" => Ok(true),
        value => bail!(
            "KYMO_LOCAL_NO_INSTALL must be one of 1/true/yes/on or 0/false/no/off, got {value:?}"
        ),
    }
}

fn prepare_and_lock_installation(paths: &RuntimePaths) -> Result<File> {
    paths.prepare()?;
    let lock = crate::supervisor::open_lock_file(&paths.install_lock())?;
    lock.lock_exclusive()
        .context("lock local-runtime installation")?;
    Ok(lock)
}

fn installed_files_present(paths: &RuntimePaths, manifest: &RuntimeManifest) -> Result<bool> {
    for binary in [
        paths.postgresql_binary(&manifest.postgresql.version),
        paths.clickhouse_binary(&manifest.clickhouse.version),
    ] {
        if !binary.is_file() {
            return Ok(false);
        }
        validate_confined_regular_file(&paths.state, &binary)?;
    }
    Ok(true)
}

/// Publish both builds together under the runtime lock, before either database starts.
async fn install_and_publish(
    paths: &RuntimePaths,
    artifacts: &TargetArtifacts,
    existing: Option<&RuntimeManifest>,
) -> Result<RuntimeManifest> {
    let (installation_uuid, dashboard_port, cdn_port) = match existing {
        Some(m) => (m.installation_uuid, m.dashboard_port, m.cdn_port),
        None => {
            let uuid = initialize_installation_uuid(paths)?;
            let (dashboard, cdn) = allocate_browser_ports(uuid)?;
            (uuid, dashboard, cdn)
        }
    };
    install_postgresql(paths, &artifacts.postgresql).await?;
    if paths.postgresql_data().join("PG_VERSION").exists() {
        check_postgresql_data(paths, &artifacts.postgresql.version)?;
    }
    install_clickhouse(paths, &artifacts.clickhouse).await?;
    // Make both activations durable before a manifest names them.
    for directory in paths.build_directories() {
        sync_dir(&directory)?;
    }
    let mut manifest = RuntimeManifest::installed(
        artifacts,
        installation_uuid,
        env!("CARGO_PKG_VERSION"),
        dashboard_port,
        cdn_port,
    );
    manifest.degraded_reason = existing.and_then(|m| m.degraded_reason.clone());
    manifest.write_atomic(&paths.manifest())?;
    Ok(manifest)
}

/// Under the runtime lock, delete everything but the recorded and catalog builds and the downloads of builds still to install: old builds, stale downloads and stale staging.
/// A restore whose builds are gone downloads them again.
/// Cleanup is best effort. The next start retries failed deletions and any lost in a crash.
pub(crate) fn remove_unused_artifacts(
    paths: &RuntimePaths,
    recorded: &RuntimeManifest,
    artifacts: &TargetArtifacts,
) {
    let mut kept = vec![
        paths.postgresql_dir(&recorded.postgresql.version),
        paths.postgresql_dir(&artifacts.postgresql.version),
        paths.clickhouse_dir(&recorded.clickhouse.version),
        paths.clickhouse_dir(&artifacts.clickhouse.version),
    ];
    for artifact in missing_builds(paths, artifacts) {
        kept.extend(download_paths(paths, artifact));
    }
    let remove = |directory: PathBuf| -> Result<()> {
        for entry in std::fs::read_dir(&directory)? {
            let entry = entry?;
            let path = entry.path();
            if kept.contains(&path) {
                continue;
            }
            if entry.file_type()?.is_dir() {
                std::fs::remove_dir_all(&path)
            } else {
                std::fs::remove_file(&path)
            }
            .with_context(|| format!("remove {}", path.display()))?;
        }
        Ok(())
    };
    for directory in std::iter::once(paths.downloads()).chain(paths.build_directories()) {
        if let Err(error) = remove(directory) {
            eprintln!("warning: could not delete unused artifacts: {error:#}");
        }
    }
}

/// The verified archive and the partial download. The partial is keyed by digest, so bytes of another release's asset with the same name are never resumed.
fn download_paths(paths: &RuntimePaths, artifact: &Artifact) -> [PathBuf; 2] {
    let archive = paths.downloads().join(&artifact.filename);
    let partial = paths.downloads().join(format!(
        ".{}.{}.partial",
        artifact.filename, artifact.sha256
    ));
    [archive, partial]
}

/// ClickHouse's x86 builds target x86-64-v3 (with PCLMULQDQ) since 26.6 and may die of an illegal instruction anywhere on an older CPU, even after `--version` ran.
pub(crate) fn check_clickhouse_cpu() -> Result<()> {
    #[cfg(target_arch = "x86_64")]
    {
        use std::arch::is_x86_feature_detected as has;
        let features = [
            ("SSE3", has!("sse3")),
            ("SSSE3", has!("ssse3")),
            ("SSE4.1", has!("sse4.1")),
            ("SSE4.2", has!("sse4.2")),
            ("POPCNT", has!("popcnt")),
            ("CMPXCHG16B", has!("cmpxchg16b")),
            ("AVX", has!("avx")),
            ("AVX2", has!("avx2")),
            ("BMI1", has!("bmi1")),
            ("BMI2", has!("bmi2")),
            ("F16C", has!("f16c")),
            ("FMA", has!("fma")),
            ("LZCNT", has!("lzcnt")),
            ("MOVBE", has!("movbe")),
            ("PCLMULQDQ", has!("pclmulqdq")),
        ];
        let missing = features
            .into_iter()
            .filter_map(|(name, present)| (!present).then_some(name))
            .collect::<Vec<_>>();
        ensure!(
            missing.is_empty(),
            "ClickHouse needs an x86-64-v3 CPU with PCLMULQDQ; this one lacks {} (in a virtual machine, give it the host's CPU model)",
            missing.join(", ")
        );
    }
    Ok(())
}

async fn install_postgresql(paths: &RuntimePaths, artifact: &Artifact) -> Result<()> {
    let binary = paths.postgresql_binary(&artifact.version);
    if binary.is_file() {
        validate_confined_regular_file(&paths.state, &binary)?;
        return validate_postgresql(&binary, &artifact.version);
    }
    let archive = download_verified(paths, artifact).await?;
    // The archive's release workflow already checked its contents, macOS signatures included (`postgresql/check.py`), and the digest pins them.
    stage_and_activate(&paths.postgresql_dir(&artifact.version), |staged| {
        extract_tree(&archive, staged)?;
        validate_postgresql(&staged.join("bin/postgres"), &artifact.version)
    })
}

async fn install_clickhouse(paths: &RuntimePaths, artifact: &Artifact) -> Result<()> {
    let binary = paths.clickhouse_binary(&artifact.version);
    if binary.is_file() {
        validate_confined_regular_file(&paths.state, &binary)?;
        return validate_clickhouse(&binary, artifact.installed_sha256.as_deref());
    }
    let archive = download_verified(paths, artifact).await?;
    stage_and_activate(&paths.clickhouse_dir(&artifact.version), |staged| {
        let candidate = staged.join("clickhouse");
        match artifact.format {
            ArchiveFormat::Executable => std::fs::copy(&archive, &candidate)
                .map(|_| ())
                .context("copy ClickHouse executable")?,
            ArchiveFormat::TarGzClickhouse => extract_clickhouse(&archive, &candidate)?,
            ArchiveFormat::TarGzTree => bail!("unexpected ClickHouse archive format"),
        }
        std::fs::set_permissions(&candidate, std::fs::Permissions::from_mode(0o755))?;
        // Probe the build before publishing. On macOS the first run also expands the stub in place, so check the installed digest afterwards.
        eprintln!("checking {} {}", artifact.product, artifact.version);
        check_version(artifact.product, &candidate, &artifact.version)?;
        validate_clickhouse(&candidate, artifact.installed_sha256.as_deref())?;
        File::open(&candidate)?.sync_all()?;
        sync_dir(staged)
    })
}

async fn download_verified(paths: &RuntimePaths, artifact: &Artifact) -> Result<PathBuf> {
    let [destination, partial] = download_paths(paths, artifact);
    if destination.exists() {
        validate_private_file(&destination)?;
        if sha256(&destination)? == artifact.sha256 {
            return Ok(destination);
        }
        std::fs::remove_file(&destination).context("remove invalid cached archive")?;
    }
    // Resume whatever an earlier attempt left: the digest check below covers the whole file. The descriptor that writes also syncs, since a reopened one can miss delayed write errors.
    let mut file = OpenOptions::new()
        .read(true)
        .append(true)
        .create(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&partial)
        .context("open partial artifact download")?;
    let mut received = file.metadata()?.len();
    if received < artifact.archive_size {
        let mut request = reqwest::Client::builder()
            .user_agent("kymo-local-runtime")
            .connect_timeout(Duration::from_secs(10))
            .read_timeout(DOWNLOAD_IDLE_TIMEOUT)
            .build()?
            .get(&artifact.url);
        if received == 0 {
            eprintln!("downloading {} {}", artifact.product, artifact.version);
        } else {
            eprintln!(
                "resuming the download of {} {} at {received} bytes",
                artifact.product, artifact.version
            );
            request = request.header(reqwest::header::RANGE, format!("bytes={received}-"));
        }
        let mut response = request
            .send()
            .await
            .with_context(|| format!("download {}", artifact.url))?;
        // A server that ignores the range sends the whole archive.
        let start = match response.status() {
            reqwest::StatusCode::OK => 0,
            reqwest::StatusCode::PARTIAL_CONTENT if received > 0 => received,
            status => bail!("unexpected response {status} to {}", artifact.url),
        };
        if let Some(length) = response.content_length() {
            let expected = artifact.archive_size - start;
            ensure!(
                length == expected,
                "download length mismatch before transfer: expected {expected}, got {length}"
            );
        }
        file.set_len(start)?;
        received = start;
        while let Some(chunk) = response.chunk().await.context("read artifact response")? {
            let size = chunk.len() as u64;
            ensure!(
                size <= artifact.archive_size - received,
                "download exceeded expected size {}",
                artifact.archive_size
            );
            received += size;
            file.write_all(&chunk)
                .map_err(|error| drop_partial_if_out_of_space(&partial, error))
                .context("write artifact download")?;
        }
        ensure!(
            received == artifact.archive_size,
            "download length mismatch: expected {}, got {received}",
            artifact.archive_size
        );
    }
    file.rewind()?;
    let actual = sha256_of(&mut file)?;
    if actual != artifact.sha256 {
        std::fs::remove_file(&partial).context("remove invalid download")?;
        bail!(
            "{} SHA-256 mismatch: expected {}, got {actual}",
            artifact.filename,
            artifact.sha256
        );
    }
    file.sync_all()
        .map_err(|error| drop_partial_if_out_of_space(&partial, error))
        .context("sync verified download")?;
    std::fs::rename(&partial, &destination).context("publish verified download")?;
    sync_dir(&paths.downloads())?;
    eprintln!("verified {} ({received} bytes)", artifact.filename);
    Ok(destination)
}

/// On a full disk or quota, give the space back before the recorded stack starts.
fn drop_partial_if_out_of_space(partial: &Path, error: std::io::Error) -> std::io::Error {
    use std::io::ErrorKind::{QuotaExceeded, StorageFull};
    if matches!(error.kind(), StorageFull | QuotaExceeded) {
        let _ = std::fs::remove_file(partial);
    }
    error
}

fn extract_clickhouse(archive: &Path, destination: &Path) -> Result<()> {
    let decoder = GzDecoder::new(BufReader::new(File::open(archive)?));
    for entry in Archive::new(decoder).entries()? {
        let mut entry = entry?;
        if entry.header().entry_type().is_file() && entry.path()?.ends_with("usr/bin/clickhouse") {
            let mut output = File::create_new(destination)?;
            std::io::copy(&mut entry, &mut output)?;
            return Ok(output.sync_all()?);
        }
    }
    bail!("archive has no usr/bin/clickhouse")
}

/// Extract the archive's one root directory as `destination`, which exists and is empty.
fn extract_tree(archive: &Path, destination: &Path) -> Result<()> {
    let confined = |path: &Path| {
        path.components()
            .all(|component| matches!(component, Component::Normal(_)))
    };
    let decoder = GzDecoder::new(BufReader::new(File::open(archive)?));
    for entry in Archive::new(decoder).entries()? {
        let mut entry = entry?;
        let path = entry.path()?.into_owned();
        ensure!(confined(&path), "unsafe archive path {}", path.display());
        let output = destination.join(path.components().skip(1).collect::<PathBuf>());
        let kind = entry.header().entry_type();
        if kind.is_dir() {
            std::fs::create_dir_all(&output)?;
            continue;
        }
        std::fs::create_dir_all(output.parent().context("archive entry has no parent")?)?;
        if kind.is_file() {
            let mut file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .mode(entry.header().mode()? & 0o755)
                .open(&output)?;
            std::io::copy(&mut entry, &mut file)?;
            // A reopened descriptor can miss delayed write errors on the original writer.
            fsync(&file)?;
        } else if kind.is_symlink() {
            let target = entry
                .link_name()?
                .context("archive symlink has no target")?;
            ensure!(
                confined(&target),
                "unsafe archive symlink {}",
                path.display()
            );
            std::os::unix::fs::symlink(target, output)?;
        } else {
            bail!("unsupported archive entry {}", path.display());
        }
    }
    fsync_subdirectories(destination)?;
    sync_dir(destination)
}

fn fsync_subdirectories(directory: &Path) -> Result<()> {
    for entry in std::fs::read_dir(directory)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            fsync_subdirectories(&entry.path())?;
            fsync(&File::open(entry.path())?)?;
        }
    }
    Ok(())
}

/// On macOS `File::sync_all` also flushes the drive's whole cache, about 5 ms each time: over 5 s for PostgreSQL's 1,300 files. Hand each file and directory to the drive with this, then flush once with a final `sync_dir`.
fn fsync(file: &File) -> std::io::Result<()> {
    match unsafe { libc::fsync(file.as_raw_fd()) } {
        0 => Ok(()),
        _ => Err(std::io::Error::last_os_error()),
    }
}

/// Build an artifact in `.installing`, then rename it to `destination` beside it. A failure takes its staging with it: up to a gigabyte, perhaps on a disk that just filled up.
fn stage_and_activate(destination: &Path, build: impl FnOnce(&Path) -> Result<()>) -> Result<()> {
    let staging = destination.with_file_name(".installing");
    // What a killed attempt or a killed cleanup left: the caller found no binary in `destination`.
    for leftover in [staging.as_path(), destination] {
        if leftover.exists() {
            std::fs::remove_dir_all(leftover)
                .with_context(|| format!("remove incomplete {}", leftover.display()))?;
        }
    }
    ensure_private_dir(&staging)?;
    let activated = build(&staging).and_then(|()| {
        std::fs::rename(&staging, destination)
            .with_context(|| format!("activate artifact {}", destination.display()))
    });
    if activated.is_err() {
        // The next attempt, or the next start's cleanup, retries a removal that fails.
        let _ = std::fs::remove_dir_all(&staging);
    }
    activated
}

fn sha256(path: &Path) -> Result<String> {
    sha256_of(File::open(path)?)
}

/// The hexadecimal SHA-256. `ring` uses Apple Silicon's SHA instructions, which `sha2` 0.10 leaves off: 0.5 s instead of 3 s for ClickHouse's 948 MB.
pub(crate) fn sha256_of(mut reader: impl Read) -> Result<String> {
    let mut context = digest::Context::new(&digest::SHA256);
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let read = reader.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        context.update(&buffer[..read]);
    }
    let digest = context.finish();
    Ok(digest.as_ref().iter().map(|b| format!("{b:02x}")).collect())
}

/// `postgres -C` reads the cluster's control file and configuration as a start does, without starting a server: a build that cannot open the cluster is never recorded. It reads the control file only for a runtime-computed parameter such as `data_checksums`; recheck that when moving PostgreSQL releases.
fn check_postgresql_data(paths: &RuntimePaths, version: &str) -> Result<()> {
    run_in_stack_environment(
        std::process::Command::new(paths.postgresql_binary(version))
            .args(["-C", "data_checksums", "-D"])
            .arg(paths.postgresql_data()),
    )
    .with_context(|| format!("PostgreSQL {version} cannot open the existing data directory"))?;
    Ok(())
}

pub(crate) fn validate_postgresql(binary: &Path, expected_version: &str) -> Result<()> {
    // PostgreSQL reports major.minor; catalog versions append a build number.
    let release = expected_version
        .rsplit_once('.')
        .map_or(expected_version, |(release, _build)| release);
    check_version("PostgreSQL", binary, release)
}

/// `postgres (PostgreSQL) 17.11` and `ClickHouse local version 26.11.24.18 (official build).` both print the release as a word.
fn check_version(product: &str, binary: &Path, release: &str) -> Result<()> {
    let version = run_in_stack_environment(std::process::Command::new(binary).arg("--version"))
        .with_context(|| format!("{product} version check failed"))?;
    ensure!(
        version.split_whitespace().any(|word| word == release),
        "unexpected {product} version: {}",
        version.trim()
    );
    Ok(())
}

/// Run a database program with the stack's environment, so a library path set only in the caller cannot make a build look runnable; returns its standard output.
fn run_in_stack_environment(command: &mut std::process::Command) -> Result<String> {
    let program = Path::new(command.get_program()).display().to_string();
    let output = command
        .env_clear()
        .envs(crate::supervisor::stack_environment())
        .output()
        .with_context(|| format!("execute {program}"))?;
    ensure!(
        output.status.success(),
        "{program} failed ({}): {}",
        output.status,
        String::from_utf8_lossy(&output.stderr).trim()
    );
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

/// The digest covers the macOS build's embedded signature, which is ad hoc (no certificate to check), so `codesign` would add nothing.
pub(crate) fn validate_clickhouse(binary: &Path, installed_sha256: Option<&str>) -> Result<()> {
    let mode = std::fs::metadata(binary)
        .with_context(|| format!("stat {}", binary.display()))?
        .permissions()
        .mode();
    ensure!(
        mode & 0o100 != 0,
        "installed ClickHouse binary is not owner-executable"
    );
    let expected = installed_sha256.context("ClickHouse installed digest is not frozen")?;
    let actual = sha256(binary)?;
    ensure!(
        actual == expected,
        "installed ClickHouse SHA-256 mismatch: expected {expected}, got {actual}"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn no_install_mode_does_not_create_a_partial_installation() {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("kymo");
        let paths = RuntimePaths::under(root.clone()).unwrap();
        let artifacts = for_target(SupportedTarget::current().unwrap()).unwrap();
        let error = ensure_installed(&paths, &artifacts, false)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("kymo install"));
        assert!(!root.exists());
    }

    /// `tree` as a gzipped tar with one root directory.
    fn tar_gz(tree: &Path) -> Vec<u8> {
        let encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        let mut bundle = tar::Builder::new(encoder);
        bundle.follow_symlinks(false);
        bundle.append_dir_all("package", tree).unwrap();
        bundle.into_inner().unwrap().finish().unwrap()
    }

    #[test]
    fn clickhouse_extraction_takes_only_the_binary() {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().canonicalize().unwrap();
        let (tree, archive, output) = (root.join("tree"), root.join("tgz"), root.join("out"));
        write_executable(&tree.join("usr/share/clickhouse"), b"completion");
        std::fs::write(&archive, tar_gz(&tree)).unwrap();
        extract_clickhouse(&archive, &output).unwrap_err();
        write_executable(&tree.join("usr/bin/clickhouse"), b"binary");
        std::fs::write(&archive, tar_gz(&tree)).unwrap();
        extract_clickhouse(&archive, &output).unwrap();
        assert_eq!(std::fs::read(output).unwrap(), b"binary");
    }

    #[test]
    fn sha256_streams_file_contents() {
        let temporary = tempfile::tempdir().unwrap();
        let path = temporary.path().join("asset");
        std::fs::write(&path, b"mkdb2").unwrap();
        assert_eq!(
            sha256(&path).unwrap(),
            "14c72fb25a63b925622e3b5c21b0f17fd38e9db64148d676af6cc8ba9fc450a7"
        );
    }

    #[test]
    fn clickhouse_validation_requires_owner_execute_permission() {
        let temporary = tempfile::tempdir().unwrap();
        let binary = temporary.path().join("clickhouse");
        std::fs::write(&binary, b"clickhouse").unwrap();
        let digest = sha256(&binary).unwrap();

        std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o600)).unwrap();
        let error = validate_clickhouse(&binary, Some(&digest)).unwrap_err();
        assert!(error.to_string().contains("not owner-executable"));

        std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o700)).unwrap();
        validate_clickhouse(&binary, Some(&digest)).unwrap();
    }

    #[test]
    fn a_server_that_never_answers_fails_the_download() {
        // Until the client hangs up.
        let (url, server) = serve_request(|stream| assert_eq!(stream.read(&mut [0]).unwrap(), 0));

        let temporary = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::under(temporary.path().join("kymo")).unwrap();
        paths.prepare().unwrap();
        let mut artifact = installed_artifacts().postgresql;
        artifact.url = url;

        let error = block_on(download_verified(&paths, &artifact)).unwrap_err();
        assert!(format!("{error:#}").contains("timed out"), "{error:#}");
        server.join().unwrap();
    }

    /// Run `respond` once the full request head has arrived. Joining returns the head for assertions.
    fn serve_request(
        respond: impl FnOnce(&mut std::net::TcpStream) + Send + 'static,
    ) -> (String, std::thread::JoinHandle<String>) {
        let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = Vec::new();
            let mut buffer = [0_u8; 1024];
            while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                let read = stream.read(&mut buffer).unwrap();
                assert!(read > 0, "the request ended before its headers");
                request.extend_from_slice(&buffer[..read]);
            }
            respond(&mut stream);
            String::from_utf8_lossy(&request).to_ascii_lowercase()
        });
        (format!("http://127.0.0.1:{port}/archive"), server)
    }

    #[tokio::test]
    async fn downloads_resume_or_start_over() {
        let serve_once = |response: &'static [u8]| {
            serve_request(move |stream| stream.write_all(response).unwrap())
        };
        let temporary = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::under(temporary.path().join("kymo")).unwrap();
        paths.prepare().unwrap();
        // The five bytes `exact`.
        let artifact = |url: &str| Artifact {
            product: "test",
            version: "1".to_owned(),
            filename: "archive".to_owned(),
            url: url.to_owned(),
            archive_size: 5,
            sha256: "fa79d4746c21cd960a17b92db8976ddef95a7e20b590721f8e0fa7847a05e486".to_owned(),
            installed_sha256: None,
            format: ArchiveFormat::Executable,
        };
        let [archive, partial] = download_paths(&paths, &artifact(""));
        let download = async |url: &str| {
            let _ = std::fs::remove_file(&archive);
            download_verified(&paths, &artifact(url))
                .await
                .map(|path| std::fs::read(path).unwrap())
        };
        let whole = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nexact";
        let rest =
            b"HTTP/1.1 206 Partial Content\r\nContent-Length: 2\r\nConnection: close\r\n\r\nct";

        // A chunked response needs no length.
        let (url, server) = serve_once(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n5\r\nexact\r\n0\r\n\r\n",
        );
        assert_eq!(download(&url).await.unwrap(), b"exact");
        server.join().unwrap();
        // A response cut short keeps what arrived, and the next request resumes it.
        let (url, server) =
            serve_once(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nexa");
        download(&url).await.unwrap_err();
        server.join().unwrap();
        assert_eq!(std::fs::read(&partial).unwrap(), b"exa");
        let (url, server) = serve_once(rest);
        assert_eq!(download(&url).await.unwrap(), b"exact");
        assert!(server.join().unwrap().contains("range: bytes=3-"));
        // A complete verified partial is published without a request.
        write_download(&partial, b"exact");
        assert_eq!(download("").await.unwrap(), b"exact");
        // An empty one, left by an attempt that failed before its first bytes, starts over.
        write_download(&partial, b"");
        let (url, server) = serve_once(whole);
        assert_eq!(download(&url).await.unwrap(), b"exact");
        assert!(!server.join().unwrap().contains("range:"));
        // A failed resume must leave the prefix intact, even if the server ignores the range.
        write_download(&partial, b"exa");
        for response in [
            b"HTTP/1.1 503 Unavailable\r\n\r\n".as_slice(),
            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nct",
        ] {
            let (url, server) = serve_once(response);
            download(&url).await.unwrap_err();
            assert!(server.join().unwrap().contains("range: bytes=3-"));
            assert_eq!(std::fs::read(&partial).unwrap(), b"exa");
        }
        // A server that ignores the range sends the whole archive.
        let (url, server) = serve_once(whole);
        assert_eq!(download(&url).await.unwrap(), b"exact");
        assert!(server.join().unwrap().contains("range: bytes=3-"));
        // A complete partial that does not verify is removed, with no request, for the next attempt to start over.
        write_download(&partial, b"wrong");
        let error = download("").await.unwrap_err();
        assert!(error.to_string().contains("SHA-256 mismatch"), "{error:#}");
        assert!(!partial.exists());
        // A resumed download that does not verify is removed, for the next attempt to start over.
        write_download(&partial, b"exb");
        let (url, server) = serve_once(rest);
        let error = download(&url).await.unwrap_err();
        assert!(error.to_string().contains("SHA-256 mismatch"), "{error:#}");
        server.join().unwrap();
        assert!(!partial.exists());
    }

    #[test]
    fn tree_extraction_strips_the_root_and_keeps_links_and_owner_permissions() {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().canonicalize().unwrap();
        let (tree, archive, output) = (root.join("tree"), root.join("tgz"), root.join("out"));
        write_executable(&tree.join("bin/postgres"), b"postgres");
        std::fs::create_dir(tree.join("lib")).unwrap();
        std::os::unix::fs::symlink("libpq.5.dylib", tree.join("lib/libpq.dylib")).unwrap();
        std::fs::write(&archive, tar_gz(&tree)).unwrap();

        std::fs::create_dir(&output).unwrap();
        extract_tree(&archive, &output).unwrap();
        let binary = output.join("bin/postgres");
        assert_eq!(std::fs::read(&binary).unwrap(), b"postgres");
        // A private umask can remove the archive's group and other permissions, but nothing adds any.
        let mode = binary.metadata().unwrap().permissions().mode();
        assert_eq!(mode & 0o700, 0o700);
        assert_eq!(mode & 0o7777, mode & 0o755);
        assert_eq!(
            std::fs::read_link(output.join("lib/libpq.dylib")).unwrap(),
            Path::new("libpq.5.dylib")
        );
    }

    const FAKE_CLICKHOUSE: &[u8] = b"#!/bin/sh\n";

    fn write_executable(path: &Path, contents: &[u8]) {
        ensure_private_dir(path.parent().unwrap()).unwrap();
        std::fs::write(path, contents).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    fn fake_postgres(release: &str) -> Vec<u8> {
        format!("#!/bin/sh\necho 'postgres (PostgreSQL) {release}'\n").into_bytes()
    }

    /// The catalog an installation was made from, with stand-in executables.
    fn installed_artifacts() -> TargetArtifacts {
        let artifact = |product, version: &str, filename: &str, format| Artifact {
            product,
            version: version.to_owned(),
            filename: filename.to_owned(),
            url: String::new(),
            archive_size: 1,
            sha256: "0".repeat(64),
            installed_sha256: None,
            format,
        };
        let mut clickhouse = artifact(
            "ClickHouse",
            "25.3.14.14",
            "clickhouse-test",
            ArchiveFormat::Executable,
        );
        clickhouse.installed_sha256 = Some(sha256_of(FAKE_CLICKHOUSE).unwrap());
        TargetArtifacts {
            postgresql: artifact(
                "PostgreSQL",
                "17.10.0",
                "postgresql-17.10.0-test.tar.gz",
                ArchiveFormat::TarGzTree,
            ),
            clickhouse,
        }
    }

    fn block_on<T>(future: impl std::future::Future<Output = T>) -> T {
        tokio::runtime::Runtime::new().unwrap().block_on(future)
    }

    /// A stopped installation made by an older launcher from `installed_artifacts`, in a directory that lasts as long as its guard.
    fn install_stand_in() -> (
        tempfile::TempDir,
        RuntimePaths,
        TargetArtifacts,
        RuntimeManifest,
    ) {
        let temporary = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::under(temporary.path().join("kymo")).unwrap();
        let artifacts = installed_artifacts();
        let _lock = prepare_and_lock_installation(&paths).unwrap();
        write_executable(
            &paths.postgresql_binary(&artifacts.postgresql.version),
            &fake_postgres("17.10"),
        );
        write_executable(
            &paths.clickhouse_binary(&artifacts.clickhouse.version),
            FAKE_CLICKHOUSE,
        );
        let installation_uuid = initialize_installation_uuid(&paths).unwrap();
        ensure_private_dir(&paths.postgresql_data()).unwrap();
        std::fs::write(paths.postgresql_data().join("PG_VERSION"), b"17\n").unwrap();
        let manifest = RuntimeManifest::installed(
            &artifacts,
            installation_uuid,
            "0.0.0-older",
            40_001,
            40_002,
        );
        manifest.write_atomic(&paths.manifest()).unwrap();
        (temporary, paths, artifacts, manifest)
    }

    #[test]
    fn a_recorded_predecessor_build_is_left_for_the_start_to_replace() {
        let _serial = crate::serialize_process_test();
        let (_temporary, paths, installed, recorded) = install_stand_in();
        let next = cached_postgresql_replacement(&paths, &installed, &fake_postgres("17.11"));

        for allow_install in [true, false] {
            // The user may have deleted the cache, which the replacement downloads to.
            std::fs::remove_dir_all(&paths.cache).unwrap();
            block_on(ensure_installed(&paths, &next, allow_install)).unwrap();
            assert!(paths.downloads().is_dir());
        }
        assert_eq!(RuntimeManifest::read(&paths.manifest()).unwrap(), recorded);
        assert!(!paths.postgresql_dir("17.11.0").exists());
    }

    fn write_download(path: &Path, contents: &[u8]) {
        std::fs::write(path, contents).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }

    /// A later catalog whose PostgreSQL build is already downloaded.
    fn cached_postgresql_replacement(
        paths: &RuntimePaths,
        installed: &TargetArtifacts,
        postgres: &[u8],
    ) -> TargetArtifacts {
        let temporary = tempfile::tempdir().unwrap();
        let tree = temporary.path().canonicalize().unwrap();
        write_executable(&tree.join("bin/postgres"), postgres);
        let archive = tar_gz(&tree);
        let mut next = installed.clone();
        next.postgresql.version = "17.11.0".to_owned();
        next.postgresql.filename = "postgresql-17.11.0-test.tar.gz".to_owned();
        next.postgresql.archive_size = archive.len() as u64;
        next.postgresql.sha256 = sha256_of(archive.as_slice()).unwrap();
        write_download(&download_paths(paths, &next.postgresql)[0], &archive);
        next
    }

    #[test]
    fn a_recorded_build_whose_files_are_gone_needs_an_install() {
        let _serial = crate::serialize_process_test();
        let (_temporary, paths, installed, _) = install_stand_in();
        let next = cached_postgresql_replacement(&paths, &installed, &fake_postgres("17.11"));
        std::fs::remove_dir_all(paths.postgresql_dir("17.10.0")).unwrap();

        let error = block_on(ensure_installed(&paths, &next, false)).unwrap_err();
        assert!(error.to_string().contains("kymo install"), "{error:#}");
        block_on(ensure_installed(&paths, &next, true)).unwrap();
        let restored = RuntimeManifest::read(&paths.manifest()).unwrap();
        assert_eq!(restored.postgresql, next.postgresql.identity());
        assert!(paths.postgresql_binary("17.11.0").is_file());
    }

    /// A later catalog whose ClickHouse build, the executable `clickhouse`, is already downloaded.
    fn cached_clickhouse_replacement(
        paths: &RuntimePaths,
        installed: &TargetArtifacts,
        clickhouse: &[u8],
    ) -> TargetArtifacts {
        let mut next = installed.clone();
        next.clickhouse.version = "26.11.24.18".to_owned();
        next.clickhouse.filename = "clickhouse-next-test".to_owned();
        next.clickhouse.archive_size = clickhouse.len() as u64;
        next.clickhouse.sha256 = sha256_of(clickhouse).unwrap();
        // Running the stand-in does not rewrite it, as the macOS asset's first run does.
        next.clickhouse.installed_sha256 = Some(next.clickhouse.sha256.clone());
        write_download(&download_paths(paths, &next.clickhouse)[0], clickhouse);
        next
    }

    const FAKE_CLICKHOUSE_26_11: &[u8] =
        b"#!/bin/sh\necho 'ClickHouse local version 26.11.24.18 (official build).'\n";

    #[test]
    fn predecessor_builds_are_replaced_by_the_catalog_builds() {
        let _serial = crate::serialize_process_test();
        let (_temporary, paths, installed, recorded) = install_stand_in();
        let next = cached_clickhouse_replacement(
            &paths,
            &cached_postgresql_replacement(&paths, &installed, &fake_postgres("17.11")),
            FAKE_CLICKHOUSE_26_11,
        );
        // The first attempt installs PostgreSQL, then finds its ClickHouse download damaged.
        let [archive, partial] = download_paths(&paths, &next.clickhouse);
        std::fs::remove_file(archive).unwrap();
        write_download(&partial, &[0; FAKE_CLICKHOUSE_26_11.len()]);
        let no_downloads = || std::fs::read_dir(paths.downloads()).unwrap().count() == 0;
        let manifest = block_on(replace_predecessors(&paths, &next, recorded.clone()));
        assert_eq!(manifest, recorded);
        // It keeps the PostgreSQL build but not its archive, so the next attempt needs only ClickHouse.
        assert!(paths.postgresql_binary("17.11.0").is_file());
        assert!(no_downloads());
        write_download(&partial, FAKE_CLICKHOUSE_26_11);

        let manifest = block_on(replace_predecessors(&paths, &next, recorded.clone()));
        assert_eq!(manifest.postgresql, next.postgresql.identity());
        assert_eq!(manifest.clickhouse, next.clickhouse.identity());
        assert_eq!(manifest.installation_uuid, recorded.installation_uuid);
        assert_eq!(
            (manifest.dashboard_port, manifest.cdn_port),
            (recorded.dashboard_port, recorded.cdn_port)
        );
        assert_eq!(manifest.launcher_version, env!("CARGO_PKG_VERSION"));
        assert_eq!(RuntimeManifest::read(&paths.manifest()).unwrap(), manifest);
        validate_postgresql(&paths.postgresql_binary("17.11.0"), "17.11.0").unwrap();
        assert!(paths.clickhouse_binary("26.11.24.18").is_file());
        // The replaced builds stay until the next start's cleanup, but no archive does.
        assert!(paths.postgresql_binary("17.10.0").is_file());
        assert!(paths.clickhouse_binary("25.3.14.14").is_file());
        assert!(no_downloads());
    }

    #[test]
    fn an_install_leaves_no_staging_and_clears_what_a_killed_one_left() {
        let _serial = crate::serialize_process_test();
        let (_temporary, paths, installed, recorded) = install_stand_in();
        let staging = paths.clickhouse_dir(".installing");
        let destination = paths.clickhouse_dir("26.11.24.18");

        let broken = cached_clickhouse_replacement(&paths, &installed, b"#!/bin/sh\nexit 1\n");
        let error = block_on(install_without_fallback(&paths, &broken)).unwrap_err();
        assert!(error.to_string().contains("ClickHouse version check"));
        assert_eq!(RuntimeManifest::read(&paths.manifest()).unwrap(), recorded);
        assert!(!staging.exists());
        // The verified archive stays for the next attempt.
        assert!(download_paths(&paths, &broken.clickhouse)[0].is_file());

        // An attempt killed while expanding and a cleanup killed while deleting each leave part of a build.
        for leftover in [&staging, &destination] {
            write_executable(&leftover.join("rest"), b"rest");
        }
        let next = cached_clickhouse_replacement(&paths, &installed, FAKE_CLICKHOUSE_26_11);
        let manifest = block_on(install_without_fallback(&paths, &next)).unwrap();
        assert_eq!(manifest.clickhouse, next.clickhouse.identity());
        assert!(!staging.exists());
        assert!(!destination.join("rest").exists());
    }

    #[test]
    fn cleanup_keeps_named_builds_and_the_downloads_of_missing_ones() {
        let (_temporary, paths, installed, recorded) = install_stand_in();
        let next = cached_clickhouse_replacement(&paths, &installed, FAKE_CLICKHOUSE);
        let downloads = paths.downloads();
        let [archive, resumable] = download_paths(&paths, &next.clickhouse);
        let stale_directories = [
            paths.clickhouse_dir("24.8.1.1"),
            // Left by an attempt that was killed.
            paths.clickhouse_dir(".installing"),
        ];
        let stale_files = [
            downloads.join("clickhouse-older-test"),
            downloads.join(".clickhouse-older-test.partial"),
            // Its build is installed. Older launchers kept it.
            downloads.join(&next.postgresql.filename),
        ];
        for path in &stale_directories {
            ensure_private_dir(path).unwrap();
        }
        for path in stale_files.iter().chain([&resumable]) {
            std::fs::write(path, b"bytes").unwrap();
        }

        // Before a replacement.
        remove_unused_artifacts(&paths, &recorded, &next);
        for path in stale_directories.iter().chain(&stale_files) {
            assert!(!path.exists(), "{}", path.display());
        }
        for path in [
            &paths.clickhouse_binary("25.3.14.14"),
            &paths.postgresql_binary("17.10.0"),
            &archive,
            &resumable,
        ] {
            assert!(path.exists(), "{}", path.display());
        }

        // At the start after one.
        write_executable(&paths.clickhouse_binary("26.11.24.18"), FAKE_CLICKHOUSE);
        let mut upgraded = recorded.clone();
        upgraded.clickhouse = next.clickhouse.identity();
        remove_unused_artifacts(&paths, &upgraded, &next);
        assert!(!archive.exists() && !resumable.exists());
        assert!(!paths.clickhouse_dir("25.3.14.14").exists());
        assert!(paths.clickhouse_binary("26.11.24.18").is_file());
    }

    #[test]
    fn a_replacement_needs_room_for_what_it_has_not_yet_installed() {
        let temporary = tempfile::tempdir().unwrap();
        let paths = RuntimePaths::under(temporary.path().join("kymo")).unwrap();
        paths.prepare().unwrap();
        let mut catalog = installed_artifacts();
        catalog.postgresql.archive_size = 100;
        catalog.clickhouse.archive_size = 1000;
        let space = || replacement_space(&paths, &catalog);
        assert_eq!(space(), 6600);
        // A cached archive still needs room to expand. An installed build needs none.
        write_download(&download_paths(&paths, &catalog.postgresql)[0], &[0; 100]);
        assert_eq!(space(), 6500);
        write_executable(&paths.postgresql_binary(&catalog.postgresql.version), b"pg");
        assert_eq!(space(), 6000);
        write_download(&download_paths(&paths, &catalog.clickhouse)[1], &[0; 400]);
        assert_eq!(space(), 5600);
        write_executable(&paths.clickhouse_binary(&catalog.clickhouse.version), b"ch");
        assert_eq!(space(), 0);

        require_free_space(&paths, 1).unwrap();
        let error = require_free_space(&paths, u64::MAX).unwrap_err();
        assert!(error.to_string().contains("MiB free"), "{error:#}");
    }

    #[test]
    fn failed_database_probes_keep_the_recorded_builds() {
        let _serial = crate::serialize_process_test();
        let (_temporary, paths, installed, recorded) = install_stand_in();
        let assert_kept = |next: &TargetArtifacts| {
            let manifest = block_on(replace_predecessors(&paths, next, recorded.clone()));
            assert_eq!(manifest, recorded);
            assert_eq!(RuntimeManifest::read(&paths.manifest()).unwrap(), recorded);
        };

        // PostgreSQL reports the right version but cannot open the data.
        let postgres = br#"#!/bin/sh
test "$1" = --version || exit 1
echo 'postgres (PostgreSQL) 17.11'
"#;
        assert_kept(&cached_postgresql_replacement(&paths, &installed, postgres));

        // The new ClickHouse cannot run on this host.
        assert_kept(&cached_clickhouse_replacement(
            &paths,
            &installed,
            b"#!/bin/sh\nexit 132\n",
        ));
    }

    #[test]
    fn a_download_past_the_budget_is_resumed_by_the_next_start() {
        let _serial = crate::serialize_process_test();
        let (_temporary, paths, installed, recorded) = install_stand_in();
        let mut next = cached_clickhouse_replacement(&paths, &installed, FAKE_CLICKHOUSE_26_11);
        let [archive, partial] = download_paths(&paths, &next.clickhouse);
        std::fs::remove_file(archive).unwrap();
        let (first, rest) = FAKE_CLICKHOUSE_26_11.split_at(10);

        let (url, server) = serve_request(move |stream| {
            let length = FAKE_CLICKHOUSE_26_11.len();
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Length: {length}\r\n\r\n"
            )
            .unwrap();
            stream.write_all(first).unwrap();
            // Past the budget but within the idle timeout, so only the budget can fail this response.
            std::thread::sleep(REPLACEMENT_BUDGET * 2);
            let _ = stream.write_all(rest);
        });
        next.clickhouse.url = url;
        let manifest = block_on(replace_predecessors(&paths, &next, recorded.clone()));
        assert_eq!(manifest, recorded);
        assert_eq!(RuntimeManifest::read(&paths.manifest()).unwrap(), recorded);
        server.join().unwrap();
        // The cleanup keeps what arrived.
        assert_eq!(std::fs::read(partial).unwrap(), first);

        let (url, server) = serve_request(move |stream| {
            let length = rest.len();
            write!(
                stream,
                "HTTP/1.1 206 Partial Content\r\nContent-Length: {length}\r\n\r\n"
            )
            .unwrap();
            stream.write_all(rest).unwrap();
        });
        next.clickhouse.url = url;
        let manifest = block_on(replace_predecessors(&paths, &next, recorded));
        assert_eq!(manifest.clickhouse, next.clickhouse.identity());
        assert!(server.join().unwrap().contains("range: bytes=10-"));
    }

    #[test]
    fn postgresql_version_check_matches_the_release_exactly_and_reports_loader_errors() {
        let _serial = crate::serialize_process_test();
        let temporary = tempfile::tempdir().unwrap();
        let binary = temporary
            .path()
            .canonicalize()
            .unwrap()
            .join("bin/postgres");
        write_executable(&binary, &fake_postgres("17.10"));
        validate_postgresql(&binary, "17.10.0").unwrap();
        validate_postgresql(&binary, "17.10.3").unwrap();
        for other in ["17.1.0", "17.100.0", "17.11.0", "18.10.0"] {
            assert!(validate_postgresql(&binary, other).is_err(), "{other}");
        }
        write_executable(
            &binary,
            b"#!/bin/sh\necho 'libxml2.so.2: cannot open shared object file' >&2\nexit 127\n",
        );
        let error = validate_postgresql(&binary, "17.10.0").unwrap_err();
        assert!(format!("{error:#}").contains("libxml2.so.2"), "{error:#}");
    }

    #[tokio::test]
    async fn existing_manifest_without_identity_does_not_mint_a_replacement() {
        let (_temporary, paths, _) = crate::tests::installed_paths();
        let artifacts = for_target(SupportedTarget::current().unwrap()).unwrap();
        std::fs::remove_file(paths.installation_id()).unwrap();

        assert!(ensure_installed(&paths, &artifacts, true).await.is_err());
        assert!(!paths.installation_id().exists());
    }
}
