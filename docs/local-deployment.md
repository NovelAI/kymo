# Local deployment for end users

Status: In progress

Linear: AI-1433

## Decision summary

Local mode runs the existing PostgreSQL 17, ClickHouse, and `kymo-server` implementations under one native launcher. It does not add SQLite, Docker Desktop, or a second metadata path. PostgreSQL preserves the production SQL and transaction semantics; ClickHouse remains the metric store.

The launcher downloads pinned database archives on first use, starts the stack on demand, and stops it after an hour without frontend or application activity. The Python worker parks while empty and wakes the stack only for pending delivery. A data-loss response for a rich mutation quarantines the affected spool as `.rejected`, reports the loss, and advances later ordered segments rather than retrying the rejected head forever.

The supported v1 targets are exactly:

- Linux x86-64 with an x86-64-v3 CPU (including AVX2, BMI2 and FMA) and PCLMULQDQ. ClickHouse's x86 builds have required these features since 26.6. A VM must expose them to the guest. QEMU's `qemu64` and Proxmox's default `x86-64-v2-AES` CPU models hide some of them.
- macOS arm64.

Linux arm64, Intel macOS, native Windows, and peer-reachable multi-user local mode are out of scope.

## Trust boundary

Local mode has the same trust philosophy as hosted mode: filesystem and network position are the boundary. Anyone who can read the installation's files or reach its loopback listeners is trusted to read the local dashboard data. The intended deployments are a personal laptop or an individual VPN server account. Cross-account defense on a shared workstation is not a product requirement.

Consequences:

- Dashboard HTTP and its WebSocket are unauthenticated on a loopback-only port.
- CDN GETs are unauthenticated on a second loopback-only origin, so passive resources can use ordinary `<img src>` and links.
- `kymo open` passes only a stable, non-secret URL to the operating-system browser helper. It adds a timed supervisor hold; there is no bootstrap token, per-tab session, renewal protocol, or authenticated-upgrade handshake.
- An open WebSocket counts as frontend presence and prevents idle shutdown; its close restarts the idle hour. The server pings every dashboard socket and closes a local one that has sent nothing for 60 seconds, so a peer that vanished without closing (a dropped SSH tunnel, a sleeping client) stops counting as present within about a minute.

The server bearer, supervisor and lifecycle credentials, private native/upload/control Unix sockets, per-generation rotation, strict managed-root validation, and pinned ClickHouse TLS remain as defense in depth and operational isolation. They prevent accidental misuse and port conflicts, not access by another process already inside the trusted boundary. Credentials are still redacted from normal logs and diagnostics. Both browser listeners answer only `Host: 127.0.0.1:<port>` or `localhost:<port>`, which cheaply refuses DNS-rebinding requests.

## Architecture

```text
kymo.init(mode="local")              kymo open [project [run]]
              |                                      |
              +----------- kymo ensure/open --------+
                                  |
                          launcher/supervisor
                   install, lock, recover, start,
                      monitor, idle, diagnose
                      /          |           \
             PostgreSQL 17   ClickHouse       kymo-server
             private UDS    pinned HTTPS    private UDS + loopback
                                             /                 \
                                  embedded dashboard       CDN GET origin
                                  + local WebSocket         content files
```

Hosted mode remains the default. Its `/grpc-ws` and `/grpc-ws2` framing, CDN upload/read behavior, Postgres path, and Kubernetes environment contract do not change. The local WebSocket uses the uncompressed `/grpc-ws` framing: compression gains nothing on loopback.

Local mode uses:

- Private Unix sockets for native gRPC, CDN upload, PostgreSQL, and supervisor control.
- One generated server bearer for native gRPC and upload, a supervisor bearer for the control socket, and a lifecycle credential for the server's `ShutdownLocal` and `GetActivity`.
- A generated ClickHouse password and certificate pinned by `kymo-server`; no plaintext ClickHouse listener.
- Two distinct, high, loopback-only browser ports persisted in `runtime.json` at installation.
- A release frontend bundle embedded in the local server.
- An allowlisted supervisor environment (home, locale, XDG paths, `KYMO_LOCAL_ROOT`), inherited by every child, so the stack behaves the same whichever process woke it.
- No caller descriptors in the stack: the launcher marks every descriptor above stderr close-on-exec before it starts anything, so the stack never holds its waker's pipes open (anything waiting for them to close, such as a parent's `join` or a shell pipeline, would otherwise wait until the stack stopped).

The dashboard and CDN ports are stable across idle stops and restarts. Startup binds the exact persisted ports before spawning children. A conflict fails with a diagnostic naming `kymo ports`; it never silently changes a printable run URL. The supervisor retains duplicate listener descriptors for the life of the stack.

## Distribution

Keep the Python client `kymo` as a universal pure-Python distribution and ship the native launcher and server as the platform wheel `kymo-local-runtime`, which the client's `local` extra pins to exactly the client's version. Release builds must never enable the CI-only `test-idle-timeout` feature.

ClickHouse is downloaded rather than placed in the wheel because its installed binary is roughly 950 MB on macOS and 730 MB on Linux and PyPI's ordinary wheel limit is 100 MB. The artifact catalog freezes target, URL, version, archive size, and archive digest, plus ClickHouse's installed digest (its macOS asset expands itself on first run). PostgreSQL is built from upstream source by `local-runtime/postgresql/build.sh` without optional libraries, so it needs only the C library at the wheel's floor (glibc 2.28, macOS 11.0) and the host's timezone database; the `postgresql` workflow checks that, smoke-tests it on bare AlmaLinux 8 and Ubuntu 26.04, and publishes it as an immutable release for the catalog to pin. PostgreSQL installs are validated by reported version; the workflow checks the macOS code signatures the archive digest then covers. Archives are streamed through bounded verified downloads and confined extraction. The supported runtime wheel must remain below 100 MB.

Build the local frontend with the same `dx bundle --release --cargo-args=--locked` path used by the hosted image, with the `local-runtime` feature selecting runtime endpoints. The wheel job consumes that release output and passes it to the server's `local-bundle` build feature. The bundle must contain `index.html`; local startup fails closed if it is absent.

## Offline frontend

Dashboard customization remains browser-local.

The local dashboard must make zero external requests. uPlot, Source Sans Pro, Source Code Pro, CSS, JavaScript, WASM, and generated wrapper files are vendored or produced by the release bundle. CI rejects external `src`, `href`, `url()`, and `@import` resources and rejects the hosted service hostname in the local WASM.

At runtime the server injects the persisted CDN origin as inert JSON in each embedded SPA shell response. This adds no configuration route or request. An embedded file's exact path serves the file, and any other path serves the SPA shell. Hosted nginx instead serves the shell to any request whose `Accept` names `text/html`, so only there can a run whose path equals a generated file's be reloaded. The local build validates the numeric-loopback CDN origin, opens its WebSocket at `/trash/_kymo-grpc-ws-local-v1` on `window.location`'s origin, and never contains a hosted endpoint in its reachable configuration. Hosted builds retain their existing fixed endpoint contract. The shell is `no-store`; other embedded files carry a content-hash ETag and revalidate, so reopening the dashboard does not re-download and recompile the WASM.

CDN content stays on the second origin, matching hosted isolation. Local CDN reads are `private, no-store` and `nosniff`; hosted reads retain `public, immutable`. Local CDN upload has no browser TCP route and remains on the authenticated private Unix socket. Raw resource IDs remain hosted-compatible lowercase `SHA256.ext` values with the append-only extension allowlist.

## Installation, commands, and user flow

The user-facing quickstart is the [kymo README](https://github.com/NovelAI/kymo#readme).

Supported commands for v1:

```text
kymo install
kymo ensure --json
kymo start
kymo stop [--hold]
kymo status [--json]
kymo doctor [--json]
kymo open [--no-browser] [<project-id> [<run-id>]]
kymo ports [--dashboard <port> --cdn <port>]
```

`ensure`, `start`, and `open` can install missing builds and [replace older ones](#replacing-database-builds-at-the-next-start). With `KYMO_LOCAL_NO_INSTALL=1` they run the recorded builds or, if missing, ask you to run `kymo install`. That does not keep a way back to an older wheel: starting a stopped stack still records the launcher version, which blocks older wheels, and can update the schema.

Allow up to 8 minutes for the first `initdb` and component readiness. Replacing installed builds can add 2 minutes of downloading plus time to expand and check the archives. The Python client's first-use `ensure` timeout (10 minutes) is independent of the 30-second `InitRun` RPC.

A run that finds the stack stopped, while it uploads or as it ends, wakes it with installation disabled: replacing builds could outlast the time it has to deliver its last points. The next `kymo.init` or command that starts the stack replaces them.

Python usage:

```python
import kymo

kymo.init(mode="local", project_id="demo", run_name="first run")
print(kymo.run_url())  # stable and secret-free; does not wake the stack
kymo.open_run()        # wakes the stack, opens this run, returns its URL
```

`run_url()` uses the install-time dashboard port returned at initialization, so the URL remains valid after idle restarts. `open_run()` invokes `kymo open` with the expected installation UUID, which refuses to target a replacement data directory and adds a timed open hold while the browser starts. `kymo open` prints the URL before trying the browser helper, and a missing helper is only a warning.

`tools/wandb-import/import_to_kymo.py --local` imports W&B history. The supervised server always enables the bulk-import lane: it sits behind the same bearer as every other native call, so it reaches no one who could not already log runs. The importer wakes the stack before each run and reconnects if the endpoint generation changed.

On an individual VPN server, keep local mode bound to loopback and SSH-forward both persisted browser ports at the same numbers so the two-origin layout remains intact; `kymo ports` shows them, or sets memorable ones after a plain `kymo stop`; URLs printed earlier by `run_url()` then change. Open the forwarded URL as `127.0.0.1` or `localhost`. A team-shared service should use hosted mode with its own PostgreSQL and ClickHouse. Docker Compose remains a reference/fallback deployment outside this ticket, not a bind-address option in local mode.

## Runtime identity, ports, and lifecycle

The data directory owns a durable installation UUID, which is the installation's whole identity: a restored or relocated copy of the data keeps it, and another installation's data cannot adopt this manifest. `runtime.json` records:

- Manifest, protocol, launcher, database, and data-schema versions.
- Installation UUID.
- Stable dashboard and CDN ports.
- Current generation UUID, sockets, process identities, artifact paths, and secret references while running.
- The process groups of a launch in progress, and the last failure for diagnosis.

The first manifest picks two distinct free ports below every supported kernel's ephemeral range. Compatible reinstalls preserve them. All mutable identity and manifest publication uses file sync, atomic publication, and parent-directory sync. Existing acknowledged data without its identity fails closed rather than receiving a replacement UUID. Every start and every completed install records the running launcher version, which older environments then refuse; stopping records nothing.

The supervisor holds the runtime lock for its whole life, so acquiring that lock proves no supervisor is alive. Every child runs in its own process group and is published in the manifest immediately after it spawns (`initdb` included); a failed startup keeps that record unless every child is proven gone. Before any start, the lock holder proves each recorded group from a crashed stack or interrupted launch is gone, then clears the record; crash-stale database PID files are ordinary residue at that point. Only a record whose processes are still alive fails closed. A failed start or an unexpected component exit stops the remaining components and records the reason, but never blocks the next start. The supervisor itself never restarts anything; each `ensure` starts at most once, and the Python worker's backoff paces retries. A client that disconnects mid-request or a launcher that gives up before readiness only loses its own reply.

PostgreSQL stops through validated `pg_ctl`, ClickHouse through SIGTERM (its graceful shutdown, which a further signal after the stop's 20 s wait ends at once), and the server through its private lifecycle RPC, falling back to SIGTERM (the same bounded drain) when it does not exit. No local path uses `SIGKILL`. A supervisor that cannot reach its own server for a minute stops the stack, so a deleted runtime directory never pins it.

`kymo stop` first closes a start gate that it keeps until it exits, then returns only once it holds the runtime lock, which also waits out a launch in progress; `kymo stop --hold` keeps both until interrupted, so nothing can restart the stack while its data is copied or restored. A live supervisor it cannot reach (its socket directory removed, say) gets SIGTERM, on which it stops the stack itself. Components that outlived a crashed supervisor get their supervised-stop signal, then SIGINT, when their PID and recorded start identity still match.

A hard kill between a spawn and its publication can leave one unrecorded child; PostgreSQL's pidfile and ClickHouse's status-file lock then refuse a second instance on the same data, and a leftover server keeps the pinned ports, so the next start fails rather than sharing data. A launch that outlives its whole budget is reported as stuck, not starting.

The supervisor polls an authenticated relative activity snapshot that excludes the poll itself. Server-ready, committed ingest, lifecycle mutations, serving the dashboard shell, and a frontend WebSocket closing reset the idle clock. The stack therefore outlives its last viewer by the full hour, and a page is covered from its shell until its WebSocket connects. Per-batch work, bounded requests, and CDN downloads block shutdown only while in flight, and frontend WebSockets while connected. Empty bidi streams do not count. Individually clearable init holds, timed open holds, and bare-ensure/post-wake holds contribute one effective hold deadline.

An occasional request racing the one-way self-fence may observe disconnect and retry. The Python spool and demand-driven `ensure` path preserve unacknowledged data without a cancellable two-phase shutdown protocol.

## Data safety and replay

PostgreSQL stores run metadata and monotonic rich-mutation heads. ClickHouse stores rich rows under `ReplacingMergeTree(mutation_version)`. A writer epoch plus mutation sequence is assigned before enqueue and remains immutable through retry, spill, and replay. Higher versions win; equal identical writes are idempotent; equal different writes are data loss; lower versions are explicitly superseded. Replay rebuilds manifests and re-serializes them, so idempotency also depends on byte-stable manifest serialization across client versions: the two manifest shapes are serialized in one place (`_cdn.py`) and a test freezes their exact bytes and content IDs.

`DATA_LOSS` while replaying a rich mutation is not retryable. The client:

1. Quarantines the affected spool as `.rejected`, matching installation-mismatch quarantine naming.
2. Logs the exact reason and file, and reports a distinct DATA_LOSS delivery failure to the owning process.
3. Removes that whole segment from automatic replay and advances to later segments for the run. Records after the rejected mutation in the same segment remain quarantined; later segment files remain eligible.
4. Never reuses the rejected publication's version or allocates a new writer epoch. A replay that must drop a gallery child publishes the reduced manifest under the successor version an older client reserved before enqueue; a versioned record without one quarantines the segment.

Spool creation, retirement, and quarantine sync the affected directory entries, so on filesystems that support directory sync a power loss can neither drop a spooled segment nor resurrect a delivered one.

The registry is reconciled from ClickHouse on local boot through the existing type-upgrading, canonical-run-only registration path. Physical deletion of expired runs is always enabled locally; its first pass runs a minute after boot, then hourly, because an idle-stopped stack may not live long enough for hosted's one-interval startup delay.

Only kymo writes its media directory; adding files to it or moving its two-character shard directories by hand isn't supported. Media that nothing references is deleted too, with no opt-out: it becomes eligible 30 to 31 days after its last upload, even as a duplicate, and an installation deletes none until 31 days after its first start with the collector. Each start runs a pass 10 minutes in (idle stop waits an hour; `kymo stop` sooner only delays it), and a pass holds off idle stop until it ends. A pass deletes nothing if it finds more candidates than its safety limit (10,000 plus 10% of the referenced files), or a gallery or file list it can't read. The notice bar reports each of these, as well as referenced media found missing and failed passes. Past the limit it asks the user, with no Dismiss, whether to delete those files permanently or keep them for 30 more days while cleanup continues for other media, and deletes nothing until the user answers, across restarts too.

## Data locations, deletion, and backup

There are no `uninstall`, `reset`, `backup`, or `restore` commands in this ticket.

The launcher creates these roots:

- Persistent data: `ProjectDirs::data_dir()/data` (PostgreSQL, ClickHouse, CDN objects, `installation.uuid`).
- Mutable state: `ProjectDirs::state_dir()` when available, otherwise `ProjectDirs::data_local_dir()/state` (manifest, artifacts, generations, locks, component logs).
- Reconstructible cache: `ProjectDirs::cache_dir()` (downloads, until their builds are installed).
- Python spool writes: `$KYMO_SPOOL_DIR`, otherwise `~/.cache/kymo/spool`; no-argument `kymo-sync` also scans the pre-cutover `~/.cache/pymkdb2/spool` backlog.
- Ephemeral sockets: on macOS, `_CS_DARWIN_USER_TEMP_DIR/kymo-<uid>/<state-digest>`; on Linux, `$XDG_RUNTIME_DIR/kymo-<uid>/<state-digest>`, falling back to canonical `/tmp/kymo-<uid>/<state-digest>`. The digest (12 hex digits of the state root path's SHA-256) keeps a copied installation, which shares the UUID, from touching the original's sockets.

Supervisor, PostgreSQL, ClickHouse, and server logs live in the mutable state root. Each component keeps one current file plus three rotations capped at 8 MiB each, bounding the four log families to 128 MiB total.

The state root must be on a local filesystem: the lifecycle lock passes from launcher to supervisor as an inherited `flock`, which NFS does not preserve, so lock files on NFS are refused. With `KYMO_LOCAL_ROOT=/absolute/path`, the first three become `<root>/data`, `<root>/state`, and `<root>/cache`; installations that would share a cache root (the same XDG cache home with different state homes) need a root each. Documentation must show the resolved paths reported by the launcher before suggesting deletion.

Uninstall deletes the data, state, and cache roots after `kymo stop`. The hold cannot protect this (its locks live in the state root), so first stop anything that could start a run or replay spools in local mode, or set `KYMO_LOCAL_NO_INSTALL=1` for it; otherwise it reinstalls a fresh stack. Users delete spools separately if they also want to discard undelivered data.

**Back up before the newer wheel first installs or starts the stack**, including through `kymo.init`, if you might switch back. Either action records the launcher version and blocks older wheels. A ClickHouse upgrade can also make the data unreadable by the previous release.

For a cold backup, run `kymo stop --hold` with the current wheel. Wait for confirmation that the stack is stopped and held. Keep the hold while copying the entire data root and `state/runtime.json`, preserving file modes and ClickHouse's `Atomic` symlinks. The manifest records which database builds belong with the data.

To restore, stop any scripts that could wake the stack and run `kymo stop --hold` with the wheel that manages the **current** installation. Once it confirms the hold, keep it running through all three steps.

1. Move the current `state/runtime.json` aside. The launcher refuses database files without a manifest, so it cannot run the wrong builds on a partially restored data tree.
2. Replace the entire data root with the backup's data root.
3. Put the backup's `runtime.json` in the state root last.

Release the hold and start with the wheel you intend to use. It must accept the backup's launcher version and [database builds](#replacing-database-builds-at-the-next-start). An older wheel may need to download its builds again if an upgrade removed them.

No live-copy or portable-bundle guarantee is made in v1.

The accepted installed footprint is roughly 1 GB, dominated by ClickHouse's installed binary. No startup-latency or time-to-first-chart target is imposed for v1.

## Validation and release gates

Required automated or release-qualification coverage:

1. Fresh install with neither database present; exact versions/digests; socket-only PostgreSQL; pinned-HTTPS ClickHouse; default user disabled.
2. Linux x86-64 wheel qualification on every relevant change; macOS arm64 qualification on every exported snapshot, which gates release. Unsupported target builds fail closed.
3. Concurrent `ensure` calls converge on one generation. Hard-kill recovery (of the supervisor, a component, or a launch in progress) and idle shutdown leave no process group or socket behind, and the next `ensure` starts a new generation.
4. The persisted dashboard/CDN ports survive stop/start and compatible reinstall. A port conflict produces an actionable error without mutating the pinned URL; `kymo ports` replaces ports only while stopped.
5. `run_url()` remains unchanged across restart and does not wake a stopped stack. `open_run()` wakes it, checks the installation UUID, returns the URL, and its timed hold prevents shutdown during browser launch.
6. An open frontend WebSocket prevents idle shutdown; once it closes and runs are inactive, the complete stack stops a full idle timeout later. Empty streams and quiet workers neither hold nor wake it. `kymo stop` waits out a launch; `kymo stop --hold` keeps a waking client out.
7. Local dashboard/CDN/server listeners are loopback-only and refuse other Host names. Browser CDN serves media and `GET /alerts`, plus the media-cleanup answers (`POST` delete or keep, which need the dashboard's `Origin`), but no upload or WebSocket route; upload remains authenticated on its Unix socket.
8. Local release bundle contains all fonts/scripts/styles/WASM, makes zero external requests with network disabled, and contains no hosted service endpoint. Hosted `/grpc-ws` and `/grpc-ws2` framing and unauthenticated hosted upload remain unchanged.
9. Numeric, tagged, text, image, resource, metadata, Trash restore, purge, dashboard, spool replay, mutation ordering, and DATA_LOSS quarantine work locally.
10. Legacy hosted clients, which send rich rows through unary IngestMetrics without the additive writer/mutation fields, retain legacy behavior. Checked-in Python protobuf stubs match the source.
11. Attaching to a running stack leaves it unchanged. Installing or starting with a newer wheel blocks older launchers. A successful [database replacement](#replacing-database-builds-at-the-next-start) preserves data, UUID, and ports. The launcher refuses incompatible database builds or data-schema generations before database startup.
12. The supported Apple Silicon path preserves valid executable signatures and requires no undocumented security override.

## Tradeoffs

### PostgreSQL child versus SQLite

The child adds memory, startup latency, binary distribution, and eventual major-version work. In return it avoids a second metadata implementation and preserves roughly 105 production query sites and their transaction/lifecycle semantics. Once ClickHouse already needs supervision, PostgreSQL is the smaller engineering path.

### Stable ports versus ephemeral ports

Ephemeral ports avoid conflicts automatically but make printed run URLs stale after every idle restart and force an endpoint-resolution layer into the browser API. Two persisted high ports make `run_url()` durable and SSH forwarding understandable. The cost is a rare explicit `kymo ports` remediation instead of silent rebinding.

### Replacing database builds at the next start

A newer launcher attaches to a running stack without changing its databases. Once the stack stops, the next start that allows installation tries to replace these predecessors.

- For **PostgreSQL**, the launcher accepts other builds of the same major release because they share a data directory format. Each rebuild needs its own build number because the version names the artifact directory. A major upgrade would need `pg_upgrade` into a new data directory and separate qualification.
- For **ClickHouse**, the launcher accepts an older release only if `CLICKHOUSE_UPGRADES` in `manifest.rs` lists the exact pair of recorded and catalog releases. Upgrade pairs do not chain. After 26.11, local mode moves only to LTS releases (`.3` and `.8`), even if production runs a newer one: each move is a one-way upgrade and a ClickHouse download of 200 to 260 MB for every installation.

The launcher installs the catalog builds it lacks beside the old ones. On Linux it first checks for x86-64-v3 and PCLMULQDQ. It checks that PostgreSQL can open an existing cluster (`postgres -C` reads the control file and configuration without starting a server) and runs a newly installed ClickHouse with `--version` in the stack's environment. It then publishes both versions atomically in the manifest, preserving the installation UUID and ports. This is the only commit point, so no journal is needed.

When the recorded builds are present, the launcher can fall back to them. It checks free space on each of the data, state and cache roots before attempting replacement. It reserves 1 GiB for the databases plus six times each missing catalog build's archive size, less any bytes already downloaded. The replacement has a two-minute budget. Only downloads can be interrupted, so expansion and checks may run past it. If the attempt fails before publication, the launcher warns, starts the recorded builds and retries at the next start, resuming interrupted downloads.

An explicit `kymo install` (after `kymo stop`) or a start with missing builds (for example, after a restore) has no fallback, free-space threshold or two-minute budget. Stalled downloads still time out.

Cleanup is best effort. The launcher removes leftover staging directories and builds that neither the manifest nor the catalog names, and keeps downloads only for missing catalog builds. An installation step that fails removes its own staging at once and keeps the verified archive.

- A start cleans up before it measures free space, and again after trying a replacement. A concurrent `ensure` may still be checking the replaced builds, so they stay until the next start (ClickHouse 25.3 takes about 560 MB on macOS).
- `kymo install` cleans up once it has published the new manifest, so it removes replaced builds at once.

**The ClickHouse upgrade is one-way.** From its first start, 26.11 can write parts that 25.3 detaches or cannot attach, even by merging existing parts. Local mode uses the new formats because the manifest already names 26.11 before it runs, and older launchers refuse that installation. The hosted rollback settings serve no purpose here. Going back requires a [pre-upgrade backup](#data-locations-deletion-and-backup).

Also settled: a native launcher instead of Docker Compose (no Docker Desktop prerequisite on personal machines); unauthenticated browser access instead of per-tab sessions (sessions would defend a shared-workstation boundary the product does not claim); an embedded frontend (no server/frontend skew offline); activity-derived idle instead of client leases (existing signals suffice until measurements say otherwise; `system_metrics=False` may cost a cold restart after a long phase that neither logs nor prints).

## References

- PostgreSQL 17 shutdown: <https://www.postgresql.org/docs/17/server-shutdown.html>
- PostgreSQL source releases: <https://www.postgresql.org/ftp/source/>
- ClickHouse supported platforms: <https://clickhouse.com/support/platforms>
- ClickHouse HTTP authentication: <https://clickhouse.com/docs/interfaces/http>
- PyPI storage limits: <https://docs.pypi.org/project-management/storage-limits/>

## Changes

- 2026-09-23: A recorded failure no longer circuit-breaks the stack into a `Degraded` state that only `kymo start --retry` cleared; it is diagnostic, and the next start retries once the recorded processes are proven gone (a transient crash otherwise left local mode silently offline). The mkdb2 ProjectDirs migration was dropped: nothing had been installed externally, so pre-release installations reinstall.
- 2026-09-28: The launcher stopped handing its caller's inheritable descriptors to the stack. A woken stack used to hold its waker's pipes open: a parent's `join` timed out, and a shell pipeline stayed open until the stack stopped.
- 2026-09-28: The supervised server enables the bulk-import lane, and the W&B importer's `--local` imports into local mode.
- 2026-09-30: A viewer restarts the idle hour: closing a dashboard WebSocket or serving the dashboard shell resets the idle clock, replacing a 10-second reconnect grace and a 60-second page-load grace. A dashboard closed long after the last logging used to let the stack stop about 10 seconds later, so a viewer whose SSH tunnel dropped came back to a stopped stack.
- 2026-10-02: Another build of the catalog's PostgreSQL major release is replaced at the next start instead of refusing every command, which would have stranded every installation at the first catalog change. Stopping no longer fences older launchers out.
- 2026-10-05: Unreferenced media is deleted 30 days after its last upload (AI-1514); the media store used to grow forever.
- 2026-12-20: ClickHouse moved from 25.3.14.14 to 26.11.24.18 to match production. The launcher now accepts 25.3 and tries to upgrade it in place at the next start that allows installation. Replacements check free space, resume interrupted downloads and clean up obsolete builds and archives. ClickHouse now counts only its own memory: in a container it counted every process's, so training that used over 40% of the container's memory kept local mode from starting. On Linux it can still refuse queries when the host itself is almost out of memory. A run that wakes the stack does not replace builds. Linux hosts need an x86-64-v3 CPU with PCLMULQDQ.
- 2026-12-21: The PostgreSQL and ClickHouse archives are deleted once their builds are installed, which frees about 200 MB on macOS and 270 MB on Linux. A restore whose builds are gone downloads them again.
