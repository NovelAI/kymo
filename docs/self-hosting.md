# Self-hosting kymo

Hosted mode runs one `kymo-server` against your own PostgreSQL and ClickHouse, with the dashboard served as static files. For one person on one machine, local mode sets all of this up automatically; see the [kymo README](https://github.com/NovelAI/kymo#readme) and [local deployment](local-deployment.md).

## Trust model

Nothing in hosted mode authenticates. Anyone who can reach the gRPC port can read, write, rename, and trash runs; anyone who can reach the HTTP port can read every logged image and file, upload blobs, and rename, trash, or restore runs through the dashboard WebSocket. Clients speak plaintext gRPC and HTTP. Run kymo on a private network or VPN, and treat network access as access to all of its data.

## Components

| Component | Default listener | Serves |
|---|---|---|
| `kymo-server` gRPC | `0.0.0.0:50051` | Training clients |
| `kymo-server` HTTP | `0.0.0.0:8080` | Dashboard WebSocket (`/grpc-ws2`, compressed; `/grpc-ws` for older dashboards and as the fallback), media (`/cdn/…`, read and upload), firing alerts (`/alerts`) |
| `kymo-server` metrics | `0.0.0.0:9090` | Prometheus `/metrics` |
| Dashboard | `0.0.0.0:80` (dashboard image) | Browser UI; talks only to the HTTP port |
| PostgreSQL | | Projects, runs, and registry metadata |
| ClickHouse | | Metric, text, and media-reference rows |

## Databases

Local mode runs PostgreSQL 17 and ClickHouse 26.11, the tested versions; hosted mode is also tested with ClickHouse 25.3 LTS. Your own ClickHouse must be 25.3 or later: the server sends `use_query_condition_cache = 0`, which older versions reject. Any ClickHouse after 25.3 needs kymo v2026.12.20 or later (see Upgrading ClickHouse). The server creates and upgrades its schema at startup and opens its listeners only after that finishes:

- **PostgreSQL**: tables, indexes, and constraints in the `DATABASE_URL` database, so its role must be able to create and alter them. A connection pooler in front of it must pass the `options` startup parameter: the status watcher sets its statement timeout there, and a pooler that refuses it refuses the watcher's connection, so run liveness changes (running to stuck and on) are not pushed to dashboards and the server logs a warning every 5 s. A pooler that ignores it (PgBouncer's `ignore_startup_parameters`) runs the watcher without that timeout, and a statement the watcher gives up on after 13 s is not cancelled, so a long lock wait leaves one more backend running each tick.
- **ClickHouse**: the database `mkdb2` (a fixed name), with tables and materialized views. The user needs full rights on `mkdb2.*` (create, alter, rename, drop, insert, select, truncate; the rename and drop are for one-time schema migrations), `SYSTEM FLUSH ASYNC INSERT QUEUE`, read access to `system` tables, and permission to set the settings it sends with every query (the `async_insert` settings among them), so no read-only or constrained profile. Hosted mode reaches ClickHouse over plain HTTP. At every start the server sets `fsync_after_insert`, `fsync_part_directory` and `min_compressed_bytes_to_fsync_after_merge` to 1 on its tables, existing ones included, so inserts and merges take longer where fsync is slow, as on network storage.

## Server settings

Settings are environment variables; an unset one takes its default.

| Variable | Default | Meaning |
|---|---|---|
| `DATABASE_URL` | `postgres://mkdb2@localhost:5432/mkdb2` | PostgreSQL URL |
| `CLICKHOUSE_URL` | `http://localhost:8123` | ClickHouse HTTP URL |
| `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD` | `default`, empty | ClickHouse credentials |
| `LISTEN_ADDR`, `CDN_LISTEN_ADDR`, `METRICS_LISTEN_ADDR` | see Components | Listener addresses (`ip:port`) |
| `KYMO_ALLOWED_ORIGINS` | `http://localhost:*,http://127.0.0.1:*` | Comma-separated browser origins allowed to use the WebSocket and `/alerts`. Must include the dashboard's origin, exactly (for example `http://kymo.example`). A `:*` port wildcard works only for loopback hosts. |
| `KYMO_CDN_BACKEND` | `filesystem` | Media store: `filesystem` or `gcs` |
| `KYMO_CDN_ROOT` | `/data/cdn` | Media directory for the filesystem store |
| `KYMO_CDN_GCS_BUCKET`, `GOOGLE_APPLICATION_CREDENTIALS` | none | Bucket and Google credential file (a `service_account` key, or an `external_account` federation config without impersonation), both required for `gcs` |
| `KYMO_CDN_GC` | `delete` for `filesystem`, `report` for `gcs` | Media garbage collector: `off`, `report` (counts only), or `delete` (see Storage and backups) |
| `KYMO_CDN_GC_CREDENTIALS` | none | With `gcs`, the credential file for `delete`: an `external_account` config that impersonates a service account allowed to delete in the bucket |
| `KYMO_CDN_GC_MAX_CANDIDATES` | 10,000 plus 10% of referenced objects | With `delete`, a pass with more candidates deletes nothing; raise it for a deliberate large purge, then unset it |
| `KYMO_RUN_REAPER_ENABLED` | `false` | Permanently delete runs whose Trash retention expired (see below) |
| `KYMO_PROMETHEUS_URL` | unset | Prometheus whose firing alerts the dashboard shows; unset, it shows the media collector's own conditions |
| `KYMO_IMPORT_ENABLED` | `false` | Accept wandb imports (`tools/wandb-import/import_to_kymo.py`). Enable it only while importing: an import can backdate and terminate any run it names. |
| `RUST_LOG` | `info` | Log filter |

Capacity knobs: `KYMO_INGEST_BYTE_CAP` (bytes of buffered ingest, default 512 MiB), `KYMO_FLUSH_CONCURRENCY` (concurrent ClickHouse inserts, default 4), `KYMO_SERIES_CACHE_MB` (chart cache, default 256), `KYMO_TEXT_INDEX_CACHE_MB` (log index cache, default 64), `KYMO_CHART_INFLIGHT_SERIES` (concurrent chart reads, default 32), `KYMO_CHART_BYTE_BUDGET_MB` (bytes chart requests pin and build at once, default 768), `KYMO_CHART_BUILD_SLOTS` (concurrent chart builds, default 4), `KYMO_CHART_MEMO` (answer repeated unchanged chart polls from memory, default on), `KYMO_CHART_HELD_STATE` (answer chart polls after new rows by advancing the chart held from the previous poll: `off`, `shadow` or `on`, default off) and `KYMO_CHART_HELD_STATE_MB` (memory for that state, default 128).

## Storage and backups

The filesystem store keeps each logged image or file once, named by its content hash, under `KYMO_CDN_ROOT`. By default a garbage collector deletes media that nothing references, which becomes eligible 30 to 31 days after its last upload, even as a duplicate:
- It deletes nothing until 31 days after the first start of a server with the collector.
- Deletion is final; there's no trash. Back up the media directory to be able to undo it.
- A pass deletes nothing if it finds more candidates than its ceiling (`KYMO_CDN_GC_MAX_CANDIDATES`) or a gallery or file list it can't read.
- The dashboard's notice bar reports each of these, referenced media found missing, and failed passes. With `KYMO_PROMETHEUS_URL` set, alert on the `mkdb2_cdn_gc_*` gauges in Prometheus instead.
- `KYMO_CDN_GC=report` only counts; `off` stops it. Run `report` while rebuilding `metrics` or `rich_metrics` by hand.
- Only the server writes the media directory: don't add files to it or move its shard directories by hand. Move or restore it whole (`KYMO_CDN_ROOT`, or a symlink to the directory itself).
- A duplicate upload refreshes the stored file's timestamps, or rewrites the file, so the server's user must be able to write the media directory.
- Keep the media directory on a local POSIX filesystem (ext4, XFS, btrfs, ZFS, APFS). The collector dates files by ctime, which FAT, exFAT, SMB and some FUSE mounts let a copy or restore set back.
- Use one media directory per pair of databases: a deployment sharing another's would see only its own references and delete the other's media.

With the `gcs` store, give the server a bucket of its own: only it may write there, and in `delete` mode it deletes any unreferenced object named like a media key. A garbage collector lists the bucket every few hours and publishes how much media nothing references. By default it only reports. With `KYMO_CDN_GC=delete` it also deletes objects that are unreferenced and weren't uploaded (even as a duplicate) in the last 30 days, and deletes nothing until its upload log covers those 30 days. A `gcs` server records each upload of already-stored media in ClickHouse before acknowledging it, so while ClickHouse is down those uploads fail and wait in the client's spool.

Back up PostgreSQL and ClickHouse together, with the server stopped, and with the filesystem store the media directory too. With `gcs`, the bucket holds the media, and its soft delete is the only undo of the collector's deletes. A database backup can reference media the collector deleted after it was taken, so keep media backups (with `gcs` and `delete`, the bucket's soft-delete retention) at least as long as the age of any database backup you might restore.

With `gcs`, restoring ClickHouse from a backup or running a server older than the collector loses upload-log entries, which a later `delete` would then trust. Afterwards, once a server with the collector is running again, run `INSERT INTO mkdb2.cdn_acks VALUES ('', now())`, so deletion waits a fresh 30 days. With the filesystem store, do the same after running a server older than its collector against the media directory, since that server doesn't record duplicate uploads, and after rolling the media directory back to a snapshot (ZFS, btrfs, LVM, a VM disk), which restores old file timestamps. With either store, do the same after correcting a server clock that ran more than 30 days slow, since everything it dated looks that much older.

## Run exactly one server

Run one `kymo-server` per pair of databases, never two, not even briefly during an upgrade. The server keeps deletion fences and a copy of the metric registry in memory, and truncates its ClickHouse registry outbox at startup, all of which assume it is the only writer. For the same reason, restart the server after editing the `run_metrics` table by hand. Upgrade by stopping the old server before starting the new one. There is no health endpoint; the listeners open once startup work is done, so a TCP check on port 50051 or 8080 serves as readiness.

## Upgrading ClickHouse

This is for hosted mode; local mode installs and upgrades its own ClickHouse. ClickHouse no longer supports 25.x, and these steps move from 25.3 to 26.11, the newest version kymo is tested on.

If you already run a version after 25.3, do step 1 now, whether or not you upgrade further. 25.8 to 26.10 write per-substream marks in Compact parts by default and can misread such parts; 26.11 reads them correctly. While you stay on one of those versions, set `write_marks_for_substreams_in_compact_parts` to 0 under `<merge_tree>` in `config.d/kymo-marks.xml`, restart ClickHouse, and check that `system.merge_tree_settings` shows 0. Parts written before the restart keep those marks until they merge.

On x86-64, ClickHouse's default build and Docker image need AVX2 from 26.6; without it, use the `amd64compat` binary. From 26.8, ClickHouse refuses to start on an unknown top-level config element, so check your config against its backward-incompatible changes first.

Running training jobs survive the upgrade and going back (step 2 names the exception). A client spools unacknowledged points to disk after 3 minutes, or sooner at its memory cap, and replays them itself once it can deliver again. A job that ends first leaves them for `python -m kymo.sync`; replay them before resuming its run (see Clients).

While `kymo-server` is stopped, `kymo.init` fails, so hold new jobs until it is back, and a job that ends can lose its final status, leaving its run presumed dead. `kymo-server` can stay up through other ClickHouse restarts.

1. Upgrade kymo to v2026.12.20 or later (see Building and running) before changing ClickHouse's version. An older `kymo-server` can get incomplete or outdated results from any ClickHouse after 25.3, and can't start on 26.9 or later with ClickHouse's default settings (`decompression error: incorrect magic number`).
2. Stop `kymo-server` and ClickHouse, and once both have exited, back up the databases and media (see Storage and backups). Restoring that backup loses everything written after it: jobs running since before it carry on with a gap, and jobs started or resumed after it must be restarted.
3. Optionally, if you're upgrading straight from 25.3, add this file to ClickHouse's `config.d/` as `kymo-rollback.xml` before 26.11 first starts, to go back without restoring the backup: without it, 25.3 can't read the parts 26.11 writes. This was tested only for kymo's tables, on a local case-sensitive disk. It doesn't work on an object-storage disk such as `plain_rewritable`, or on a case-insensitive filesystem (macOS's default, or a Docker bind mount from a Mac or Windows host).

   ```xml
   <clickhouse>
     <merge_tree>
       <string_serialization_version>single_stream</string_serialization_version>
       <serialization_info_version>basic</serialization_info_version>
       <write_marks_for_substreams_in_compact_parts>0</write_marks_for_substreams_in_compact_parts>
       <propagate_types_serialization_versions_to_nested_types>0</propagate_types_serialization_versions_to_nested_types>
       <escape_index_filenames>0</escape_index_filenames>
       <packed_skip_index_max_bytes>0</packed_skip_index_max_bytes>
     </merge_tree>
   </clickhouse>
   ```

4. Install 26.11 on the existing data directory or volume, and start it if it isn't running. Check that:

   - `SELECT version()` returns 26.11, and kymo's `mkdb2` tables are there with their rows;
   - `system.detached_parts` lists no `mkdb2` part with a `modification_time` after you stopped the other version;
   - if you added `kymo-rollback.xml`, `system.merge_tree_settings` shows its values (another config file can override them).

   If 26.11 refuses your config, fix it and start again. If it still won't start or one of these checks fails, go back by restoring the backup. Otherwise, start `kymo-server`, and check that an existing run's charts load and that points arrive from a running or new job. If they don't, look for the cause in `kymo-server`'s log before going back.
5. Once you no longer need to go back, if you added `kymo-rollback.xml` or `kymo-marks.xml`, remove it and restart ClickHouse.

To go back, stop `kymo-server` and ClickHouse, and remove `kymo-rollback.xml` if you added it: 25.3 won't start with it. You can keep the data only if you upgraded straight from 25.3, the file was in effect the whole time 26.11 ran, and step 4's three ClickHouse checks passed; otherwise, set the current databases and media aside and restore the backup: that loses everything written since, and jobs started or resumed since must be restarted. To keep the data instead:

1. Copy ClickHouse's data directory with its owners and links (`cp -a`), in case this fails.
2. Delete `metadata/system` (a link) and `metadata/system.sql` from the data directory: 26.11 can write system-log definitions 25.3 won't start with, and 25.3 recreates both.

Either way, reinstall the version you came from on that data directory or volume (25.8 to 26.10 with `kymo-marks.xml`, checked as above), start it if it isn't running, and repeat step 4's first two checks, expecting that version. If it won't start or a check fails, stop ClickHouse. Then:

- after restoring the backup, fix the restore, or if you can't, put back what you set aside and reinstall 26.11;
- after keeping the data, either restore the backup as above, or stay on 26.11 and lose nothing: replace the data directory with the copy, put `kymo-rollback.xml` back, and reinstall 26.11.

After any of these, start ClickHouse if it isn't running, and repeat the same two checks for the version it now runs.

Start `kymo-server`, which needs no downgrade, only once the checks pass.

If you kept the data, `CHECK TABLE` on 25.3 fails on parts 26.11 wrote until 25.3 merges them, logging `Unexpected file columns_substreams.txt`. Reads and merges work.

## Trash

Deleting a run moves it to Trash, where it can be restored for 7 days. After that it is unreadable, but its rows stay on disk until physical deletion is enabled with `KYMO_RUN_REAPER_ENABLED=true`. The reaper then runs hourly, first one hour after startup, and skips a pass unless ClickHouse has free disk of twice the project's largest part plus 10 GiB. Once it has deleted anything, do not downgrade to an older server.

## Building and running

Build both images from the same commit, in the `kymo/` directory. The dashboard compiles in the server's HTTP origin as the browser should reach it, and its build fails without one:

```sh
docker build -f kymo-server/Dockerfile -t kymo-server .
docker build -f kymo-frontend/Dockerfile \
  --build-arg KYMO_FRONTEND_SERVER_ORIGIN=http://kymo.example:8080 \
  -t kymo-dashboard .

docker run -d --name kymo-server \
  -e DATABASE_URL=postgres://kymo:secret@db.example/kymo \
  -e CLICKHOUSE_URL=http://clickhouse.example:8123 \
  -e CLICKHOUSE_USER=kymo -e CLICKHOUSE_PASSWORD=secret \
  -e KYMO_ALLOWED_ORIGINS=http://kymo.example \
  -v /srv/kymo/media:/data/cdn \
  -p 50051:50051 -p 8080:8080 \
  kymo-server
docker run -d --name kymo-dashboard -p 80:80 kymo-dashboard
```

Serve the dashboard at the root of its host. Another web server works if, like the image's nginx, it answers unknown paths with `index.html` and makes `index.html` revalidate; only the content-hashed `/assets/*-dxh<hex>.*` files may be cached for good. A dashboard served over HTTPS needs an `https://` server origin, for example through a TLS proxy in front of port 8080. A proxy that routes by path must pass `/grpc-ws` and should pass `/grpc-ws2`: without it the dashboard runs uncompressed, and once `/grpc-ws2` is refused, the browser's tabs of that dashboard try it again when they reconnect at least 125 seconds later or after the server shuts down cleanly. The server pings dashboard WebSockets every 20 seconds, so a proxy idle timeout longer than that (nginx's default is 60 seconds) keeps them open.

Upgrade the server and the dashboard together. A tab left open on a dashboard the server no longer supports keeps what it shows but stops updating; reload it. Upgrade the dashboard no later than the training clients: an older dashboard, or a tab left open on one, shows nothing, without an error, for metadata it can't read, such as a config holding NaN or infinity.

## Clients

Point training jobs at the server:

```python
import kymo

kymo.init(
    server_address="kymo.example:50051",
    url_base="http://kymo.example",  # dashboard origin, for kymo.run_url()
    project_id="my-project",
    run_name="baseline",
)
```

`KYMO_SERVER` and `KYMO_URL_BASE` supply the same values from the environment. Media uploads go to port 8080 on the server's host; pass `cdn_address="http://host:port"` if the HTTP listener lives elsewhere. Points a job could not deliver are spooled locally; replay them with the `python -m kymo.sync` command and spool paths the job prints as it exits. If it printed no paths as it exited, for example because it was killed, pass the `.mkspool` files in its `spool_dir`, which defaults to `$KYMO_SPOOL_DIR` or `~/.cache/kymo/spool`. Without paths, `kymo.sync` searches only the default directories of the user who runs it, and succeeds even if it finds nothing. It reads the server from each spool. Replay before resuming the run (`kymo.init` with its `run_id`), or the spool's older points replace newer ones at the same steps. Replay with a `kymo.sync` at least as new as the client that wrote the spool: an older one quarantines a spool whose config or metadata holds NaN or infinity (it renames the file `.rejected`); rename it back and replay it with a current one.
