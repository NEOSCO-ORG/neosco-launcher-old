# Functional review and fix plan — December 2026

Date: 2026-12-07  
Baseline: `main` at `60f9601` (`v0.5.0`), plus uncommitted handover/doc edits  
Status: implemented across Phase 1–3 and verified locally (uncommitted).

This plan is written for agents who will implement the fixes. Read
`docs/HANDOVER.md` first. Every item has an ID, priority, verified evidence,
fix approach, and acceptance criteria. Section 2 defines the exact dependency-
ordered work packages; Section 4 lists the product-owner decisions with concrete
recommended defaults.

Priorities:

- **P0**: broken core functionality hit in normal use, data loss, or severe
  security/outage bugs. Fix first.
- **P1**: functional correctness in common flows, cross-platform update defects,
  or reliability problems.
- **P2**: security hardening, performance, polish, and documentation drift.

Items marked **[decision]** touch a public contract or behavior protected by
the workspace `AGENTS.md` §3.3. Confirm the recommended default in Section 4
with the product owner before merging those items.

---

## 0. Verification summary & audit corrections

- Audited all of `src/`, `src/ui/`, `desktop/src-tauri/src/main.rs`,
  `.github/workflows/launcher.yml`, `contracts/`, `docs/`, and `tests/`.
- Verified `cargo fmt --check` (clean) and `cargo test --locked` (flaky failure
  at `tests/ports_api.rs:97` caused by F-14).
- Empirically reproduced F-01 (4 s upstream → `502`), F-02 (upstream `302`
  followed server-side → `200`), and F-03 (`INSERT` with `readOnly: true` wrote
  a row).
- **Second-pass audit corrections applied to this plan:**
  - **F-11 retracted as a code change:** Do **not** sort `resolve_from_index`
    by semver descending. Release publishers prepend entries to `index.json` in
    publication/promotion order, and index-level rollback works by publishing a
    higher-sequence index that prepends an older version. Sorting by semver
    would break index-level rollbacks. Keep index order and clarify the wording
    in `contracts/launcher-api.md` instead.
  - **F-03 hardened:** Wrapping PostgreSQL/MySQL queries in `BEGIN READ ONLY`
    alone is bypassable via multi-statement input (`SELECT 1; COMMIT; DROP ...`).
    Read-only mode must reject embedded semicolons outside literals/comments on
    all providers *in addition to* database-level read-only transactions.
  - **F-24 corrected:** The Ocean UI logs tab (`src/ui/index.html:611`) already
    checks `if (!data.ok)`. Only backend streaming/rotation is needed.
  - **New findings added (F-47 to F-52):** broken macOS `--update-launcher` due
    to `flatten_single_root` (F-47); Ocean UI editing the `main` database app
    not syncing to `record.document.database` and dual Save buttons dropping
    unsaved fields (F-48); non-atomic symlink swap in `switch_current` +
    premature `release.sequence` persistence (F-49); `doctor` leaking an internal
    provider name in public JSON output (F-50); tar extraction not rejecting
    symlinks/hardlinks (F-51); zombie-process false positive in `process_alive`
    (F-52).

---

## 1. Findings

### P0 — fix first

#### F-01 Reverse proxy has a 3-second total timeout

- Evidence: `src/supervisor.rs:159-161` builds one `reqwest::Client` with
  `.timeout(Duration::from_secs(3))`. `handle_public` (`src/api.rs:2336`) passes
  it to `proxy_request` (`src/proxy.rs:27`). The same client is used for health
  probes.
- Impact: any application request lasting longer than 3 s returns `502`,
  including slow reports, file uploads/downloads, long polling, and SSE streams.
- Fix: add a dedicated proxy `reqwest::Client` on `Supervisor` with **no total
  timeout**, a connect timeout (~5 s), and pooled keep-alive. Keep the 3 s
  client strictly for health probes (`wait_health`).
- Acceptance: integration test where an upstream sleeps 5 s returns `200`, SSE
  streaming stays open past 4 s, and a streamed >10 MB body arrives intact.

#### F-02 Reverse proxy follows upstream redirects

- Evidence: the shared `reqwest::Client` uses reqwest's default redirect policy
  (follows up to 10 hops).
- Impact: login redirects, `POST -> 303`, and trailing-slash redirects are
  consumed server-side inside the launcher. The browser URL never updates,
  `Set-Cookie` headers on `3xx` responses are lost, and redirects to
  `127.0.0.1:<port>` are fetched internally.
- Fix: configure the proxy client with `redirect(reqwest::redirect::Policy::none())`
  and forward `3xx` status and `Location` unchanged. Optionally rewrite
  `Location` values targeting `http://127.0.0.1:<port>/...` to the public
  prefix.
- Acceptance: test where upstream returns `302` with `Location: /login` and
  `Set-Cookie` receives `302` with both headers intact.

#### F-03 Query console "read-only" is ignored and bypassable

- Evidence:
  - `src/api.rs:1771-1776`: `AppQueryRequest { read_only: bool }` lacks
    `#[serde(rename_all = "camelCase")]`. Both the UI (`src/ui/index.html:797`)
    and `tests/apps.rs:99` send `"readOnly": true`, which serde ignores, so
    `read_only` is always `false`. `app.settings.readOnly` is never consulted.
  - `src/db_apps.rs:130-140`: `read_only_statement` checks only the first
    whitespace token; it does not strip leading SQL comments, allows writable
    CTEs (`WITH ... DELETE ...`) and `EXPLAIN ANALYZE DELETE`, and does not
    block multi-statement strings (`SELECT 1; COMMIT; DROP TABLE ...`).
  - `src/db_apps.rs:304`: `oracle_query` lacks `WHENEVER SQLERROR EXIT SQL.SQLCODE`
    and semicolon normalization.
- Impact: every query runs read-write even when the read-only box is checked.
- Fix:
  1. Change `AppQueryRequest` to `#[serde(rename_all = "camelCase")]` with
     `read_only: Option<bool>` and `#[serde(alias = "read_only")]`.
  2. When `read_only` is omitted, fall back to `app.settings.readOnly`, then
     default to `true`. Return the effective `readOnly` boolean in the JSON
     response.
  3. Enforce read-only in two layers:
     - **SQL scanner (all providers):** strip leading `--` and `/* */` comments,
       verify the leading keyword, and **reject any semicolon `;` outside
       single/double quotes and comments** (allowing one optional trailing `;`).
       This prevents `; COMMIT; <write>` escapes out of read-only transactions.
     - **Database engine enforcement:**
       - **SQLite:** keep `SQLITE_OPEN_READ_ONLY`.
       - **PostgreSQL:** wrap single statement in
         `BEGIN TRANSACTION READ ONLY; <sql>; ROLLBACK;` (defeats writable CTEs
         and `EXPLAIN ANALYZE` writes).
       - **MySQL:** run with
         `SET SESSION TRANSACTION READ ONLY; START TRANSACTION READ ONLY; <sql>; ROLLBACK;`.
       - **SQL Server / Oracle:** single-statement scanner + keyword check; add
         `WHENEVER SQLERROR EXIT SQL.SQLCODE` to `sqlplus`; document that true
         engine-level read-only requires a read-only DB login.
- Acceptance: tests verifying (a) `INSERT` with `readOnly: true` is rejected on
  SQLite and writes 0 rows; (b) omitted `readOnly` inherits `settings.readOnly`
  and defaults to `true`; (c) multi-statement `SELECT 1; COMMIT; DROP TABLE x;`
  is rejected in read-only mode; (d) `tests/apps.rs` passes.

#### F-04 Ocean UI Start/Stop/Restart act on the whole environment

- Evidence: `componentAction(action)` in `src/ui/index.html:665-671` POSTs to
  `/environments/{slug}/{start|stop|restart}`. No per-app/per-component
  lifecycle endpoint exists.
- Impact: clicking **Stop** on one app stops every app in the environment.
- Fix:
  1. Add additive endpoints:
     `POST /environments/{slug}/apps/{name}/{start|stop|restart}` (or matching
     `/components/{component}/...` routes) wired to per-component
     `start_component` / `stop_component` / restart helpers.
  2. Persist a per-component `desired_state` (`RUNNING` / `STOPPED`, defaulting
     to inheriting environment state on upgrade) in `components` so `reconcile()`
     and `check_once()` respect an individually stopped app instead of
     restarting it 5 seconds later.
  3. Point Ocean UI `componentAction` at the per-app endpoints and document them
     in `contracts/launcher-api.md`.
- Acceptance: API test with two components where stopping one leaves the other
  running and keeps the stopped one stopped across `check_once()` and
  `reconcile()`.

#### F-05 Saving an app's settings wipes existing component config

- Evidence: `ensure_default_apps` (`src/store.rs:903-969`, `"env": {}` at :961)
  seeds process apps with empty `env` and hardcoded `"healthPath": "/"`,
  ignoring existing `components.<name>.config` and `channel` fallback. Saving in
  Ocean UI calls `apply_app_settings` (`src/api.rs:1557-1562`), which overwrites
  `component.config` with `settings.env`.
- Impact: any component config created via API or Tools is wiped on the first
  Ocean UI save.
- Fix:
  - Seed `env` from `component.config` (excluding launcher-managed `healthPath`,
    which seeds `settings.healthPath`), and preserve `component.channel` /
    environment channel accurately.
  - In `apply_app_settings`, only replace `component.config` when `settings.env`
    is explicitly provided as an object.
  - Add an idempotent startup migration for already-seeded apps whose
    `settings.env` is empty while `component.config` is non-empty.
- Acceptance: create an environment with component config `{ "profile": "prod",
  "healthPath": "/healthz" }`, list apps, change only `channel` via `PUT /apps`,
  and assert `profile` and `healthPath` are preserved.

#### F-48 Ocean UI `main` database edits do not sync to environment DB, and dual Save buttons drop edits

- Evidence:
  - `src/api.rs:1668-1670`: `update_app` only syncs `process`/`static` apps back
    to `record.document`. Editing the `main` database app updates the `apps`
    row only; `record.document.database` stays stale, so `NEOSCO_DB_URL`,
    `NEOSCO_DB_USER`, `NEOSCO_DB_PASSWORD`, and environment backups keep using
    old values.
  - `src/ui/index.html:543-556`, `694-701`, `747-763`: the Database Settings tab
    shows connection fields and backup policy fields in one form with two
    buttons (`Save settings` and `Save backup policy`). Clicking `Save settings`
    discards unsaved edits to `intervalHours`/`retention`/`backupEnabled`;
    clicking `Save backup policy` discards unsaved edits to
    `url`/`username`/`passwordRef`/`readOnly`.
- Impact: operators editing database settings in Ocean UI silently lose changes
  or leave running apps connected to the old database.
- Fix:
  - In `update_app` (`src/api.rs`), when `app.kind == "database"` and
    `app.name == "main"`, sync `url`, `username`, and `passwordRef` back to
    `record.document.database` (and flag `restartRequired` for running process
    components if they changed).
  - In `src/ui/index.html`, unify Database Settings into a single `Save settings`
    action that submits both connection and backup policy fields together (or
    split them into visually distinct forms with independent payloads).
- Acceptance: API test updating `main` database app URL verifies
  `GET /environments/{slug}` reflects the new `database.url` and subsequent
  component spawns receive the updated `NEOSCO_DB_URL`.

#### F-06 Failing scheduled backup stops all apps every 5 minutes forever

- Evidence:
  - `run_due_backups` (`src/supervisor.rs:1670-1695`) uses
    `self.backup_environment(&record.slug).await?;` — the `?` aborts the loop
    and skips all remaining environments.
  - `last_backup_at` is only written on success, so a failing environment is due
    again on every 300 s monitor tick.
  - Each attempt stops all running components (`backup_environment:2029`,
    `backup_app:1861`).
  - `run_due_app_backups` (`:1709-1767`) has the same infinite retry loop.
- Impact: a missing DB client binary or bad password causes a full outage of
  every app in the environment every 5 minutes indefinitely.
- Fix:
  - Catch errors per environment and per app (never `?` out of the loop).
  - Track `last_attempt_at` and consecutive failure count; apply exponential
    backoff (e.g. 15 m, 30 m, 1 h, capped at `min(interval, 6 h)`) after
    failures.
  - Emit `backup.failed` audit/SSE events.
- Acceptance: test with a failing backup command where two monitor ticks execute
  only one attempt for the failing environment while a second healthy
  environment still completes its backup.

#### F-07 Backups stop every component even for online-safe databases

- Evidence: `backup_app`, `restore_app`, `backup_environment`, and
  `restore_environment` all call `stop_running_components(slug)`
  (`src/supervisor.rs:2251`). `update_component` with `beforeDeploy` calls
  `backup_environment`, turning blue/green updates into full outages.
- Fix:
  - **Backup:** do **not** stop components for PostgreSQL (`pg_dump`), MySQL
    (`mysqldump --single-transaction`), SQL Server, or Oracle (`exp consistent=y`).
    For SQLite, use `rusqlite::backup::Backup` (online backup API) so no
    component needs to stop. Only H2 embedded file backups require stopping
    dependent components.
  - **Restore:** keep stopping components, scoped to dependent components
    (support optional `settings.usedBy: [componentNames]`, defaulting to all
    running process components when omitted).
  - Update `docs/HANDOVER.md` §4.3, `contracts/launcher-api.md`, and
    `docs/operations/backups.md` to match.
- Acceptance: PostgreSQL/SQLite backups leave running component PIDs unchanged;
  H2 backup and all restores stop and restart only dependent components.

#### F-08 PID reuse can kill unrelated processes (+ F-52 zombie false positives)

- Evidence:
  - `stop_component` (`src/supervisor.rs:2339`), stale-PID cleanup in
    `start_component` (`:1014`), and `reconcile()` for stopped environments call
    `terminate_process(pid)` on persisted PIDs without verifying process
    identity. On Unix this signals the **process group** `-pid` (`:2630`).
  - After a host reboot, persisted PIDs can belong to unrelated system
    processes.
  - **F-52:** `process_alive(pid)` uses `libc::kill(pid, 0) == 0`, which returns
    `true` for un-reaped zombie processes (`Z`), causing `stop_component` to
    stall for the full stop timeout trying to kill a dead zombie.
- Impact: post-reboot launcher startup can SIGTERM/SIGKILL unrelated processes.
- Fix:
  - Persist process identity alongside `pid` in `components`:
    - `proc_boot_id` (Linux `/proc/sys/kernel/random/boot_id`; macOS
      `kern.boottime`; Windows boot/uptime epoch or creation time)
    - `proc_start_time` (Linux `/proc/<pid>/stat` field 22; macOS `proc_pidinfo`;
      Windows `GetProcessTimes` creation time).
  - On startup, clear stale PIDs whose `proc_boot_id` does not match the
    current boot.
  - Before sending any signal or adopting a PID, verify `proc_start_time`
    matches and (on Linux) process state is not `'Z'`/`'X'`. If identity is
    absent (upgraded row), only adopt if port matches and never blind-kill
    across a boot mismatch.
- Acceptance: unit tests verifying a mismatched `proc_start_time` or boot ID is
  treated as dead and never signalled, and a zombie state `'Z'` is treated as
  not alive.

#### F-09 Concurrent operations on the same component/environment race

- Evidence: `Supervisor` has no per-component or per-environment operation lock.
  `rollback_component` stops the old PID and updates `current`; if `check_once()`
  ticks in that window, both spawn a process, leaving an orphan. Same for
  concurrent update/restart/backup/UI double-clicks.
- Fix:
  - Add per-component async locks
    `op_locks: Mutex<HashMap<(String, String), Arc<tokio::sync::Mutex<()>>>>`
    and per-environment async locks.
  - Take component lock in `start`, `stop`, `restart`, `update`, `rollback`,
    `remove`; `check_once()` uses `try_lock` and skips busy components.
  - Environment-wide operations (`start_environment`, `stop_environment`,
    `backup`, `restore`, `delete_environment`) acquire the environment lock
    first, then component locks in deterministic sorted order (preventing
    deadlocks).
  - Return `409 busy` (`code: "busy"`) from API handlers when an operation lock
    is already held (`try_lock` or short timeout), rather than queueing
    indefinitely.
- Acceptance: concurrency test running `rollback_component` and `check_once()`
  simultaneously ends with exactly one live process matching the stored PID,
  and concurrent `POST /update` calls return `409 busy` for the second caller.

#### F-10 Redeploying the current version deletes the live release (+ F-49 non-atomic symlink swap & early sequence write)

- Evidence:
  - `src/supervisor.rs:1297-1306`: `target = releases/<version>-<sha8>`. If
    `target.exists()`, it calls `std::fs::remove_dir_all(&target)` — deleting
    the currently serving/running release in place! Then `prepare_previous` sets
    `previous = current = target`, making rollback a no-op.
  - **F-49a:** `src/supervisor.rs:785-788` (`switch_current` on Unix) calls
    `std::fs::remove_file(&current)` *before* `std::fs::rename(&temp, &current)`,
    creating a window where `current` does not exist and static requests 404.
    POSIX `rename()` atomically replaces an existing symlink without removing it
    first.
  - **F-49b:** `src/supervisor.rs:1291-1292` persists the new `release.sequence`
    *before* `release.download`, SHA verification, and manifest validation.
- Fix:
  - If the resolved artifact matches the currently active release directory /
    SHA-256 (and `force` is not set), return the current runtime cleanly without
    deleting files or overwriting `previous`.
  - When extracting a new release (or `force` redeploy), extract into a unique
    temporary directory (`releases/.staging-<uuid>`) and rename into a unique
    directory (never delete the directory `current` or `previous` points to).
  - On Unix `switch_current`, remove the `remove_file(&current)` call and let
    `std::fs::rename(&temp, &current)` atomically replace the symlink (only
    handling the legacy non-symlink directory case beforehand).
  - Persist `release.sequence` only after download, SHA-256 verification, and
    manifest validation succeed.
- Acceptance: updating twice to the same version keeps `previous` intact and
  serves zero 404s during concurrent static requests; Unix symlink switch never
  unlinks `current` before `rename`.

---

### P1 — functional correctness & reliability

#### F-47 `--update-launcher` is broken on macOS (`flatten_single_root` mismatch)

- Evidence:
  - `.github/workflows/launcher.yml:306-309` packages `launcher-macos-universal.tar.gz`
    with a single top-level directory: `bin/neosco-launcher`.
  - `src/launcher_update.rs:69` calls `crate::archive::extract_tar_gz(&archive, &extracted)`.
  - `src/archive.rs:38-49` (`flatten_single_root`) detects that `extracted/` has
    one directory (`bin/`), moves `bin/neosco-launcher` up to
    `extracted/neosco-launcher`, and deletes `bin/`.
  - `src/github.rs:189` sets `binary = "bin/neosco-launcher"`, so
    `src/launcher_update.rs:70` (`extracted.join(selected.binary)`) always fails
    with `launcher executable bin/neosco-launcher is missing`.
- Fix:
  - In `launcher_update.rs`, look up `extracted.join(selected.binary)` and fall
    back to `extracted.join(Path::new(selected.binary).file_name()...)` (or pass
    a `flatten: false` option to `extract_tar_gz` for launcher self-updates).
  - Add a unit test packaging a tar with `bin/neosco-launcher` (exact macOS
    CI layout) and verifying extraction finds the binary.

#### F-28 `--rollback-launcher` is declared and documented but never wired

- Evidence: `src/main.rs:117` parses `--rollback-launcher` /
  `NEOSCO_LAUNCHER_ROLLBACK` and `README.md` documents it, but `main()` never
  reads `args.rollback_launcher`. Passing it starts the server normally.
- Fix: handle `if args.rollback_launcher` before `check_launcher_update` /
  `update_launcher`, call `launcher_update::rollback(&std::env::current_exe()?)`,
  append a `launcher.rolled_back` audit event, print confirmation, and exit 0.
  Add a CLI/integration test with a fake binary path.

#### F-27 `--update-launcher` can downgrade or wipe `.previous` **[decision]**

- Evidence: `launcher_update::run` (`src/launcher_update.rs:47-85`) installs the
  channel's latest release without comparing versions, overwriting `.previous`
  with the current version even on a same-version re-run or downgrade. Also
  leaks `temp` dir on early `?` error returns.
- Fix:
  - Compare `current` vs `latest` via `version_status`:
    - If equal: print `"launcher is already at <version>"`, do not touch
      `.previous`, return `Ok` (no-op).
    - If `latest < current`: refuse unless `--allow-downgrade` is passed.
  - Clean up `temp` using a drop guard / closure on every exit path.

#### F-11 (Revised — doc clarification only; do NOT sort by semver)

- Evidence: `src/release.rs:178-209` filters and sorts stably by platform
  exactness, preserving index order. Release publishers prepend new releases
  and roll back bad releases by publishing a higher-sequence index that
  prepends an older version.
- Fix: **Keep index order in `resolve_from_index`.** Update
  `contracts/launcher-api.md:71` from "resolves the newest artifact" to
  "resolves the first matching artifact in the channel index (publication order,
  preferring exact OS/architecture matches)". Add a unit test verifying that a
  promoted older version prepended to the index is selected over a higher semver
  below it.

#### F-12 Pinned app version is stored but never used on update

- Evidence: `apply_app_settings` saves `component.version` (`src/api.rs:1553`),
  but `update_component` (`src/supervisor.rs:1245`) only passes the request
  body's `version` to `resolve_checked`. Ocean UI's `updateApp()` prompt always
  starts blank (`src/ui/index.html:673`).
- Fix: in `update_component`, resolve effective version as
  `version.as_deref().or(component.version.as_deref())`. Pre-fill the Ocean UI
  update prompt with `app.settings.version || ''` and document precedence:
  request version → pinned app version → latest index entry.

#### F-13 Forward compatibility check on update **[decision]**

- Evidence: `contracts/launcher-api.md:72-73` states an incompatible update is
  rejected before download, but `update_component` performs no forward
  compatibility check (only rollback checks `component_compat`).
- Fix (recommended): check `manifest.artifact.compatibility` against recorded
  `component_compat` after extraction and **before** spawning or switching
  (reject with `409 update_blocked` if `current.schema_version > candidate.max_schema_version()`).
  Update `contracts/launcher-api.md` to say "rejected before anything is started
  or switched". Keep `index.json` format unchanged unless pre-download
  rejection is specifically desired.

#### F-14 Port allocation overlaps OS ephemeral range (root cause of test flake) **[decision]**

- Evidence: `tests/ports_api.rs:97` flaked under full `cargo test`. Default
  `NEOSCO_PORT_RANGE=41000-41999` (and test range `44000+`) falls inside Linux
  `ip_local_port_range` (`32768-60999`), so outbound client sockets collide with
  managed port blocks.
- Fix:
  - Tests: move port tests (`tests/ports_api.rs`, `tests/update_rollback.rs`,
    etc.) to a non-ephemeral range (e.g., `20000-29999`) with unique per-test
    ranges.
  - Product: have `doctor()` detect overlap with the OS ephemeral range
    (`/proc/sys/net/ipv4/ip_local_port_range` on Linux; `49152-65535` on
    macOS/Windows) and emit a `"warn"` with guidance.
  - Ensure `allocate_port` still honors a previously persisted
    `environments.port_base` even if `NEOSCO_PORT_RANGE` changes later, so
    moving the default range to `20000-20999` (if approved) never breaks
    existing installs.
- Acceptance: 20 consecutive full `cargo test --locked` runs pass with 0 flakes.

#### F-15 Desktop generates a new proxy key on every launch

- Evidence: `desktop/src-tauri/src/main.rs:61-62` passes
  `--proxy-key <random uuid>` on every launch. Re-adopted child processes still
  expect the previous `NEOSCO_PROXY_KEY`, causing proxy auth rejections after
  desktop restart. CLI default is the static `"development-proxy-key"`
  (`src/main.rs:93`).
- Fix: when `NEOSCO_PROXY_KEY` / `--proxy-key` is not explicitly set, generate
  a random 32-byte key once, persist it next to `master.key` as `proxy.key`
  (created with mode `0600`), and reuse it across restarts. Remove `--proxy-key`
  from `desktop/src-tauri/src/main.rs`. Warn loudly if `"development-proxy-key"`
  is explicitly used on a non-loopback listener.

#### F-16 Desktop exit hard-kills engine (`SIGKILL`) & non-atomic address file

- Evidence: `desktop/src-tauri/src/main.rs:135` calls `child.kill()` on
  `RunEvent::Exit`, so `RuntimeGuard` never runs and every desktop session logs
  `launcher.unclean_shutdown`. `src/main.rs:354` writes `--address-file` with
  `std::fs::write` (non-atomic).
- Fix: send `SIGTERM` on Unix (or a loopback shutdown trigger / Windows console
  signal) and wait up to 10 s before force-killing. Write `--address-file` via
  temp file + rename.

#### F-17 Rollback has downtime and leaves broken state on failure

- Evidence: `rollback_component` (`src/supervisor.rs:2314-2326`) kills the
  working process first, switches `current`, then spawns the previous release.
  If spawn/health check fails, the app is down and `current`/`previous` are
  inverted.
- Fix: use the blue/green path for process rollback — spawn the previous release
  on a free port, wait for health, update `previous`/`current` and runtime DB,
  drain and stop the old PID. On failure, leave the running release and pointers
  untouched.

#### F-18 Deleting an environment leaves orphaned state behind **[decision]**

- Evidence: `secrets` (`src/store.rs:284`) and `component_previous` (`:336`)
  lack `ON DELETE CASCADE`; per-slug `settings` keys (`backup.salt.<slug>`,
  `backup.key_check.<slug>`, `app.backup.last.<slug>.*`) remain; artifacts,
  logs, and backups stay on disk. Recreating the same slug inherits old secrets
  and rollback pointers.
- Fix:
  - Delete `secrets`, `component_previous`, and per-slug `settings` keys inside
    the `delete_environment` transaction (and rebuild those tables with
    `ON DELETE CASCADE` in a migration).
  - Disk policy (recommended): remove `artifacts/<slug>` and `logs/<slug>-*`,
    keep `.backups/<slug>` by default, and support `?purgeBackups=true`.

#### F-19 Replacing environment document or config does not reconcile runtimes

- Evidence: `PUT /environments/{slug}` (`src/api.rs:1360`) and
  `PUT .../components/{c}/config` (`:2092`) only update the JSON document.
  Dropped components keep running unsupervised; config changes silently wait for
  a restart.
- Fix: on `PUT /environments/{slug}`, stop and remove runtimes for components
  removed from the document (and stop components toggled to `enabled: false`).
  Include `restartRequired: [names]` in the response when config changed for a
  running component, and display a notice in the UI.

#### F-20 Deleting all apps re-seeds them, and concurrent first reads race

- Evidence: `ensure_default_apps` (`src/store.rs:903`) re-seeds whenever
  `COUNT(*) == 0` outside a transaction, and `get_app` does not call it.
- Fix: track one-time seeding with a `settings` key `apps.seeded.<slug>`, run
  seeding in a single SQLite transaction using `INSERT OR IGNORE`, and invoke
  it from `get_app` as well as `list_apps`. Clean up the key on environment
  delete.

#### F-21 Blocking DB/backup commands run on Tokio workers without timeouts or caps

- Evidence: `db_apps::query` and `backup::{backup,restore}` call blocking
  `std::process::Command::output()` and file I/O directly inside async handlers
  with no timeout. Only SQLite enforces the 500-row output cap (`src/db_apps.rs:177`);
  Postgres/MySQL/MSSQL/Oracle can return unbounded memory.
- Fix: run subprocesses with `tokio::process::Command` (or `spawn_blocking` for
  SQLite/file compression) with timeouts (60 s for queries, configurable e.g.
  30 min for backups) and cap query output at 500 rows / 1 MiB for all
  providers.

#### F-22 Database passwords are exposed in process listings (`argv`)

- Evidence:
  - `mysqldump`/`mysql` pass `--password=<pw>` (`src/backup.rs:121`, `:262`).
  - `sqlcmd`/`bcp` pass `-P <pw>` (`src/backup.rs:504`, `:547`, `src/db_apps.rs:279`).
  - `sqlplus`/`exp`/`imp` pass `user/password@...` in argv (`src/db_apps.rs:294`,
    `src/backup.rs:580`, `:604`).
- Fix:
  - MySQL: use `MYSQL_PWD` env var (matching `db_apps::mysql_query`).
  - SQL Server: use `SQLCMDPASSWORD` env var for `sqlcmd` (and for `bcp` or
    0600 temp file where supported).
  - Oracle: use `sqlplus -S -L /nolog` and pipe `CONNECT user/pass@...` on
    stdin; for `exp`/`imp` use a 0600 temporary `parfile` deleted immediately
    after exit.
  - Add fake-client tests asserting the password never appears in `argv`.

#### F-23 Restore correctness & relative path inconsistency (SQLite, H2, SQL Server)

- Evidence:
  - SQLite restore (`src/backup.rs:240`) overwrites the live file in place and
    leaves stale `-wal`/`-shm` files that replay over restored data. H2 restore
    (`:214`) also writes directly in place.
  - SQL Server restore (`src/backup.rs:430-442`) runs `TRUNCATE TABLE` (fails
    on FK-referenced tables, leaving DB half-truncated) and `bcp in` without
    `-E` (renumbering `IDENTITY` columns and breaking FKs).
  - `backup_environment` / `restore_environment` (`src/supervisor.rs:2030`,
    `:2194`) resolve relative SQLite/H2 paths against `stopped.first()`'s
    `artifact_dir` when running vs. `artifacts_dir` when stopped, while
    `backup_app`/`restore_app`/`query` always use `artifacts_dir`.
- Fix:
  - SQLite & H2 restore: write to a temp file in the target directory, remove
    `-wal`/`-shm` (or `.lock.db`/`.trace.db`), then atomically `rename`.
  - SQL Server restore: disable all FK constraints across manifest tables first
    (`NOCHECK CONSTRAINT ALL`), clear tables (using `DELETE` when `TRUNCATE`
    fails due to FK references), import with `bcp ... -E -k`, then re-enable
    constraints (`WITH CHECK CHECK CONSTRAINT ALL`). Document non-atomicity and
    assert `-E` in fake-client tests.
  - Resolve relative SQLite/H2 paths consistently against `self.artifacts_dir`
    in both environment and app paths (verify existing `tests/backup_restore.rs`
    uses absolute temp paths and remains green).

#### F-24 Logs grow unbounded and `tail_logs` reads the entire file

- Evidence: `tail_logs` (`src/supervisor.rs:2429-2438`) calls
  `std::fs::read_to_string`, which loads the full log into RAM and errors on any
  invalid UTF-8 byte. Log files are opened append-only forever.
- Fix: read backwards from EOF in bounded chunks (e.g., 64 KiB blocks up to
  `lines` or a byte cap) using `String::from_utf8_lossy`. Rotate logs on spawn
  when size exceeds a threshold (e.g., 20 MiB, keeping 5 rotated files).

#### F-25 Crash restarts never give up; failed spawns are never retried

- Evidence: `check_once` (`src/supervisor.rs:830`) skips components with
  `pid: None`, so a component that failed initial start stays `Failed` forever.
  Conversely, a crash-looping component with a PID restarts forever every 300 s.
- Fix: cap consecutive restart failures (e.g., 10 attempts, then mark `Failed`
  and emit `component.gave_up`; reset counter on explicit start/update or after
  a healthy uptime window). Also retry components whose desired state is
  `Running` and have `pid: None` (within the same failure cap).

#### F-26 `wait_health` waits the full 60 s after a child process already exited

- Evidence: `spawn_process` (`src/supervisor.rs:1207-1236`) ignores `child`
  while calling `wait_health(port, &path)`. If the executable crashes
  immediately (bad args, missing runtime), the caller waits 60 s.
- Fix: pass `&mut child` into `wait_health`, `tokio::select!` on `child.wait()`
  alongside the probe loop, and fail fast with exit status + last ~20 log lines.
  Support optional `startupTimeoutSeconds` in `RuntimeSpec::Process` (default
  60 s).

#### F-29 `component=all` update aborts mid-batch and runs redundant backups

- Evidence: `update_environment` (`src/api.rs:1974-1991`) loops over components,
  stopping on the first error and running `beforeDeploy` backup once per
  component.
- Fix: run one `beforeDeploy` backup for the batch, attempt every enabled
  component, and return per-component outcomes (including errors) clearly.

#### F-50 Public `doctor` JSON leaks a private tool name

- Evidence: `src/supervisor.rs:366` names the release-source doctor check after
  an internal private store name (using an underscore, bypassing the space-only
  grep in `AGENTS.md` §2.4). No UI or test references this string.
- Fix: rename the check in `doctor()` to `"release_source"` (and check test
  filenames/env vars for neutral public wording where safe).

---

### P2 — hardening, polish, and drift

| ID | Issue | Fix |
|---|---|---|
| F-30 | Component config maps all keys to `NEOSCO_<KEY>`, allowing overrides of reserved vars (`NEOSCO_PORT`, `NEOSCO_PROXY_KEY`, `NEOSCO_DB_PASSWORD`) and double-prefixing `NEOSCO_*` inputs (`src/supervisor.rs:2571`). | Reject reserved launcher keys on save. Avoid double-prefixing keys already starting with `NEOSCO_`. Decide whether verbatim non-`NEOSCO_` env vars are supported via a separate field or flag **[decision]**. |
| F-31 | Auth hardening: admin token uses `==`; token login stores raw admin token as cookie (unrevocable on logout); no login rate limit; expired sessions only purged on failed lookup; first-run setup is unauthenticated first-come-first-served. | Use constant-time comparison (`subtle`). Issue a normal DB session on token login. Add per-IP login backoff. Purge expired sessions on startup/periodically. Add optional `NEOSCO_LAUNCHER_SETUP_TOKEN` (printed at startup when unset). |
| F-32 | `--auth none` has no `Host`/`Origin` check (vulnerable to DNS rebinding / cross-site POST to `127.0.0.1`) and allows binding to `0.0.0.0` silently. | Enforce loopback `Host`/`Origin` validation on mutating API calls when `--auth none`. Refuse non-loopback listener with `--auth none` unless an explicit opt-in flag is passed **[decision]**. |
| F-33 | Public status page lists every client, environment slug, and component version unauthenticated. | Keep current `full` output as default and add `NEOSCO_PUBLIC_STATUS=full|minimal|off` **[decision]**. |
| F-34 | `master.key` written with default umask before `chmod 0600` (`src/main.rs:494`). | Create `master.key` (and new `proxy.key`) atomically with `OpenOptionsExt::mode(0o600)` on Unix. |
| F-35 | Index `sha256` is not validated; `&artifact.sha256[..8]` (`src/supervisor.rs:1308`) panics on short or non-ASCII values. | Validate 64 ASCII hex chars in `resolve_from_index`. |
| F-36 | Release download uses a 60 s **total** timeout (`src/release.rs:93`), failing large artifacts on slow links. | Use `connect_timeout(10s)` + `read_timeout(60s)` instead of total `.timeout(60s)` (apply same fix to `github.rs:48` download client). |
| F-37 | Static `root` in `manifest.json` is not validated (absolute/`..` escapes artifact dir), and `static_runtime` re-reads & parses `manifest.json` on every request (`src/api.rs:2383`). | Validate `root` stays inside `artifact_dir` at deploy/start. Cache `(root, spa)` in memory or runtime state. |
| F-38 | Static serving buffers whole files into memory (`tokio::fs::read`) without `ETag`, `Last-Modified`, `Range`, or `HEAD` optimization. | Stream non-HTML files with `ReaderStream` + `Content-Length`, add `ETag`/`If-None-Match` (`304`), and support `HEAD`. |
| F-39 | Reverse proxy strips `Upgrade`/`Connection`, so WebSockets do not work. | Optional/deferred: implement hyper upgrade passthrough if needed, or explicitly document that WebSocket proxying is unsupported. (SSE works once F-01 is fixed.) |
| F-40 | Unauthorized API calls (`401`) are not audited because `admin_guard` wraps `audit_actions` (`src/api.rs:270-271`). | Swap middleware layer order so `audit_actions` records `401`/`403` security events (ensuring actor is `"anonymous"` when unauthorized). |
| F-41 | Backup listings include in-flight `.tmp`/`.restore` dotfiles and can prune them; two backups in the same second collide in filename. | Skip entries starting with `.` in `list_backups`/`list_app_backups`. Include milliseconds (or short unique suffix) in backup timestamps. |
| F-42 | SPA fallback rejects any last path segment containing `.` (e.g., `/users/jane.doe`). | Treat a missing path as a static asset 404 only when its extension maps to a known static asset MIME type (or standard asset extension list). |
| F-43 | `ReleaseConfig` edited in the UI is silently overridden by `NEOSCO_RELEASE_*` env vars on restart. | Return `overriddenByEnv: true` in `/release` status and show a banner (or disable UI save) while env vars are active. |
| F-44 | `EnvironmentDocument.require_tags` is accepted in schema/API but never enforced. | Enforce `requireTags` against `manifest.artifact.tags` after extraction and before start/switch **[decision]**. |
| F-45 | Ocean UI lets operators enter a DB password secret *name*, but has no UI to set the secret *value*. | Add a "Set password" button/modal in Database Settings calling `PUT /environments/{slug}/secrets/{name}`. |
| F-51 | `archive::extract_tar_gz` checks path traversal (`..`) but does not reject symlink or hardlink entries. | Reject `EntryType::Symlink` and `EntryType::Link` in `extract_tar_gz` (with a unit test). |
| F-46 | Documentation drift: `environment.schema.json` allows only PostgreSQL URLs; `README.md`, `contracts/launcher-api.md`, `docs/operations/backups.md`, and `docs/HANDOVER.md` drift from implemented behavior. | Update all docs and schema in the final package after code changes land. Never rewrite historical decision records. |

---

## 2. Execution plan & work packages

Execute in **three phases**. Within a phase, packages marked **parallel-safe**
touch disjoint files and can run on separate branches concurrently. Packages
that heavily edit `src/supervisor.rs` (WP-D, WP-E) must be serialized.

### Phase 1 — P0 critical fixes (must land first, before production use)

| WP | Findings | Main files | Parallelism / Dependencies |
|---|---|---|---|
| **WP-A: Proxy & download timeouts** | F-01, F-02, F-36 | `src/proxy.rs`, `src/supervisor.rs` (client fields only), `src/release.rs`, `src/github.rs`, new `tests/proxy_behavior.rs` | **Parallel-safe** with WP-B, WP-C. |
| **WP-B: Query console safety** | F-03, F-21 (query timeout & 500-row/1MiB cap), F-22 (query argv passwords) | `src/api.rs` (`run_app_query`), `src/db_apps.rs`, `tests/apps.rs` | **Parallel-safe** with WP-A. Coordinate minor `api.rs` merge with WP-C. |
| **WP-C: Ocean UI lifecycle & app sync** | F-04, F-05, F-12, F-20, F-45, F-48 | `src/api.rs`, `src/store.rs`, `src/supervisor.rs` (per-component start/stop wrappers), `src/ui/index.html`, `contracts/launcher-api.md` | **Parallel-safe** with WP-A. Lands before WP-D so per-component desired state is in place. |
| **WP-D: Supervisor safety & locking** | F-08, F-09, F-10, F-17, F-25, F-26, F-29, F-49, F-52 | `src/supervisor.rs`, `src/store.rs` (PID identity columns), `src/api.rs` (`409 busy` + batch update response), `tests/update_rollback.rs` | **Serialize after WP-C** (touches `supervisor.rs` heavily). Fix `tests/update_rollback.rs` timing/port flake here. |
| **WP-E: Backup reliability & online backups** | F-06, F-07, F-21 (backup timeouts/async), F-22 (backup argv passwords), F-23, F-41 | `src/supervisor.rs` (backup fns), `src/backup.rs`, `tests/backup_restore.rs`, `tests/backup_policy.rs`, `docs/operations/backups.md` | **Serialize after WP-D** (reuses WP-D's operation locks). |

### Phase 2 — P1 updates, desktop, ports, and release integrity

| WP | Findings | Main files | Parallelism / Dependencies |
|---|---|---|---|
| **WP-F: Launcher self-update & rollback** | F-27 **[decision]**, F-28, F-47, F-51 | `src/main.rs`, `src/launcher_update.rs`, `src/archive.rs`, `src/github.rs` | **Parallel-safe** with WP-G, WP-H, WP-I. |
| **WP-G: Desktop shell & key hygiene** | F-15, F-16, F-34 | `src/main.rs`, `desktop/src-tauri/src/main.rs` | Coordinate `src/main.rs` with WP-F; run desktop crate check per release protocol. |
| **WP-H: Release validation & compatibility** | F-11 (doc + test only), F-13 **[decision]**, F-35, F-44 **[decision]** | `src/release.rs`, `src/supervisor.rs` (`update_component`), `contracts/launcher-api.md` | After WP-D. |
| **WP-I: Ports & doctor** | F-14 **[decision]**, F-50 | `src/ports.rs`, `src/supervisor.rs` (`doctor`), `tests/ports_api.rs`, `docs/operations/ports.md` | **Parallel-safe** with WP-F, WP-G. Fix test port ranges immediately even if default range waits on decision. |

### Phase 3 — P2 hardening, static serving, and documentation sync

| WP | Findings | Main files | Parallelism / Dependencies |
|---|---|---|---|
| **WP-J1: Lifecycle & logs cleanup** | F-18 **[decision]**, F-19, F-24 | `src/store.rs`, `src/supervisor.rs`, `src/api.rs` | After WP-D. |
| **WP-J2: Auth, env & network hardening** | F-30 **[decision]**, F-31, F-32 **[decision]**, F-33 **[decision]**, F-40, F-43 | `src/api.rs`, `src/main.rs`, `src/supervisor.rs`, `src/store.rs` | Split into small commits; confirm decisions first. |
| **WP-J3: Static serving polish** | F-37, F-38, F-42 (F-39 optional/deferred) | `src/static_files.rs`, `src/api.rs` | **Parallel-safe** with WP-J1, WP-J2. |
| **WP-K: Schema & documentation sync** | F-46, `docs/HANDOVER.md` snapshot | `contracts/environment.schema.json`, `contracts/launcher-api.md`, `README.md`, `docs/HANDOVER.md` | **Last**, separate docs-only commit. |

---

## 3. Rules for agents executing this plan

1. **Public/private separation (`AGENTS.md` §2.4):** neutral public wording
   only in `neosco-launcher`. Before every commit run the forbidden-term
   `git grep` command from the workspace `AGENTS.md` §2.4 (plus check for
   underscore variants) and verify zero matches.
2. **Test-first verification:** every bug fix ships with an automated test that
   fails before the fix and passes after. For process/timing tests, poll with a
   deadline rather than fixed `sleep()` calls.
3. **Verification gates:** run `cargo fmt --check` and `cargo test --locked`
   before every commit. For packages touching processes or ports (WP-D, WP-E,
   WP-I), run the full test suite at least 3 times consecutively (20 times for
   WP-I). Never claim a skipped conditional test (`NEOSCO_LIVE_AK_*`,
   `NEOSCO_TEST_PG=1`) passed.
4. **Protected contracts (`AGENTS.md` §3.3):** do not change the binary/service
   name (`neosco-launcher`), `/neosco-launcher/` route, `NEOSCO_` prefix
   contract, explicit update/rollback semantics, absence of background
   self-update, absence of launcher manifest, SHA-256 verification, or
   release-source boundaries without explicit approval.
5. **Clean commits:** keep cleanup/docs commits separate from behavior fixes.
   Do not delete `target/`. Do not trigger a release (releases follow
   `AGENTS.md` §6 separately).
6. **Handover maintenance:** update `docs/HANDOVER.md` §7 after each merged
   work package.

---

## 4. Open decisions for the product owner (with recommendations)

| # | Item | Decision needed | Recommended default |
|---|---|---|---|
| 1 | **F-13** | Forward compatibility check: check after extraction (manifest) or extend `index.json` for pre-download rejection? | **Check `manifest.artifact.compatibility` after extraction and before spawn/switch** (`409 update_blocked`); update contract wording to match. Avoids breaking existing publisher indexes. |
| 2 | **F-14** | Move default `NEOSCO_PORT_RANGE` out of the Linux ephemeral range (`41000-41999` → `20000-20999`)? | **Yes, with backward compatibility:** honor already-persisted `environments.port_base` values on existing installs, warn in `doctor` on ephemeral overlap, and move default to `20000-20999` (outside Linux/macOS/Windows ephemeral ranges). |
| 3 | **F-18** | On `DELETE /environments/{slug}`, remove, archive, or keep artifacts, logs, and backups? | **Delete DB state (`secrets`, `component_previous`, per-slug `settings`) + `artifacts/<slug>` + `logs/<slug>-*`; keep `.backups/<slug>` by default** unless `?purgeBackups=true` is passed. |
| 4 | **F-27** | Should `--update-launcher` refuse same or older versions unless `--allow-downgrade` is given? | **Yes:** same version → clean no-op (never overwrite `.previous`); older version → refuse unless `--allow-downgrade` is passed. |
| 5 | **F-30** | Component env vars: keep `NEOSCO_` prefix or allow verbatim names? | **Block reserved launcher keys always; stop double-prefixing `NEOSCO_*` keys; keep legacy `component.config` as `NEOSCO_`-prefixed and add an explicit verbatim `rawEnv` field (or opt-in flag)** for standard runtime vars like `JAVA_TOOL_OPTIONS` / `SPRING_PROFILES_ACTIVE`. |
| 6 | **F-32** | `--auth none` on a non-loopback listener: refuse to start or only warn? | **Refuse to start** unless `--allow-insecure-no-auth` is explicitly passed; add `Host`/`Origin` CSRF checks for loopback `--auth none`. |
| 7 | **F-33** | Public status page visibility (`full` vs `minimal` vs `off`)? | **Keep `full` as default** (preserves existing contract/tests) and add `NEOSCO_PUBLIC_STATUS=full\|minimal\|off`. |
| 8 | **F-44** | Enforce `requireTags` or remove from schema? | **Enforce `requireTags` against `manifest.artifact.tags`** after extraction and before start/switch (`409 update_blocked`). |
