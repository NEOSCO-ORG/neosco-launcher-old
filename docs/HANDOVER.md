# Neosco Launcher handover

Date: 2026-12-06  
Status: review draft, not committed  
Repository: `neosco-launcher` (public)

This document is the focused handover for the public launcher. It records the
product intent, the current implementation, verification evidence, and known
gaps. It does not invent a roadmap.

Read this with:

- `README.md`
- `contracts/launcher-api.md`
- `contracts/environment.schema.json`
- `contracts/routes.md`
- `docs/operations/apps.md`
- `docs/operations/backups.md`
- `docs/operations/ports.md`
- `docs/operations/artifact-source.md`
- `docs/design/ocean.md`

If a document and the code disagree, the code and tests are the stronger source
of truth. Documentation drift is listed in section 7.

---

## 1. Snapshot

| Item | State |
|---|---|
| Branch | `main` |
| HEAD | `60f9601` |
| Latest tag | `v0.5.0` |
| Latest release | `https://github.com/NEOSCO-ORG/neosco-launcher/releases/tag/v0.5.0` |
| Version in `Cargo.toml` | `0.5.0` |
| Desktop version | `0.5.0` |
| Latest release workflows | `launcher` and `desktop` both successful |

Published `v0.5.0` assets:

```text
launcher-linux-amd64.tar.gz
launcher-macos-universal.tar.gz
launcher-windows-amd64.tar.gz
neosco-launcher-0.5.0-windows-amd64.zip
Neosco.Launcher_0.5.0_amd64.AppImage
Neosco.Launcher_0.5.0_amd64.deb
Neosco.Launcher_0.5.0_universal.dmg
Neosco.Launcher_0.5.0_x64-setup.exe
```

The public repository currently contains no private artifact URL, client
repository name, client token, or client identity.

---

## 2. Product intent

- One public listener for the launcher UI/API and every managed environment.
- A three-column workspace: environment, application, application detail.
- A common top bar with search, theme control, Tools, and sign-out.
- A classic tools screen at `/neosco-launcher/classic`.
- Application kinds: `database`, `process`, and `static`.
- Database apps: SQLite, PostgreSQL, MySQL, SQL Server, and Oracle settings;
  query console; manual and scheduled backups; retention; optional encryption.
- Process apps: release source, channel/version, deployment strategy, context
  path, environment variables, health path, logs, update, and rollback.
- Static apps: release source, channel/version, context path, atomic deployment,
  SPA fallback, logs, update, and rollback.
- Explicit updates only. No automatic or background self-update.
- No launcher manifest. Launcher updates use GitHub release asset SHA-256
  digests.
- Stable and preview launcher channels; preview tags are prereleases.
- Ocean palette, local Inter Variable font, rounded line icons, light and dark
  themes. No third-party source is copied.
- Public naming contract: `neosco-launcher`, `/neosco-launcher/`, `NEOSCO_*`.

The launcher is a standalone control plane. It is not a module of another
application and does not contain client-specific business branches.

---

## 3. Architecture

### 3.1 Runtime

Rust + Axum engine:

- public HTTP listener
- environment supervision
- reverse proxy for process runtimes
- static artifact serving
- control API and UI
- release resolution/download
- backups, maintenance, ports, auth, audit, TLS

State:

```text
launcher.db       SQLite state
master.key        32-byte master key (mode 0600)
artifacts/        deployed artifacts and backups
logs/             component logs
```

The master key can be supplied by `NEOSCO_LAUNCHER_MASTER_KEY` instead of a
file.

### 3.2 Routes

```text
/neosco-launcher/                 launcher UI
/neosco-launcher/api/v1/...       control API
/neosco-launcher/status           public status page
/<slug>/<component>/              managed application
/<slug>/<alias>/                  context-path alias
```

The proxy strips the public prefix and injects:

```text
X-Neosco-Client-IP
X-Forwarded-Proto
X-Forwarded-Host
X-Forwarded-Prefix
X-Neosco-Proxy-Key
```

Incoming forwarding headers are stripped. `NEOSCO_TRUSTED_PROXIES` controls
whether `X-Forwarded-For` is trusted.

### 3.3 Storage tables

```text
environments
components
secrets
backup_policy
apps
maintenance
component_compat
component_previous
events
launcher_runtime
launcher_admin
launcher_sessions
settings
```

Application settings are JSON in `apps.settings`.

### 3.4 Authentication

- `NEOSCO_LAUNCHER_AUTH=password` enables first-run setup and sign-in.
- `NEOSCO_LAUNCHER_ADMIN_TOKEN` provides a fixed bearer token (constant-time
  compared; form sign-in issues a revocable DB session cookie).
- Default auth mode is `none`, restricted to loopback listeners (non-loopback
  binding refuses to start unless `--allow-insecure-no-auth` is passed) with
  loopback `Host`/`Origin` validation on mutating API calls.
- Optional `NEOSCO_LAUNCHER_SETUP_TOKEN` guards first-run password setup.
- Per-IP exponential backoff rate-limits failed sign-in attempts (`429`).
- Sessions are HttpOnly, SameSite=Strict, 12 hours, Secure when
  `NEOSCO_PUBLIC_SCHEME=https`, and expired sessions are purged on startup.
- Most API routes require auth. Public status defaults to `full` and can be
  configured with `NEOSCO_PUBLIC_STATUS=full|minimal|off`.
- Unauthorized API calls (`401`/`403`) are recorded in the audit log.
- There is one launcher admin identity; no multi-user launcher roles.

### 3.5 Ports

```text
NEOSCO_PORT_RANGE=20000-20999
NEOSCO_PORT_BLOCK_SIZE=8
```

- Each environment reserves a persisted port block (existing persisted blocks
  continue to work even if the configured range changes).
- Process components use a free port in the block.
- Blue/green updates and rollbacks start the candidate on another free port.
- Static components use no internal port.
- `port list|check|set|free` and `doctor` (including ephemeral-range overlap
  checks) are CLI commands.

### 3.6 Desktop

Tauri 2 shell for Linux, macOS, and Windows:

- starts the engine on an ephemeral loopback port;
- opens the launcher UI in a native window;
- “Open Web UI in browser” is off by default;
- state lives in the platform app-data directory;
- `desktop/prepare-sidecar.sh` prepares the sidecar binary.

### 3.7 Service assets

- Linux: systemd with `KillMode=process`.
- macOS: launchd with `AbandonProcessGroup`.
- Windows: NSSM with process-tree termination disabled.
- Intent: restarting the launcher does not kill app children; the next launcher
  adopts them.

Windows and macOS adoption/restart are exercised in CI. Linux service adoption
has installer assets and documentation but no dedicated Linux service restart
job.

---

## 4. Application behavior

### 4.1 Default app seeding

When an environment's app list is first read:

- a database app named `main` is created from the environment database;
- one `process` app is created for each existing environment component.

This bridges old environment documents into the app workspace. A process app can
be changed to `static` later.

### 4.2 App lifecycle

- Create/update/delete are environment-scoped.
- Process/static apps create or update an environment component.
- Changing process/static to database stops and removes the old component.
- Deleting a process/static app removes the component and runtime.
- Channel, version, environment variables, and health path sync into the
  component document.
- `releaseSource` and `maintenance` remain app settings and are read at deploy or
  request time.

### 4.3 Database apps

Query console:

- read-only by default (`readOnly` camelCase / `read_only` alias, falling back
  to `settings.readOnly`, then `true`);
- 500-row / 1 MiB output cap and 60 s timeout across all providers;
- multi-statement rejection in read-only mode plus engine-level read-only
  transactions for SQLite, PostgreSQL, and MySQL;
- credentials passed via environment variables or stdin/parfiles, never argv.

Backup providers:

- SQLite: online `VACUUM INTO` snapshot (no component stop required); WAL/SHM
  cleanup and atomic rename on restore.
- H2: file snapshot (stops dependent components).
- PostgreSQL: `pg_dump`/`pg_restore` (online backup).
- MySQL: `mysqldump`/`mysql` with `MYSQL_PWD` (online backup).
- SQL Server: `sqlcmd` + `bcp` with `SQLCMDPASSWORD` (online backup; restore
  disables constraints, uses `TRUNCATE`/`DELETE` fallback, imports with `-E -k`,
  and re-enables constraints).
- Oracle: `exp`/`imp` via mode-0600 temporary `parfile` (online backup).

Backup behavior:

- SHA-256 sidecar is verified before restore.
- Restore stops dependent running components (`usedBy`, defaulting to all
  running process components), restores, then restarts them.
- Scheduled backup failures emit `backup.failed` and back off exponentially per
  environment/app without blocking other environments.
- External client tools can be overridden with `NEOSCO_SQLCMD`, `NEOSCO_BCP`,
  `NEOSCO_EXP`, and `NEOSCO_IMP`.
- H2 is supported by the backup engine but is not offered as an app provider in
  the UI.

Encryption:

- optional per backup policy;
- AES-256-GCM chunked format;
- password is never stored;
- per-app encrypted backup/restore takes the password on each call;
- scheduled encrypted per-app backups are skipped;
- there is no app-level unlock endpoint; only environment backup encryption has
  unlock/lock;
- a lost password makes encrypted backups unrecoverable.

### 4.4 Process and static apps

- Process deployment is blue/green.
- Static deployment is atomic.
- The previous artifact is retained for rollback.
- Rollback checks schema compatibility metadata.
- A process rollback can return `409 rollback_blocked`.
- Database rollback is never automatic; it is a separate restore.
- Static SPA fallback is declared per artifact; missing files with extensions
  return 404.

No canary, rolling, or gradual traffic strategy exists.

### 4.5 Release sources

- Default source: legacy `release.url`, `release.repo`, `release.token`.
- Named source index: `release.sources`.
- Per-source settings:
  `release.source.<name>.url|repo|token`.
- Source list responses include metadata and `tokenSet`, never the token.
- App setting `releaseSource` selects a source; missing or `default` uses the
  default connection.
- Deleting a source used by an app returns `409`.
- Deploy resolution uses the app's selected source.
- Index sequence guard is per source/repository/channel; the default source keeps
  the legacy sequence key.

### 4.6 Updates and rollback

Artifact selection:

```text
/api/v1/repositories/{repo}/download/{channel}/index.json
```

- Bearer read token.
- Match component, channel, OS, arch, optional version.
- Verify SHA-256 from the index.
- Reject a lower index sequence than the last accepted one.

Launcher updates:

- explicit CLI actions only:
  `--check-launcher-update`, `--update-launcher`, `--rollback-launcher`,
  `--update-channel`, `--allow-downgrade`;
- public GitHub Releases;
- asset must carry a `sha256:` digest;
- same-version updates are clean no-ops; downgrades are refused unless
  `--allow-downgrade` is passed;
- previous binary kept as `.previous`; `--rollback-launcher` restores it and
  records a `launcher.rolled_back` audit event.

### 4.7 Maintenance

Environment windows:

- stored in `maintenance`;
- `GET`/`PUT /environments/{slug}/maintenance`;
- no environment-maintenance UI was found.

Per-app maintenance:

- process/static only;
- stored in app `settings.maintenance`;
- `enabled`, optional message, `retryAfterSeconds`, optional
  `startsAt`/`endsAt`, optional `allowedIps`;
- checked before upstream and before runtime lookup, so a stopped app can answer;
- API: `GET`/`PUT /environments/{slug}/apps/{name}/maintenance`;
- UI: Maintenance tab, overview card, app-list marker.

Response:

```text
503 Service Unavailable
Retry-After: <seconds>
Cache-Control: no-store
X-Neosco-Maintenance: 1
X-Neosco-Maintenance-Scope: application | environment
Vary: Accept, Content-Type
```

Format priority:

1. `?format=json|xml|html`
2. `.json` / `.xml` path suffix
3. `Accept` with quality values, including `+json` / `+xml`
4. request `Content-Type`
5. `X-Requested-With: XMLHttpRequest`
6. HTML fallback

`HEAD` returns status/headers with an empty body. Allowed IPs bypass
maintenance.

Known limits:

- public status reports environment maintenance only, not app maintenance;
- the app list/overview show the configured enabled flag, not computed active
  state;
- a never-deployed app with no context path has no public route to intercept.

### 4.8 Audit

- append-only SQLite `events`;
- no automatic pruning;
- auth, lifecycle, ports, registry, backups, maintenance, secret names, updates,
  and mutating API calls;
- details must not contain secrets;
- public status tests assert that database URLs, credentials, ports, and PIDs do
  not leak.

---

## 5. UI

Ocean workspace:

- environment groups by production/stage/development/custom;
- app groups by database/process/static;
- search, theme toggle, Tools, sign-out;
- add environment and add application;
- overview, settings, backups, query, maintenance, logs tabs;
- start/stop/restart, update, rollback;
- backup create/restore and query console.

Classic tools:

- create environment;
- default and named release sources;
- artifact query;
- ports;
- backups and encryption lock/unlock;
- doctor;
- activity.

---

## 6. Verification

### 6.1 Commands

```bash
cd neosco-launcher
cargo fmt --check
cargo test --locked
```

At snapshot: all executed tests passed, `58 passed; 0 failed` across test
binaries.

Conditional tests:

- live release-source test requires `NEOSCO_LIVE_AK_*`;
- PostgreSQL backup test requires `NEOSCO_TEST_PG=1`;
- SQL Server/Oracle tests use fake client executables;
- Windows process test runs only on Windows.

Do not claim a live database or live release-source test passed when it skipped.

### 6.2 Release assets

`v0.5.0` GitHub SHA-256 digests:

```text
launcher-linux-amd64.tar.gz
  5402660db04dc35b17f6d626ba618013fac80625ef1225b45efe9354f206f7a5
launcher-macos-universal.tar.gz
  a4b93eb06bb2949b5e262ebf01f235f7099ccaa85625b344c25b44f85e2d565a
launcher-windows-amd64.tar.gz
  39be1524ce9d5b4c418725391cc968fe7977155cdfdaf26dfd3629f25268e52d
neosco-launcher-0.5.0-windows-amd64.zip
  396c9cc329ea208cbaf68dd3b33e119c3876e78433d29f0022b15226a1f19cfa
Neosco.Launcher_0.5.0_amd64.AppImage
  b9950c73e1d0599fc51b58e53b73e645cfcf66d9229bf8b7cd89f542d73cc75d
Neosco.Launcher_0.5.0_amd64.deb
  863a62d865e8621b41a5247f2f775028f9c19389a88b703f18d86950a71b23fc
Neosco.Launcher_0.5.0_universal.dmg
  890b24adf03dfaa0c62d02ef1d40ae0237b4125e34dd3a184489eccc18b1fcdc
Neosco.Launcher_0.5.0_x64-setup.exe
  bdf72c93d0ce6890ad2dd5f22f7c86cfd4d22647ad7c647bd9409770943e9b5d
```

Verified locally:

- Linux archive digest matches the GitHub digest.
- Extracted Linux binary reports `neosco-launcher 0.5.0`.
- DMG digest matches.
- DMG contains `Neosco Launcher.app`; engine and desktop binaries are universal
  `x86_64` + `arm64`; no `.command` file.
- Release-binary maintenance requests returned `503` with JSON, XML, and HTML
  content types.
- `HEAD` returned `503`, `retry-after: 75`, and `content-length: 0`.

### 6.3 CI

Latest tag workflows:

```text
launcher v0.5.0 success
desktop  v0.5.0 success
```

The first Ubuntu test run of `v0.5.0` failed the timing-sensitive blue/green
test at `tests/update_rollback.rs:548` (`process_alive(new_pid)`); rerunning
failed jobs passed.

---

## 7. Known gaps

### 7.1 Defects & limitations

- Scheduled encrypted per-app backups never run automatically, and there is no
  app-level unlock endpoint.
- Public status does not report per-app maintenance.
- Environment maintenance has no UI.
- A never-deployed app with no context path is not routable, so maintenance
  cannot intercept it.
- WebSocket `Upgrade` proxying is not implemented (SSE streaming is supported).

### 7.2 Missing/deferred

- Remote backup sync/upload; backups are local filesystem only.
- Full launcher-state backup/restore; no implemented `launcher.db` backup path
  was found.
- Dependency graph.
- Index freshness enforcement beyond the latest index and monotonic sequence.
- Environment maintenance UI.
- Canary/rolling deployment.
- Launcher update controls in the web UI; launcher updates are CLI only.
- Multi-user launcher roles.

### 7.3 Documentation drift

- `contracts/environment.schema.json`, `contracts/launcher-api.md`,
  `docs/operations/backups.md`, `docs/operations/ports.md`, and `README.md`
  were synced with the December 2026 functional review fixes.

### 7.4 Test/verification gaps

- Live artifact-source resolve/download is opt-in and skipped by default.
- PostgreSQL backup/restore is opt-in and skipped by default.
- SQL Server/Oracle tests use fake clients, not live databases.
- Windows/macOS service adoption is covered in CI; Linux service adoption is not
  covered by a dedicated CI job.
- macOS signing is ad-hoc (`APPLE_SIGNING_IDENTITY: "-"`); no notarization step
  was found.
- The blue/green process update test is timing-sensitive and has failed in CI.

---

## 8. Release process

1. Bump `Cargo.toml`.
2. Bump `desktop/src-tauri/Cargo.toml`.
3. Bump `desktop/src-tauri/tauri.conf.json`.
4. Run `cargo fmt --check` and `cargo test --locked`.
5. Build release and prepare the desktop sidecar.
6. Check the desktop crate.
7. Commit and push `main`.
8. Tag `v<version>` and push the tag.
9. Wait for `launcher` and `desktop` workflows.
10. Verify all assets, digests, Linux version, and universal DMG.
11. Write release notes.
12. If the release is part of a larger product, record the version in that
    product's changelog in a separate commit.

Do not hide a failing test with a new release. Investigate and record it.

---

## 9. Key files

- `src/main.rs` — CLI, auth, TLS, state/master key, monitors.
- `src/supervisor.rs` — environments, apps, deploy, rollback, backups,
  maintenance, updates.
- `src/api.rs` — API, proxy routing, maintenance responses.
- `src/store.rs` — SQLite schema and persistence.
- `src/release.rs` — release client and source types.
- `src/db_apps.rs` — database query clients and URL construction.
- `src/backup.rs` — database backup/restore runners.
- `src/backup_crypto.rs` — chunked AES-256-GCM.
- `src/domain.rs` — environment, app, and maintenance types.
- `src/negotiation.rs` — JSON/XML/HTML selection.
- `src/ui/index.html` — Ocean workspace.
- `src/ui/classic.html` — Tools screen.
- `desktop/README.md`, `desktop/prepare-sidecar.sh`,
  `desktop/src-tauri/src/main.rs`.
- `install/README.md`, `install/VERIFY.md`.
- `contracts/launcher-api.md`, `contracts/environment.schema.json`,
  `contracts/routes.md`.
- `docs/operations/*.md`, `docs/design/ocean.md`.

---

## 10. Handoff checklist

1. Read this file and the files listed at the top.
2. Check `git status -sb` and the latest commit.
3. Run the full launcher test suite.
4. Re-run the public forbidden-term scan.
5. Check the latest release assets and digests.
6. Do not change the public naming, update, or release-source contracts without
   explicit approval.
7. Do not add private infrastructure details to this repository.
8. Update this handover when the snapshot changes.
