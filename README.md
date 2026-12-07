<img src="assets/icon.png" width="96" height="96" alt="Neosco Launcher">

# Neosco Launcher

Neosco Launcher: one public listener, environment supervision, static/process
runtimes, private release updates, persisted port blocks, and a first-run admin
UI.

## Layout

```text
src/             supervisor, proxy, release client, UI, ports, store
desktop/         Tauri 2 desktop shell for Linux/macOS/Windows
tests/           integration, auth, backup, ports, live artifact source
install/         macOS/Windows/Linux service installers
contracts/       environment, artifact, component-config, launcher API
ci/              release assets
docs/            ports and private artifact source
```

## Quick start

```bash
cargo test
cargo build --release
./target/release/neosco-launcher --listen 127.0.0.1:8080 --auth password
```

Open `http://127.0.0.1:8080/neosco-launcher/`. On first run, create the launcher
admin password. Configure the private artifact source with a client repository
and read-only token.

Environment port blocks default to `41000-41999`, block size 8. See
[docs/operations/ports.md](docs/operations/ports.md).

## Releases and updates

Public launcher installers are attached to
[GitHub Releases](https://github.com/NEOSCO-ORG/neosco-launcher/releases/latest):
`.deb`/`.AppImage` for Linux, one universal `.dmg` for macOS (Intel and Apple
Silicon), and `.exe` for Windows x64. The macOS desktop DMG contains a normal
`.app`; the headless build is `launcher-macos-universal.tar.gz`, not a DMG.

The desktop app starts the launcher engine on an ephemeral loopback port and
opens the existing UI in a native window. The **Open Web UI in browser** menu
item is off by default; the engine does not advertise a fixed browser URL until
the user enables it.

Launcher updates are **explicit user actions**. There is no background or
automatic self-update:

```bash
neosco-launcher --check-launcher-update
neosco-launcher --update-launcher

# Preview channel
neosco-launcher --check-launcher-update --update-channel preview
neosco-launcher --update-launcher --update-channel preview
```

The updater uses the GitHub release API and its `sha256:` asset digest. It does
not require a `launcher-manifest.json`. The previous binary is kept; roll back
explicitly with:

```bash
neosco-launcher --rollback-launcher
```

Artifact indexes are versioned. The launcher records the highest accepted
sequence per repository and channel and rejects a lower sequence as a rollback.

Private application artifacts come from the artifact domain and client-specific
read token entered manually on first launch. Registry credentials can be changed
at any time in the launcher UI. They are not stored in this repository or in
GitHub Actions.

The launcher keeps an append-only SQLite activity log for auth, configuration,
environment, port, backup, maintenance, update, and API actions. It survives
restarts and upgrades; see the Activity panel or `GET /api/v1/activity`.

Backups are written with a SHA-256 sidecar and verified before restore. Restore
refuses a modified or truncated backup. Encrypted backups use a password entered
in the Backups panel; the password is not stored, and the derived key is held in
memory only for the current launcher process. Crash restarts use exponential
backoff capped at five minutes. See [backups](docs/operations/backups.md).

## Applications

Each environment contains typed applications:

- **Database** — SQLite, PostgreSQL, MySQL, SQL Server, Oracle; query console,
  backups, retention, optional backup encryption. SQL Server uses `bcp` data
  archives; Oracle uses `exp`/`imp`.
- **Process** — selected release source, channel, pinned version, deployment
  strategy, context path, environment variables.
- **Static** — selected release source, channel, atomic deployment, context
  path, SPA fallback.
- **Maintenance mode** — per-app 503 with `Retry-After`, scheduled windows,
  allowed IPs, and JSON/XML/HTML content negotiation based on the request.

The launcher UI is a three-column workspace: environment, application, and
application settings.

## Docs

- [Ports](docs/operations/ports.md)
- [Private artifact source](docs/operations/artifact-source.md)
- [Activity log](docs/operations/activity-log.md)
- [Backups](docs/operations/backups.md)
- [Applications](docs/operations/apps.md)
- [Ocean workspace design](docs/design/ocean.md)
- [Handover](docs/HANDOVER.md)
- [Launcher API](contracts/launcher-api.md)
- [Routes](contracts/routes.md)
