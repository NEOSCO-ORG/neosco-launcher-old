# Neosco Launcher desktop

Tauri 2 desktop shell for Linux, macOS, and Windows. It starts the launcher
engine on an ephemeral loopback port and opens the existing launcher UI in a
native window.

## Build

Build the engine first, then prepare the sidecar for the current target:

```bash
cargo build --release --locked
cd desktop
cargo build --release --manifest-path src-tauri/Cargo.toml
```

For a distributable bundle:

```bash
cargo build --release --locked
./prepare-sidecar.sh release
cd src-tauri
cargo tauri build
```

`prepare-sidecar.sh` copies the engine to the target-triple name required by
Tauri's `externalBin`. The browser-facing Web UI is off by default; use the
desktop menu item to open it in the system browser.

The **Open Web UI in browser** preference is stored in `desktop.json` in the
same app-data directory. It is off by default.

The desktop app stores its engine in the platform app-data directory. On Linux
that is normally `~/.local/share/com.neosco.launcher/`. The SQLite database,
activity history, artifacts, logs, and master key live there and survive app
restarts and updates.

Build bundles for the current platform with:

```bash
cd desktop
npx --yes @tauri-apps/cli@2 build --bundles deb   # Linux example
```

Tag builds use `.github/workflows/desktop.yml` to attach `.deb`/`.AppImage`,
`.dmg` (universal Intel and Apple Silicon), and `.exe` installers to the GitHub
release.

