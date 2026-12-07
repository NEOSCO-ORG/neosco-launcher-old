#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use std::path::Path;
use std::sync::Mutex;
use std::time::Duration;

use tauri::menu::{CheckMenuItem, Menu};
use tauri::{Manager, RunEvent, WebviewUrl, WebviewWindowBuilder};
use tauri_plugin_shell::process::CommandChild;
use tauri_plugin_shell::ShellExt;

#[derive(Debug, Default, serde::Deserialize, serde::Serialize)]
struct DesktopPrefs {
    #[serde(default)]
    web_ui_enabled: bool,
}

fn prefs_path(data: &Path) -> std::path::PathBuf {
    data.join("desktop.json")
}

fn load_prefs(data: &Path) -> DesktopPrefs {
    std::fs::read_to_string(prefs_path(data))
        .ok()
        .and_then(|text| serde_json::from_str(&text).ok())
        .unwrap_or_default()
}

fn save_prefs(data: &Path, prefs: &DesktopPrefs) {
    if let Ok(text) = serde_json::to_string_pretty(prefs) {
        let _ = std::fs::write(prefs_path(data), text + "\n");
    }
}

struct Engine {
    child: Mutex<Option<CommandChild>>,
    url: String,
}

fn main() {
    tauri::Builder::default()
        .plugin(tauri_plugin_shell::init())
        .setup(|app| {
            let data = app.path().app_data_dir()?;
            eprintln!("desktop data: {}", data.display());
            std::fs::create_dir_all(&data)?;
            let address_file = data.join("engine.addr");
            let _ = std::fs::remove_file(&address_file);
            let prefs = load_prefs(&data);
            let args = vec![
                "--listen".to_string(),
                "127.0.0.1:0".to_string(),
                "--address-file".to_string(),
                address_file.to_string_lossy().to_string(),
                "--state".to_string(),
                data.join("launcher.db").to_string_lossy().to_string(),
                "--artifacts".to_string(),
                data.join("artifacts").to_string_lossy().to_string(),
                "--logs".to_string(),
                data.join("logs").to_string_lossy().to_string(),
                "--auth".to_string(),
                "password".to_string(),
            ];
            let sidecar = app.shell().sidecar("neosco-launcher")?;
            eprintln!("spawning launcher sidecar");
            let (mut rx, child) = sidecar.args(args).kill_on_drop(true).spawn()?;
            eprintln!("launcher sidecar spawned");
            tauri::async_runtime::spawn(async move {
                while let Some(event) = rx.recv().await {
                    if let tauri_plugin_shell::process::CommandEvent::Stderr(line) = event {
                        eprintln!("launcher: {}", String::from_utf8_lossy(&line));
                    }
                }
            });
            let address = wait_for_address(&address_file)?;
            eprintln!("launcher address: {address}");
            let url = format!("http://{address}/neosco-launcher/");
            app.manage(Engine {
                child: Mutex::new(Some(child)),
                url: url.clone(),
            });
            let web_ui = CheckMenuItem::with_id(
                app,
                "web-ui",
                "Open Web UI in browser",
                true,
                prefs.web_ui_enabled,
                None::<&str>,
            )?;
            let menu = Menu::with_items(app, &[&web_ui])?;
            app.set_menu(menu)?;
            let icon = tauri::image::Image::from_bytes(include_bytes!("../icons/128x128.png"))?;
            WebviewWindowBuilder::new(app, "main", WebviewUrl::External(url.parse()?))
                .title("Neosco Launcher")
                .icon(icon)?
                .inner_size(1280.0, 860.0)
                .build()?;
            if prefs.web_ui_enabled {
                let _ = open::that(&url);
            }
            Ok(())
        })
        .on_menu_event(|app, event| {
            if event.id == "web-ui" {
                let checked = app
                    .menu()
                    .and_then(|menu| menu.get("web-ui"))
                    .and_then(|item| item.as_check_menuitem().cloned())
                    .and_then(|item| item.is_checked().ok())
                    .unwrap_or(false);
                let data = app.path().app_data_dir().ok();
                if let Some(data) = &data {
                    save_prefs(
                        data,
                        &DesktopPrefs {
                            web_ui_enabled: checked,
                        },
                    );
                }
                if checked {
                    if let Some(engine) = app.try_state::<Engine>() {
                        let _ = open::that(&engine.url);
                    }
                }
            }
        })
        .build(tauri::generate_context!())
        .expect("error while building Neosco Launcher")
        .run(|app, event| {
            if let RunEvent::Exit = event {
                if let Some(engine) = app.try_state::<Engine>() {
                    if let Some(child) = engine.child.lock().unwrap().take() {
                        graceful_stop_sidecar(child);
                    }
                }
            }
        });
}

fn graceful_stop_sidecar(child: CommandChild) {
    #[cfg(unix)]
    {
        let pid = child.pid();
        let pid_str = pid.to_string();
        let _ = std::process::Command::new("kill")
            .args(["-TERM", &pid_str])
            .status();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while std::time::Instant::now() < deadline {
            let alive = std::process::Command::new("kill")
                .args(["-0", &pid_str])
                .status()
                .map(|status| status.success())
                .unwrap_or(false);
            if !alive {
                return;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }
    let _ = child.kill();
}

fn wait_for_address(path: &Path) -> Result<String, String> {
    for _ in 0..150 {
        if let Ok(value) = std::fs::read_to_string(path) {
            let value = value.trim();
            if !value.is_empty() {
                return Ok(value.to_string());
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    Err(format!(
        "launcher did not publish its address at {}",
        path.display()
    ))
}
