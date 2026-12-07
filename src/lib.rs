pub mod api;
pub mod archive;
pub mod auth;
pub mod backup;
pub mod backup_crypto;
pub mod db_apps;
pub mod domain;
pub mod github;
pub mod launcher_update;
pub mod negotiation;
pub mod ports;
pub mod proxy;
pub mod release;
pub mod secrets;
pub mod static_files;
pub mod store;
pub mod supervisor;
pub mod ui;

#[cfg(test)]
pub(crate) static ENV_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
