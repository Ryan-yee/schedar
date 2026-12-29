//! Local credential storage (`~/.config/schedar/credentials.json`) for `schedarctl`.

use std::collections::BTreeMap;
use std::path::PathBuf;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

#[derive(Debug, Default, Serialize, Deserialize)]
struct CredentialsFile {
    #[serde(default)]
    servers: BTreeMap<String, String>,
}

/// Resolves the credentials JSON path (`SCHEDAR_CREDENTIALS_FILE` overrides default).
pub fn credentials_path() -> Option<PathBuf> {
    if let Ok(override_path) = std::env::var("SCHEDAR_CREDENTIALS_FILE") {
        let trimmed = override_path.trim();
        if !trimmed.is_empty() {
            return Some(PathBuf::from(trimmed));
        }
    }
    let home = std::env::var("HOME")
        .or_else(|_| std::env::var("USERPROFILE"))
        .ok()?;
    let trimmed = home.trim();
    if trimmed.is_empty() {
        return None;
    }
    Some(
        PathBuf::from(trimmed)
            .join(".config")
            .join("schedar")
            .join("credentials.json"),
    )
}

fn normalize_server_key(server: &str) -> String {
    server.trim().trim_end_matches('/').to_string()
}

fn read_file(path: &PathBuf) -> CredentialsFile {
    let Ok(raw) = std::fs::read_to_string(path) else {
        return CredentialsFile::default();
    };
    serde_json::from_str(&raw).unwrap_or_default()
}

fn write_file(path: &PathBuf, data: &CredentialsFile) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("failed to create credentials dir {}", parent.display()))?;
    }
    let json = serde_json::to_string_pretty(data)?;
    std::fs::write(path, json)
        .with_context(|| format!("failed to write credentials file {}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
    }
    Ok(())
}

/// Loads a saved bearer token for `server` from the credentials file, if present.
pub fn load_token(server: &str) -> Option<String> {
    let path = credentials_path()?;
    load_token_from(&path, server)
}

pub fn load_token_from(path: &PathBuf, server: &str) -> Option<String> {
    let file = read_file(path);
    file.servers
        .get(&normalize_server_key(server))
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

/// Persists a bearer token for `server`.
pub fn save_token(server: &str, token: &str) -> Result<()> {
    let path = credentials_path().context("could not determine credentials file path")?;
    save_token_to(&path, server, token)
}

pub fn save_token_to(path: &PathBuf, server: &str, token: &str) -> Result<()> {
    let mut file = read_file(path);
    file.servers
        .insert(normalize_server_key(server), token.trim().to_string());
    write_file(path, &file)
}

/// Removes any saved bearer token for `server`. Returns `true` if an entry was removed.
pub fn remove_token(server: &str) -> Result<bool> {
    let Some(path) = credentials_path() else {
        return Ok(false);
    };
    remove_token_from(&path, server)
}

pub fn remove_token_from(path: &PathBuf, server: &str) -> Result<bool> {
    if !path.exists() {
        return Ok(false);
    }
    let mut file = read_file(path);
    let removed = file.servers.remove(&normalize_server_key(server)).is_some();
    if removed {
        write_file(path, &file)?;
    }
    Ok(removed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credentials_save_load_and_remove_roundtrip() {
        let dir = std::env::temp_dir().join(format!("schedar-cli-creds-{}", uuid::Uuid::now_v7()));
        let file = dir.join("credentials.json");

        assert_eq!(load_token_from(&file, "http://127.0.0.1:8080/"), None);
        save_token_to(&file, "http://127.0.0.1:8080/", "tok-123").unwrap();
        assert_eq!(
            load_token_from(&file, "http://127.0.0.1:8080").as_deref(),
            Some("tok-123")
        );
        assert!(remove_token_from(&file, "http://127.0.0.1:8080").unwrap());
        assert_eq!(load_token_from(&file, "http://127.0.0.1:8080"), None);
        assert!(!remove_token_from(&file, "http://127.0.0.1:8080").unwrap());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
