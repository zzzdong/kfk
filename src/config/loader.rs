use super::model::AppConfig;
use std::path::Path;
use std::path::PathBuf;

const CONFIG_DIR: &str = ".kfk";
const CONFIG_FILE: &str = "config.toml";

/// Get config file path (~/.kfk/config.toml)
pub fn config_path() -> PathBuf {
    let home = dirs::home_dir().expect("Cannot find home directory");
    home.join(CONFIG_DIR).join(CONFIG_FILE)
}

/// Load config from file.
///
/// A missing file yields the default config. A file that exists but cannot be
/// read or parsed is an error instead of silently falling back to the default
/// config (which would overwrite the user's config on the next save).
pub fn load_config() -> Result<AppConfig, String> {
    load_config_from(&config_path())
}

fn load_config_from(path: &Path) -> Result<AppConfig, String> {
    match std::fs::read_to_string(path) {
        Ok(content) => toml::from_str(&content)
            .map_err(|e| format!("Failed to parse config '{}': {e}", path.display())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(AppConfig::default()),
        Err(e) => Err(format!("Failed to read config '{}': {e}", path.display())),
    }
}

/// Save config to file atomically with restrictive permissions.
pub fn save_config(config: &AppConfig) -> Result<(), String> {
    save_config_to(&config_path(), config)
}

fn save_config_to(path: &Path, config: &AppConfig) -> Result<(), String> {
    let parent = path
        .parent()
        .ok_or_else(|| format!("Invalid config path: {}", path.display()))?;
    std::fs::create_dir_all(parent).map_err(|e| format!("Failed to create config dir: {e}"))?;
    set_dir_permissions(parent)?;

    let content =
        toml::to_string_pretty(config).map_err(|e| format!("Failed to serialize config: {e}"))?;
    let tmp = parent.join(format!(
        ".{}.tmp.{}",
        path.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or(CONFIG_FILE),
        std::process::id()
    ));
    write_private_file(&tmp, &content)?;
    std::fs::rename(&tmp, path).map_err(|e| {
        let _ = std::fs::remove_file(&tmp);
        format!("Failed to replace config '{}': {e}", path.display())
    })?;
    Ok(())
}

#[cfg(unix)]
fn set_dir_permissions(dir: &Path) -> Result<(), String> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
        .map_err(|e| format!("Failed to set config dir permissions: {e}"))
}

#[cfg(not(unix))]
fn set_dir_permissions(_dir: &Path) -> Result<(), String> {
    Ok(())
}

#[cfg(unix)]
fn write_private_file(path: &Path, content: &str) -> Result<(), String> {
    use std::io::Write;
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)
        .map_err(|e| format!("Failed to write config: {e}"))?;
    file.write_all(content.as_bytes())
        .map_err(|e| format!("Failed to write config: {e}"))?;
    file.sync_all()
        .map_err(|e| format!("Failed to sync config: {e}"))?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
        .map_err(|e| format!("Failed to set config permissions: {e}"))?;
    Ok(())
}

#[cfg(not(unix))]
fn write_private_file(path: &Path, content: &str) -> Result<(), String> {
    std::fs::write(path, content).map_err(|e| format!("Failed to write config: {e}"))
}

/// Get active cluster config by name
pub fn get_cluster(name: &str) -> Result<(String, super::model::ClusterConfig), String> {
    let config = load_config()?;
    let cluster_name = if name.is_empty() {
        config.current_cluster.as_deref().unwrap_or("local")
    } else {
        name
    };
    let cluster = config
        .clusters
        .get(cluster_name)
        .ok_or_else(|| format!("Cluster '{cluster_name}' not found"))?;
    Ok((cluster_name.to_string(), cluster.clone()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_config_path(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "kfk-test-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        dir.join(CONFIG_FILE)
    }

    #[test]
    fn missing_config_returns_default() {
        let path = temp_config_path("missing");
        let config = load_config_from(&path).expect("missing config should default");
        assert!(config.clusters.contains_key("local"));
    }

    #[test]
    fn corrupt_config_returns_error() {
        let path = temp_config_path("corrupt");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, "not = [valid toml").unwrap();
        let err = load_config_from(&path).expect_err("corrupt config must fail");
        assert!(err.contains("Failed to parse config"), "unexpected: {err}");
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn save_and_load_roundtrip() {
        let path = temp_config_path("roundtrip");
        let config = AppConfig::default();
        save_config_to(&path, &config).expect("save");
        let loaded = load_config_from(&path).expect("load");
        assert_eq!(loaded.current_cluster, config.current_cluster);
        assert!(loaded.clusters.contains_key("local"));

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
            let dir_mode = std::fs::metadata(path.parent().unwrap())
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(dir_mode, 0o700);
        }
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }
}
