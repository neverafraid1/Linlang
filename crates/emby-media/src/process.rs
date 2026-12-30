//! Process helpers for media subprocesses.

use std::ffi::OsStr;

/// Proxy-related environment variables that media subprocesses must not inherit.
pub const MEDIA_PROXY_ENV_VARS: [&str; 8] = [
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "all_proxy",
    "no_proxy",
];

/// Force media subprocesses to access STRM/remote media targets directly.
///
/// Metadata providers may use Linlang's configured proxy, but media traffic is a
/// user-provided source and must not be routed through process or system proxy
/// configuration.
pub fn force_direct_media_network(
    command: &mut tokio::process::Command,
) -> &mut tokio::process::Command {
    for var in MEDIA_PROXY_ENV_VARS {
        command.env_remove(var);
    }
    command
}

/// Start with direct media networking and terminate the child if its owner is dropped.
pub fn media_command(path: impl AsRef<OsStr>) -> tokio::process::Command {
    let mut command = tokio::process::Command::new(path);
    force_direct_media_network(&mut command).kill_on_drop(true);
    command
}

/// Shared by the startup check and administrator diagnostics. A successful
/// exit alone would also accept an unrelated executable.
pub async fn binary_version(path: &std::path::Path, tool: &str) -> crate::MediaResult<String> {
    use crate::MediaError;
    let mut command = media_command(path);
    command.arg("-version");
    let output = tokio::time::timeout(std::time::Duration::from_secs(10), command.output())
        .await
        .map_err(|_| MediaError::GatewayTimeout(format!("{tool} 版本检查超时")))??;
    if !output.status.success() {
        return Err(MediaError::InternalError(format!(
            "{tool} 退出状态为 {}",
            output.status
        )));
    }
    let text = String::from_utf8_lossy(&output.stdout);
    let version = text
        .lines()
        .next()
        .and_then(|line| line.strip_prefix(&format!("{tool} version ")))
        .and_then(|line| line.split_whitespace().next())
        .ok_or_else(|| MediaError::InternalError(format!("未识别到 {tool} 版本")))?;
    Ok(version.to_owned())
}

pub fn extraction_command(ffmpeg_path: &std::path::Path) -> tokio::process::Command {
    let mut command = media_command(ffmpeg_path);
    command
        .args(["-hide_banner", "-nostdin", "-loglevel", "error", "-y"])
        .stdout(std::process::Stdio::null());
    command
}

pub fn encoder_is_available(encoders: &str, name: &str) -> bool {
    encoders.lines().any(|line| {
        let mut parts = line.split_whitespace();
        matches!(parts.next(), Some(flags) if flags.starts_with('V')) && parts.next() == Some(name)
    })
}

pub async fn video_encoders(path: &std::path::Path) -> crate::MediaResult<String> {
    use crate::MediaError;
    let mut command = media_command(path);
    command.args(["-hide_banner", "-encoders"]);
    let output = tokio::time::timeout(std::time::Duration::from_secs(10), command.output())
        .await
        .map_err(|_| MediaError::GatewayTimeout("FFmpeg encoder probe timed out".into()))??;
    if !output.status.success() {
        return Err(MediaError::InternalError(format!(
            "FFmpeg encoder probe exited with {}",
            output.status
        )));
    }
    String::from_utf8(output.stdout)
        .map_err(|_| MediaError::InternalError("Invalid FFmpeg encoder listing".into()))
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn direct_media_network_strips_proxy_variables() {
        let command = media_command("ffmpeg");
        let environment: std::collections::HashMap<_, _> = command
            .as_std()
            .get_envs()
            .map(|(name, value)| {
                (
                    name.to_string_lossy().into_owned(),
                    value.map(|value| value.to_string_lossy().into_owned()),
                )
            })
            .collect();

        assert_eq!(environment.get("HTTP_PROXY"), Some(&None));
        assert_eq!(environment.get("HTTPS_PROXY"), Some(&None));
    }
}
