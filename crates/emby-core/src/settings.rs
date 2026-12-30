//! Shared media enhancement policy and strict decoding for persisted settings.

use serde::{Deserialize, Serialize};
use std::path::{Component, PathBuf};

/// Optional environment variable specifying additional absolute host roots
/// authorized as local `.strm` playback targets (using the OS path-list
/// separator, e.g. `:/mnt/fuse:/mnt/cd2` on Unix).
pub const ALLOWED_LOCAL_STRM_ROOTS_ENV: &str = "ALLOWED_LOCAL_STRM_ROOTS";

/// Parse and fail-closed validate an OS path-list of allowed local STRM roots.
/// Every non-empty entry must be an absolute path without `..` segments.
pub fn parse_allowed_local_strm_roots(raw: &str) -> Result<Vec<PathBuf>, &'static str> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    let mut roots = Vec::new();
    for entry in std::env::split_paths(trimmed) {
        if entry.as_os_str().is_empty() {
            continue;
        }
        if !entry.is_absolute()
            || entry
                .components()
                .any(|component| component == Component::ParentDir)
        {
            return Err("ALLOWED_LOCAL_STRM_ROOTS entries must be absolute paths without '..'");
        }
        if !roots.contains(&entry) {
            roots.push(entry);
        }
    }
    Ok(roots)
}

/// Read configured allowed local STRM target roots from the process environment.
/// Missing or blank values yield an empty list; malformed entries fail closed.
pub fn allowed_local_strm_roots_from_env() -> Result<Vec<PathBuf>, &'static str> {
    match std::env::var(ALLOWED_LOCAL_STRM_ROOTS_ENV) {
        Ok(raw) => parse_allowed_local_strm_roots(&raw),
        Err(std::env::VarError::NotPresent) => Ok(Vec::new()),
        Err(std::env::VarError::NotUnicode(_)) => {
            Err("ALLOWED_LOCAL_STRM_ROOTS must be valid UTF-8")
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MediaInfoPersistMode {
    // Do not write `-mediainfo.json` files.
    #[default]
    Off,
    // Mirror `-mediainfo.json` under `{data_dir}/mediainfo/...` (safe for read-only media mounts).
    Central,
    // Write `<stem>-mediainfo.json` beside each media or `.strm` file for StrmAssistant / Symedia.
    Alongside,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default, deny_unknown_fields)]
pub struct EnhancementConfig {
    // 全局后台媒体信息探测最大并发数 (1..=16)
    pub media_info_concurrency: usize,
    // 全局后台元数据刮削最大并发数 (1..=16)
    pub metadata_scrape_concurrency: usize,
    // 全局片头片尾/缩略图 FFmpeg 最大并发数 (1..=4)
    pub marker_detection_concurrency: usize,
    // 入库扫描时是否允许主动探测远程 STRM 媒体信息（受并发与间隔限流保护，默认关闭）
    pub extract_remote_strm_media_info: bool,
    // 远程 STRM 探测最小请求间隔（毫秒，0..=60000，防网盘风控）
    pub remote_strm_probe_interval_ms: u64,
    // 优先读取旁路或集中目录中的 `-mediainfo.json` 缓存（免重复探测）
    pub prefer_strm_mediainfo_sidecar: bool,
    // 探测成功后是否将媒体信息持久化为 `-mediainfo.json`（默认关闭）
    pub persist_media_info_mode: MediaInfoPersistMode,
    // 启用中文拼音全拼、首字母缩写及简繁混搜（默认开启）
    pub enable_chinese_search: bool,
    // 启用中文按拼音首字母排序与客户端 A–Z 索引条定位（默认开启）
    pub enable_pinyin_sort: bool,
    // 启用近期连载剧集定时追更元数据刷新（默认关闭）
    pub enable_episode_catch_up: bool,
    // 追更刷新回溯天数（最近入库或播出的单集，范围 1..=90，默认 14）
    pub episode_catch_up_lookback_days: u32,
    // 媒体库首选中文时，自动尝试补全不含中文字符的单集标题（默认开启）
    pub episode_catch_up_refresh_non_chinese_titles: bool,
}

impl Default for EnhancementConfig {
    fn default() -> Self {
        Self {
            media_info_concurrency: 2,
            metadata_scrape_concurrency: 3,
            marker_detection_concurrency: 1,
            extract_remote_strm_media_info: false,
            remote_strm_probe_interval_ms: 1000,
            prefer_strm_mediainfo_sidecar: true,
            persist_media_info_mode: MediaInfoPersistMode::Off,
            enable_chinese_search: true,
            enable_pinyin_sort: true,
            enable_episode_catch_up: false,
            episode_catch_up_lookback_days: 14,
            episode_catch_up_refresh_non_chinese_titles: true,
        }
    }
}

impl EnhancementConfig {
    pub fn sanitized(mut self) -> Self {
        self.media_info_concurrency = self.media_info_concurrency.clamp(1, 16);
        self.metadata_scrape_concurrency = self.metadata_scrape_concurrency.clamp(1, 16);
        self.marker_detection_concurrency = self.marker_detection_concurrency.clamp(1, 4);
        self.remote_strm_probe_interval_ms = self.remote_strm_probe_interval_ms.min(60_000);
        self.episode_catch_up_lookback_days = self.episode_catch_up_lookback_days.clamp(1, 90);
        self
    }

    pub fn parse_persisted(raw: Option<&str>) -> serde_json::Result<Self> {
        let Some(raw) = raw else {
            return Ok(Self::default());
        };
        if !raw.trim_start().starts_with('{') {
            return Err(serde::de::Error::custom("Expected a configuration object"));
        }
        let cfg: Self = serde_json::from_str(raw)?;
        if cfg != cfg.clone().sanitized() {
            return Err(serde::de::Error::custom(
                "Persisted enhancement setting out of range",
            ));
        }
        Ok(cfg)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn persisted_global_requires_known_names_and_in_range_values() -> serde_json::Result<()> {
        let saved = EnhancementConfig::parse_persisted(Some(r#"{"EnableEpisodeCatchUp":true}"#))?;
        assert!(saved.enable_episode_catch_up);
        assert_eq!(
            EnhancementConfig::parse_persisted(Some(&serde_json::to_string(&saved)?))?,
            saved
        );
        for raw in [
            r#"{"enableEpisodeCatchUp":true}"#,
            r#"{"EnableEpisodeCatchup":false}"#,
            r#"{"EnableEpisodeCatchUp":true,"Unknown":0}"#,
            r#"{"MediaInfoConcurrency":0}"#,
            r#"{"MetadataScrapeConcurrency":17}"#,
            r#"{"MarkerDetectionConcurrency":5}"#,
            r#"{"RemoteStrmProbeIntervalMs":60001}"#,
            r#"{"EpisodeCatchUpLookbackDays":91}"#,
        ] {
            assert!(
                EnhancementConfig::parse_persisted(Some(raw)).is_err(),
                "{raw}"
            );
        }
        Ok(())
    }

    #[test]
    fn missing_config_uses_defaults_but_null_is_invalid() -> serde_json::Result<()> {
        assert_eq!(
            EnhancementConfig::parse_persisted(None)?,
            EnhancementConfig::default()
        );
        for invalid in ["null", "[]", r#"{"EnablePinyinSort":null}"#] {
            assert!(EnhancementConfig::parse_persisted(Some(invalid)).is_err());
        }
        Ok(())
    }

    #[test]
    fn allowed_local_strm_roots_rejects_relative_and_parent_traversal() {
        assert_eq!(
            parse_allowed_local_strm_roots("").unwrap(),
            Vec::<PathBuf>::new()
        );
        assert_eq!(
            parse_allowed_local_strm_roots("   ").unwrap(),
            Vec::<PathBuf>::new()
        );
        let parsed = parse_allowed_local_strm_roots("/mnt/cd2:/mnt/fuse:/mnt/cd2").unwrap();
        assert_eq!(
            parsed,
            vec![PathBuf::from("/mnt/cd2"), PathBuf::from("/mnt/fuse")]
        );
        assert!(parse_allowed_local_strm_roots("relative/path").is_err());
        assert!(parse_allowed_local_strm_roots("/mnt/cd2:../escape").is_err());
        assert!(parse_allowed_local_strm_roots("/mnt/cd2/../etc").is_err());
    }
}
