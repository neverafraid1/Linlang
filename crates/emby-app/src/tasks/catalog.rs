use crate::error::{AppError, AppResult};
use chrono::Utc;
use emby_db::repo::tasks::TaskDefinition;
use serde_json::Value;

use super::triggers::{self, daily_triggers, hourly_triggers, no_triggers};

pub const REFRESH_LIBRARY_TASK_KEY: &str = "RefreshLibrary";
pub const INTRO_MARKERS_TASK_KEY: &str = "markers";
pub const REFRESH_CHAPTER_IMAGES_TASK_KEY: &str = "RefreshChapterImages";
pub const REFRESH_RECENT_EPISODES_TASK_KEY: &str = "RefreshRecentEpisodes";
pub const DUCKLOG_IMPORT_TASK_KEY: &str = "DuckLogImportPlaystates";
pub const DUCKLOG_EXPORT_TASK_KEY: &str = "DuckLogExportPlaystates";
pub const TRAKT_IMPORT_TASK_KEY: &str = "TraktImportPlaystates";
pub const TRAKT_EXPORT_TASK_KEY: &str = "TraktExportPlaystates";
pub const CLEAN_PLAYBACK_REPORTING_TASK_KEY: &str = "CleanPlaybackReportingHistory";
pub const REFRESH_EXTERNAL_LISTS_TASK_KEY: &str = "RefreshExternalLists";
pub const REFRESH_LIBRARY_COVERS_TASK_KEY: &str = "RefreshLibraryCovers";

const REFRESH_LIBRARY_TASK_ID: &str = "e5f76bba9f97427ebaa36e0467770001";
const INTRO_MARKERS_TASK_ID: &str = "e5f76bba9f97427ebaa36e0467770002";
const REFRESH_CHAPTER_IMAGES_TASK_ID: &str = "e5f76bba9f97427ebaa36e0467770003";
pub const REFRESH_RECENT_EPISODES_TASK_ID: &str = "e5f76bba9f97427ebaa36e0467770004";
const DUCKLOG_IMPORT_TASK_ID: &str = "e5f76bba9f97427ebaa36e0467770005";
const DUCKLOG_EXPORT_TASK_ID: &str = "e5f76bba9f97427ebaa36e0467770006";
const TRAKT_IMPORT_TASK_ID: &str = "e5f76bba9f97427ebaa36e0467770007";
const TRAKT_EXPORT_TASK_ID: &str = "e5f76bba9f97427ebaa36e0467770008";
const CLEAN_PLAYBACK_REPORTING_TASK_ID: &str = "e5f76bba9f97427ebaa36e0467770009";
const REFRESH_EXTERNAL_LISTS_TASK_ID: &str = "e5f76bba9f97427ebaa36e0467770010";
const REFRESH_LIBRARY_COVERS_TASK_ID: &str = "e5f76bba9f97427ebaa36e0467770011";

struct BuiltinTask {
    id: &'static str,
    key: &'static str,
    name: &'static str,
    description: &'static str,
    category: &'static str,
    default_triggers: fn() -> Value,
}

const BUILTIN_TASKS: [BuiltinTask; 11] = [
    BuiltinTask {
        id: REFRESH_LIBRARY_TASK_ID,
        key: REFRESH_LIBRARY_TASK_KEY,
        name: "扫描媒体库",
        description: "扫描媒体库中的新增和已更新文件。",
        category: "媒体库",
        default_triggers: no_triggers,
    },
    BuiltinTask {
        id: INTRO_MARKERS_TASK_ID,
        key: INTRO_MARKERS_TASK_KEY,
        name: "检测剧集片头片尾",
        description: "为已启用的剧集检测片头和片尾的起止时间。",
        category: "媒体库",
        default_triggers: no_triggers,
    },
    BuiltinTask {
        id: REFRESH_CHAPTER_IMAGES_TASK_ID,
        key: REFRESH_CHAPTER_IMAGES_TASK_KEY,
        name: "提取视频预览缩略图",
        description: "为视频生成预览缩略图。",
        category: "媒体库",
        default_triggers: no_triggers,
    },
    BuiltinTask {
        id: REFRESH_RECENT_EPISODES_TASK_ID,
        key: REFRESH_RECENT_EPISODES_TASK_KEY,
        name: "追更元数据刷新",
        description: "为近期入库或播出的连载剧集自动补全缺失标题、简介与单集封面。",
        category: "媒体库",
        default_triggers: no_triggers,
    },
    BuiltinTask {
        id: DUCKLOG_IMPORT_TASK_ID,
        key: DUCKLOG_IMPORT_TASK_KEY,
        name: "从 DuckLog 导入观看状态",
        description: "从已连接的 DuckLog 账号增量导入已看记录与续播进度。",
        category: "DuckLog",
        default_triggers: no_triggers,
    },
    BuiltinTask {
        id: DUCKLOG_EXPORT_TASK_ID,
        key: DUCKLOG_EXPORT_TASK_KEY,
        name: "导出观看状态到 DuckLog",
        description: "将本地新增已看记录差异同步到已连接的 DuckLog 账号。",
        category: "DuckLog",
        default_triggers: no_triggers,
    },
    BuiltinTask {
        id: TRAKT_IMPORT_TASK_ID,
        key: TRAKT_IMPORT_TASK_KEY,
        name: "从 Trakt 导入观看状态",
        description: "从已连接的 Trakt 账号增量导入已看记录与续播进度。",
        category: "Trakt",
        default_triggers: no_triggers,
    },
    BuiltinTask {
        id: TRAKT_EXPORT_TASK_ID,
        key: TRAKT_EXPORT_TASK_KEY,
        name: "导出观看状态到 Trakt",
        description: "将本地新增已看记录与片库 Collection 差异同步到已连接的 Trakt 账号。",
        category: "Trakt",
        default_triggers: no_triggers,
    },
    BuiltinTask {
        id: CLEAN_PLAYBACK_REPORTING_TASK_ID,
        key: CLEAN_PLAYBACK_REPORTING_TASK_KEY,
        name: "清理过期播放统计记录",
        description: "按配置的保留天数自动清理过期的播放统计明细记录。",
        category: "播放统计",
        default_triggers: daily_triggers,
    },
    BuiltinTask {
        id: REFRESH_EXTERNAL_LISTS_TASK_ID,
        key: REFRESH_EXTERNAL_LISTS_TASK_KEY,
        name: "同步外部榜单",
        description: "按配置周期自动拉取 MDBList 与 TMDB 外部榜单并同步关联虚拟库或合集。",
        category: "媒体库",
        default_triggers: hourly_triggers,
    },
    BuiltinTask {
        id: REFRESH_LIBRARY_COVERS_TASK_ID,
        key: REFRESH_LIBRARY_COVERS_TASK_KEY,
        name: "刷新媒体库与合集封面",
        description: "为未排除的媒体库和合集重新生成静态艺术封面（自动跳过手动上传的封面）。",
        category: "媒体库",
        default_triggers: no_triggers,
    },
];

pub(super) fn builtin_task_definitions() -> Vec<TaskDefinition> {
    BUILTIN_TASKS
        .iter()
        .map(|task| TaskDefinition {
            id: task.id,
            key: task.key,
            name: task.name,
            description: task.description,
            category: task.category,
            triggers: (task.default_triggers)(),
        })
        .collect()
}

pub async fn ensure_builtin_tasks(pool: &emby_db::PgPool) -> AppResult<()> {
    let tx = emby_db::begin_tx(pool).await?;
    ensure_builtin_tasks_tx(&tx).await?;
    tx.commit().await.map_err(Into::into)
}

pub(super) async fn ensure_builtin_tasks_tx(tx: &emby_db::DbTransaction) -> AppResult<()> {
    emby_db::repo::tasks::upsert_definitions_tx(tx, &builtin_task_definitions())
        .await
        .map_err(Into::into)
}

/// Only replace the exact managed schedule or an empty schedule, preserving user edits.
pub async fn sync_catch_up_default_trigger_tx(
    tx: &emby_db::DbTransaction,
    enabled: bool,
) -> AppResult<()> {
    if !emby_db::repo::tasks::lock_task_definition_tx(
        tx,
        REFRESH_RECENT_EPISODES_TASK_ID,
        REFRESH_RECENT_EPISODES_TASK_KEY,
    )
    .await?
    {
        return Err(AppError::InternalError(format!(
            "Missing episode catch-up task definition: {REFRESH_RECENT_EPISODES_TASK_KEY}"
        )));
    }
    let managed = triggers::managed_catch_up_triggers();
    let (expected, replacement) = if enabled {
        (no_triggers(), managed)
    } else {
        (managed, no_triggers())
    };
    let next_run_at =
        triggers::next_run_after(&replacement, Utc::now()).map_err(AppError::InternalError)?;
    emby_db::repo::tasks::replace_matching_schedule_tx(
        tx,
        REFRESH_RECENT_EPISODES_TASK_ID,
        &expected,
        &replacement,
        next_run_at,
        enabled,
    )
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};

    use anyhow::Context;
    use serde_json::json;

    use super::*;
    use crate::tasks::triggers::{TICKS_PER_HOUR, interval_triggers, validate_triggers};

    #[test]
    fn builtin_media_tasks_are_disabled_by_default_and_localized() -> anyhow::Result<()> {
        let tasks = builtin_task_definitions();
        for (key, name) in [
            (INTRO_MARKERS_TASK_KEY, "检测剧集片头片尾"),
            (REFRESH_LIBRARY_TASK_KEY, "扫描媒体库"),
            (REFRESH_CHAPTER_IMAGES_TASK_KEY, "提取视频预览缩略图"),
            (REFRESH_LIBRARY_COVERS_TASK_KEY, "刷新媒体库与合集封面"),
        ] {
            let task = tasks
                .iter()
                .find(|task| task.key == key)
                .with_context(|| format!("missing media task {key}"))?;
            assert_eq!(task.name, name, "{key}");
            assert_eq!(task.category, "媒体库", "{key}");
            assert_eq!(task.triggers, json!([]), "{key}");
        }

        let external_lists = tasks
            .iter()
            .find(|task| task.key == REFRESH_EXTERNAL_LISTS_TASK_KEY)
            .context("missing external list sync task")?;
        assert_eq!(external_lists.name, "同步外部榜单");
        assert_eq!(external_lists.category, "媒体库");
        assert_eq!(external_lists.triggers, interval_triggers(TICKS_PER_HOUR));
        Ok(())
    }

    #[test]
    fn builtin_catalog_contains_exactly_eleven_stable_localized_tasks() -> anyhow::Result<()> {
        let tasks = builtin_task_definitions();
        assert_eq!(tasks.len(), 11);
        let mut ids = HashSet::new();
        let mut by_key = HashMap::new();
        for task in &tasks {
            assert!(ids.insert(task.id), "duplicate task ID {}", task.id);
            assert!(
                by_key.insert(task.key, task).is_none(),
                "duplicate task key {}",
                task.key
            );
            validate_triggers(&task.triggers)
                .map_err(anyhow::Error::msg)
                .with_context(|| format!("invalid default triggers for {}", task.key))?;
        }

        let expected = [
            (
                (REFRESH_LIBRARY_TASK_ID, REFRESH_LIBRARY_TASK_KEY),
                ("e5f76bba9f97427ebaa36e0467770001", "RefreshLibrary"),
                "扫描媒体库",
                "扫描媒体库中的新增和已更新文件。",
                "媒体库",
                json!([]),
            ),
            (
                (INTRO_MARKERS_TASK_ID, INTRO_MARKERS_TASK_KEY),
                ("e5f76bba9f97427ebaa36e0467770002", "markers"),
                "检测剧集片头片尾",
                "为已启用的剧集检测片头和片尾的起止时间。",
                "媒体库",
                json!([]),
            ),
            (
                (
                    REFRESH_CHAPTER_IMAGES_TASK_ID,
                    REFRESH_CHAPTER_IMAGES_TASK_KEY,
                ),
                ("e5f76bba9f97427ebaa36e0467770003", "RefreshChapterImages"),
                "提取视频预览缩略图",
                "为视频生成预览缩略图。",
                "媒体库",
                json!([]),
            ),
            (
                (
                    REFRESH_RECENT_EPISODES_TASK_ID,
                    REFRESH_RECENT_EPISODES_TASK_KEY,
                ),
                ("e5f76bba9f97427ebaa36e0467770004", "RefreshRecentEpisodes"),
                "追更元数据刷新",
                "为近期入库或播出的连载剧集自动补全缺失标题、简介与单集封面。",
                "媒体库",
                json!([]),
            ),
            (
                (DUCKLOG_IMPORT_TASK_ID, DUCKLOG_IMPORT_TASK_KEY),
                (
                    "e5f76bba9f97427ebaa36e0467770005",
                    "DuckLogImportPlaystates",
                ),
                "从 DuckLog 导入观看状态",
                "从已连接的 DuckLog 账号增量导入已看记录与续播进度。",
                "DuckLog",
                json!([]),
            ),
            (
                (DUCKLOG_EXPORT_TASK_ID, DUCKLOG_EXPORT_TASK_KEY),
                (
                    "e5f76bba9f97427ebaa36e0467770006",
                    "DuckLogExportPlaystates",
                ),
                "导出观看状态到 DuckLog",
                "将本地新增已看记录差异同步到已连接的 DuckLog 账号。",
                "DuckLog",
                json!([]),
            ),
            (
                (TRAKT_IMPORT_TASK_ID, TRAKT_IMPORT_TASK_KEY),
                ("e5f76bba9f97427ebaa36e0467770007", "TraktImportPlaystates"),
                "从 Trakt 导入观看状态",
                "从已连接的 Trakt 账号增量导入已看记录与续播进度。",
                "Trakt",
                json!([]),
            ),
            (
                (TRAKT_EXPORT_TASK_ID, TRAKT_EXPORT_TASK_KEY),
                ("e5f76bba9f97427ebaa36e0467770008", "TraktExportPlaystates"),
                "导出观看状态到 Trakt",
                "将本地新增已看记录与片库 Collection 差异同步到已连接的 Trakt 账号。",
                "Trakt",
                json!([]),
            ),
            (
                (
                    CLEAN_PLAYBACK_REPORTING_TASK_ID,
                    CLEAN_PLAYBACK_REPORTING_TASK_KEY,
                ),
                (
                    "e5f76bba9f97427ebaa36e0467770009",
                    "CleanPlaybackReportingHistory",
                ),
                "清理过期播放统计记录",
                "按配置的保留天数自动清理过期的播放统计明细记录。",
                "播放统计",
                json!([{"Type": "IntervalTrigger", "IntervalTicks": 864_000_000_000i64}]),
            ),
            (
                (
                    REFRESH_EXTERNAL_LISTS_TASK_ID,
                    REFRESH_EXTERNAL_LISTS_TASK_KEY,
                ),
                ("e5f76bba9f97427ebaa36e0467770010", "RefreshExternalLists"),
                "同步外部榜单",
                "按配置周期自动拉取 MDBList 与 TMDB 外部榜单并同步关联虚拟库或合集。",
                "媒体库",
                json!([{"Type": "IntervalTrigger", "IntervalTicks": 36_000_000_000i64}]),
            ),
            (
                (
                    REFRESH_LIBRARY_COVERS_TASK_ID,
                    REFRESH_LIBRARY_COVERS_TASK_KEY,
                ),
                ("e5f76bba9f97427ebaa36e0467770011", "RefreshLibraryCovers"),
                "刷新媒体库与合集封面",
                "为未排除的媒体库和合集重新生成静态艺术封面（自动跳过手动上传的封面）。",
                "媒体库",
                json!([]),
            ),
        ];
        for (constants, (id, key), name, description, category, triggers) in expected {
            assert_eq!(constants, (id, key));
            let task = by_key
                .remove(key)
                .with_context(|| format!("missing built-in task {key}"))?;
            assert_eq!(task.id, id, "{key}");
            assert_eq!(task.name, name, "{key}");
            assert_eq!(task.description, description, "{key}");
            assert_eq!(task.category, category, "{key}");
            assert_eq!(task.triggers, triggers, "{key}");
        }
        assert!(by_key.is_empty(), "unexpected built-in tasks: {by_key:?}");
        Ok(())
    }
}
