//! Read-only, on-demand administrator checks. Never run these on the ping path.
use super::Configuration;
use crate::http_client::{
    apply_tmdb_auth, build_proxy_client, build_tmdb_endpoint, resolve_tmdb_api_base,
};
use emby_core::redaction::redact_log_text;
use emby_db::repo::{libraries, smart_collections, tasks};
use emby_dto::admin::{
    HealthKind as Kind,
    HealthStatus::{self, Error, Skipped},
    SystemHealthItem as Item, SystemHealthReport,
};
use emby_library::mount::{
    LibraryDeletePolicy, MOUNT_PROBE_TIMEOUT, check_library_mount_health,
    configured_library_root_paths, run_mount_probe_with_timeout,
};
use futures_util::{StreamExt, stream};
use std::{path::Path, time::Duration};

fn item(kind: Kind, status: HealthStatus, name: &str, message: impl Into<String>) -> Item {
    Item {
        kind,
        status,
        name: name.into(),
        message: message.into(),
        id: None,
    }
}

fn issue(kind: Kind, id: impl ToString, name: &str, message: &str) -> Item {
    Item {
        id: Some(id.to_string()),
        ..item(kind, Error, name, redact_log_text(message).into_owned())
    }
}

impl Configuration {
    pub async fn system_health(&self) -> SystemHealthReport {
        let cfg = &self.config;
        let (db, tasks, rules, mounts, directories, tmdb, ffmpeg, ffprobe) = tokio::join!(
            emby_db::pool::ping(&self.db),
            check_tasks(&self.db),
            check_rules(&self.db),
            check_mounts(&self.db),
            check_directories(cfg),
            self.check_tmdb(),
            check_tool(&cfg.ffmpeg_path, "ffmpeg"),
            check_tool(&cfg.ffprobe_path, "ffprobe"),
        );
        let database = match db {
            Ok(()) => item(
                Kind::Database,
                HealthStatus::Ok,
                "PostgreSQL",
                "数据库连接正常",
            ),
            Err(_) => item(Kind::Database, Error, "PostgreSQL", "数据库连接检查失败"),
        };
        let mut items = tasks;
        items.extend(rules);
        items.extend(mounts);
        items.extend(directories);
        items.extend([database, tmdb, ffmpeg, ffprobe]);
        SystemHealthReport { items }
    }

    async fn check_tmdb(&self) -> Item {
        let (key, proxy, base) = {
            let rt = self.runtime_config.read().await;
            (
                rt.tmdb_api_key.clone(),
                rt.outbound_proxy().map(|url| url.map(str::to_owned)),
                rt.tmdb_api_base_override.clone(),
            )
        };
        let Some(key) = key.as_deref().map(str::trim).filter(|k| !k.is_empty()) else {
            return item(Kind::Tmdb, Skipped, "TMDB", "未配置访问密钥");
        };
        let Ok(proxy) = proxy else {
            return item(Kind::Tmdb, Error, "TMDB", "代理配置不可用");
        };
        let client = build_proxy_client(
            proxy.as_deref(),
            reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .redirect(reqwest::redirect::Policy::none()),
        );
        let Ok(client) = client else {
            return item(Kind::Tmdb, Error, "TMDB", "无法初始化连接，请检查代理配置");
        };
        let url = build_tmdb_endpoint(&resolve_tmdb_api_base(base.as_deref()), "configuration");
        // The request URL may contain a v3 API key. Neither URLs nor response
        // bodies belong in the report, even on an upstream error.
        let response = apply_tmdb_auth(client.get(url), Some(key)).send().await;
        match response {
            Err(e) if e.is_timeout() => item(Kind::Tmdb, Error, "TMDB", "连接超时"),
            Err(_) => item(Kind::Tmdb, Error, "TMDB", "连接失败，请检查网络与代理"),
            Ok(r) if matches!(r.status().as_u16(), 401 | 403) => {
                item(Kind::Tmdb, Error, "TMDB", "身份验证失败，请检查访问密钥")
            }
            Ok(r) if !r.status().is_success() => item(
                Kind::Tmdb,
                Error,
                "TMDB",
                format!("配置接口返回 HTTP {}", r.status().as_u16()),
            ),
            Ok(r) => {
                let body = crate::external_lists::read_response_text_limited(r, "TMDB").await;
                if let Ok(body) = body
                    && let Ok(v) = serde_json::from_str::<serde_json::Value>(&body)
                    && v["images"]["secure_base_url"].is_string()
                {
                    item(Kind::Tmdb, HealthStatus::Ok, "TMDB", "连接与身份验证正常")
                } else {
                    item(Kind::Tmdb, Error, "TMDB", "配置接口返回的数据无效")
                }
            }
        }
    }
}

async fn check_tasks(pool: &emby_db::PgPool) -> Vec<Item> {
    let Ok(rows) = tasks::list_schedules(pool).await else {
        return vec![item(Kind::Task, Error, "计划任务", "无法读取任务记录")];
    };
    task_health(rows)
}

fn task_health(rows: Vec<tasks::TaskSchedule>) -> Vec<Item> {
    let mut issues = Vec::new();
    for schedule in rows {
        let task = &schedule.task;
        let reason =
            task.last_execution_result
                .as_ref()
                .and_then(|last| match last["Status"].as_str() {
                    Some("Failed" | "Aborted") => Some(
                        last["ErrorMessage"]
                            .as_str()
                            .filter(|s| !s.trim().is_empty())
                            .unwrap_or("上次执行失败，未记录错误详情"),
                    ),
                    Some("Completed" | "Cancelled") => None,
                    _ => Some("上次执行记录的状态无效"),
                });
        // A broken schedule cannot be opened in the strict task editor.
        if crate::tasks::validate_triggers(&task.triggers).is_err() {
            let mut message = format!("任务 {} 的触发条件无效", task.id);
            if let Some(reason) = reason {
                message.push_str(" · ");
                message.push_str(&redact_log_text(reason));
            }
            issues.push(item(Kind::Task, Error, &task.name, message));
        } else if schedule.validate_occurrence().is_err() {
            let mut message = format!("任务 {} 的下次执行记录无效，请重新保存触发条件", task.id);
            if let Some(reason) = reason {
                message.push_str(" · ");
                message.push_str(reason);
            }
            issues.push(issue(Kind::Task, &task.id, &task.name, &message));
        } else if let Some(reason) = reason {
            issues.push(issue(Kind::Task, &task.id, &task.name, reason));
        }
    }
    if issues.is_empty() {
        issues.push(item(
            Kind::Task,
            HealthStatus::Ok,
            "计划任务",
            "未发现上次执行失败的任务",
        ));
    }
    issues
}

async fn check_rules(pool: &emby_db::PgPool) -> Vec<Item> {
    let Ok(rows) = smart_collections::list_all(pool).await else {
        return vec![item(
            Kind::SmartCollection,
            Error,
            "智能合集",
            "无法读取合集规则",
        )];
    };
    let mut issues = Vec::new();
    for row in &rows {
        if let Err(reason) = crate::smart_collections::parse_smart_collection_config(&row.config) {
            issues.push(issue(
                Kind::SmartCollection,
                row.collection_id,
                &row.name,
                &reason.to_string(),
            ));
        }
    }
    if issues.is_empty() {
        issues.push(item(
            Kind::SmartCollection,
            HealthStatus::Ok,
            "智能合集",
            format!("已检查 {} 条规则", rows.len()),
        ));
    }
    issues
}

async fn check_mounts(pool: &emby_db::PgPool) -> Vec<Item> {
    let Ok(rows) = libraries::get_all(pool).await else {
        return vec![item(Kind::Mount, Error, "媒体库挂载", "无法读取媒体库路径")];
    };
    let libraries = rows
        .into_iter()
        .filter(|lib| !lib.is_virtual() && !libraries::is_system_boxsets_library(lib));
    let mut issues = stream::iter(libraries)
        .map(|lib| async move {
            let fail = |reason: &str| issue(Kind::Mount, lib.id, &lib.name, reason);
            let policy = match LibraryDeletePolicy::parse(&lib.options, &lib.paths) {
                Ok(policy) => policy,
                Err(reason) => return Some(fail(&reason.to_string())),
            };
            let roots = configured_library_root_paths(&lib.paths);
            if roots.is_empty() {
                return Some(fail("媒体库未配置目录"));
            }
            check_library_mount_health(&roots, policy.sentinel.as_deref())
                .await
                .err()
                .map(|reason| fail(&reason))
        })
        .buffered(4)
        .filter_map(std::future::ready)
        .collect::<Vec<_>>()
        .await;
    if issues.is_empty() {
        issues.push(item(
            Kind::Mount,
            HealthStatus::Ok,
            "媒体库挂载",
            "未发现目录或挂载标记异常",
        ));
    }
    issues
}

async fn check_directories(config: &emby_core::config::AppConfig) -> Vec<Item> {
    let paths = [
        ("配置目录", &config.config_dir),
        ("数据目录", &config.data_dir),
        ("缓存目录", &config.cache_dir),
        ("转码目录", &config.transcode_dir),
    ];
    futures_util::future::join_all(paths.into_iter().map(|(name, path)| async move {
        let check = run_mount_probe_with_timeout(
            MOUNT_PROBE_TIMEOUT,
            "read directory",
            tokio::fs::read_dir(path),
        )
        .await;
        match check {
            Ok(_) => item(Kind::Directory, HealthStatus::Ok, name, "目录可读取"),
            Err(e) => item(
                Kind::Directory,
                Error,
                name,
                format!("{} · {e}", path.display()),
            ),
        }
    }))
    .await
}

async fn check_tool(path: &Path, tool: &str) -> Item {
    match emby_media::process::binary_version(path, tool).await {
        Ok(version) => item(
            Kind::Probe,
            HealthStatus::Ok,
            tool,
            format!("版本 {version}"),
        ),
        Err(e) => item(
            Kind::Probe,
            Error,
            tool,
            format!("{} · {e}", path.display()),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_health_identifies_only_the_damaged_occurrence() {
        let mut healthy = crate::tasks::tests::timed_schedule();
        healthy.task.id = "healthy".into();
        let mut broken = crate::tasks::tests::timed_schedule();
        broken.stored = Some("broken".into());
        let issues = task_health(vec![healthy, broken]);
        assert_eq!(issues.len(), 1);
        assert_eq!(issues[0].id.as_deref(), Some("timed"));
        assert!(matches!(issues[0].status, Error));
        assert!(issues[0].message.contains("重新保存"));
    }
}
