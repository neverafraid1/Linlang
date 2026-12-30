//! User and playback activity log shared by setup, account and session services.
use crate::{AppResult, authentication::Accounts, runtime::RuntimeConfigStore};
use chrono::{Datelike, FixedOffset, Timelike, Weekday};
use emby_core::webhook::{UserWebhookKind, WebhookEvent};
use uuid::Uuid;

pub struct ActivityLog<'a> {
    db: &'a emby_db::PgPool,
    runtime_config: &'a RuntimeConfigStore,
}

impl Accounts {
    pub fn activity_log(&self) -> ActivityLog<'_> {
        ActivityLog::new(&self.db, &self.runtime_config)
    }
    pub fn emit_user_change(&self, kind: UserWebhookKind, user_id: Uuid, user_name: String) {
        self.events.emit_webhook(WebhookEvent::User {
            kind,
            user_id: Some(user_id),
            user_name,
            device_name: None,
            client_name: None,
            device_id: None,
            remote_end_point: None,
        });
    }
}
pub(crate) struct ActivityContext {
    server_name: String,
    chinese: bool,
}

impl ActivityContext {
    fn policy_updated_name(&self, user_name: &str) -> String {
        if self.chinese {
            format!("{} 上已为 {user_name} 更新了用户策略", self.server_name)
        } else {
            format!(
                "User policy for {user_name} was updated on {}",
                self.server_name
            )
        }
    }

    pub(crate) async fn record_login_tx(
        &self,
        tx: &emby_db::DbTransaction,
        user: &emby_db::models::UserRow,
        client: &crate::authentication::LoginDeviceInfo,
        provider_initialized: bool,
    ) -> AppResult<()> {
        let device = client
            .device_name
            .as_deref()
            .filter(|value| !value.trim().is_empty())
            .or(client.client_name.as_deref())
            .unwrap_or("Unknown device");
        let detail = client
            .remote_end_point
            .as_deref()
            .filter(|value| !value.trim().is_empty())
            .map(|remote| format!("{device} {remote}"))
            .or_else(|| (!device.is_empty()).then(|| device.to_string()));
        let name = if self.chinese {
            format!("{} 已在 {} 上被验证", user.name, self.server_name)
        } else {
            format!("{} was authenticated on {}", user.name, self.server_name)
        };
        emby_db::repo::activity::insert_tx(
            tx,
            &name,
            "user.authenticated",
            Some(user.id),
            None,
            "Info",
            None,
            Some(&activity_overview(self, detail.as_deref())),
        )
        .await?;
        // Emby records the login first, then the one-time provider change.
        if provider_initialized {
            emby_db::repo::activity::insert_tx(
                tx,
                &self.policy_updated_name(&user.name),
                "user.policyupdated",
                Some(user.id),
                None,
                "Info",
                None,
                Some(&activity_overview(self, None)),
            )
            .await?;
        }
        Ok(())
    }
}

fn chinese_time() -> String {
    #[expect(
        clippy::expect_used,
        reason = "constant +08:00 UTC offset is always in range"
    )]
    let china = FixedOffset::east_opt(8 * 60 * 60).expect("valid China UTC offset");
    let now = chrono::Utc::now().with_timezone(&china);
    let weekday = match now.weekday() {
        Weekday::Mon => "一",
        Weekday::Tue => "二",
        Weekday::Wed => "三",
        Weekday::Thu => "四",
        Weekday::Fri => "五",
        Weekday::Sat => "六",
        Weekday::Sun => "日",
    };
    format!(
        "{}年{}月{}日星期{} {:02}:{:02}",
        now.year(),
        now.month(),
        now.day(),
        weekday,
        now.hour(),
        now.minute()
    )
}

fn activity_overview(context: &ActivityContext, detail: Option<&str>) -> String {
    let time = if context.chinese {
        chinese_time()
    } else {
        chrono::Utc::now().format("%Y-%m-%d %H:%M UTC").to_string()
    };
    match detail.filter(|detail| !detail.trim().is_empty()) {
        Some(detail) => format!("{detail}\n\n\n\n\nTime\n\n{time}"),
        None => format!("\n\n\nTime\n\n{time}"),
    }
}

fn activity_item_name(item: &emby_db::models::MediaItemRow) -> String {
    if item.r#type.eq_ignore_ascii_case("Episode")
        && let Some(series_name) = &item.series_name
    {
        let season = item.parent_index_number.unwrap_or(0);
        let episode = item.index_number.unwrap_or(0);
        return format!("{series_name} - S{season}, Ep{episode} - {}", item.name);
    }
    item.name.clone()
}

impl<'a> ActivityLog<'a> {
    pub async fn entries(
        &self,
        start: i64,
        limit: Option<i64>,
        min_date: Option<chrono::DateTime<chrono::Utc>>,
        include_total: bool,
    ) -> AppResult<serde_json::Value> {
        use emby_catalog::presentation::emby_date;
        use serde_json::{Value, json};
        let (rows, total) =
            emby_db::repo::activity::get_entries(self.db, start, limit, min_date, include_total)
                .await?;
        let items: Vec<Value> = rows
            .iter()
            .map(|r| {
                let mut item = serde_json::Map::new();
                item.insert("Id".into(), json!(r.id));
                item.insert("Name".into(), json!(r.name));
                item.insert("Type".into(), json!(r.r#type));
                if let Some(item_id) = r.item_id {
                    item.insert("ItemId".into(), json!(item_id.to_string()));
                }
                item.insert("Date".into(), json!(emby_date(r.date)));
                if let Some(user_id) = r.activity_user_id {
                    item.insert("UserId".into(), json!(user_id.to_string()));
                }
                if let Some(short_overview) = r.short_overview.as_deref() {
                    item.insert("ShortOverview".into(), json!(short_overview));
                }
                if let Some(overview) = r.overview.as_deref() {
                    item.insert("Overview".into(), json!(overview));
                }
                item.insert("Severity".into(), json!(r.severity));
                Value::Object(item)
            })
            .collect();
        Ok(json!({
            "Items": items,
            "TotalRecordCount": if include_total { total } else { 0 }
        }))
    }

    pub(crate) fn new(db: &'a emby_db::PgPool, runtime_config: &'a RuntimeConfigStore) -> Self {
        Self { db, runtime_config }
    }

    pub(crate) async fn activity_context(&self) -> AppResult<ActivityContext> {
        let server_name = self
            .runtime_config
            .read()
            .await
            .server_name
            .clone()
            .unwrap_or_else(|| emby_core::config::DEFAULT_SERVER_NAME.to_string());
        let ui_culture = emby_db::repo::settings::get(self.db, "ui_culture")
            .await?
            .unwrap_or_else(|| "zh-CN".to_string());
        Ok(ActivityContext {
            server_name,
            chinese: ui_culture.to_ascii_lowercase().starts_with("zh"),
        })
    }

    async fn record_user_event(
        &self,
        user_id: Uuid,
        event_type: &str,
        name: impl FnOnce(&ActivityContext) -> String,
        detail: Option<String>,
    ) -> AppResult<()> {
        let context = self.activity_context().await?;
        emby_db::repo::activity::insert(
            self.db,
            &name(&context),
            event_type,
            Some(user_id),
            None,
            "Info",
            None,
            Some(&activity_overview(&context, detail.as_deref())),
        )
        .await?;
        Ok(())
    }

    pub async fn record_user_created(&self, user_id: Uuid, user_name: &str) -> AppResult<()> {
        self.record_user_event(
            user_id,
            "user.created",
            |context| {
                if context.chinese {
                    format!("{} 上创建了新用户 {user_name}", context.server_name)
                } else {
                    format!(
                        "New user {user_name} was created on {}",
                        context.server_name
                    )
                }
            },
            None,
        )
        .await
    }

    pub async fn record_user_password_changed(
        &self,
        user_id: Uuid,
        user_name: &str,
    ) -> AppResult<()> {
        self.record_user_event(
            user_id,
            "user.passwordchanged",
            |context| {
                if context.chinese {
                    format!("{} 上 {user_name} 的密码已更改", context.server_name)
                } else {
                    format!(
                        "{user_name}'s password was changed on {}",
                        context.server_name
                    )
                }
            },
            None,
        )
        .await
    }

    pub async fn record_user_policy_updated(
        &self,
        user_id: Uuid,
        user_name: &str,
    ) -> AppResult<()> {
        self.record_user_event(
            user_id,
            "user.policyupdated",
            |context| context.policy_updated_name(user_name),
            None,
        )
        .await
    }

    pub async fn record_user_deleted(&self, user_id: Uuid, user_name: &str) -> AppResult<()> {
        let context = self.activity_context().await?;
        let name = if context.chinese {
            format!("已从 {} 删除了用户 {user_name}", context.server_name)
        } else {
            format!("User {user_name} was deleted from {}", context.server_name)
        };
        emby_db::repo::activity::insert_for_deleted_user(
            self.db,
            &name,
            "user.deleted",
            user_id,
            "Info",
            None,
            Some(&activity_overview(&context, None)),
        )
        .await?;
        Ok(())
    }

    pub(crate) async fn prepare_playback_activity(
        &self,
        session_id: &str,
        client_name: Option<&str>,
        user_id: Uuid,
        item_id: i64,
        loaded: Option<&emby_db::models::MediaItemRow>,
        started: bool,
    ) -> AppResult<Option<emby_db::repo::playstate::PlaybackActivity>> {
        let Some(user) = emby_db::repo::users::get_name_by_id(self.db, user_id).await? else {
            return Ok(None);
        };
        // Sibling versions share the title and episode metadata. A cached
        // Stop without ItemId may have no fresh row, so read only its projection.
        let item_name = if let Some(item) = loaded {
            activity_item_name(item)
        } else {
            let Some(item) = emby_db::repo::items::get_by_id_projected(
                self.db,
                item_id,
                emby_db::repo::items::MediaItemFields {
                    images: false,
                    ..emby_db::repo::items::MediaItemFields::BASIC
                },
            )
            .await?
            else {
                return Ok(None);
            };
            activity_item_name(&item)
        };
        let session = emby_db::repo::sessions::get_by_id(self.db, session_id).await?;
        let device = session
            .as_ref()
            .and_then(|session| session.device_name.as_deref())
            .or(client_name)
            .unwrap_or("Unknown device");
        let context = self.activity_context().await?;
        let name = if context.chinese {
            if started {
                format!("{user} 在 {device} 上开始播放 {item_name}")
            } else {
                format!("{device} 上 {user} 已停止播放 {item_name}")
            }
        } else if started {
            format!("{user} started playing {item_name} on {device}")
        } else {
            format!("{user} stopped playing {item_name} on {device}")
        };

        Ok(Some(emby_db::repo::playstate::PlaybackActivity {
            name,
            user_id,
            log_type: if started {
                "playback.start"
            } else {
                "playback.stop"
            },
        }))
    }
}
