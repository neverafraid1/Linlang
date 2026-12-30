//! Serialize reloads and admin edits for this resolver only. Readers keep
//! using immutable snapshots without holding a state lock across I/O.
use super::{DIRECT_LINK_SETTING_KEY, DirectLinkConfig, DirectLinkLoadFailure, DirectLinkService};
use crate::{PlaybackError, PlaybackResult};
use emby_db::{DbResult, PgPool, repo::settings};
use emby_dto::admin::{DirectLinkConfigView, UpdateDirectLinkConfigPayload};

impl DirectLinkService {
    pub async fn ensure_loaded(&self, pool: &PgPool) -> PlaybackResult<()> {
        self.ensure_loaded_with(settings::get(pool, DIRECT_LINK_SETTING_KEY))
            .await
    }

    pub async fn ensure_loaded_with(
        &self,
        read: impl Future<Output = DbResult<Option<String>>>,
    ) -> PlaybackResult<()> {
        if self.load_failure().is_none() {
            return Ok(());
        }
        let _guard = self.policy_updates.lock().await;
        // A successful update while we waited supersedes this pending read.
        if self.load_failure().is_none() {
            return Ok(());
        }
        let raw = read.await.map_err(|error| self.database_failure(error))?;
        self.apply_persisted(raw.as_deref())
            .map_err(|_| PlaybackError::DirectLinkUnavailable)
    }

    fn database_failure(&self, error: emby_db::DbError) -> PlaybackError {
        tracing::error!(%error, "Direct-link configuration unavailable");
        self.mark_load_failed(DirectLinkLoadFailure::DatabaseUnavailable);
        PlaybackError::DirectLinkUnavailable
    }

    pub async fn update(
        &self,
        pool: &PgPool,
        patch: UpdateDirectLinkConfigPayload,
    ) -> PlaybackResult<DirectLinkConfigView> {
        DirectLinkConfig::validate_patch(&patch)?;
        let _guard = self.policy_updates.lock().await;
        let next = settings::update_locked(pool, DIRECT_LINK_SETTING_KEY, |stored| {
            self.merge_stored(stored, patch)
        })
        .await
        .map_err(|error| match error {
            // A rejected save leaves a known-good live policy intact. Reload
            // if the service was already unavailable or commit may be ambiguous.
            PlaybackError::Db(source)
                if self.load_failure().is_some() || source.is_retryable_db_error() =>
            {
                self.database_failure(source)
            }
            other => other,
        })?;
        if self.load_failure().is_some() || self.config() != next {
            self.apply_config(next);
        }
        Ok(self.config_view())
    }

    fn merge_stored(
        &self,
        stored: Option<&str>,
        patch: UpdateDirectLinkConfigPayload,
    ) -> PlaybackResult<(Option<String>, DirectLinkConfig)> {
        let current = match stored.map(DirectLinkConfig::parse_json_str).transpose() {
            Ok(config) => config,
            Err(_) => {
                self.mark_load_failed(DirectLinkLoadFailure::MalformedJson);
                if !DirectLinkConfig::is_full_replacement(&patch) {
                    return Err(PlaybackError::DirectLinkUnavailable);
                }
                None
            }
        };
        let next = match current {
            Some(config) => {
                let next = config.merge_update(patch)?;
                if next == config {
                    return Ok((None, next));
                }
                next
            }
            None => DirectLinkConfig::default().merge_update(patch)?,
        };
        let serialized = serde_json::to_string(&next).map_err(|error| {
            PlaybackError::InternalError(format!("Failed to serialize direct-link config: {error}"))
        })?;
        Ok((Some(serialized), next))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use emby_dto::admin::DirectLinkNetworkPolicy;

    #[tokio::test]
    async fn queued_reload_cannot_replace_a_successful_save() {
        let service = DirectLinkService::new();
        service.mark_load_failed(DirectLinkLoadFailure::DatabaseUnavailable);
        let edit = service.policy_updates.lock().await;
        let mut reload = Box::pin(service.ensure_loaded_with(std::future::ready(Ok(None))));
        assert!(futures_util::poll!(&mut reload).is_pending());
        let saved = DirectLinkConfig {
            allow_fallback: false,
            ..Default::default()
        };
        service.apply_config(saved.clone());
        drop(edit);
        reload.await.unwrap();
        assert_eq!(service.config(), saved);
    }

    #[test]
    fn malformed_policy_requires_explicit_replacement() -> PlaybackResult<()> {
        let service = DirectLinkService::new();
        let failure = DirectLinkLoadFailure::MalformedJson;
        service.mark_load_failed(failure);
        let merge = |patch| service.merge_stored(Some("{}"), patch);
        let patch = UpdateDirectLinkConfigPayload {
            auth_token: Some("replacement".into()),
            ..Default::default()
        };
        assert!(matches!(
            merge(patch.clone()),
            Err(PlaybackError::DirectLinkUnavailable)
        ));
        let fresh = UpdateDirectLinkConfigPayload {
            enabled: Some(true),
            resolver_url: Some("https://resolver.example/resolve".into()),
            expected_resolver_origin: Some(String::new()),
            clear_custom_headers: Some(true),
            timeout_ms: Some(1000),
            default_cache_ttl_seconds: Some(120),
            max_cache_ttl_seconds: Some(300),
            network_policy: Some(DirectLinkNetworkPolicy::WanOnly),
            enable_for_download: Some(false),
            allow_fallback: Some(false),
            library_ids: Some(vec![]),
            path_prefixes: Some(vec![]),
            ..patch
        };
        assert!(matches!(
            merge(UpdateDirectLinkConfigPayload {
                expected_resolver_origin: Some("https://old.example".into()),
                ..fresh.clone()
            }),
            Err(PlaybackError::Conflict(_))
        ));
        assert!(matches!(
            merge(UpdateDirectLinkConfigPayload {
                clear_custom_headers: None,
                ..fresh.clone()
            }),
            Err(PlaybackError::DirectLinkUnavailable)
        ));
        let (encoded, saved) = merge(fresh)?;
        assert!(saved.enabled);
        assert!(encoded.is_some());
        let (unchanged, _) = service.merge_stored(
            encoded.as_deref(),
            UpdateDirectLinkConfigPayload {
                enabled: Some(true),
                ..Default::default()
            },
        )?;
        assert!(unchanged.is_none());
        assert!(matches!(
            merge(UpdateDirectLinkConfigPayload {
                enabled: Some(false),
                ..Default::default()
            }),
            Err(PlaybackError::DirectLinkUnavailable)
        ));
        assert_eq!(service.load_failure(), Some(failure));
        Ok(())
    }
}
