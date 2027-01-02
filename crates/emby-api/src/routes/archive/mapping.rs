//! Projection between validated archive documents and the HTTP wire types.
use crate::{ApiError, ApiResult};
use emby_app::archive::{
    ArchiveConfigRow, ArchiveJobRow, ArchiveTaskConfig, ArchiveTaskRow, EpisodeMatch,
    ObservationRetryJournal, ResolveRequest, template::TemplateContext,
};
use emby_core::episode_range::{EpisodeSpan, is_valid_episode_span};
use emby_dto::archive::*;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;

fn encode(data: impl Serialize) -> ApiResult<Value> {
    serde_json::to_value(data)
        .map_err(|_| ApiError::InternalError("Cannot encode archive document".into()))
}

pub(super) fn decode<T: DeserializeOwned>(data: Value) -> ApiResult<T> {
    serde_json::from_value(data).map_err(|_| {
        ApiError::InternalError(format!(
            "Invalid archive document for {}",
            std::any::type_name::<T>()
        ))
    })
}

fn decode_str<T: DeserializeOwned>(raw: &str) -> ApiResult<T> {
    use serde::de::{IntoDeserializer, value::Error as ValueError};
    T::deserialize(IntoDeserializer::<ValueError>::into_deserializer(raw)).map_err(|_| {
        ApiError::InternalError(format!(
            "Invalid archive document for {}",
            std::any::type_name::<T>()
        ))
    })
}

// Domain documents and wire types share a JSON schema, without an emby-dto
// dependency on the archive engine. A schema mismatch is a server error.
pub(super) fn convert<T: DeserializeOwned>(data: impl Serialize) -> ApiResult<T> {
    decode(encode(data)?)
}

pub(super) fn task_config(input: ArchiveTaskSettings) -> ApiResult<ArchiveTaskConfig> {
    let seconds = |n| {
        i32::try_from(n).map_err(|_| ApiError::ValidationError("Invalid archive interval".into()))
    };
    Ok(ArchiveTaskConfig {
        name: input.name,
        enabled: input.enabled,
        source_path: input.source_path,
        default_library_id: input.default_library_id,
        default_dest_root: input.default_dest_root,
        category_library_map: encode(input.category_library_map)?,
        naming_rule_id: input.naming_rule_id,
        movie_profile_id: input.movie_profile_id,
        tv_profile_id: input.tv_profile_id,
        fallback_poll_enabled: input.filter_config.fallback_poll_enabled,
        fallback_poll_interval_secs: seconds(input.filter_config.fallback_poll_interval_secs)?,
        stability_window_secs: seconds(input.filter_config.stability_window_secs)?,
        filter_config: encode(input.filter_config)?,
        wash_config: encode(input.wash_config)?,
        disposal_config: encode(input.disposal_config)?,
    })
}

pub(super) fn task_view(row: ArchiveTaskRow) -> ApiResult<ArchiveTask> {
    let cfg = row.config;
    Ok(ArchiveTask {
        id: row.id,
        settings: ArchiveTaskSettings {
            name: cfg.name,
            enabled: cfg.enabled,
            source_path: cfg.source_path,
            default_library_id: cfg.default_library_id,
            default_dest_root: cfg.default_dest_root,
            category_library_map: decode(cfg.category_library_map)?,
            naming_rule_id: cfg.naming_rule_id,
            movie_profile_id: cfg.movie_profile_id,
            tv_profile_id: cfg.tv_profile_id,
            filter_config: decode(cfg.filter_config)?,
            wash_config: decode(cfg.wash_config)?,
            disposal_config: decode(cfg.disposal_config)?,
        },
        has_webhook_secret: row.has_webhook_secret,
        last_run_at: row.last_run_at,
        created_at: row.created_at,
        updated_at: row.updated_at,
    })
}

pub(super) fn quality_profile(row: ArchiveConfigRow) -> ApiResult<ArchiveQualityProfile> {
    Ok(ArchiveQualityProfile {
        id: row.id,
        name: row.name,
        config: decode(row.config)?,
        created_at: row.created_at,
        updated_at: row.updated_at,
    })
}

pub(super) fn naming_rule(row: ArchiveConfigRow) -> ApiResult<ArchiveNamingRule> {
    Ok(ArchiveNamingRule {
        id: row.id,
        name: row.name,
        config: decode(row.config)?,
        created_at: row.created_at,
        updated_at: row.updated_at,
    })
}

fn episode(input: ArchiveEpisode) -> ApiResult<EpisodeMatch> {
    if input.season < 0
        || input.start < 0
        || input
            .end
            .is_some_and(|end| end != input.start && !is_valid_episode_span(input.start, end))
    {
        return Err(ApiError::ValidationError(
            "Invalid episode coordinates".into(),
        ));
    }
    Ok(EpisodeMatch {
        season: input.season,
        span: EpisodeSpan::new(input.start, input.end),
    })
}

pub(super) fn context(input: ArchiveTemplateContext) -> ApiResult<TemplateContext> {
    Ok(TemplateContext {
        title: input.title,
        year: input.year,
        tmdb_id: input.tmdb_id,
        episode: input.episode.map(episode).transpose()?,
        ext: input.ext,
        category: input.category.unwrap_or_default(),
        edition: input.edition.unwrap_or_default(),
        video_format: input.video_format.unwrap_or_default(),
        resource_type: input.resource_type.unwrap_or_default(),
        dolby_vision: input.dolby_vision.unwrap_or_default(),
        dynamic_range: input.dynamic_range.unwrap_or_default(),
        color_depth: input.color_depth.unwrap_or_default(),
        video_codec: input.video_codec.unwrap_or_default(),
        audio_codec: input.audio_codec.unwrap_or_default(),
        frame_rate: input.frame_rate.unwrap_or_default(),
        subtitle: input.subtitle.unwrap_or_default(),
        release_group: input.release_group.unwrap_or_default(),
    })
}

pub(super) fn resolution(input: ArchiveResolveRequest) -> ApiResult<ResolveRequest> {
    Ok(ResolveRequest {
        action: convert(input.action)?,
        target_version_id: input.target_version_id,
        provider_ids: input.provider_ids.map(|ids| ids.into_iter().collect()),
        media_type: input.media_type.map(convert).transpose()?,
        season_number: input.season_number,
        episode_start: input.episode_start,
        episode_end: input.episode_end,
    })
}

pub(super) fn operations(plan: Option<Value>) -> ApiResult<Vec<ArchiveFileOperation>> {
    let Some(mut plan) = plan else {
        return Ok(vec![]);
    };
    // Retry and resolution journals can survive later status transitions.
    // Require their exact object shapes, even if a stray "files" key is present.
    if plan.get("observation_retries").is_some() {
        decode::<ObservationRetryJournal>(plan)?;
    } else if plan.get("action").is_some() {
        decode::<ResolveRequest>(plan)?;
    } else if let Some(files) = plan.get_mut("files") {
        return decode(files.take());
    } else {
        return Err(ApiError::InternalError(
            "Invalid archive operation journal".into(),
        ));
    }
    Ok(vec![])
}

pub(super) fn job_view(row: ArchiveJobRow) -> ApiResult<ArchiveJob> {
    Ok(ArchiveJob {
        id: row.id,
        task_id: row.task_id,
        task_name_snapshot: row.task_name_snapshot,
        source_path: row.source_path,
        source_size: row.source_size,
        source_mtime: row.source_mtime,
        first_seen_at: row.first_seen_at,
        observe_after_at: row.observe_after_at,
        status: decode_str(&row.status)?,
        decision: row.decision,
        media_type: row.media_type.as_deref().map(decode_str).transpose()?,
        provider_ids: row.provider_ids.map(decode).transpose()?,
        season_number: row.season_number,
        episode_start: row.episode_start,
        episode_end: row.episode_end,
        edition_bucket: row.edition_bucket,
        target_library_id: row.target_library_id,
        target_entity_id: row.target_entity_id,
        target_version_id: row.target_version_id,
        committed_content_revision: row.committed_content_revision,
        target_path: row.target_path,
        recycle_paths: row.recycle_paths,
        operations: operations(row.operation_plan)?,
        score_report: row.score_report.map(decode).transpose()?,
        candidate_matches: row.candidate_matches.map(decode).transpose()?,
        error_message: row.error_message,
        created_at: row.created_at,
        updated_at: row.updated_at,
        completed_at: row.completed_at,
    })
}
