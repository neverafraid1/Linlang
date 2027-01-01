//! Linlang archive HTTP contracts. The outer API uses PascalCase. Nested rule
//! documents and score breakdowns retain their native JSON keys so a Symedia
//! preview can be edited and submitted without rewriting any rule or pattern.
use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::BTreeMap;
use uuid::Uuid;

// An omitted write-only secret retains the credential. An explicit null must
// never masquerade as an omitted edit or a request to revoke the secret.
fn supplied_string<'de, D: Deserializer<'de>>(de: D) -> Result<Option<String>, D::Error> {
    String::deserialize(de).map(Some)
}

fn provider_ids<'de, D: Deserializer<'de>>(
    de: D,
) -> Result<Option<BTreeMap<String, String>>, D::Error> {
    serde_with::rust::maps_duplicate_key_is_error::deserialize(de).map(Some)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct ArchiveTaskSettings {
    pub name: String,
    pub enabled: bool,
    pub source_path: String,
    #[cfg_attr(feature = "ts-bindings", ts(type = "number"))]
    pub default_library_id: i64,
    pub default_dest_root: String,
    #[serde(with = "serde_with::rust::maps_duplicate_key_is_error")]
    #[cfg_attr(
        feature = "ts-bindings",
        ts(as = "BTreeMap<String, ArchiveCategoryTarget>")
    )]
    pub category_library_map: BTreeMap<String, ArchiveCategoryTarget>,
    pub naming_rule_id: Uuid,
    pub movie_profile_id: Option<Uuid>,
    pub tv_profile_id: Option<Uuid>,
    // Polling and stability settings have a single source on the wire.
    pub filter_config: ArchiveFilterConfig,
    pub wash_config: ArchiveWashConfig,
    pub disposal_config: ArchiveDisposalConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(deny_unknown_fields)]
pub struct ArchiveCategoryTarget {
    #[cfg_attr(feature = "ts-bindings", ts(type = "number"))]
    pub library_id: i64,
    pub dest_root: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct UpsertArchiveTaskRequest {
    #[serde(flatten)]
    pub settings: ArchiveTaskSettings,
    // On update, omit to retain the credential or send an empty string to revoke it.
    #[serde(default, skip_serializing, deserialize_with = "supplied_string")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub webhook_secret: Option<String>,
}

impl std::fmt::Debug for UpsertArchiveTaskRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UpsertArchiveTaskRequest")
            .field("webhook_secret", &"[REDACTED]")
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct ArchiveTask {
    pub id: Uuid,
    #[serde(flatten)]
    pub settings: ArchiveTaskSettings,
    pub has_webhook_secret: bool,
    pub last_run_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct ArchiveTriggerRequest {
    #[serde(alias = "paths")]
    pub paths: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct ArchiveDryRunRequest {
    #[serde(alias = "paths", skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub paths: Option<Vec<String>>,
    #[serde(alias = "limit", skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct ArchiveDiscoveryResult {
    #[cfg_attr(feature = "ts-bindings", ts(type = "number"))]
    pub discovered_count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ArchiveDiscPolicy {
    NeedsConfirmation,
    Ignore,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ArchiveWashMode {
    MetaWeight,
    SizeOnly,
    KeepAll,
    SkipExisting,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ArchiveIdentityPolicy {
    UniqueStrongMatch,
    VerifiedOnly,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ArchiveSameNamePolicy {
    Disambiguate,
    NeedsConfirmation,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(deny_unknown_fields)]
pub struct ArchiveFilterConfig {
    pub fallback_poll_enabled: bool,
    pub fallback_poll_interval_secs: u32,
    pub stability_window_secs: u32,
    pub min_filesize_mb: u32,
    pub ignore_keywords: Vec<String>,
    pub disc_policy: ArchiveDiscPolicy,
    pub sync_sidecar_subtitles: bool,
    pub cleanup_empty_source_dirs: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(deny_unknown_fields)]
pub struct ArchiveWashConfig {
    pub wash_mode: ArchiveWashMode,
    pub tie_band: f64,
    pub upgrade_margin: f64,
    pub identity_policy: ArchiveIdentityPolicy,
    pub same_name_policy: ArchiveSameNamePolicy,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ArchiveDisposalPolicy {
    RecycleDir { path: String, retention_days: u32 },
    Delete,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ArchiveSourceDisposalPolicy {
    KeepInPlace,
    RecycleDir { path: String, retention_days: u32 },
    Delete,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(deny_unknown_fields)]
pub struct ArchiveDisposalConfig {
    pub replaced_old_disposal: ArchiveDisposalPolicy,
    pub lower_quality_source_disposal: ArchiveSourceDisposalPolicy,
    pub hard_reject_source_disposal: ArchiveSourceDisposalPolicy,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(deny_unknown_fields)]
pub struct ArchiveEditionBucketRule {
    pub name: String,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub pattern: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(deny_unknown_fields)]
pub struct ArchiveScoreTier {
    pub pattern: String,
    pub score: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(deny_unknown_fields)]
pub struct ArchiveWeightedDimension {
    pub name: String,
    pub weight: f64,
    pub tiers: Vec<ArchiveScoreTier>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ArchiveHardRejectRule {
    Tag { pattern: String },
    Dimension { name: String, pattern: String },
    Extension { extension: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(deny_unknown_fields)]
pub struct ArchiveQualityProfileConfig {
    pub edition_buckets: Vec<ArchiveEditionBucketRule>,
    pub dimensions: Vec<ArchiveWeightedDimension>,
    pub size_weight: f64,
    pub max_size_bonus: f64,
    pub hard_reject_tags: Vec<ArchiveHardRejectRule>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ArchiveTextMatch {
    Literal(String),
    Regex(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ArchiveRewriteRule {
    FilenameReplace {
        pattern: ArchiveTextMatch,
        replacement: String,
    },
    SeasonEpisodeOffset {
        match_title_or_pattern: ArchiveTextMatch,
        from_season: i32,
        #[serde(deserialize_with = "Deserialize::deserialize")]
        episode_range: Option<(i32, i32)>,
        #[serde(deserialize_with = "Deserialize::deserialize")]
        target_provider_id: Option<String>,
        target_season: i32,
        episode_offset: i32,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(deny_unknown_fields)]
pub struct ArchiveCategoryRule {
    pub name: String,
    pub genre_ids: Vec<i32>,
    pub original_language: Vec<String>,
    pub origin_country: Vec<String>,
    pub fallback: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(deny_unknown_fields)]
pub struct ArchiveCategories {
    pub movie: Vec<ArchiveCategoryRule>,
    pub tv: Vec<ArchiveCategoryRule>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(deny_unknown_fields)]
pub struct ArchiveTemplateSet {
    pub directory: String,
    pub filename: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(deny_unknown_fields)]
pub struct ArchiveNamingRuleConfig {
    pub rewrite_rules: Vec<ArchiveRewriteRule>,
    pub custom_release_groups: Vec<String>,
    pub categories: ArchiveCategories,
    pub movie_template: ArchiveTemplateSet,
    pub tv_template: ArchiveTemplateSet,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct UpsertArchiveQualityProfileRequest {
    pub name: String,
    pub config: ArchiveQualityProfileConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct ArchiveQualityProfile {
    pub id: Uuid,
    pub name: String,
    pub config: ArchiveQualityProfileConfig,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct UpsertArchiveNamingRuleRequest {
    pub name: String,
    pub config: ArchiveNamingRuleConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct ArchiveNamingRule {
    pub id: Uuid,
    pub name: String,
    pub config: ArchiveNamingRuleConfig,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct ArchiveNamingPreviewRequest {
    pub config: ArchiveNamingRuleConfig,
    pub context: ArchiveTemplateContext,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct ArchiveTemplateContext {
    pub title: String,
    pub ext: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub category: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub year: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub tmdb_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub episode: Option<ArchiveEpisode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub edition: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub video_format: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub resource_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub dolby_vision: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub dynamic_range: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub color_depth: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub video_codec: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub audio_codec: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub frame_rate: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub subtitle: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub release_group: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct ArchiveEpisode {
    pub season: i32,
    pub start: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub end: Option<i32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct ArchiveNamingPreview {
    pub relative_path: String,
    #[cfg_attr(feature = "ts-bindings", ts(type = "number | null"))]
    pub disambiguator: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct ArchiveSymediaImportRequest {
    #[serde(
        alias = "meta_weight",
        default,
        deserialize_with = "supplied_string",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub meta_weight: Option<String>,
    #[serde(
        alias = "category_yaml",
        default,
        deserialize_with = "supplied_string",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub category_yaml: Option<String>,
    #[serde(
        alias = "custom_keywords",
        default,
        deserialize_with = "supplied_string",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub custom_keywords: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct ArchiveSymediaImportReport {
    pub profile: ArchiveQualityProfileConfig,
    pub naming: ArchiveNamingRuleConfig,
    pub matchers: Vec<ArchiveImportMatcher>,
    pub diagnostics: Vec<ArchiveImportDiagnostic>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ArchiveDiagnosticKind {
    HardRejectSuggested,
    UnsupportedRegex,
    UnsupportedScore,
    UnsupportedKeyword,
    MissingSection,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(deny_unknown_fields)]
pub struct ArchiveImportDiagnostic {
    pub kind: ArchiveDiagnosticKind,
    pub location: String,
    pub source: String,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ArchiveImportMatcher {
    Literal(String),
    Extension(String),
    Regex(String),
    AsciiWord { pattern: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ArchiveEvidence {
    Known(String),
    Absent,
    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(deny_unknown_fields)]
pub struct ArchiveScoreBounds {
    pub min_possible: f64,
    pub max_possible: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(deny_unknown_fields)]
pub struct ArchiveDimensionScore {
    pub name: String,
    pub evidence: ArchiveEvidence,
    pub weight: f64,
    pub matched_pattern: Option<String>,
    pub tier_score: Option<f64>,
    pub points: Option<f64>,
    pub bounds: ArchiveScoreBounds,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(deny_unknown_fields)]
pub struct ArchiveScoreBreakdown {
    pub edition_bucket: String,
    pub dimensions: Vec<ArchiveDimensionScore>,
    pub size_gb: Option<f64>,
    pub capped_size_bonus: Option<f64>,
    pub total: Option<f64>,
    pub bounds: ArchiveScoreBounds,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(deny_unknown_fields)]
pub struct ArchiveIncumbentScore {
    #[cfg_attr(feature = "ts-bindings", ts(type = "number"))]
    pub version_id: i64,
    pub score: ArchiveScoreBreakdown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(deny_unknown_fields)]
pub struct ArchiveDecisionReport {
    pub incoming: ArchiveScoreBreakdown,
    pub incumbents: Vec<ArchiveIncumbentScore>,
    pub wash_mode: ArchiveWashMode,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ArchiveConfirmationReason {
    MultipleIncumbents,
    PartialEpisodeOverlap,
    IncompleteEvidence,
    TieBand,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(tag = "decision", rename_all = "snake_case", deny_unknown_fields)]
pub enum ArchiveDecision {
    InvalidConfig {
        error: String,
    },
    HardReject {
        rule: ArchiveHardRejectRule,
        disposal: ArchiveSourceDisposalPolicy,
        report: ArchiveDecisionReport,
    },
    NewArrival {
        report: ArchiveDecisionReport,
    },
    KeepMultiVersion {
        report: ArchiveDecisionReport,
    },
    NeedsConfirmation {
        reason: ArchiveConfirmationReason,
        report: ArchiveDecisionReport,
    },
    SkipExisting {
        report: ArchiveDecisionReport,
    },
    WashUpgrade {
        #[cfg_attr(feature = "ts-bindings", ts(type = "number"))]
        version_id: i64,
        disposal: ArchiveDisposalPolicy,
        report: ArchiveDecisionReport,
    },
    SkipBelowMargin {
        report: ArchiveDecisionReport,
    },
    RejectLowerQuality {
        disposal: ArchiveSourceDisposalPolicy,
        report: ArchiveDecisionReport,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(deny_unknown_fields)]
pub struct ArchiveCandidateMatch {
    pub title: String,
    pub year: Option<i32>,
    pub provider_ids: BTreeMap<String, String>,
    pub original_title: Option<String>,
    pub overview: Option<String>,
    pub backdrop_url: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct ArchiveDryRunItem {
    #[serde(alias = "source_path")]
    pub source_path: String,
    #[serde(alias = "decision")]
    pub decision: Option<String>,
    #[serde(alias = "target_path")]
    pub target_path: Option<String>,
    #[serde(alias = "score_report")]
    pub score_report: Option<ArchiveDecision>,
    #[serde(alias = "candidate_matches")]
    pub candidate_matches: Option<Vec<ArchiveCandidateMatch>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ArchiveJobStatus {
    Observing,
    Queued,
    Evaluating,
    NeedsConfirmation,
    DeferredInUse,
    Moving,
    DisposingOld,
    RejectingSource,
    Completed,
    Skipped,
    FailedNeedsReview,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ArchiveResolveAction {
    WashReplace,
    KeepMultiVersion,
    DiscardSource,
    Retry,
    Abandon,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(deny_unknown_fields)]
pub enum ArchiveMediaType {
    Movie,
    Episode,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct ArchiveResolveRequest {
    #[serde(alias = "action")]
    pub action: ArchiveResolveAction,
    #[serde(alias = "target_version_id", skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional, type = "number"))]
    pub target_version_id: Option<i64>,
    #[serde(
        alias = "provider_ids",
        default,
        deserialize_with = "provider_ids",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub provider_ids: Option<BTreeMap<String, String>>,
    #[serde(alias = "media_type", skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub media_type: Option<ArchiveMediaType>,
    #[serde(alias = "season_number", skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub season_number: Option<i32>,
    #[serde(alias = "episode_start", skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub episode_start: Option<i32>,
    #[serde(alias = "episode_end", skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub episode_end: Option<i32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct ArchiveJobsQuery {
    #[serde(alias = "task_id", skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub task_id: Option<Uuid>,
    #[serde(alias = "status", skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub status: Option<ArchiveJobStatus>,
    #[serde(alias = "limit", skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub limit: Option<u32>,
    #[serde(alias = "offset", skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub offset: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(deny_unknown_fields)]
pub struct ArchiveClearJobsQuery {
    #[serde(alias = "IncludeFailed", skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub include_failed: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct ArchiveClearJobsResult {
    #[cfg_attr(feature = "ts-bindings", ts(type = "number"))]
    pub deleted_count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct ArchiveJobPage {
    pub items: Vec<ArchiveJob>,
    #[cfg_attr(feature = "ts-bindings", ts(type = "number"))]
    pub total_record_count: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ArchiveFileRole {
    Primary,
    Subtitle,
    Incumbent,
    IncumbentSubtitle,
}

/// Whitelist the administrator-visible journal fields. Never expose execution
/// ownership, backend handles or stored fingerprints.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
pub struct ArchiveFileOperation {
    pub role: ArchiveFileRole,
    pub src_path: String,
    pub dst_path: Option<String>,
    #[cfg_attr(feature = "ts-bindings", ts(type = "number"))]
    pub expected_size: i64,
    pub done: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct ArchiveJob {
    pub id: Uuid,
    pub task_id: Option<Uuid>,
    pub task_name_snapshot: String,
    pub source_path: String,
    #[cfg_attr(feature = "ts-bindings", ts(type = "number"))]
    pub source_size: i64,
    pub source_mtime: Option<DateTime<Utc>>,
    pub first_seen_at: DateTime<Utc>,
    pub observe_after_at: Option<DateTime<Utc>>,
    pub status: ArchiveJobStatus,
    pub decision: Option<String>,
    pub media_type: Option<ArchiveMediaType>,
    pub provider_ids: Option<BTreeMap<String, String>>,
    pub season_number: Option<i32>,
    pub episode_start: Option<i32>,
    pub episode_end: Option<i32>,
    pub edition_bucket: Option<String>,
    #[cfg_attr(feature = "ts-bindings", ts(type = "number | null"))]
    pub target_library_id: Option<i64>,
    #[cfg_attr(feature = "ts-bindings", ts(type = "number | null"))]
    pub target_entity_id: Option<i64>,
    #[cfg_attr(feature = "ts-bindings", ts(type = "number | null"))]
    pub target_version_id: Option<i64>,
    #[cfg_attr(feature = "ts-bindings", ts(type = "number | null"))]
    pub committed_content_revision: Option<i64>,
    pub target_path: Option<String>,
    pub recycle_paths: Vec<String>,
    pub operations: Vec<ArchiveFileOperation>,
    pub score_report: Option<ArchiveDecision>,
    pub candidate_matches: Option<Vec<ArchiveCandidateMatch>>,
    pub error_message: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub completed_at: Option<DateTime<Utc>>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn rules_require_explicit_range_and_nullable_bucket_pattern() {
        let rule = json!({"season_episode_offset": {
            "match_title_or_pattern": {"literal":"Show"}, "from_season":1,
            "target_provider_id":null, "target_season":2,"episode_offset":1
        }});
        assert!(serde_json::from_value::<ArchiveRewriteRule>(rule).is_err());
        assert!(
            serde_json::from_value::<ArchiveEditionBucketRule>(json!({"name":"Best"})).is_err()
        );
        assert!(
            serde_json::from_value::<ArchiveEditionBucketRule>(
                json!({"name":"Best","pattern":null})
            )
            .is_ok()
        );
        assert!(
            serde_json::from_value::<ArchiveSymediaImportRequest>(json!({"MetaWeight":null}))
                .is_err()
        );
    }

    #[test]
    fn archive_score_report_preserves_unknown_evidence_and_bounds() -> serde_json::Result<()> {
        let bounds = json!({"min_possible":0.0,"max_possible":4.5});
        let score = json!({
            "decision":"needs_confirmation","reason":"incomplete_evidence",
            "report":{
                "wash_mode":"meta_weight","incumbents":[],
                "incoming":{
                    "edition_bucket":"Best", "dimensions":[{
                        "name":"dynamic_range","evidence":"unknown","weight":0.9,
                        "matched_pattern":null,"tier_score":null,"points":null,"bounds":bounds
                    }],
                    "size_gb":null,"capped_size_bonus":null,"total":null,"bounds":bounds
                }
            }
        });
        let item = serde_json::from_value::<ArchiveDryRunItem>(json!({
            "source_path":"incoming.mkv", "decision":"needs_confirmation",
            "target_path":null, "score_report":score, "candidate_matches":[]
        }))?;
        assert_eq!(serde_json::to_value(item)?["ScoreReport"], score);
        Ok(())
    }
}
