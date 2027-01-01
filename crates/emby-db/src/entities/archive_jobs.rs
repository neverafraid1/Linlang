//! SeaORM model for `public.archive_jobs`.

use sea_orm::entity::prelude::*;

#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
#[sea_orm(table_name = "archive_jobs")]
pub struct Model {
    #[sea_orm(
        primary_key,
        auto_increment = false,
        default_expr = "Expr::cust(\"gen_random_uuid()\")"
    )]
    pub id: Uuid,
    #[sea_orm(
        extra = "CONSTRAINT archive_jobs_live_task CHECK (task_id IS NOT NULL OR status IN ('completed', 'skipped'))"
    )]
    pub task_id: Option<Uuid>,
    #[sea_orm(column_type = "Text")]
    pub task_name_snapshot: String,
    pub execution_id: Option<Uuid>,
    #[sea_orm(column_type = "Text")]
    pub source_path: String,
    #[sea_orm(extra = "CHECK (source_size >= 0)")]
    pub source_size: i64,
    pub source_mtime: Option<DateTimeWithTimeZone>,
    #[sea_orm(column_type = "Text", nullable)]
    pub source_remote_id: Option<String>,
    #[sea_orm(column_type = "Text")]
    pub source_fingerprint: String,
    #[sea_orm(default_expr = "Expr::current_timestamp()")]
    pub first_seen_at: DateTimeWithTimeZone,
    pub observe_after_at: Option<DateTimeWithTimeZone>,
    #[sea_orm(
        column_type = "Text",
        extra = "CHECK (status IN ('observing', 'queued', 'evaluating', 'needs_confirmation', 'deferred_in_use', 'moving', 'disposing_old', 'rejecting_source', 'completed', 'skipped', 'failed_needs_review'))"
    )]
    pub status: String,
    #[sea_orm(column_type = "Text", nullable)]
    pub decision: Option<String>,
    #[sea_orm(
        column_type = "Text",
        nullable,
        extra = "CHECK (media_type IN ('Movie', 'Episode'))"
    )]
    pub media_type: Option<String>,
    #[sea_orm(column_type = "JsonBinary", nullable)]
    pub provider_ids: Option<Json>,
    pub season_number: Option<i32>,
    pub episode_start: Option<i32>,
    pub episode_end: Option<i32>,
    #[sea_orm(column_type = "Text", nullable)]
    pub edition_bucket: Option<String>,
    pub target_library_id: Option<i64>,
    pub target_entity_id: Option<i64>,
    pub target_version_id: Option<i64>,
    pub committed_content_revision: Option<i64>,
    #[sea_orm(column_type = "Text", nullable)]
    pub target_path: Option<String>,
    #[sea_orm(
        column_type = "Array(ColumnType::Text.into())",
        default_value = "{}",
        extra = "CHECK (array_position(recycle_paths, NULL) IS NULL)"
    )]
    pub recycle_paths: Vec<String>,
    #[sea_orm(column_type = "JsonBinary", nullable)]
    pub operation_plan: Option<Json>,
    #[sea_orm(column_type = "JsonBinary", nullable)]
    pub probed_facts: Option<Json>,
    #[sea_orm(column_type = "JsonBinary", nullable)]
    pub score_report: Option<Json>,
    #[sea_orm(column_type = "JsonBinary", nullable)]
    pub candidate_matches: Option<Json>,
    #[sea_orm(column_type = "Text", nullable)]
    pub error_message: Option<String>,
    #[sea_orm(default_expr = "Expr::current_timestamp()")]
    pub created_at: DateTimeWithTimeZone,
    #[sea_orm(default_expr = "Expr::current_timestamp()")]
    pub updated_at: DateTimeWithTimeZone,
    pub completed_at: Option<DateTimeWithTimeZone>,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {
    #[sea_orm(
        belongs_to = "super::archive_tasks::Entity",
        from = "Column::TaskId",
        to = "super::archive_tasks::Column::Id",
        on_update = "NoAction",
        on_delete = "SetNull"
    )]
    ArchiveTasks,
    #[sea_orm(
        belongs_to = "super::libraries::Entity",
        from = "Column::TargetLibraryId",
        to = "super::libraries::Column::Id",
        on_update = "NoAction",
        on_delete = "Restrict"
    )]
    Libraries,
}

impl Related<super::archive_tasks::Entity> for Entity {
    fn to() -> RelationDef {
        Relation::ArchiveTasks.def()
    }
}

impl Related<super::libraries::Entity> for Entity {
    fn to() -> RelationDef {
        Relation::Libraries.def()
    }
}

impl ActiveModelBehavior for ActiveModel {}
