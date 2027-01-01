//! SeaORM model for `public.archive_tasks`.

use sea_orm::entity::prelude::*;

#[derive(Clone, PartialEq, Eq, DeriveEntityModel)]
#[sea_orm(table_name = "archive_tasks")]
pub struct Model {
    #[sea_orm(
        primary_key,
        auto_increment = false,
        default_expr = "Expr::cust(\"gen_random_uuid()\")"
    )]
    pub id: Uuid,
    #[sea_orm(column_type = "Text", unique, extra = "CHECK (btrim(name) <> '')")]
    pub name: String,
    #[sea_orm(default_value = false)]
    pub enabled: bool,
    #[sea_orm(column_type = "Text")]
    pub source_path: String,
    pub default_library_id: i64,
    #[sea_orm(column_type = "Text")]
    pub default_dest_root: String,
    #[sea_orm(
        column_type = "JsonBinary",
        default_value = "{}",
        extra = "CHECK (jsonb_typeof(category_library_map) = 'object')"
    )]
    pub category_library_map: Json,
    pub naming_rule_id: Uuid,
    pub movie_profile_id: Option<Uuid>,
    pub tv_profile_id: Option<Uuid>,
    #[sea_orm(default_value = true)]
    pub fallback_poll_enabled: bool,
    #[sea_orm(
        default_value = 300,
        extra = "CHECK (fallback_poll_interval_secs BETWEEN 60 AND 86400)"
    )]
    pub fallback_poll_interval_secs: i32,
    #[sea_orm(
        default_value = 30,
        extra = "CHECK (stability_window_secs BETWEEN 5 AND 600)"
    )]
    pub stability_window_secs: i32,
    #[sea_orm(
        column_type = "JsonBinary",
        extra = "CHECK (jsonb_typeof(filter_config) = 'object')"
    )]
    pub filter_config: Json,
    #[sea_orm(
        column_type = "JsonBinary",
        extra = "CHECK (jsonb_typeof(wash_config) = 'object')"
    )]
    pub wash_config: Json,
    #[sea_orm(
        column_type = "JsonBinary",
        extra = "CHECK (jsonb_typeof(disposal_config) = 'object')"
    )]
    pub disposal_config: Json,
    #[sea_orm(column_type = "Text", nullable)]
    pub webhook_secret_hash: Option<String>,
    pub last_run_at: Option<DateTimeWithTimeZone>,
    #[sea_orm(default_expr = "Expr::current_timestamp()")]
    pub created_at: DateTimeWithTimeZone,
    #[sea_orm(default_expr = "Expr::current_timestamp()")]
    pub updated_at: DateTimeWithTimeZone,
}

impl std::fmt::Debug for Model {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Model")
            .field("id", &self.id)
            .field("name", &self.name)
            .field("enabled", &self.enabled)
            .finish_non_exhaustive()
    }
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {
    #[sea_orm(has_many = "super::archive_jobs::Entity")]
    ArchiveJobs,
    #[sea_orm(
        belongs_to = "super::archive_naming_rules::Entity",
        from = "Column::NamingRuleId",
        to = "super::archive_naming_rules::Column::Id",
        on_update = "NoAction",
        on_delete = "Restrict"
    )]
    ArchiveNamingRules,
    #[sea_orm(
        belongs_to = "super::archive_quality_profiles::Entity",
        from = "Column::MovieProfileId",
        to = "super::archive_quality_profiles::Column::Id",
        on_update = "NoAction",
        on_delete = "Restrict"
    )]
    MovieProfile,
    #[sea_orm(
        belongs_to = "super::archive_quality_profiles::Entity",
        from = "Column::TvProfileId",
        to = "super::archive_quality_profiles::Column::Id",
        on_update = "NoAction",
        on_delete = "Restrict"
    )]
    TvProfile,
    #[sea_orm(
        belongs_to = "super::libraries::Entity",
        from = "Column::DefaultLibraryId",
        to = "super::libraries::Column::Id",
        on_update = "NoAction",
        on_delete = "Restrict"
    )]
    Libraries,
}

impl Related<super::archive_jobs::Entity> for Entity {
    fn to() -> RelationDef {
        Relation::ArchiveJobs.def()
    }
}

impl Related<super::archive_naming_rules::Entity> for Entity {
    fn to() -> RelationDef {
        Relation::ArchiveNamingRules.def()
    }
}

impl Related<super::libraries::Entity> for Entity {
    fn to() -> RelationDef {
        Relation::Libraries.def()
    }
}

impl ActiveModelBehavior for ActiveModel {}
