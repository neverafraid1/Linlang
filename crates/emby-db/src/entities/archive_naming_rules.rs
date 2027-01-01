//! SeaORM model for `public.archive_naming_rules`.

use sea_orm::entity::prelude::*;

#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
#[sea_orm(table_name = "archive_naming_rules")]
pub struct Model {
    #[sea_orm(
        primary_key,
        auto_increment = false,
        default_expr = "Expr::cust(\"gen_random_uuid()\")"
    )]
    pub id: Uuid,
    #[sea_orm(column_type = "Text", unique, extra = "CHECK (btrim(name) <> '')")]
    pub name: String,
    #[sea_orm(
        column_type = "JsonBinary",
        extra = "CHECK (jsonb_typeof(config) = 'object')"
    )]
    pub config: Json,
    #[sea_orm(default_expr = "Expr::current_timestamp()")]
    pub created_at: DateTimeWithTimeZone,
    #[sea_orm(default_expr = "Expr::current_timestamp()")]
    pub updated_at: DateTimeWithTimeZone,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {
    #[sea_orm(has_many = "super::archive_tasks::Entity")]
    ArchiveTasks,
}

impl Related<super::archive_tasks::Entity> for Entity {
    fn to() -> RelationDef {
        Relation::ArchiveTasks.def()
    }
}

impl ActiveModelBehavior for ActiveModel {}
