//! Compare the SeaORM graph with a fresh database built by the server migrator.
use crate::entities::*;
use crate::projections::media_item::VersionComputed;
use sea_orm::{
    ActiveModelTrait,
    ActiveValue::Set,
    ColumnTrait, DatabaseConnection, EntityName, EntityTrait, Iden, Iterable, ModelTrait,
    PrimaryKeyToColumn, QuerySelect, RelationTrait,
    sea_query::{Expr, TableRef},
};
use serde_json::json;
use sqlx::{Connection, PgConnection, PgPool, postgres::PgConnectOptions};
use std::{collections::BTreeSet, str::FromStr};
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;

#[derive(Default, Debug, PartialEq)]
struct Mapping {
    // Table, column, nullable, computed by PostgreSQL.
    columns: BTreeSet<(String, String, bool, bool)>,
    primary: BTreeSet<(String, Vec<String>)>,
    foreign: BTreeSet<(String, Vec<String>, String, Vec<String>)>,
    // Single-column unique attributes declared on SeaORM models (excluding PKs).
    unique_columns: BTreeSet<(String, String)>,
}

impl Mapping {
    fn add<E: EntityTrait>(&mut self, entity: E) {
        let name = entity.table_name();
        let pk_cols: BTreeSet<String> = E::PrimaryKey::iter()
            .map(|pk| pk.into_column().to_string())
            .collect();
        for col in E::Column::iter() {
            let def = col.def();
            let col_name = col.to_string();
            self.columns
                .insert((name.into(), col_name.clone(), def.is_null(), false));
            if def.is_unique() && !pk_cols.contains(&col_name) {
                self.unique_columns.insert((name.into(), col_name));
            }
        }
        self.primary.insert((
            name.into(),
            E::PrimaryKey::iter()
                .map(|pk| pk.into_column().to_string())
                .collect(),
        ));
        for rel in E::Relation::iter().map(|rel| rel.def()) {
            // SeaORM 2.0 sets is_owner on has_one / has_many (the reverse edge).
            if rel.is_owner {
                continue;
            }
            let TableRef::Table(table, _) = rel.to_tbl else {
                panic!("expected table FK")
            };
            self.foreign.insert((
                name.into(),
                rel.from_col.iter().map(|col| col.to_string()).collect(),
                table.1.to_string(),
                rel.to_col.iter().map(|col| col.to_string()).collect(),
            ));
        }
    }

    fn entities() -> Self {
        let mut graph = Self::default();
        graph.add(activity_log::Entity);
        graph.add(activity_log_user_ids::Entity);
        graph.add(api_keys::Entity);
        graph.add(collection_items::Entity);
        graph.add(collections::Entity);
        graph.add(content_identities::Entity);
        graph.add(content_keys::Entity);
        graph.add(devices::Entity);
        graph.add(emby_import_job_libraries::Entity);
        graph.add(emby_import_jobs::Entity);
        graph.add(external_list_items::Entity);
        graph.add(external_list_pins::Entity);
        graph.add(external_list_sources::Entity);
        graph.add(external_lists::Entity);
        graph.add(images::Entity);
        graph.add(libraries::Entity);
        graph.add(media_entities::Entity);
        graph.add(media_entity_provider_ids::Entity);
        graph.add(media_presentations::Entity);
        graph.add(media_versions::Entity);
        graph.add(metadata_scrape_queue::Entity);
        graph.add(people::Entity);
        graph.add(person_credits::Entity);
        graph.add(person_provider_ids::Entity);
        graph.add(playback_activity::Entity);
        graph.add(playback_reporting_ignored_users::Entity);
        graph.add(playlist_items::Entity);
        graph.add(playlists::Entity);
        graph.add(remote_episode_catalog::Entity);
        graph.add(scheduled_tasks::Entity);
        graph.add(scrobble_excluded_libraries::Entity);
        graph.add(server_settings::Entity);
        graph.add(session_access_tokens::Entity);
        graph.add(sessions::Entity);
        graph.add(smart_collections::Entity);
        graph.add(taxonomy_items::Entity);
        graph.add(user_collection_data::Entity);
        graph.add(user_images::Entity);
        graph.add(user_item_data::Entity);
        graph.add(user_notifications::Entity);
        graph.add(user_person_data::Entity);
        graph.add(user_scrobble_accounts::Entity);
        graph.add(user_series_track_selections::Entity);
        graph.add(user_track_selections::Entity);
        graph.add(users::Entity);
        graph.columns.insert((
            users::Entity.table_name().into(),
            crate::repo::users::UserComputed::IsDisabled.to_string(),
            false,
            true,
        ));

        graph.columns.insert((
            media_versions::Entity.table_name().into(),
            VersionComputed::HasSubtitles.to_string(),
            false,
            true,
        ));
        graph
    }

    async fn catalog(pool: &PgPool) -> Result<Self, sqlx::Error> {
        let columns = sqlx::query_as(
            "SELECT table_name::text, column_name::text, is_nullable='YES', is_generated='ALWAYS'
             FROM information_schema.columns c WHERE table_schema='public' AND table_name <> '_sqlx_migrations'
               AND EXISTS (SELECT 1 FROM pg_tables WHERE schemaname='public' AND tablename=c.table_name)",
        )
        .fetch_all(pool)
        .await?;
        let primary = sqlx::query_as(
            "SELECT t.relname::text, ARRAY(
                SELECT a.attname::text FROM unnest(c.conkey) k
                JOIN pg_attribute a ON a.attrelid=t.oid AND a.attnum=k
                ORDER BY array_position(c.conkey,a.attnum))
             FROM pg_constraint c JOIN pg_class t ON c.conrelid=t.oid
             WHERE c.connamespace='public'::regnamespace AND c.contype='p' AND t.relname <> '_sqlx_migrations'",
        )
        .fetch_all(pool)
        .await?;
        let foreign = sqlx::query_as(
            "SELECT s.relname::text, ARRAY(
                SELECT a.attname::text FROM unnest(c.conkey) k
                JOIN pg_attribute a ON a.attrelid=s.oid AND a.attnum=k
                ORDER BY array_position(c.conkey,a.attnum)),
                t.relname::text, ARRAY(
                SELECT a.attname::text FROM unnest(c.confkey) k
                JOIN pg_attribute a ON a.attrelid=t.oid AND a.attnum=k
                ORDER BY array_position(c.confkey,a.attnum))
             FROM pg_constraint c JOIN pg_class s ON c.conrelid=s.oid JOIN pg_class t ON c.confrelid=t.oid
             WHERE c.connamespace='public'::regnamespace AND c.contype='f'"
        ).fetch_all(pool).await?;
        let unique_columns = sqlx::query_as(
            "SELECT t.relname::text, a.attname::text
             FROM pg_index i
             JOIN pg_class t ON i.indrelid = t.oid
             JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = i.indkey[0]
             WHERE t.relnamespace = 'public'::regnamespace
               AND t.relname <> '_sqlx_migrations'
               AND i.indisunique
               AND NOT i.indisprimary
               AND i.indnkeyatts = 1
               AND i.indpred IS NULL
               AND i.indexprs IS NULL",
        )
        .fetch_all(pool)
        .await?;
        Ok(Self {
            columns: columns.into_iter().collect(),
            primary: primary.into_iter().collect(),
            foreign: foreign.into_iter().collect(),
            unique_columns: unique_columns.into_iter().collect(),
        })
    }
}

#[test]
fn target_mapping_cardinality() {
    let graph = Mapping::entities();
    assert_eq!(graph.primary.len(), 45);
    assert_eq!(graph.columns.len(), 444);
    assert_eq!(graph.foreign.len(), 57);
    assert!(
        !graph
            .unique_columns
            .contains(&("taxonomy_items".into(), "item_type".into())),
        "taxonomy_items.item_type must not be marked single-column unique"
    );
}

async fn check_catalog(db: &DatabaseConnection) -> TestResult {
    let content = content_identities::ActiveModel {
        r#type: Set("Movie".into()),
        ..Default::default()
    }
    .insert(db)
    .await?;
    let library = libraries::ActiveModel {
        name: Set("电影".into()),
        r#type: Set("movies".into()),
        ..Default::default()
    }
    .insert(db)
    .await?;
    let movie = media_entities::ActiveModel {
        library_id: Set(library.id),
        content_id: Set(content.id),
        r#type: Set("Movie".into()),
        name: Set("甲".into()),
        ..Default::default()
    }
    .insert(db)
    .await?;
    assert_eq!(
        movie.find_related(libraries::Entity).one(db).await?,
        Some(library.clone())
    );
    assert_eq!(
        movie
            .find_related(content_identities::Entity)
            .one(db)
            .await?,
        Some(content.clone())
    );
    let group = media_presentations::ActiveModel {
        entity_id: Set(movie.id),
        library_id: Set(library.id),
        ..Default::default()
    }
    .insert(db)
    .await?;
    for suffix in ["1080p", "2160p"] {
        let version = media_versions::ActiveModel {
            entity_id: Set(movie.id),
            library_id: Set(library.id),
            presentation_id: Set(group.id),
            path: Set(Some(format!("/同目录/甲.{suffix}.mkv"))),
            media_sources: Set(json!([{"RunTimeTicks":4321}])),
            media_streams: Set(json!([{"Type":"Subtitle"}])),
            ..Default::default()
        }
        .insert(db)
        .await?;
        let derived = media_versions::Entity::find_by_id(version.id)
            .select_only()
            .expr(Expr::col((
                media_versions::Entity,
                VersionComputed::HasSubtitles,
            )))
            .expr(Expr::col((
                media_versions::Entity,
                media_versions::Column::RunTimeTicks,
            )))
            .into_tuple::<(bool, Option<i64>)>()
            .one(db)
            .await?;
        assert_eq!(derived, Some((true, Some(4321))));
    }
    assert_eq!(
        group
            .find_related(media_versions::Entity)
            .all(db)
            .await?
            .len(),
        2
    );

    // A group's related versions are all members. The direct item relation
    // follows the composite primary_version_id FK and returns only the winner.
    let current = media_entities::Entity::find_by_id(movie.id)
        .one(db)
        .await?
        .ok_or("missing movie")?;
    let representative = current.find_related(media_versions::Entity).all(db).await?;
    assert_eq!(representative.len(), 1);
    assert_eq!(Some(representative[0].id), current.primary_version_id);
    check_shared_progress(db, &content).await?;
    check_credits(db, &movie).await
}

async fn check_shared_progress(
    db: &DatabaseConnection,
    content: &content_identities::Model,
) -> TestResult {
    let account = users::ActiveModel {
        id: Set(Uuid::new_v4()),
        name: Set("viewer".into()),
        password_hash: Set("fixture".into()),
        ..Default::default()
    }
    .insert(db)
    .await?;
    let state = crate::repo::playstate::seed_content_progress(db, account.id, content.id).await?;
    let other = libraries::ActiveModel {
        name: Set("另一媒体库".into()),
        r#type: Set("movies".into()),
        ..Default::default()
    }
    .insert(db)
    .await?;
    let copy = media_entities::ActiveModel {
        name: Set("甲（另一个库）".into()),
        r#type: Set("Movie".into()),
        content_id: Set(content.id),
        library_id: Set(other.id),
        ..Default::default()
    }
    .insert(db)
    .await?;
    assert_eq!(
        content
            .find_related(media_entities::Entity)
            .all(db)
            .await?
            .len(),
        2
    );
    let key = (account.id, copy.content_id);
    copy.delete(db).await?;
    assert_eq!(
        user_item_data::Entity::find_by_id(key).one(db).await?,
        Some(state)
    );
    Ok(())
}

async fn check_credits(db: &DatabaseConnection, movie: &media_entities::Model) -> TestResult {
    let person = people::ActiveModel {
        name: Set("演员".into()),
        ..Default::default()
    }
    .insert(db)
    .await?;
    for (ordinal, role) in [(0, "角色一"), (1, "角色二")] {
        person_credits::ActiveModel {
            entity_id: Set(movie.id),
            ordinal: Set(ordinal),
            person_id: Set(person.id),
            person_type: Set("Actor".into()),
            credited_name: Set(person.name.clone()),
            role: Set(role.into()),
            ..Default::default()
        }
        .insert(db)
        .await?;
    }
    assert_eq!(
        movie
            .find_related(person_credits::Entity)
            .all(db)
            .await?
            .len(),
        2
    );
    Ok(())
}

async fn check_repeatable_catalog_indexes(pool: &PgPool) -> TestResult {
    const MIGRATION: &str =
        include_str!("../../../../migrations/pg19/002_catalog_query_indexes.sql");
    const PATHS: &str = include_str!("../../../../migrations/pg19/003_stream_path_references.sql");
    const SORT: &str = include_str!("../../../../migrations/pg19/004_catalog_sort_name.sql");
    const CONFIRMATION: &str =
        include_str!("../../../../migrations/pg19/005_scrape_needs_confirmation.sql");
    const PARENTS: &str = include_str!("../../../../migrations/pg19/006_tv_episode_parents.sql");
    const HARDENING: &str = include_str!("../../../../migrations/pg19/007_schema_hardening.sql");
    const PATTERN_OPS: &str =
        include_str!("../../../../migrations/pg19/008_text_pattern_ops_indexes.sql");
    const REPLACE_IMAGE_PATHS: &str =
        include_str!("../../../../migrations/pg19/009_scrape_queue_replace_image_paths.sql");
    const ENRICHED_LANGUAGE: &str =
        include_str!("../../../../migrations/pg19/010_external_list_item_enriched_language.sql");
    const CATALOG: &str = "SELECT c.relname::text, c.oid::bigint, pg_get_indexdef(c.oid)
        FROM pg_index i JOIN pg_class c ON i.indexrelid = c.oid
        WHERE c.relnamespace = 'public'::regnamespace AND i.indisvalid AND i.indisready
          AND c.relname IN ('media_entities_library_type_created_idx',
                            'people_identity_name_cover_idx', 'media_entities_episode_parent_created_idx',
                            'people_cjk_unigram_idx', 'media_entities_facets_idx',
                            'people_display_order_idx', 'people_display_name_idx',
                            'media_versions_stream_paths_idx', 'media_entities_library_type_sort_name_idx',
                            'media_entities_catalog_type_sort_name_idx', 'media_entities_scrape_issues_idx',
                            'media_entities_tv_parents_idx', 'media_entities_library_id_idx',
                            'media_versions_library_path_pattern_idx',
                            'media_presentations_library_source_group_pattern_idx',
                            'images_path_pattern_idx')
        ORDER BY c.relname";
    let installed: Vec<(String, i64, String)> = sqlx::query_as(CATALOG).fetch_all(pool).await?;
    assert_eq!(installed.len(), 16);
    for (name, _, definition) in &installed {
        if name == "media_entities_scrape_issues_idx" {
            assert!(definition.contains("needs_confirmation"), "{definition}");
        }
        if name.ends_with("_sort_name_idx") {
            assert!(
                definition.contains("btrim(sort_name)") && definition.contains("btrim(name)"),
                "{definition}"
            );
        }
        if name.ends_with("_pattern_idx") {
            assert!(
                definition.contains("varchar_pattern_ops")
                    || definition.contains("text_pattern_ops"),
                "{definition}"
            );
        }
    }
    // Reapply the actual SQL, bypassing SQLx's already-installed check. A
    // drop/rebuild with the same definition would change the index OID.
    sqlx::raw_sql(MIGRATION).execute(pool).await?;
    sqlx::raw_sql(PATHS).execute(pool).await?;
    sqlx::raw_sql(SORT).execute(pool).await?;
    sqlx::raw_sql(CONFIRMATION).execute(pool).await?;
    sqlx::raw_sql(PARENTS).execute(pool).await?;
    sqlx::raw_sql(HARDENING).execute(pool).await?;
    sqlx::raw_sql(PATTERN_OPS).execute(pool).await?;
    sqlx::raw_sql(REPLACE_IMAGE_PATHS).execute(pool).await?;
    sqlx::raw_sql(ENRICHED_LANGUAGE).execute(pool).await?;
    let reapplied: Vec<(String, i64, String)> = sqlx::query_as(CATALOG).fetch_all(pool).await?;
    assert_eq!(installed, reapplied);
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL 19 database and CREATEDB"]
async fn target_schema_roundtrip() -> TestResult {
    use futures_util::FutureExt;

    let url = std::env::var("TEST_DATABASE_URL")?;
    let options = PgConnectOptions::from_str(&url)?;
    if options.get_database() != Some("linlang_db_unit_test")
        || std::env::var("DATABASE_URL")? != url
    {
        return Err("Both database URLs must select linlang_db_unit_test".into());
    }
    let mut admin = PgConnection::connect_with(&options.clone().database("postgres")).await?;
    let name = format!("linlang_orm_{}_test", Uuid::new_v4().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&mut admin)
        .await?;
    let result = std::panic::AssertUnwindSafe(async {
        let options = options.database(&name);
        let pool = PgPool::connect_with(options.clone()).await?;
        let actual: String = sqlx::query_scalar("SELECT current_database()")
            .fetch_one(&pool)
            .await?;
        assert_eq!(actual, name);

        // An unrecognized database must survive a refused first start intact.
        sqlx::query("CREATE TABLE public.unrelated AS SELECT 42 AS value")
            .execute(&pool)
            .await?;
        let error = crate::pool::run_migrations(&pool)
            .await
            .err()
            .ok_or("unexpectedly initialized a non-empty database")?;
        assert!(
            error.to_string().contains("requires a new empty database"),
            "{error}"
        );
        let value: i32 = sqlx::query_scalar("SELECT value FROM public.unrelated")
            .fetch_one(&pool)
            .await?;
        assert_eq!(value, 42);
        sqlx::query("DROP TABLE public.unrelated")
            .execute(&pool)
            .await?;
        pool.close().await;

        let pool = PgPool::connect_with(options).await?;
        crate::pool::run_migrations(&pool).await?;
        crate::pool::run_migrations(&pool).await?;
        let installed: Vec<(i64, bool)> =
            sqlx::query_as("SELECT version, success FROM public._sqlx_migrations ORDER BY version")
                .fetch_all(&pool)
                .await?;
        assert_eq!(
            installed,
            [
                (1, true),
                (2, true),
                (3, true),
                (4, true),
                (5, true),
                (6, true),
                (7, true),
                (8, true),
                (9, true),
                (10, true)
            ]
        );
        check_repeatable_catalog_indexes(&pool).await?;
        let mapping = Mapping::entities();
        let catalog = Mapping::catalog(&pool).await?;
        assert_eq!(mapping.primary, catalog.primary);
        assert_eq!(mapping.foreign, catalog.foreign);
        assert_eq!(mapping.columns, catalog.columns);
        // Every SeaORM model single-column unique must match an actual PG single-column unique.
        assert!(
            mapping.unique_columns.is_subset(&catalog.unique_columns),
            "SeaORM declared single-column unique(s) missing from PostgreSQL: {:?}",
            mapping
                .unique_columns
                .difference(&catalog.unique_columns)
                .collect::<Vec<_>>()
        );
        check_catalog(&super::orm_db(&pool)).await?;
        pool.close().await;
        Ok(())
    })
    .catch_unwind()
    .await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE {name} WITH (FORCE)"
    )))
    .execute(&mut admin)
    .await?;
    result.unwrap_or_else(|panic| std::panic::resume_unwind(panic))
}
