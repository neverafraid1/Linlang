#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn seaorm_entities_cover_all_42_public_tables() {
    let _app = crate::common::TestApp::spawn().await;
    let pool = crate::common::test_pool().await;
    let live_tables: Vec<String> = sqlx::query_scalar(
        "SELECT table_name::text
           FROM information_schema.tables
          WHERE table_schema = 'public'
            AND table_type = 'BASE TABLE'
            AND table_name <> '_sqlx_migrations'
          ORDER BY table_name ASC",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(live_tables.len(), 42);
    assert_eq!(live_tables, emby_db::covered_seaorm_table_names());
}
