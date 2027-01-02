use crate::common::TestApp;
use emby_db::repo::{activity, users};
use serde_json::{Value, json};
use uuid::Uuid;

const LOG: &str = "/System/ActivityLog/Entries";

pub(super) async fn assert_rollback_and_history(app: &TestApp) -> anyhow::Result<()> {
    let pool = &app.state.db;
    let missing = Uuid::new_v4();
    let write = |user| {
        activity::insert(
            pool,
            "Opened",
            "playback.start",
            Some(user),
            Some(411),
            "Info",
            Some("movie"),
            Some("device"),
        )
    };
    let error = write(missing).await.unwrap_err();
    assert_eq!(error.sqlstate_code().as_deref(), Some("23503"));
    let mapped: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT FROM activity_log_user_ids WHERE user_id = $1)")
            .bind(missing)
            .fetch_one(pool)
            .await?;
    assert!(!mapped, "failed writes must not allocate a durable actor");

    let uid = users::insert(
        pool,
        &format!("actor-{missing}"),
        "",
        &json!({}),
        &json!({}),
    )
    .await?;
    let (a, b) = tokio::try_join!(write(uid), write(uid))?;
    assert_ne!(a, b);
    let numeric: i64 =
        sqlx::query_scalar("SELECT activity_user_id FROM activity_log_user_ids WHERE user_id = $1")
            .bind(uid)
            .fetch_one(pool)
            .await?;
    users::delete(pool, uid).await?;
    let deleted = {
        let tx = emby_db::begin_tx(pool).await?;
        let id = activity::insert_deleted_user_tx(&tx, uid, "Removed", "Account deleted").await?;
        tx.commit().await?;
        id
    };
    let system =
        activity::insert(pool, "Startup", "system", None, None, "Info", None, None).await?;
    let ids = [a, b, deleted, system];
    // A shared future timestamp isolates this page from the login audit entries
    // and makes its secondary sort key observable.
    sqlx::query("UPDATE activity_log SET date = '7812-03-02 00:00:00+00' WHERE id = ANY($1)")
        .bind(&ids[..])
        .execute(pool)
        .await?;
    let (admin, token, _) = app
        .create_and_login_user(pool, &format!("audit-{uid}"), true)
        .await;
    let (viewer, other, _) = app
        .create_and_login_user(pool, &format!("reader-{uid}"), false)
        .await;
    assert_eq!(
        app.get_auth(&format!("{LOG}?MinDate=invalid"), &other)
            .send()
            .await?
            .status(),
        403
    );
    let read = async |query: &str| -> anyhow::Result<Value> {
        Ok(app
            .get_auth(&format!("{LOG}?MinDate=7812-03-02{query}"), &token)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    };
    let all = read("").await?;
    assert_eq!(all["TotalRecordCount"], 0);
    let rows = all["Items"].as_array().unwrap();
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0]["Id"], system);
    assert!(rows[0].get("UserId").is_none());
    assert_eq!(rows[1]["Id"], deleted);
    for row in &rows[1..] {
        assert_eq!(row["UserId"], json!(numeric.to_string()));
    }
    assert_eq!(rows[2]["Id"], a.max(b));
    assert_eq!(rows[2]["ItemId"], "411");
    assert_eq!(rows[2]["ShortOverview"], "movie");
    assert_eq!(rows[2]["Overview"], "device");
    assert_eq!(
        read("&StartIndex=1&Limit=2").await?,
        json!({"Items": &rows[1..3], "TotalRecordCount": 4})
    );
    assert_eq!(
        read("&Limit=0").await?,
        json!({"Items": [], "TotalRecordCount": 4})
    );
    assert_prune_respects_boundary_and_cancellation(pool, a, b).await?;
    sqlx::query("DELETE FROM activity_log WHERE id = ANY($1)")
        .bind(&ids[..])
        .execute(pool)
        .await?;
    users::delete(pool, admin).await?;
    users::delete(pool, viewer).await?;
    Ok(())
}

async fn assert_prune_respects_boundary_and_cancellation(
    pool: &sqlx::PgPool,
    old: i64,
    boundary: i64,
) -> anyhow::Result<()> {
    // Keep every other test's history outside the eligible window.
    let cutoff: chrono::DateTime<chrono::Utc> =
        sqlx::query_scalar("SELECT MIN(date) - INTERVAL '1 year' FROM activity_log")
            .fetch_one(pool)
            .await?;
    sqlx::query(
        "UPDATE activity_log
            SET date = CASE WHEN id = $1 THEN $3::timestamptz - INTERVAL '1 second' ELSE $3 END
          WHERE id IN ($1, $2)",
    )
    .bind(old)
    .bind(boundary)
    .bind(cutoff)
    .execute(pool)
    .await?;
    let (tx, rx) = tokio::sync::watch::channel(true);
    let prune = || activity::delete_older_than_batched(pool, cutoff, 100, Some(&rx));
    assert_eq!(prune().await?, 0);
    tx.send(false)?;
    assert_eq!(prune().await?, 1);
    let remaining: Vec<i64> =
        sqlx::query_scalar("SELECT id FROM activity_log WHERE id IN ($1, $2)")
            .bind(old)
            .bind(boundary)
            .fetch_all(pool)
            .await?;
    assert_eq!(remaining, [boundary]);
    Ok(())
}
