//! Independent discoveries share their parent check and one INSERT per table.
//! Existing or shared source groups need the normal version membership rules.
use super::*;
use sea_orm::sea_query::Func;
use std::collections::BTreeSet;

/// Returns (version, entity) in discovery order. None means that the files
/// need individual membership resolution. No writes occur in that case.
pub async fn insert_independent_scan_files(
    pool: &PgPool,
    rows: &[&MediaItemInsert],
) -> DbResult<Option<Vec<(i64, i64)>>> {
    let [first, _, ..] = rows else {
        return Ok(None);
    };
    let mut groups = BTreeSet::new();
    for row in rows {
        if row.library_id != first.library_id
            || row.item_type != first.item_type
            || row.parent_id != first.parent_id
            || row.series_id != first.series_id
            || row.season_id != first.season_id
            || row.is_synthetic
            || !row
                .provider_ids
                .as_object()
                .is_some_and(serde_json::Map::is_empty)
            || !row.people.as_array().is_some_and(Vec::is_empty)
            || source_group(row).is_some_and(|key| !groups.insert(key))
        {
            return Ok(None);
        }
    }
    let library = first.library_id;
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let keys = groups
        .iter()
        .map(|g| locks::source_group_key(library, &first.item_type, g))
        .collect();
    crate::repo::lock_ordered_texts(&tx, keys).await?;
    let series = series_version(first);
    let observed = series_providers(&tx, series).await?;
    let aliases = rows
        .iter()
        .map(|row| insert_keys(row, &row.provider_ids, observed.as_ref()))
        .collect::<Vec<_>>();
    let scopes = aliases
        .iter()
        .flat_map(EntityUserDataKeys::confirmed)
        .filter_map(user_data_key::cross_library_key_lock_scope)
        .collect::<Vec<_>>();
    lock_udk_scopes_advisory_orm(&tx, &scopes).await?;
    pin_library_key_share(&tx, library).await?;
    locks::lock_catalog(&tx, &[], &parent_versions(first), &[], &[]).await?;

    // Under the ordered source and parent locks, prove there is no presentation
    // to join. Only the ordinary path can attach a file to an existing owner.
    let occupied = !groups.is_empty()
        && Presentations::find()
            .select_only()
            .column(PresCol::Id)
            .filter(PresCol::LibraryId.eq(library))
            .filter(PresCol::GroupingMode.eq("auto"))
            .filter(col_eq_any(
                PresCol::SourceGroup,
                groups.into_iter().map(String::from).collect::<Vec<_>>(),
            ))
            .into_tuple::<i64>()
            .one(&tx)
            .await
            .map_err(orm_err)?
            .is_some();
    if occupied || observed != series_providers(&tx, series).await? {
        tx.rollback().await.map_err(orm_err)?;
        return Ok(None);
    }
    let parents = resolve_parents(
        &tx,
        library,
        &first.item_type,
        first.parent_id,
        first.series_id,
        first.season_id,
    )
    .await?;
    let contents = user_data_key::for_scan_batch(&tx, &first.item_type, &aliases).await?;
    let result = publish(&tx, rows, &parents, contents).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(Some(result))
}

async fn publish(
    tx: &DatabaseTransaction,
    rows: &[&MediaItemInsert],
    parents: &Parents,
    contents: Vec<i64>,
) -> DbResult<Vec<(i64, i64)>> {
    // Allocate related IDs as tuples. Neither RETURNING order nor contiguous
    // sequences are guaranteed when other libraries are inserting concurrently.
    let allocation = Query::select()
        .expr(Expr::cust("nextval('public.media_entities_id_seq')"))
        .expr(Expr::cust("nextval('public.media_presentations_id_seq')"))
        .expr(Expr::cust("nextval('public.emby_public_media_id_seq')"))
        .from_function(
            Func::cust("generate_series")
                .arg(1)
                .arg(rows.len() as i64)
                .to_owned(),
            "batch",
        )
        .take();
    let ids: Vec<(i64, i64, i64)> = fetch_values(tx, &allocation).await?;
    if ids.len() != rows.len() || contents.len() != rows.len() {
        return Err(DbError::InternalError(
            "Incomplete scan ID allocation".into(),
        ));
    }
    let mut entities = Vec::with_capacity(rows.len());
    let mut presentations = Vec::with_capacity(rows.len());
    let mut versions = Vec::with_capacity(rows.len());
    for ((row, content), &(entity, presentation, version)) in rows.iter().zip(contents).zip(&ids) {
        let fields = extract_insert_fields(row);
        let mut item = entity_model(row, &fields, parents, content);
        item.id = Set(entity);
        // This is the only version. The deferred owner FK checks the pair at
        // commit, and the representative trigger need not rewrite the entity.
        item.primary_version_id = Set(Some(version));
        entities.push(item);
        let mut group = presentation_model(row, InsertMode::Scan(source_group(row)), entity);
        group.id = Set(presentation);
        presentations.push(group);
        let mut file = version_model(
            row,
            &fields,
            presentation,
            entity,
            row.media_sources.clone(),
        );
        file.id = Set(version);
        versions.push(file);
    }
    MediaEntities::insert_many(entities)
        .exec_without_returning(tx)
        .await
        .map_err(orm_err)?;
    Presentations::insert_many(presentations)
        .exec_without_returning(tx)
        .await
        .map_err(orm_err)?;
    MediaVersions::insert_many(versions)
        .exec_without_returning(tx)
        .await
        .map_err(orm_err)?;
    Ok(ids
        .into_iter()
        .map(|(entity, _, version)| (version, entity))
        .collect())
}
