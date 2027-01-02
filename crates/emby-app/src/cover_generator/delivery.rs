//! Per-tag decisions for image delivery and advertised DTO tags.
use super::*;
use emby_catalog::covers::{CoverAudience, CoverTargets, allowed_contributors_tx};
use emby_db::{DbTransaction, PgPool, models::ImageRow, repo::settings};
use serde_json::Value;

impl CoverTargetKind {
    pub(super) fn targets(self) -> CoverTargets {
        match self {
            Self::Library => CoverTargets::Libraries,
            Self::Collection => CoverTargets::Collections,
        }
    }
}

pub(super) async fn load_config_tx(tx: &DbTransaction) -> AppResult<CoverGeneratorConfig> {
    let raw = settings::get_tx(tx, COVER_GENERATOR_SETTING_KEY).await?;
    stored_config(raw.as_deref())
}

pub(crate) enum Delivery {
    Manual,
    Generated,
    Denied,
}

fn classify(evidence: Option<GeneratedEvidence>, allowed: Option<&HashSet<i64>>) -> Delivery {
    match evidence {
        None => Delivery::Manual,
        Some(GeneratedEvidence::Known(ids))
            if ids
                .iter()
                .all(|id| allowed.is_some_and(|set| set.contains(id))) =>
        {
            Delivery::Generated
        }
        _ => Delivery::Denied,
    }
}

pub(crate) struct CoverDelivery {
    pub decisions: Vec<Delivery>,
    pub repair: Option<(String, String)>,
}

pub(crate) async fn check_cover_delivery(
    tx: &DbTransaction,
    kind: CoverTargetKind,
    id: i64,
    rows: &[ImageRow],
    audience: CoverAudience,
) -> AppResult<CoverDelivery> {
    let cfg = load_config_tx(tx).await?;
    let key = format_cover_target_key(kind, id);
    let mut requested = HashMap::<i64, Vec<i64>>::new();
    let mut evidence = Vec::with_capacity(rows.len());
    for row in rows {
        let generated = if row.image_type.eq_ignore_ascii_case("Primary") {
            cfg.generated_evidence(&key, &row.tag)
        } else {
            None
        };
        if let Some(GeneratedEvidence::Known(ids)) = &generated
            && !ids.is_empty()
        {
            requested.entry(id).or_default().extend_from_slice(ids);
        }
        evidence.push(generated);
    }
    let allowed = allowed_contributors_tx(tx, kind.targets(), audience, &requested).await?;
    let mut repair = None;
    let mut decisions = Vec::with_capacity(rows.len());
    for (row, proof) in rows.iter().zip(evidence) {
        let decision = classify(proof, allowed.get(&id));
        if matches!(decision, Delivery::Denied)
            && row.image_index == 0
            && !matches!(audience, CoverAudience::Anonymous)
            && !cfg.is_excluded(&key)
        {
            repair = Some((key.clone(), row.tag.clone()));
        }
        decisions.push(decision);
    }
    Ok(CoverDelivery { decisions, repair })
}

/// Exercise the production decision against a test-controlled MVCC snapshot.
#[cfg(feature = "test-support")]
pub async fn viewer_can_read_primary_tx(
    tx: &DbTransaction,
    id: i64,
    viewer: Uuid,
) -> AppResult<bool> {
    let image = emby_db::repo::images::get_owner_image_tx(tx, "Library", id, "Primary", 0)
        .await?
        .ok_or_else(|| AppError::NotFound("Missing test cover".into()))?;
    let result = check_cover_delivery(
        tx,
        CoverTargetKind::Library,
        id,
        &[image],
        CoverAudience::Viewer(viewer),
    )
    .await?;
    Ok(matches!(result.decisions.as_slice(), [Delivery::Generated]))
}

fn advertised_tag(item: &Value) -> Option<(i64, &str)> {
    let id = item.get("Id")?.as_str()?.parse().ok()?;
    let tag = item
        .get("PrimaryImageTag")
        .and_then(Value::as_str)
        .or_else(|| {
            let tags = item.get("ImageTags")?.as_object()?;
            tags.get("Primary").and_then(Value::as_str).or_else(|| {
                tags.iter().find_map(|(key, value)| {
                    if key.eq_ignore_ascii_case("Primary") {
                        value.as_str()
                    } else {
                        None
                    }
                })
            })
        })?;
    Some((id, tag))
}

fn strip_primary(item: &mut Value) {
    if let Some(obj) = item.as_object_mut() {
        obj.remove("PrimaryImageTag");
        obj.remove("PrimaryImageItemId");
        obj.remove("PrimaryImageAspectRatio");
        if let Some(tags) = obj.get_mut("ImageTags").and_then(Value::as_object_mut) {
            tags.retain(|key, _| !key.eq_ignore_ascii_case("Primary"));
        }
    }
}

async fn filter_cover_tags(
    pool: &PgPool,
    kind: CoverTargetKind,
    viewer: Uuid,
    items: &mut [Value],
) -> AppResult<()> {
    let tags = items.iter().filter_map(advertised_tag).collect();
    let denied = denied_tags(pool, kind, viewer, tags).await?;
    for item in items {
        if advertised_tag(item).is_some_and(|(id, _)| denied.contains(&id)) {
            strip_primary(item);
        }
    }
    Ok(())
}

pub(crate) async fn filter_admin_tags(
    pool: &PgPool,
    kind: CoverTargetKind,
    tags: &mut HashMap<i64, String>,
) -> AppResult<()> {
    let refs = tags.iter().map(|(&id, tag)| (id, tag.as_str())).collect();
    let denied = denied_tags(pool, kind, Uuid::nil(), refs).await?;
    tags.retain(|id, _| !denied.contains(id));
    Ok(())
}

/// Projected pages can predate this snapshot. Compare explicit tags for
/// previously generated targets against live Primary/0 as well, so a pruned
/// old tag cannot become manual between projection and this check.
async fn denied_tags(
    pool: &PgPool,
    kind: CoverTargetKind,
    viewer: Uuid,
    mut tags: HashMap<i64, &str>,
) -> AppResult<HashSet<i64>> {
    if kind == CoverTargetKind::Library {
        tags.retain(|id, tag| {
            *tag != emby_catalog::libraries::library_fallback_primary_image_tag(*id)
        });
    }
    if tags.is_empty() {
        return Ok(HashSet::new());
    }
    let tx = DbTransaction::begin_repeatable_read_read_only(pool).await?;
    let cfg = load_config_tx(&tx).await?;
    let ids: Vec<_> = tags
        .keys()
        .copied()
        .filter(|id| {
            cfg.targets
                .get(&format_cover_target_key(kind, *id))
                .is_some_and(|target| {
                    target.last_generated_tag.is_some() || !target.generated_covers.is_empty()
                })
        })
        .collect();
    if ids.is_empty() {
        tx.commit().await?;
        return Ok(HashSet::new());
    }
    let live: HashMap<_, _> = emby_db::repo::images::list_owner_primary_tags_tx(
        &tx,
        kind.owner_type(),
        &ids,
        kind == CoverTargetKind::Collection,
    )
    .await?
    .into_iter()
    .collect();
    let mut denied = HashSet::new();
    let mut requested = HashMap::new();
    for id in ids {
        let tag = tags[&id];
        if live.get(&id).map(String::as_str) != Some(tag) {
            denied.insert(id);
            continue;
        }
        match cfg.generated_evidence(&format_cover_target_key(kind, id), tag) {
            Some(GeneratedEvidence::Unknown) => {
                denied.insert(id);
            }
            Some(GeneratedEvidence::Known(ids)) if !ids.is_empty() => {
                requested.insert(id, ids);
            }
            _ => {}
        }
    }
    let audience = if viewer.is_nil() {
        CoverAudience::Administrator
    } else {
        CoverAudience::Viewer(viewer)
    };
    let allowed = allowed_contributors_tx(&tx, kind.targets(), audience, &requested).await?;
    tx.commit().await?;
    for (id, ids) in requested {
        if !allowed
            .get(&id)
            .is_some_and(|set| ids.iter().all(|entity| set.contains(entity)))
        {
            denied.insert(id);
        }
    }
    Ok(denied)
}

pub(crate) async fn browse_collections(
    service: emby_catalog::access::AccessService<'_>,
    server_id: &str,
    flags: emby_catalog::SearchSortFlags,
    query: emby_catalog::collections::CollectionQuery<'_>,
) -> AppResult<(Vec<Value>, i32)> {
    let viewer = query.viewer_user_id;
    let (mut items, total) =
        emby_catalog::collections::browse(service, server_id, flags, query).await?;
    filter_cover_tags(service.db, CoverTargetKind::Collection, viewer, &mut items).await?;
    Ok((items, total))
}

pub(crate) async fn filter_library_tags(
    pool: &PgPool,
    viewer: Uuid,
    items: &mut [Value],
) -> AppResult<()> {
    filter_cover_tags(pool, CoverTargetKind::Library, viewer, items).await
}

#[cfg(test)]
mod tests {
    use super::{advertised_tag, strip_primary};
    use serde_json::json;

    #[test]
    fn advertised_tag_and_strip_primary_match_primary_keys_case_insensitively() {
        for key in ["Primary", "primary", "PRIMARY", "PrImArY"] {
            let mut item = json!({
                "Id": "42",
                "Name": "Library",
                "PrimaryImageAspectRatio": 1.77,
                "ImageTags": {
                    key: "gen-tag-1",
                    "Logo": "logo-tag",
                },
            });
            assert_eq!(advertised_tag(&item), Some((42, "gen-tag-1")));

            strip_primary(&mut item);
            assert_eq!(advertised_tag(&item), None);
            assert!(item.get("PrimaryImageAspectRatio").is_none());
            assert_eq!(item["ImageTags"], json!({ "Logo": "logo-tag" }));
            assert_eq!(item["Name"], "Library");
        }

        // Duplicate mixed-case Primary keys and top-level PrimaryImage* fields are all stripped.
        let mut mixed = json!({
            "Id": "7",
            "PrimaryImageTag": "top-tag",
            "PrimaryImageItemId": "7",
            "PrimaryImageAspectRatio": 0.66,
            "ImageTags": {
                "Primary": "canonical-tag",
                "primary": "legacy-lower-tag",
                "Thumb": "thumb-tag",
            },
        });
        assert_eq!(advertised_tag(&mixed), Some((7, "top-tag")));
        strip_primary(&mut mixed);
        assert_eq!(advertised_tag(&mixed), None);
        assert!(mixed.get("PrimaryImageTag").is_none());
        assert!(mixed.get("PrimaryImageItemId").is_none());
        assert!(mixed.get("PrimaryImageAspectRatio").is_none());
        assert_eq!(mixed["ImageTags"], json!({ "Thumb": "thumb-tag" }));

        let mut canonical_preferred = json!({
            "Id": "9",
            "ImageTags": {
                "primary": "legacy-lower",
                "Primary": "canonical",
            },
        });
        assert_eq!(advertised_tag(&canonical_preferred), Some((9, "canonical")));
        strip_primary(&mut canonical_preferred);
        assert_eq!(canonical_preferred["ImageTags"], json!({}));

        let non_primary = json!({
            "Id": "11",
            "ImageTags": { "Backdrop": "bg-tag", "Thumb": "thumb-tag" },
        });
        assert_eq!(advertised_tag(&non_primary), None);
    }
}
