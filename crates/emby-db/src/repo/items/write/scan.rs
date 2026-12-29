//! Apply file observations only to the version that was scanned.
use super::super::ScannerMediaItemRow;
use super::*;
use emby_core::metadata_fields::field_locked;
use sea_orm::DatabaseTransaction;

#[derive(Default)]
pub struct ScanUpdate<'a> {
    pub display_name: Option<String>,
    pub new_target: Option<String>,
    pub replace_content: bool,
    /// Measured bytes for a local replacement. A changed STRM target has no known size.
    pub replacement_size: Option<i64>,
    pub subtitles: Option<(&'a [JsonValue], &'a Path)>,
    pub episode: Option<ScannedEpisode>,
}

pub struct ScanWrite {
    pub changed: bool,
    pub episode: EpisodeStructureUpdate,
}

impl ScannerMediaItemRow {
    /// Check the observation *after* locking its owner, before any detach or
    /// data change. A URL rotation need not increment the content revision.
    pub(super) async fn matches_source(
        &self,
        tx: &DatabaseTransaction,
        entity_id: i64,
    ) -> DbResult<bool> {
        if entity_id != self.entity_id {
            return Ok(false);
        }
        let target = match &self.strm_target {
            Some(target) => VerCol::StrmTarget.eq(target),
            None => VerCol::StrmTarget.is_null(),
        };
        Ok(MediaVersions::find_by_id(self.id)
            .select_only()
            .column(VerCol::Id)
            .filter(VerCol::EntityId.eq(entity_id))
            .filter(VerCol::Path.eq(&self.path))
            .filter(VerCol::ContentRevision.eq(self.content_revision))
            .filter(target)
            .lock(LockType::NoKeyUpdate)
            .into_tuple::<i64>()
            .one(tx)
            .await
            .map_err(orm_err)?
            .is_some())
    }

    /// Nothing changed on disk for most files. These checks use the existing
    /// batch projection and require no extra database round trips.
    pub async fn apply_scan(
        &mut self,
        pool: &PgPool,
        mut changes: ScanUpdate<'_>,
    ) -> DbResult<Option<ScanWrite>> {
        changes.episode = changes.episode.filter(|episode| episode.differs_from(self));
        changes.subtitles = changes.subtitles.filter(|(tracks, dir)| {
            streams::existing_external_subtitles_differ(
                self.media_streams
                    .as_array()
                    .map(Vec::as_slice)
                    .unwrap_or_default(),
                tracks,
                Some(dir),
            )
        });
        if changes.episode.is_none()
            && changes.display_name.is_none()
            && changes.new_target.is_none()
            && !changes.replace_content
            && changes.subtitles.is_none()
        {
            return Ok(Some(ScanWrite {
                changed: false,
                episode: EpisodeStructureUpdate::Unchanged,
            }));
        }

        let tx = orm_db(pool).begin().await.map_err(orm_err)?;
        let episode = if let Some(hierarchy) = changes.episode {
            let Some(outcome) =
                hierarchy::apply_episode(&tx, self.id, hierarchy.season_id, hierarchy, Some(self))
                    .await?
            else {
                tx.rollback().await.map_err(orm_err)?;
                return Ok(None);
            };
            outcome
        } else {
            let owner = match lock_item_for_edit(&tx, self.id).await {
                Ok(owner) => owner,
                Err(DbError::NotFound(_)) => {
                    tx.rollback().await.map_err(orm_err)?;
                    return Ok(None);
                }
                Err(error) => return Err(error),
            };
            if !self.matches_source(&tx, owner).await? {
                tx.rollback().await.map_err(orm_err)?;
                return Ok(None);
            }
            EpisodeStructureUpdate::Unchanged
        };
        if changes.replace_content {
            streams::replace_media_content_tx(
                &tx,
                self.id,
                changes.new_target.as_deref(),
                changes.replacement_size,
            )
            .await?;
        } else if let Some(target) = changes.new_target.as_deref() {
            streams::update_strm_target_on(&tx, self.id, target).await?;
        }
        let subtitles_changed = match changes.subtitles {
            Some((tracks, dir)) => {
                streams::sync_scanner_subtitles(&tx, self.id, tracks, Some(dir)).await?
            }
            None => false,
        };
        let renamed = match &changes.display_name {
            Some(name) => self.update_display_name(&tx, name).await?,
            None => false,
        };
        tx.commit().await.map_err(orm_err)?;
        let changed = episode != EpisodeStructureUpdate::Unchanged
            || subtitles_changed
            || renamed
            || changes.replace_content
            || changes.new_target.is_some();
        if let Some(name) = changes.display_name
            && renamed
        {
            self.name = name;
        }
        if changes.new_target.is_some() {
            self.strm_target = changes.new_target;
        }
        if changes.replace_content {
            self.size = changes.replacement_size;
        }
        Ok(Some(ScanWrite { changed, episode }))
    }

    // Never decode a concurrently edited or locked title. After a TV move
    // update only the new entity, leaving sibling versions untouched.
    async fn update_display_name(&self, tx: &DatabaseTransaction, name: &str) -> DbResult<bool> {
        let current = MediaEntities::find()
            .select_only()
            .columns([
                EntCol::Id,
                EntCol::OriginalTitle,
                EntCol::ExtraData,
                EntCol::LockedFields,
                EntCol::SortName,
            ])
            .filter(EntCol::Id.in_subquery(version_entity(self.id)))
            .filter(EntCol::Name.eq(&self.name))
            .filter(EntCol::IsLocked.eq(false))
            .into_tuple::<(i64, Option<String>, JsonValue, JsonValue, Option<String>)>()
            .one(tx)
            .await
            .map_err(orm_err)?;
        let Some((id, original, extra, fields, sort)) = current else {
            return Ok(false);
        };
        let fields: Vec<String> = serde_json::from_value(fields)
            .map_err(|error| DbError::ValidationError(format!("Invalid locked fields: {error}")))?;
        if field_locked(&fields, "Name") {
            return Ok(false);
        }
        let sort = if field_locked(&fields, "SortName")
            || sort
                .as_ref()
                .is_some_and(|s| !s.is_empty() && *s != self.name.to_lowercase())
        {
            sort
        } else {
            Some(name.to_lowercase())
        };
        let (text, pinyin) =
            entity_search_and_sort_keys(name, original.as_deref(), sort.as_deref(), &extra);
        let update = Query::update()
            .table(MediaEntities)
            .value(EntCol::Name, name)
            .value(EntCol::SortName, sort)
            .value(EntCol::SearchText, text)
            .value(EntCol::PinyinSortName, pinyin)
            .value(EntCol::DateModified, Expr::cust(NEXT_MODIFIED))
            .and_where(EntCol::Id.eq(id))
            .take();
        tx.execute(&update).await.map_err(orm_err)?;
        Ok(true)
    }
}
