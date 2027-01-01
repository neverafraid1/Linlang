//! Catalog transaction boundary and post-commit effects.
use super::{
    AppResult, ArchiveJobRow, ArchiveService, conflict,
    executor::Placement,
    internal, invalid, json,
    recovery::Plan,
    storage::{parent, text},
};
use emby_core::{
    library_options::{effective_library_options, physical_library_roots},
    webhook::WebhookEvent,
};
use emby_db::{
    models::MediaItemRow,
    repo::{
        items::{
            self, MediaItemInsert,
            archive::{self as catalog, IncumbentLookupQuery},
        },
        libraries,
    },
};
use emby_library::{
    hierarchy::{season_display_name, tv_display_names},
    mount::MountProtectionState,
    reconcile::ScanChanges,
};
use emby_scraping::queue::{MetadataWork, ProbePlan, QueuedMetadataItem};
use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use tracing::warn;

fn arrival(
    place: Placement,
    path: &Path,
    expected_entity: Option<i64>,
) -> AppResult<catalog::Arrival> {
    let work = place.work;
    let library_id = place.library.id;
    let date_created = chrono::Utc::now();
    let mut row = MediaItemInsert {
        item_type: "Movie".into(),
        name: work.title.clone(),
        original_title: work.original_title,
        production_year: work.year,
        overview: work.overview,
        community_rating: work.vote_average,
        path: Some(text(path)?.into()),
        library_id,
        date_created,
        ..Default::default()
    };
    let hierarchy = match &place.identity {
        IncumbentLookupQuery::Movie { provider_ids } => {
            row.provider_ids = provider_ids.clone();
            None
        }
        IncumbentLookupQuery::Episode {
            series_provider_ids,
            season_number,
            episode_start,
            episode_end,
        } => {
            let season_name = season_display_name(Some(*season_number));
            let extra = tv_display_names(&work.title, &season_name);
            let season_dir = parent(path)?;
            let series_dir = parent(season_dir)?;
            let roots = physical_library_roots(&place.library.paths).map_err(invalid)?;
            let folder = |dir: &Path| -> AppResult<Option<String>> {
                if roots.iter().any(|r| dir.starts_with(r) && dir != r) {
                    Ok(Some(text(dir)?.into()))
                } else {
                    Ok(None)
                }
            };
            let show = MediaItemInsert {
                item_type: "Series".into(),
                is_synthetic: true,
                is_folder: true,
                path: folder(series_dir)?,
                provider_ids: series_provider_ids.clone(),
                ..row
            };
            let season = MediaItemInsert {
                name: season_name,
                item_type: "Season".into(),
                library_id,
                index_number: Some(*season_number),
                path: folder(season_dir)?,
                is_folder: true,
                is_synthetic: true,
                extra_data: extra.clone(),
                date_created,
                ..Default::default()
            };
            row = MediaItemInsert {
                name: format!("{} S{season_number:02}E{episode_start:02}", work.title),
                item_type: "Episode".into(),
                library_id,
                index_number: Some(*episode_start),
                index_number_end: (episode_end != episode_start).then_some(*episode_end),
                parent_index_number: Some(*season_number),
                path: Some(text(path)?.into()),
                extra_data: extra,
                date_created,
                ..Default::default()
            };
            Some((show, season))
        }
    };
    Ok(catalog::Arrival {
        identity: place.identity,
        expected_entity,
        row,
        hierarchy,
        media: place.media,
        archive_spec: place.spec,
    })
}

impl ArchiveService {
    pub(super) async fn commit(
        &self,
        job: &ArchiveJobRow,
        mut place: Placement,
        plan: &Plan,
    ) -> AppResult<(i64, i64)> {
        let execution_id = job
            .execution_id
            .ok_or_else(|| conflict("Missing execution identity"))?;
        let path = job
            .target_path
            .as_deref()
            .ok_or_else(|| invalid("Missing placement target"))?;
        let library_id = place.library.id;
        let stem = Path::new(path)
            .file_stem()
            .and_then(|s| s.to_str())
            .ok_or_else(|| invalid("Missing target stem"))?;
        let subtitles = emby_library::ingestion::build_external_subtitle_streams(
            &plan.subtitles(),
            stem,
            stem,
            &[],
        );
        let tracks = place
            .media
            .media_streams
            .as_array_mut()
            .ok_or_else(|| invalid("Missing stream list"))?;
        let mut index = tracks
            .iter()
            .filter_map(|s| s["Index"].as_i64())
            .max()
            .unwrap_or(-1);
        for mut subtitle in subtitles {
            index = index
                .checked_add(1)
                .ok_or_else(|| invalid("Invalid media stream index"))?;
            subtitle["Index"] = index.into();
            tracks.push(subtitle)
        }
        if let Some(old) = place.old {
            let input = catalog::ArchiveWashCommitInput {
                job_id: job.id,
                execution_id,
                library_id,
                target_entity_id: old.entity_id,
                target_version_id: old.id,
                expected_content_revision: old.content_revision,
                expected_path: old.path.ok_or_else(|| invalid("Missing incumbent path"))?,
                new_path: path.into(),
                identity: place.identity,
                media: place.media,
                archive_spec: place.spec,
                operation_plan: json(plan)?,
                recycle_paths: plan.recycle_paths()?,
            };
            let committed = catalog::commit_archive_wash_tx(&self.db, input).await?;
            return Ok((
                committed.target_version_id,
                committed.committed_content_revision,
            ));
        }
        let input = arrival(place, Path::new(path), job.target_entity_id)?;
        let tx = emby_db::begin_tx(&self.db).await?;
        let inserted = async {
            let (id, entity, revision) = catalog::insert_arrival_in_tx(&tx, input).await?;
            if !catalog::complete_arrival_job_in_tx(
                &tx,
                job.id,
                execution_id,
                library_id,
                entity,
                id,
                path,
                revision,
            )
            .await?
            {
                return Err(conflict("Lost archive arrival ownership"));
            }
            Ok((id, revision))
        }
        .await;
        match inserted {
            Ok(outcome) => {
                tx.commit().await?;
                Ok(outcome)
            }
            Err(e) => {
                tx.rollback().await?;
                Err(e)
            }
        }
    }

    pub(super) async fn publish(&self, job: &ArchiveJobRow, plan: &Plan) {
        self.index.media_cache.invalidate_media_read_cache().await;
        if let Err(error) = self.after_commit(job, plan).await {
            warn!(%error,id=%job.id,"Archive post-commit enrichment failed")
        }
    }
    async fn after_commit(&self, job: &ArchiveJobRow, plan: &Plan) -> AppResult<()> {
        let id = job
            .target_version_id
            .ok_or_else(|| conflict("Missing committed version"))?;
        let row = items::get_by_id(&self.db, id)
            .await?
            .ok_or_else(|| conflict("Missing committed version"))?;
        if Some(row.content_revision) != job.committed_content_revision
            || row.path != job.target_path
        {
            return Err(conflict("Archive version already changed"));
        }
        let library_id = row.library_id;
        let changed = [id.to_string()];
        let (added, updated) = if plan.summary.is_some() {
            (&[][..], &changed[..])
        } else {
            (&changed[..], &[][..])
        };
        crate::runtime::broadcast_library_changed(
            &self.index.ws_broadcast_tx,
            added,
            &[],
            updated,
            &[],
        );
        if let Err(error) = self.enrich(&row).await {
            warn!(%error,id,"Archive post-scan work failed")
        }
        let event = if let Some(mut summary) = plan.summary.clone() {
            summary.committed_content_revision = row.content_revision;
            summary.runtime_minutes = row.run_time_ticks.map(|v| v / 600_000_000);
            summary.genres = serde_json::from_value(row.genres).map_err(invalid)?;
            WebhookEvent::ArchiveWashed {
                library_id,
                item_id: id,
                series_id: row.series_id,
                summary,
            }
        } else {
            WebhookEvent::LibraryNew {
                library_id,
                item_ids: vec![id],
            }
        };
        self.events.emit_webhook(event);
        self.events
            .emit_scrobble_library_items(library_id, vec![id]);
        Ok(())
    }
    async fn enrich(&self, row: &MediaItemRow) -> AppResult<()> {
        let library = libraries::get_by_id(&self.db, row.library_id)
            .await?
            .ok_or_else(|| conflict("Library removed"))?;
        let paths = physical_library_roots(&library.paths).map_err(invalid)?;
        let opts = effective_library_options(&library.options, &library.r#type);
        let rt = self.settings.read().await.clone();
        let mount = Arc::new(Mutex::new(MountProtectionState::new()));
        let scan = crate::indexing::LibraryScan::new(
            &self.index,
            library,
            paths,
            opts,
            &rt,
            false,
            None,
            true,
            Default::default(),
            &mount,
        )
        .await
        .map_err(internal)?;
        // ProbePlan::Skip is the existing probe-satisfied contract. Keep both
        // notification flags clear so only the archive publisher emits a card.
        let queued = |r: &MediaItemRow| QueuedMetadataItem {
            id: r.id,
            name: r.name.clone(),
            year: r.production_year,
            item_type: r.r#type.clone(),
            media_path: r.path.as_ref().map(PathBuf::from),
            observed_version_path: r.path.clone(),
            probe: ProbePlan::Skip,
            is_new: false,
            ..Default::default()
        };
        let mut hierarchy_items = vec![];
        for id in [row.series_id, row.season_id].into_iter().flatten() {
            if let Some(parent) = items::get_by_id(&self.db, id).await? {
                hierarchy_items.push(queued(&parent))
            }
        }
        let changes = ScanChanges {
            updated_count: 1,
            updated_ids: vec![row.id],
            touched_series_ids: row.series_id.into_iter().collect(),
            ..Default::default()
        };
        let work = MetadataWork {
            hierarchy_items,
            media_items: vec![queued(row)],
            spool: None,
            captured_ids: None,
        };
        scan.enrich(changes, Some(work)).await.map_err(internal)?;
        Ok(())
    }
}
