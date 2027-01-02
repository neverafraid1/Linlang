//! Catalog transaction boundary and post-commit effects.
use super::{
    AppResult, ArchiveJobRow, ArchiveService, conflict, executor::Placement, internal, invalid,
    json, recovery::Plan, storage::text,
};
use catalog::ArchiveWashCommitOutcome;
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

fn hierarchy_paths(
    path: &Path,
    roots: &[PathBuf],
    season: i32,
) -> AppResult<(Option<String>, Option<String>)> {
    let stem = path
        .file_stem()
        .and_then(|s| s.to_str())
        .ok_or_else(|| invalid("Missing episode stem"))?;
    let parsed = emby_scanner::naming::parse_episode_name_for_path(stem, path, roots);
    // A flat template may put many unrelated shows directly in one category.
    // Never claim that directory as a synthetic series or season.
    if parsed.season_number != Some(season) || parsed.season_dir.is_none() {
        return Ok((None, None));
    }
    let path_text = |p: Option<PathBuf>| {
        p.as_deref()
            .map(text)
            .transpose()
            .map(|v| v.map(str::to_owned))
    };
    Ok((path_text(parsed.series_dir)?, path_text(parsed.season_dir)?))
}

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
            let roots = physical_library_roots(&place.library.paths).map_err(invalid)?;
            let (series_path, season_path) = hierarchy_paths(path, &roots, *season_number)?;
            let show = MediaItemInsert {
                item_type: "Series".into(),
                is_synthetic: true,
                is_folder: true,
                path: series_path,
                provider_ids: series_provider_ids.clone(),
                ..row
            };
            let season = MediaItemInsert {
                name: season_name,
                item_type: "Season".into(),
                library_id,
                index_number: Some(*season_number),
                path: season_path,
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
    ) -> AppResult<ArchiveWashCommitOutcome> {
        let execution_id = job
            .execution_id
            .ok_or_else(|| conflict("Missing execution identity"))?;
        let path = job
            .target_path
            .as_deref()
            .ok_or_else(|| invalid("Missing placement target"))?;
        let library_id = place.library.id;
        let subtitles = super::probe::subtitle_streams(Path::new(path), &plan.subtitles())?;
        if !place.media.media_streams.is_array() {
            return Err(invalid("Missing stream list"));
        }
        place.media.media_streams =
            items::merge_external_subtitles(&place.media.media_streams, subtitles);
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
            let _admission = self.playback.admit_version(old.id).await;
            if self.is_version_in_use_in_memory(old.id) {
                return Ok(ArchiveWashCommitOutcome::ActivePlayback);
            }
            let outcome = catalog::commit_archive_wash_tx(&self.db, input).await?;
            if matches!(outcome, ArchiveWashCommitOutcome::Committed { .. }) {
                self.runtime.bump_progress();
            }
            return Ok(outcome);
        }
        let input = arrival(place, Path::new(path), job.target_entity_id)?;
        let tx = emby_db::begin_tx(&self.db).await?;
        let inserted = async {
            let (id, entity, revision) = catalog::insert_arrival_in_tx(&tx, input).await?;
            if !catalog::stage_arrival_job_in_tx(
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
            Ok(ArchiveWashCommitOutcome::Committed {
                target_entity_id: entity,
                target_version_id: id,
                committed_content_revision: revision,
            })
        }
        .await;
        match inserted {
            Ok(outcome) => {
                tx.commit().await?;
                self.runtime.bump_progress();
                Ok(outcome)
            }
            Err(e) => {
                tx.rollback().await?;
                Err(e)
            }
        }
    }

    pub(super) async fn verified_committed_item(
        &self,
        job: &ArchiveJobRow,
    ) -> AppResult<MediaItemRow> {
        let id = job
            .target_version_id
            .ok_or_else(|| conflict("Missing committed version"))?;
        let row = items::get_by_id(&self.db, id)
            .await?
            .ok_or_else(|| conflict("Missing committed version"))?;
        if Some(row.content_revision) != job.committed_content_revision
            || row.path != job.target_path
            || Some(row.entity_id) != job.target_entity_id
            || Some(row.library_id) != job.target_library_id
        {
            return Err(conflict("Archive version already changed"));
        }
        Ok(row)
    }

    pub(super) async fn publish_committed(
        &self,
        job: &ArchiveJobRow,
        plan: &mut Plan,
        complete_job: bool,
    ) -> AppResult<()> {
        let revision = job
            .committed_content_revision
            .ok_or_else(|| conflict("No committed revision"))?;
        if job.status != "disposing_old" {
            return Err(conflict("Invalid publication state"));
        }
        if let Some(version_id) = plan.version_id {
            if plan.summary.is_none()
                || Some(version_id) != job.target_version_id
                || plan
                    .expected_content_revision
                    .and_then(|v| v.checked_add(1))
                    != Some(revision)
            {
                return Err(conflict("Invalid wash publication checkpoint"));
            }
        } else if plan.summary.is_some() || plan.expected_content_revision.is_some() {
            return Err(conflict("Invalid arrival publication checkpoint"));
        }
        match plan.published_revision {
            Some(previous) if previous == revision => {
                if complete_job {
                    self.transition(
                        job,
                        "completed",
                        emby_db::repo::archive::JobPatch {
                            operation_plan: Some(json(&*plan)?),
                            ..Default::default()
                        },
                    )
                    .await?;
                }
                return Ok(());
            }
            Some(_) => return Err(conflict("Unexpected published revision")),
            None => {}
        }

        let initial_row = self.verified_committed_item(job).await?;
        if let Err(error) = self.enrich(&initial_row).await {
            warn!(%error, id = initial_row.id, "Archive post-scan work failed");
        }
        let row = self.verified_committed_item(job).await?;
        let id = row.id;
        let library_id = row.library_id;
        let changed = [id.to_string()];
        let (added, updated) = if plan.summary.is_some() {
            (&[][..], &changed[..])
        } else {
            (&changed[..], &[][..])
        };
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

        // Persist the published revision (and CAS `'disposing_old' -> 'completed'`
        // when physical disposal succeeded) before handing notifications to queues,
        // then notify progress watchers once cache invalidation and event emission finish.
        plan.published_revision = Some(revision);
        let next_status = if complete_job {
            "completed"
        } else {
            &job.status
        };
        self.transition_without_notify(
            job,
            next_status,
            emby_db::repo::archive::JobPatch {
                operation_plan: Some(json(&*plan)?),
                ..Default::default()
            },
        )
        .await?;

        self.index.media_cache.invalidate_media_read_cache().await;
        crate::runtime::broadcast_library_changed(
            &self.index.ws_broadcast_tx,
            added,
            &[],
            updated,
            &[],
        );
        self.events.emit_webhook(event);
        self.events
            .emit_scrobble_library_items(library_id, vec![id]);
        self.runtime.bump_progress();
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn archive_flat_tv_templates_leave_synthetic_paths_unclaimed() -> AppResult<()> {
        let roots = [PathBuf::from("/tv")];
        for file in [
            "/tv/Show.S01E01.mkv",
            "/tv/Drama/Show.S01E01.mkv",
            "/tv/Drama/Show/Show.S01E01.mkv",
        ] {
            assert_eq!(hierarchy_paths(Path::new(file), &roots, 1)?, (None, None));
        }
        assert_eq!(
            hierarchy_paths(
                Path::new("/tv/Drama/Show/Season 1/Show.S01E01.mkv"),
                &roots,
                1
            )?,
            (
                Some("/tv/Drama/Show".into()),
                Some("/tv/Drama/Show/Season 1".into())
            )
        );
        Ok(())
    }
}
