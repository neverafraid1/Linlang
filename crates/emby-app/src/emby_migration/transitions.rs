//! Only changes confirmed by the checked migration writer can advance a
//! previously observed parent. Other fields stay pinned for the final checks.
use super::*;

pub(super) enum HierarchyTransition {
    Series {
        from: i64,
        to: i64,
        before: Vec<(String, String)>,
        after: Vec<(String, String)>,
    },
    Numbered(items::SeasonNumber),
}

impl HierarchyTransition {
    pub(super) fn series(
        old: &ObservedScrapeIdentity,
        new: &ObservedScrapeIdentity,
    ) -> Option<Self> {
        if old.entity_id == new.entity_id
            && old.normalized_provider_ids == new.normalized_provider_ids
        {
            return None;
        }
        Some(Self::Series {
            from: old.entity_id,
            to: new.entity_id,
            before: old.normalized_provider_ids.clone(),
            after: new.normalized_provider_ids.clone(),
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Dependent {
    Folder(i64),
    Lock(i64),
}

#[derive(Default)]
pub(super) struct HierarchyCoordinator {
    folders: HashMap<i64, ObservedScrapeIdentity>,
    by_series: HashMap<i64, HashSet<Dependent>>,
    // SeasonNumber identifies the checked synthetic season by version ID.
    locks_by_season: HashMap<i64, Vec<i64>>,
}

impl HierarchyCoordinator {
    pub(super) fn folder(&self, id: i64) -> Option<&ObservedScrapeIdentity> {
        self.folders.get(&id)
    }

    pub(super) fn track_folder(&mut self, observed: ObservedScrapeIdentity) {
        let key = Dependent::Folder(observed.version_id);
        if let Some(previous) = self.folders.get(&observed.version_id)
            && let Some(series) = previous.series_entity_id
            && let Some(children) = self.by_series.get_mut(&series)
        {
            children.remove(&key);
        }
        if let Some(series) = observed.series_entity_id {
            self.by_series.entry(series).or_default().insert(key);
        }
        self.folders.insert(observed.version_id, observed);
    }

    pub(super) fn track_lock(&mut self, observed: &ObservedScrapeIdentity, season: Option<i64>) {
        if let Some(series) = observed.series_entity_id {
            self.by_series
                .entry(series)
                .or_default()
                .insert(Dependent::Lock(observed.entity_id));
        }
        if let Some(id) = season {
            self.locks_by_season
                .entry(id)
                .or_default()
                .push(observed.entity_id);
        }
    }

    pub(super) fn apply(
        &mut self,
        transition: HierarchyTransition,
        locks: &mut LockPlans,
        page: &mut PageTargets,
    ) {
        match transition {
            HierarchyTransition::Series {
                from,
                to,
                before,
                after,
            } => {
                let Some(children) = self.by_series.remove(&from) else {
                    return;
                };
                for key in children {
                    let observed = match key {
                        Dependent::Folder(id) => self.folders.get_mut(&id),
                        Dependent::Lock(id) => locks.observation_mut(id),
                    };
                    let Some(child) = observed else { continue };
                    // A different earlier observation signals independent drift.
                    if child
                        .parent_provider_ids
                        .as_ref()
                        .is_some_and(|ids| ids != &before)
                    {
                        self.by_series.entry(from).or_default().insert(key);
                        continue;
                    }
                    child.series_entity_id = Some(to);
                    if let Some(ids) = &mut child.parent_provider_ids {
                        ids.clone_from(&after);
                    }
                    self.by_series.entry(to).or_default().insert(key);
                }
            }
            HierarchyTransition::Numbered(change) => {
                if let Some(folder) = self.folders.get_mut(&change.season_id)
                    && folder.index_number.is_none()
                    && !folder.is_locked
                    && !emby_core::metadata_fields::field_locked(
                        &folder.locked_fields,
                        "IndexNumber",
                    )
                {
                    folder.index_number = Some(change.number);
                }
                for id in self
                    .locks_by_season
                    .remove(&change.season_id)
                    .into_iter()
                    .flatten()
                {
                    if let Some(child) = locks.observation_mut(id) {
                        apply_number(child, change.number);
                    }
                }
                page.for_season_children(change, |observed| {
                    apply_number(observed, change.number);
                });
            }
        }
    }
}

fn apply_number(observed: &mut ObservedScrapeIdentity, number: i32) {
    if !observed.is_locked
        && observed.parent_index_number.is_none()
        && !emby_core::metadata_fields::field_locked(&observed.locked_fields, "ParentIndexNumber")
    {
        observed.parent_index_number = Some(number);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snapshot(id: i64, series: Option<i64>) -> ObservedScrapeIdentity {
        ObservedScrapeIdentity {
            version_id: id + 100,
            entity_id: id,
            normalized_provider_ids: vec![("tmdb".into(), id.to_string())],
            is_locked: false,
            locked_fields: vec!["Name".into()],
            scrape_state: None,
            entity_date_modified: None,
            series_entity_id: series,
            parent_provider_ids: series.map(|n| vec![("tmdb".into(), n.to_string())]),
            parent_index_number: None,
            index_number: None,
            index_number_end: None,
        }
    }

    fn track_episode(
        coordinator: &mut HierarchyCoordinator,
        locks: &mut LockPlans,
        observed: ObservedScrapeIdentity,
        season: i64,
    ) -> AppResult<()> {
        let mut write = items::MigrationWrite::preserved(observed.version_id, observed.entity_id);
        write.preserved_locked_target = false;
        write.artwork = items::MigrationArtwork::Import;
        let item = json!({"Type":"Episode","LockedFields":["Images"]});
        let outcome = items::MigrationOutcome {
            write,
            post_bind_snapshot: observed,
        };
        assert!(
            locks
                .prepare(&item, outcome, coordinator, 1, Some(season))?
                .is_none()
        );
        Ok(())
    }

    #[test]
    fn unchanged_series_skips_propagation_and_redirect_reindexes_only_its_descendants()
    -> AppResult<()> {
        let mut coordinator = HierarchyCoordinator::default();
        let mut locks = LockPlans::default();
        let mut page = PageTargets::default();
        for id in 10..1010 {
            coordinator.track_folder(snapshot(id, Some(id + 1000)));
        }
        let parent = snapshot(1, None);
        let mut other_version = parent.clone();
        other_version.version_id += 10;
        other_version.locked_fields.clear();
        assert!(HierarchyTransition::series(&parent, &other_version).is_none());
        let folder = snapshot(3, Some(1));
        coordinator.track_folder(folder.clone());
        track_episode(
            &mut coordinator,
            &mut locks,
            snapshot(4, Some(1)),
            folder.version_id,
        )?;
        let mut stale = snapshot(5, Some(1));
        stale.parent_provider_ids = Some(vec![("tmdb".into(), "manual".into())]);
        coordinator.track_folder(stale.clone());
        assert_eq!(coordinator.by_series[&1].len(), 3);
        let survivor = snapshot(2, None);
        let change =
            HierarchyTransition::series(&parent, &survivor).ok_or(AppError::MissingObject)?;
        coordinator.apply(change, &mut locks, &mut page);
        assert_eq!(coordinator.by_series[&2].len(), 2);
        assert_eq!(coordinator.by_series[&1].len(), 1);
        assert_eq!(coordinator.folder(stale.version_id), Some(&stale));
        assert_eq!(coordinator.folder(110), Some(&snapshot(10, Some(1010))));
        assert_eq!(
            coordinator.folder(folder.version_id),
            Some(&snapshot(3, Some(2)))
        );
        assert_eq!(
            *locks.observation_mut(4).ok_or(AppError::MissingObject)?,
            snapshot(4, Some(2))
        );
        Ok(())
    }

    #[test]
    fn numbering_only_updates_editable_unnumbered_children_of_that_season() -> AppResult<()> {
        let mut coordinator = HierarchyCoordinator::default();
        let mut locks = LockPlans::default();
        let mut page = PageTargets::default();
        coordinator.track_folder(snapshot(2, Some(1)));
        for id in 3..=6 {
            let mut child = snapshot(id, Some(1));
            if id == 4 {
                child.locked_fields.push("ParentIndexNumber".into());
            }
            if id == 5 {
                child.parent_index_number = Some(1);
            }
            let season = if id == 6 { 107 } else { 102 };
            let target = ExistingPhysicalTarget {
                id: child.version_id,
                entity_id: id,
                library_id: 1,
                path: format!("/show/{id}.mkv"),
                item_type: "Episode".into(),
                physical: true,
                parent_id: Some(season),
                series_id: Some(101),
                season_id: Some(season),
            };
            page.insert(target, child.clone())?;
            track_episode(&mut coordinator, &mut locks, child, season)?;
        }
        let change = items::SeasonNumber {
            series_id: 101,
            season_id: 102,
            number: 7,
        };
        coordinator.apply(HierarchyTransition::Numbered(change), &mut locks, &mut page);
        let mut visited = Vec::new();
        page.for_season_children(change, |child| {
            visited.push((child.entity_id, child.parent_index_number));
        });
        assert_eq!(visited, [(3, Some(7)), (4, None), (5, Some(1))]);
        assert_eq!(
            coordinator.folder(102).and_then(|o| o.index_number),
            Some(7)
        );
        for (id, expected) in [(3, Some(7)), (4, None), (5, Some(1)), (6, None)] {
            let child = locks.observation_mut(id).ok_or(AppError::MissingObject)?;
            assert_eq!(child.parent_index_number, expected);
            assert_eq!(
                child.normalized_provider_ids,
                snapshot(id, None).normalized_provider_ids
            );
        }
        Ok(())
    }
}
