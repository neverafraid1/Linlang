//! Authorization uses only the supplied snapshot, including chart matches,
//! taste seeds, viewer policies and all independent virtual-rule predicates.
use super::*;
use uuid::Uuid;

#[derive(Clone, Copy)]
pub enum CoverTargets {
    Libraries,
    Collections,
}

pub async fn permits_contributors_tx(
    tx: &DbTransaction,
    targets: CoverTargets,
    id: i64,
    audience: CoverAudience,
    contributors: &[i64],
) -> DbResult<bool> {
    if contributors.is_empty() {
        return Ok(true);
    }
    let requested = HashMap::from([(id, contributors.to_vec())]);
    let permitted = allowed_contributors_tx(tx, targets, audience, &requested).await?;
    Ok(permitted
        .get(&id)
        .is_some_and(|allowed| contributors.iter().all(|entity| allowed.contains(entity))))
}

struct Chart {
    target: i64,
    list: ExternalListRow,
    audience: Recipients,
}

#[derive(Default)]
struct Batch {
    plans: HashMap<i64, CoverPlan>,
    charts: Vec<Chart>,
    configs: HashMap<i64, VirtualLibraryConfig>,
}

pub async fn allowed_contributors_tx(
    tx: &DbTransaction,
    targets: CoverTargets,
    audience: CoverAudience,
    requested: &HashMap<i64, Vec<i64>>,
) -> DbResult<HashMap<i64, HashSet<i64>>> {
    if requested.is_empty() {
        return Ok(HashMap::new());
    }
    let ids: Vec<_> = requested.keys().copied().collect();
    let (library_ids, collection_ids): (&[i64], &[i64]) = match targets {
        CoverTargets::Libraries => (&ids, &[]),
        CoverTargets::Collections => (&[], &ids),
    };
    let libraries = libraries::get_by_ids_tx(tx, library_ids).await?;
    let collections = collections::get_by_ids_tx(tx, collection_ids).await?;
    let owners = collections.iter().filter_map(|row| row.user_id).collect();
    let policies = Policies::load(tx, audience, owners).await?;
    let external: Vec<_> = libraries
        .iter()
        .filter(|lib| lib.kind == "external")
        .map(|lib| lib.id)
        .collect();
    let mut bindings = HashMap::new();
    for list in collections::cover_lists_tx(tx, &external, collection_ids).await? {
        if let Some(target) = list.target_library_id.or(list.target_collection_id) {
            bindings.insert(target, list);
        }
    }
    let physical = if collections.is_empty()
        && libraries
            .iter()
            .all(|lib| !lib.is_virtual() && !libraries::is_boxsets_library(lib))
    {
        Vec::new()
    } else {
        libraries::physical_sources_tx(tx, None, None).await?
    };
    let mut batch = Batch::default();
    for lib in &libraries {
        let config = lib.virtual_library_config()?;
        let source = match &config {
            Some(config) => CoverSource::Virtual(lib, config),
            None => CoverSource::Physical(lib),
        };
        batch
            .add(tx, source, bindings.remove(&lib.id), &physical, &policies)
            .await?;
        if let Some(config) = config {
            batch.configs.insert(lib.id, config);
        }
    }
    for row in &collections {
        batch
            .add(
                tx,
                CoverSource::Collection(row),
                bindings.remove(&row.id),
                &physical,
                &policies,
            )
            .await?;
    }
    batch.verify(tx, requested).await
}

impl Batch {
    async fn add(
        &mut self,
        tx: &DbTransaction,
        source: CoverSource<'_>,
        list: Option<ExternalListRow>,
        physical: &[(i64, String)],
        policies: &Policies,
    ) -> DbResult<()> {
        let target = match source {
            CoverSource::Physical(lib) | CoverSource::Virtual(lib, _) => lib.id,
            CoverSource::Collection(row) => row.id,
        };
        let sources = source.sources(physical, list.as_ref());
        let audience = recipients(tx, source, sources, policies).await?;
        if audience.common.sources.is_empty() {
            return Ok(());
        }
        if let Some(list) = list
            && match source {
                CoverSource::Virtual(_, config) => {
                    list.output_mode == "virtual_library"
                        && config.external_list_id.is_none_or(|id| id == list.id)
                }
                CoverSource::Collection(_) => list.uses_dynamic_projection(),
                CoverSource::Physical(_) => false,
            }
        {
            self.charts.push(Chart {
                target,
                list,
                audience,
            });
        } else {
            self.plans.insert(
                target,
                CoverPlan {
                    members: source.members(&audience),
                    scope: audience.common,
                },
            );
        }
        Ok(())
    }

    async fn verify(
        mut self,
        tx: &DbTransaction,
        requested: &HashMap<i64, Vec<i64>>,
    ) -> DbResult<HashMap<i64, HashSet<i64>>> {
        load_tastes(
            tx,
            self.plans
                .iter_mut()
                .filter_map(|(id, plan)| Some((&mut plan.members, self.configs.get(id)?)))
                .collect::<Vec<_>>(),
        )
        .await?;
        let mut ranks = chart_intersection(tx, &self.charts).await?;
        for chart in self.charts {
            self.plans.insert(
                chart.target,
                CoverPlan {
                    scope: chart.audience.common,
                    members: Members::Ranked(ranks.remove(&chart.list.id).unwrap_or_default()),
                },
            );
        }
        let checks: Vec<_> = self
            .plans
            .iter()
            .map(|(&id, plan)| plan.check(id, &requested[&id]))
            .collect();
        collections::eligible_cover_entities_tx(tx, &checks).await
    }
}

pub(super) async fn load_tastes<'a>(
    tx: &DbTransaction,
    plans: impl IntoIterator<Item = (&'a mut Members, &'a VirtualLibraryConfig)>,
) -> DbResult<()> {
    let mut scopes = Vec::new();
    let mut rules = Vec::new();
    for (members, config) in plans {
        let Members::Rules(queries) = members else {
            continue;
        };
        if config.mode != VirtualLibraryMode::TasteRecommend || config.max_items.is_none() {
            continue;
        }
        for query in queries {
            if let (Some(uid), Some(rule), Some(ids)) =
                (query.user_id, &mut query.virtual_rule, &query.library_ids)
            {
                scopes.push((uid, config.taste_seed_days, ids.clone()));
                rules.push(rule);
            }
        }
    }
    let profiles = items::UserTasteProfile::cover_batch_tx(tx, &scopes).await?;
    for (rule, profile) in rules.into_iter().zip(profiles) {
        rule.taste_profile = Some(profile);
    }
    Ok(())
}

type Slots = Vec<Option<(i64, i64)>>;
type Pins = HashMap<i64, emby_db::repo::external_lists::PinnedMatchTarget>;

async fn chart_intersection(tx: &DbTransaction, charts: &[Chart]) -> DbResult<HashMap<i64, Slots>> {
    // Each viewer has one folder grant. Combine their sources for the read,
    // then apply the list's own source scope inside the lateral match.
    let mut groups = HashMap::<Option<Uuid>, Vec<(&ExternalListRow, &CoverScope)>>::new();
    for chart in charts {
        if chart.audience.viewers.is_empty() {
            groups
                .entry(None)
                .or_default()
                .push((&chart.list, &chart.audience.common));
        }
        for (uid, scope) in &chart.audience.viewers {
            groups
                .entry(Some(*uid))
                .or_default()
                .push((&chart.list, scope));
        }
    }
    let mut allowed = HashMap::new();
    for group in groups.into_values() {
        intersect_chart_group(tx, &group, &mut allowed).await?;
    }
    Ok(allowed)
}

async fn intersect_chart_group(
    tx: &DbTransaction,
    group: &[(&ExternalListRow, &CoverScope)],
    allowed: &mut HashMap<i64, Slots>,
) -> DbResult<()> {
    let mut sources: Vec<_> = group
        .iter()
        .flat_map(|(_, s)| s.sources.iter().copied())
        .collect();
    sources.sort_unstable();
    sources.dedup();
    let policy = group[0].1.as_single_policy();
    let lists: Vec<_> = group.iter().map(|(list, _)| list.id).collect();
    let versions: Vec<_> = group
        .iter()
        .flat_map(|(list, _)| list.pinned_item_ids.iter().copied())
        .collect();
    let pins: Pins = collections::visible_chart_pins_tx(tx, &versions, &sources, policy)
        .await?
        .into_iter()
        .map(|pin| (pin.version_id, pin))
        .collect();
    let mut rows = HashMap::<i64, Vec<_>>::new();
    for row in collections::cover_chart_rows_tx(tx, &lists, &sources, policy).await? {
        rows.entry(row.list_id).or_default().push(row);
    }
    for &(list, scope) in group {
        let entries = rows.remove(&list.id).unwrap_or_default();
        let slots = chart_slots(list, scope, &pins, entries);
        if let Some(current) = allowed.get_mut(&list.id) {
            let ids: HashSet<_> = slots.into_iter().flatten().map(|(id, _)| id).collect();
            current.retain(|slot| slot.is_some_and(|(id, _)| ids.contains(&id)));
        } else {
            allowed.insert(list.id, slots);
        }
    }
    Ok(())
}

fn chart_slots(
    list: &ExternalListRow,
    scope: &CoverScope,
    pins: &Pins,
    entries: Vec<collections::CoverChartRow>,
) -> Slots {
    let types = virtual_library_allowed_types(&list.collection_type);
    let mut contents = HashSet::new();
    let mut slots = Vec::new();
    for version in &list.pinned_item_ids {
        if let Some(pin) = pins.get(version)
            && scope.sources.contains(&pin.library_id)
            && types.contains(&pin.media_type)
            && contents.insert(pin.content_id)
        {
            slots.push(Some((pin.entity_id, pin.version_id)));
        }
    }
    for entry in crate::charts::select_chart_window(list, entries) {
        match (entry.visible, entry.entity, entry.version, entry.content) {
            (Some(true), Some(entity), Some(version), Some(content))
                if contents.insert(content) =>
            {
                slots.push(Some((entity, version)));
            }
            (None, _, _, _)
                if list.show_missing_items
                    && crate::charts::virtual_entry_allowed_by_policy(
                        &entry.media_type,
                        scope.as_single_policy(),
                    ) =>
            {
                slots.push(None);
            }
            _ => {}
        }
    }
    if let Some(cap) = list.max_items.filter(|cap| *cap > 0) {
        slots.truncate(cap as usize);
    }
    slots
}
