use std::{
    collections::{HashMap, HashSet, VecDeque},
    path::Path,
    sync::{Arc, Weak},
    time::{Duration, Instant},
};

use crate::error::{AppError, AppResult};
use emby_core::posterizarr::PosterizarrDispatchEvent;
use emby_db::PgPool;
use emby_db::{
    models::MediaItemRow,
    repo::{items, libraries},
};
use emby_scraping::scraper::ScrapeOptions;
use serde_json::{Value, json};
use tokio::sync::{mpsc, watch};

use super::{PostArrError, PosterizarrConfig, PosterizarrService, post_arr};

const WINDOW: Duration = Duration::from_secs(120);
const MAX_EPISODE_BATCH: usize = 50;
const MAX_BATCH_SCAN: usize = 200;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum DispatchKey {
    Movie(i64),
    Season {
        series_entity_id: i64,
        season: i32,
    },
    Episode {
        series_entity_id: i64,
        season: i32,
        episode: i32,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct EpisodeBatchTarget {
    library_id: i64,
    series_entity_id: i64,
    season: i32,
}

struct DispatchPlan {
    body: Value,
    check_key: DispatchKey,
    record_keys: Vec<DispatchKey>,
    episode_batch: Option<(EpisodeBatchTarget, i32)>,
}

fn may_dispatch(
    seen: &HashMap<DispatchKey, Instant>,
    key: DispatchKey,
    force: bool,
    now: Instant,
) -> bool {
    force
        || seen
            .get(&key)
            .is_none_or(|last| now.duration_since(*last) >= WINDOW)
}

// One worker sends each batch. Record only definitive outcomes, so a
// transient error cannot erase a prior successful dispatch for the season.
fn remember_dispatch(
    seen: &mut HashMap<DispatchKey, Instant>,
    keys: &[DispatchKey],
    start: Instant,
    result: &Result<(), PostArrError>,
) {
    if !matches!(result, Err(error) if error.retryable) {
        seen.extend(keys.iter().map(|&key| (key, start)));
    }
}

fn tv_check_key(
    item_type: &str,
    dispatch_episodes: bool,
    season_key: DispatchKey,
    episode_key: DispatchKey,
) -> DispatchKey {
    if dispatch_episodes && item_type == "Episode" {
        episode_key
    } else {
        season_key
    }
}

fn pop_ready_event(
    pending: &mut VecDeque<PosterizarrDispatchEvent>,
    rx: &mut mpsc::Receiver<PosterizarrDispatchEvent>,
) -> Option<PosterizarrDispatchEvent> {
    pending.pop_front().or_else(|| rx.try_recv().ok())
}

fn append_episode_from_plan(target_body: &mut Value, extra_body: Value) {
    if let Some(target_episodes) = target_body
        .get_mut("episodes")
        .and_then(Value::as_array_mut)
        && let Some(extra_episode) = extra_body
            .get("episodes")
            .and_then(Value::as_array)
            .and_then(|arr| arr.first())
            .cloned()
    {
        target_episodes.push(extra_episode);
    }
}

/// Opportunistically drain already-queued episode events for the same
/// `(series_entity_id, season)` into one Sonarr-style `episodes` array without
/// blocking, preserving unrelated events in FIFO order.
async fn collect_episode_batch<F, Fut>(
    plan: &mut DispatchPlan,
    pending: &mut VecDeque<PosterizarrDispatchEvent>,
    rx: &mut mpsc::Receiver<PosterizarrDispatchEvent>,
    seen: &HashMap<DispatchKey, Instant>,
    start: Instant,
    mut resolve: F,
) -> Vec<i64>
where
    F: FnMut(PosterizarrDispatchEvent) -> Fut,
    Fut: std::future::Future<Output = AppResult<DispatchPlan>>,
{
    let Some((target, first_episode)) = plan.episode_batch else {
        return Vec::new();
    };
    let mut included = HashSet::from([first_episode]);
    let mut deferred = VecDeque::new();
    let mut unavailable_ids = Vec::new();
    let mut scanned = 0usize;

    while included.len() < MAX_EPISODE_BATCH && scanned < MAX_BATCH_SCAN {
        let Some(candidate) = pop_ready_event(pending, rx) else {
            break;
        };
        scanned += 1;
        if candidate.item_type != "Episode" || candidate.library_id != target.library_id {
            deferred.push_back(candidate);
            continue;
        }
        let candidate_plan = match resolve(candidate.clone()).await {
            Ok(plan) => plan,
            Err(_) => {
                unavailable_ids.push(candidate.item_id);
                continue;
            }
        };
        let Some((candidate_target, episode_number)) = candidate_plan.episode_batch else {
            deferred.push_back(candidate);
            continue;
        };
        if candidate_target != target {
            deferred.push_back(candidate);
            continue;
        }
        if included.contains(&episode_number) {
            continue;
        }
        if !may_dispatch(seen, candidate_plan.check_key, candidate.force, start) {
            continue;
        }
        for key in candidate_plan.record_keys {
            if !plan.record_keys.contains(&key) {
                plan.record_keys.push(key);
            }
        }
        included.insert(episode_number);
        append_episode_from_plan(&mut plan.body, candidate_plan.body);
    }

    deferred.append(pending);
    *pending = deferred;
    unavailable_ids
}

struct DispatchLoop {
    seen: HashMap<DispatchKey, Instant>,
    config: Weak<PosterizarrConfig>,
    pending: VecDeque<PosterizarrDispatchEvent>,
    rx: mpsc::Receiver<PosterizarrDispatchEvent>,
    prune: tokio::time::Interval,
}

impl DispatchLoop {
    fn new(rx: mpsc::Receiver<PosterizarrDispatchEvent>) -> Self {
        Self {
            seen: HashMap::new(),
            config: Weak::new(),
            pending: VecDeque::new(),
            rx,
            prune: tokio::time::interval(WINDOW),
        }
    }

    fn use_config(&mut self, config: &Arc<PosterizarrConfig>) {
        let current = Arc::downgrade(config);
        if !self.config.ptr_eq(&current) {
            self.seen.clear();
            self.config = current;
        }
    }

    async fn next_event(
        &mut self,
        stop: &mut watch::Receiver<bool>,
    ) -> Option<PosterizarrDispatchEvent> {
        loop {
            if *stop.borrow() {
                return None;
            }
            if let Some(queued) = self.pending.pop_front() {
                return Some(queued);
            }
            tokio::select! {
                biased;
                _ = stop.changed() => return None,
                _ = self.prune.tick() => {
                    self.seen.retain(|_, last: &mut Instant| last.elapsed() < WINDOW);
                }
                event = self.rx.recv() => return event,
            }
        }
    }

    async fn handle_event(
        &mut self,
        pool: &PgPool,
        service: &PosterizarrService,
        stop: &mut watch::Receiver<bool>,
        event: PosterizarrDispatchEvent,
    ) -> bool {
        let cfg = service.config();
        self.use_config(&cfg);
        let start = Instant::now();
        if !cfg.enabled || !cfg.auto_dispatch {
            self.pending.clear();
            return true;
        }
        let mut plan = tokio::select! {
            _ = stop.changed() => return false,
            res = payload(pool, &event, cfg.dispatch_episodes) => match res {
                Ok(plan) => plan,
                Err(_) => {
                    service.record(
                        "dispatch",
                        Some(event.item_id),
                        start,
                        Some("Item unavailable or ineligible"),
                    );
                    return true;
                }
            }
        };
        if !may_dispatch(&self.seen, plan.check_key, event.force, start) {
            return true;
        }
        if cfg.dispatch_episodes && plan.episode_batch.is_some() {
            let unavailable = tokio::select! {
                _ = stop.changed() => return false,
                ids = collect_episode_batch(
                    &mut plan,
                    &mut self.pending,
                    &mut self.rx,
                    &self.seen,
                    start,
                    |candidate| async move { payload(pool, &candidate, true).await },
                ) => ids,
            };
            for item_id in unavailable {
                service.record(
                    "dispatch",
                    Some(item_id),
                    start,
                    Some("Item unavailable or ineligible"),
                );
            }
        }
        let dispatch = async {
            if !Arc::ptr_eq(&cfg, &service.config()) {
                return Err(PostArrError {
                    message: "Configuration changed",
                    retryable: true,
                });
            }
            post_arr(&cfg, &plan.body).await
        };
        tokio::select! {
            _ = stop.changed() => false,
            result = dispatch => {
                remember_dispatch(&mut self.seen, &plan.record_keys, start, &result);
                service.record(
                    "dispatch",
                    Some(event.item_id),
                    start,
                    result.err().map(|err| err.message),
                );
                true
            }
        }
    }
}

pub async fn run(
    pool: PgPool,
    service: Arc<PosterizarrService>,
    rx: mpsc::Receiver<PosterizarrDispatchEvent>,
    mut stop: watch::Receiver<bool>,
) {
    let mut runner = DispatchLoop::new(rx);
    while let Some(event) = runner.next_event(&mut stop).await {
        if !runner.handle_event(&pool, &service, &mut stop, event).await {
            break;
        }
    }
}

fn unavailable() -> AppError {
    AppError::NotFound("Missing media identity".into())
}

async fn item(pool: &PgPool, id: Option<i64>, library: i64) -> AppResult<MediaItemRow> {
    items::get_by_id(pool, id.ok_or_else(unavailable)?)
        .await?
        .filter(|row| row.library_id == library)
        .ok_or_else(unavailable)
}

async fn payload(
    pool: &PgPool,
    event: &PosterizarrDispatchEvent,
    dispatch_episodes: bool,
) -> AppResult<DispatchPlan> {
    let row = item(pool, Some(event.item_id), event.library_id).await?;
    let lib = libraries::get_by_id(pool, row.library_id)
        .await?
        .ok_or_else(unavailable)?;
    if row.is_locked()
        || row.entity_id != event.entity_id
        || row.r#type != event.item_type
        || !ScrapeOptions::from_library_options(&lib.options, &row.r#type)
            .image_fetcher_order
            .iter()
            .any(|source| source.eq_ignore_ascii_case("Posterizarr"))
    {
        return Err(unavailable());
    }
    if row.r#type == "Movie" {
        let key = DispatchKey::Movie(row.entity_id);
        return Ok(DispatchPlan {
            body: json!({
                "eventType": "Download", "isUpgrade": false, "movie": identity(&row)?,
                "movieFile": file(&row),
            }),
            check_key: key,
            record_keys: vec![key],
            episode_batch: None,
        });
    }
    let (series, episode) = series_and_episode(pool, row).await?;
    if series.r#type != "Series" || episode.r#type != "Episode" {
        return Err(unavailable());
    }
    let season = match episode.parent_index_number {
        Some(number) => number,
        None => item(pool, episode.season_id, event.library_id)
            .await?
            .index_number
            .ok_or_else(unavailable)?,
    };
    let number = episode.index_number.ok_or_else(unavailable)?;
    let season_key = DispatchKey::Season {
        series_entity_id: series.entity_id,
        season,
    };
    let episode_key = DispatchKey::Episode {
        series_entity_id: series.entity_id,
        season,
        episode: number,
    };
    let check_key = tv_check_key(&event.item_type, dispatch_episodes, season_key, episode_key);
    let episode_batch = (dispatch_episodes && event.item_type == "Episode").then_some((
        EpisodeBatchTarget {
            library_id: event.library_id,
            series_entity_id: series.entity_id,
            season,
        },
        number,
    ));
    Ok(DispatchPlan {
        body: json!({
            "eventType": "Download", "isUpgrade": false, "series": identity(&series)?,
            "episodes": [{"id":episode.id, "title":episode.name, "seasonNumber":season, "episodeNumber":number}],
            "episodeFile": file(&episode),
        }),
        check_key,
        record_keys: vec![season_key, episode_key],
        episode_batch,
    })
}

async fn series_and_episode(
    pool: &PgPool,
    row: MediaItemRow,
) -> AppResult<(MediaItemRow, MediaItemRow)> {
    let grouped = match row.r#type.as_str() {
        "Episode" => return Ok((item(pool, row.series_id, row.library_id).await?, row)),
        "Season" => items::get_episode_ids_by_seasons(pool, &[row.id]).await?,
        "Series" => items::get_episode_ids_by_series(pool, &[row.id]).await?,
        _ => return Err(unavailable()),
    };
    let first = grouped.get(&row.id).and_then(|v| v.first()).copied();
    let episode = item(pool, first, row.library_id).await?;
    let series = if row.r#type == "Series" {
        row
    } else {
        item(pool, row.series_id.or(episode.series_id), row.library_id).await?
    };
    Ok((series, episode))
}

fn file(row: &MediaItemRow) -> Value {
    let path = row.path.as_deref().unwrap_or_default();
    json!({"id":row.id, "path":path, "relativePath":Path::new(path).file_name().and_then(|s| s.to_str())})
}

fn external(ids: &Value, key: &str) -> Option<u64> {
    ids[key]
        .as_u64()
        .or_else(|| ids[key].as_str()?.parse().ok())
        .filter(|n| *n > 0)
}

fn identity(row: &MediaItemRow) -> AppResult<Value> {
    let tmdb = external(&row.provider_ids, "Tmdb");
    let tvdb = external(&row.provider_ids, "Tvdb");
    let imdb = row.provider_ids["Imdb"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if row.name.trim().is_empty() || (tmdb.is_none() && tvdb.is_none() && imdb.is_none()) {
        return Err(unavailable());
    }
    let path = row.path.as_deref().unwrap_or_default();
    let folder = if row.r#type == "Movie" {
        Path::new(path)
            .parent()
            .and_then(|s| s.to_str())
            .unwrap_or_default()
    } else {
        path
    };
    Ok(json!({
        "id":row.id, "title":row.name, "year":row.production_year, "path":folder, "folderPath":folder,
        "tmdbId":tmdb, "tvdbId":tvdb, "imdbId":imdb,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn dedup_is_per_target_forceable_and_expires_or_resets_on_new_config() {
        let (_tx, rx) = mpsc::channel(1);
        let mut worker = DispatchLoop::new(rx);
        let config = Arc::new(PosterizarrConfig::default());
        worker.use_config(&config);
        let now = Instant::now();
        let movie = DispatchKey::Movie(1);
        assert!(may_dispatch(&worker.seen, movie, false, now));
        remember_dispatch(&mut worker.seen, &[movie], now, &Ok(()));
        worker.use_config(&config);
        assert!(!may_dispatch(
            &worker.seen,
            movie,
            false,
            now + Duration::from_secs(119)
        ));
        assert!(may_dispatch(
            &worker.seen,
            DispatchKey::Movie(2),
            false,
            now
        ));
        assert!(may_dispatch(&worker.seen, movie, false, now + WINDOW));
        assert!(may_dispatch(&worker.seen, movie, true, now));
        worker.use_config(&Arc::new(PosterizarrConfig {
            server_url: "https://new.example.org".into(),
            ..Default::default()
        }));
        assert!(may_dispatch(&worker.seen, movie, false, now));
    }

    #[test]
    fn tv_dedup_coalesces_episodes_to_season_when_dispatch_episodes_disabled() {
        let mut seen = HashMap::new();
        let now = Instant::now();
        let season = DispatchKey::Season {
            series_entity_id: 10,
            season: 1,
        };
        for episode in 1..=155 {
            let key = DispatchKey::Episode {
                series_entity_id: 10,
                season: 1,
                episode,
            };
            let check = tv_check_key("Episode", false, season, key);
            assert_eq!(check, season);
            assert_eq!(may_dispatch(&seen, check, false, now), episode == 1);
            if episode == 1 {
                remember_dispatch(&mut seen, &[season, key], now, &Ok(()));
            }
        }
        assert!(may_dispatch(
            &seen,
            DispatchKey::Season {
                series_entity_id: 10,
                season: 2
            },
            false,
            now
        ));
        assert!(may_dispatch(&seen, season, true, now));
    }

    #[test]
    fn tv_dedup_coalesces_series_season_and_representative_episode_but_keeps_distinct_seasons_and_episodes()
     {
        let now = Instant::now();
        let later = now + Duration::from_secs(30);
        let first = episode_plan(1, 1, 10, 1, 1);
        let season = first.record_keys[0];
        let episode = first.check_key;
        assert_eq!(tv_check_key("Episode", true, season, episode), episode);
        assert_eq!(tv_check_key("Season", true, season, episode), season);
        assert_eq!(tv_check_key("Series", true, season, episode), season);
        let mut seen = HashMap::new();
        remember_dispatch(&mut seen, &first.record_keys, now, &Ok(()));
        assert!(!may_dispatch(&seen, season, false, later));
        assert!(!may_dispatch(&seen, episode, false, later));
        assert!(may_dispatch(
            &seen,
            episode_plan(2, 1, 10, 1, 2).check_key,
            false,
            later
        ));
        assert!(may_dispatch(
            &seen,
            episode_plan(3, 1, 10, 2, 1).record_keys[0],
            false,
            later
        ));
    }

    fn episode_event(item_id: i64, library_id: i64) -> PosterizarrDispatchEvent {
        PosterizarrDispatchEvent {
            item_id,
            entity_id: item_id,
            library_id,
            item_type: "Episode".into(),
            force: false,
        }
    }

    fn episode_plan(
        item_id: i64,
        library_id: i64,
        series_entity_id: i64,
        season: i32,
        episode: i32,
    ) -> DispatchPlan {
        let season_key = DispatchKey::Season {
            series_entity_id,
            season,
        };
        let episode_key = DispatchKey::Episode {
            series_entity_id,
            season,
            episode,
        };
        DispatchPlan {
            body: json!({
                "eventType": "Download",
                "isUpgrade": false,
                "series": {"id": series_entity_id, "title": "Show", "tmdbId": 1396},
                "episodes": [{"id": item_id, "title": format!("Ep {episode}"), "seasonNumber": season, "episodeNumber": episode}],
                "episodeFile": {"id": item_id},
            }),
            check_key: episode_key,
            record_keys: vec![season_key, episode_key],
            episode_batch: Some((
                EpisodeBatchTarget {
                    library_id,
                    series_entity_id,
                    season,
                },
                episode,
            )),
        }
    }

    #[tokio::test]
    async fn episode_batch_merges_same_season_up_to_cap_and_preserves_other_events() {
        let mut seen = HashMap::new();
        let start = Instant::now();
        let (tx, mut rx) = mpsc::channel(128);
        let mut pending = VecDeque::new();

        // First episode starts the batch.
        let mut first_plan = episode_plan(1, 1, 100, 1, 1);
        assert!(may_dispatch(&seen, first_plan.check_key, false, start));

        // Enqueue a burst: duplicate ep 2, interleaved movie, season 2 ep, other series ep,
        // and 64 more episodes of (series=100, season=1).
        let movie = PosterizarrDispatchEvent {
            item_id: 9001,
            entity_id: 9001,
            library_id: 1,
            item_type: "Movie".into(),
            force: false,
        };
        let s2_ep = episode_event(8001, 1);
        let other_series_ep = episode_event(7001, 1);
        tx.send(episode_event(2, 1)).await.unwrap();
        tx.send(episode_event(2, 1)).await.unwrap(); // duplicate within same burst
        tx.send(movie.clone()).await.unwrap();
        tx.send(s2_ep.clone()).await.unwrap();
        tx.send(other_series_ep.clone()).await.unwrap();
        for ep in 3..=65 {
            tx.send(episode_event(ep, 1)).await.unwrap();
        }

        let resolve = |ev: PosterizarrDispatchEvent| async move {
            match ev.item_id {
                8001 => Ok(episode_plan(8001, 1, 100, 2, 1)),
                7001 => Ok(episode_plan(7001, 1, 200, 1, 1)),
                id => Ok(episode_plan(id, 1, 100, 1, id as i32)),
            }
        };

        let unavailable = collect_episode_batch(
            &mut first_plan,
            &mut pending,
            &mut rx,
            &seen,
            start,
            resolve,
        )
        .await;
        assert!(unavailable.is_empty());

        // Batch 1 is capped at 50 unique episodes (1..=50).
        let batch1: Vec<i64> = first_plan.body["episodes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|ep| ep["episodeNumber"].as_i64().unwrap())
            .collect();
        assert_eq!(batch1, (1..=50).collect::<Vec<_>>());

        // Non-matching events remain preserved in FIFO order in `pending`.
        let deferred_ids: Vec<i64> = pending.iter().map(|ev| ev.item_id).collect();
        assert_eq!(deferred_ids, vec![9001, 8001, 7001]);

        // Remaining 15 episodes (51..=65) stay queued in `rx` and coalesce cleanly into batch 2.
        pending.clear();
        let next = rx.try_recv().unwrap();
        assert_eq!(next.item_id, 51);
        let mut second_plan = episode_plan(51, 1, 100, 1, 51);
        remember_dispatch(&mut seen, &first_plan.record_keys, start, &Ok(()));
        assert!(may_dispatch(&seen, second_plan.check_key, false, start));
        let unavailable2 = collect_episode_batch(
            &mut second_plan,
            &mut pending,
            &mut rx,
            &seen,
            start,
            resolve,
        )
        .await;
        assert!(unavailable2.is_empty());
        let batch2: Vec<i64> = second_plan.body["episodes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|ep| ep["episodeNumber"].as_i64().unwrap())
            .collect();
        assert_eq!(batch2, (51..=65).collect::<Vec<_>>());
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn ids_accept_numbers_and_decimal_strings() {
        for value in [json!("33"), json!(33)] {
            assert_eq!(external(&json!({"Tmdb":value}), "Tmdb"), Some(33));
        }
        for value in [json!(""), json!(-2), json!(0), Value::Null] {
            assert_eq!(external(&json!({"Tvdb":value}), "Tvdb"), None);
        }
    }

    #[tokio::test]
    async fn retryable_dispatch_failure_preserves_earlier_success_without_suppressing_failed_batch()
    {
        let mut seen = HashMap::new();
        let start = Instant::now();
        let (tx, mut rx) = mpsc::channel(16);
        let mut pending = VecDeque::new();
        let earlier = episode_plan(3, 1, 100, 1, 3);
        remember_dispatch(&mut seen, &earlier.record_keys, start, &Ok(()));
        let mut plan = episode_plan(1, 1, 100, 1, 1);
        assert!(may_dispatch(&seen, plan.check_key, false, start));
        tx.send(episode_event(2, 1)).await.unwrap();

        let _ = collect_episode_batch(
            &mut plan,
            &mut pending,
            &mut rx,
            &seen,
            start,
            |ev| async move { Ok(episode_plan(ev.item_id, 1, 100, 1, ev.item_id as i32)) },
        )
        .await;

        let later = start + Duration::from_secs(5);
        let season = plan.record_keys[0];
        let episode = plan.check_key;
        let second = episode_plan(2, 1, 100, 1, 2).check_key;
        assert!(plan.record_keys.contains(&second));
        let error = PostArrError {
            message: "network error",
            retryable: true,
        };
        remember_dispatch(&mut seen, &plan.record_keys, later, &Err(error));
        assert_eq!(seen.get(&season), Some(&start));
        assert!(may_dispatch(&seen, episode, false, later));
        assert!(may_dispatch(&seen, second, false, later));
        remember_dispatch(&mut seen, &plan.record_keys, later, &Ok(()));
        assert!(!may_dispatch(&seen, episode, false, later));
        assert!(!may_dispatch(&seen, second, false, later));
    }
}
