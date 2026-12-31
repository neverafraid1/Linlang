//! Anonymous, library-scoped storage for the original folder listing. The
//! physical pass needs random access for initial inserts (including locks and
//! overview). Finalization replays every accepted record in source order.
use super::*;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

const REPLAY_BYTES: u64 = 8 * 1024 * 1024;

#[derive(Debug, PartialEq, Eq)]
pub(super) struct SeasonRef {
    pub(super) position: usize,
    pub(super) series_id: Option<String>,
    pub(super) number: Option<i32>,
}

#[derive(Default)]
pub(super) struct HierarchyIndex {
    pub(super) series: HashMap<String, usize>,
    pub(super) seasons: HashMap<String, SeasonRef>,
    pub(super) by_coordinate: HashMap<(String, Option<i32>), usize>,
}

impl HierarchyIndex {
    pub(super) fn record(&mut self, item: &Value, position: usize) {
        match string_field(item, "Type").as_deref() {
            Some("Series") => {
                if let Some(id) = string_field(item, "Id") {
                    self.series.insert(id, position);
                }
            }
            Some("Season") => {
                let series_id = string_field(item, "SeriesId");
                let number = i32_field(item, "IndexNumber");
                if let Some(series) = &series_id {
                    self.by_coordinate
                        .insert((series.clone(), number), position);
                }
                if let Some(id) = string_field(item, "Id") {
                    self.seasons.insert(
                        id,
                        SeasonRef {
                            position,
                            series_id,
                            number,
                        },
                    );
                }
            }
            _ => {}
        }
    }
}

// runtime-guard: allow-blocking(spawn_blocking-creates-anonymous-hierarchy-file)
fn anonymous_file() -> std::io::Result<tokio::fs::File> {
    tempfile::tempfile().map(tokio::fs::File::from_std)
}

#[derive(Default)]
pub(super) struct HierarchyStore {
    pub(super) index: HierarchyIndex,
    file: Option<tokio::fs::File>,
    // Exclusive byte ends of compact JSON frames, including skipped folders.
    ends: Vec<u64>,
}

impl HierarchyStore {
    pub(super) fn record_count(&self) -> usize {
        self.ends.len()
    }

    fn file(&mut self) -> AppResult<&mut tokio::fs::File> {
        self.file
            .as_mut()
            .ok_or_else(|| AppError::InternalError("Missing hierarchy file".into()))
    }

    pub(super) async fn append(&mut self, mut items: Vec<Value>) -> AppResult<()> {
        if items.is_empty() {
            return Ok(());
        }
        let mut bytes = Vec::new();
        let mut ends = Vec::with_capacity(items.len());
        let base = self.ends.last().copied().unwrap_or(0);
        for item in &mut items {
            if let Some(object) = item.as_object_mut() {
                for key in [
                    "MediaSources",
                    "MediaStreams",
                    "UserData",
                    "UserDataList",
                    "ChildItems",
                ] {
                    object.remove(key);
                }
            }
            let start = bytes.len();
            serde_json::to_writer(&mut bytes, item).map_err(std::io::Error::other)?;
            if bytes.len() - start > MAX_SOURCE_JSON_BYTES {
                return Err(AppError::BadGateway("Oversized hierarchy record".into()));
            }
            ends.push(base + bytes.len() as u64);
        }
        // One anonymous descriptor owns all mutations. Publish offsets only
        // after flush has surfaced any deferred write error from Tokio.
        if self.file.is_none() {
            self.file = Some(
                tokio::task::spawn_blocking(anonymous_file)
                    .await
                    .map_err(std::io::Error::other)??,
            );
        }
        let file = self.file()?;
        file.seek(std::io::SeekFrom::Start(base)).await?;
        file.write_all(&bytes).await?;
        file.flush().await?;
        for (item, end) in items.iter().zip(ends) {
            self.index.record(item, self.ends.len());
            self.ends.push(end);
        }
        Ok(())
    }

    fn offset(&self, index: usize) -> u64 {
        if index == 0 { 0 } else { self.ends[index - 1] }
    }

    async fn read(&mut self, start: usize, end: usize) -> AppResult<Vec<Value>> {
        let base = self.offset(start);
        let mut bytes = vec![0; (self.offset(end) - base) as usize];
        let file = self.file()?;
        file.seek(std::io::SeekFrom::Start(base)).await?;
        file.read_exact(&mut bytes).await?;
        let mut items = Vec::with_capacity(end - start);
        let mut from = 0;
        for offset in &self.ends[start..end] {
            let to = (*offset - base) as usize;
            items.push(serde_json::from_slice(&bytes[from..to]).map_err(std::io::Error::other)?);
            from = to;
        }
        Ok(items)
    }

    pub(super) async fn folder(&mut self, index: usize) -> AppResult<Value> {
        self.read(index, index + 1)
            .await?
            .pop()
            .ok_or(AppError::MissingObject)
    }

    pub(super) async fn page(&mut self, start: usize) -> AppResult<SourcePage> {
        // A single large record can exceed the replay budget, but is still
        // subject to the source response byte limit.
        let mut end = start + 1;
        let limit = self.offset(start) + REPLAY_BYTES;
        while end < self.record_count() && end - start < SOURCE_PAGE_SIZE && self.ends[end] <= limit
        {
            end += 1;
        }
        Ok(SourcePage {
            start,
            items: self.read(start, end).await?,
            expected_total: Some(self.record_count()),
            done: end == self.record_count(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn compact_index_supports_random_insert_reads_and_ordered_bounded_replay() -> AppResult<()>
    {
        let mut store = HierarchyStore::default();
        let season = json!({"Type":"Season","Id":"a","SeriesId":"s","IndexNumber":"0"});
        let series =
            json!({"Type":"Series","Id":"s","Overview":"x".repeat(4096),"People":[{"Id":"actor"}]});
        let unknown = json!({"Type":"Season","Id":"b","SeriesId":"s"});
        store
            .append(vec![season.clone(), series.clone(), unknown.clone()])
            .await?;
        store
            .append(
                (0..SOURCE_PAGE_SIZE)
                    .map(|i| json!({"Id":i,"ChildItems":[1]}))
                    .collect(),
            )
            .await?;
        assert_eq!(store.index.series["s"], 1);
        assert_eq!(store.index.seasons["a"].number, Some(0));
        assert_eq!(store.index.by_coordinate[&("s".into(), None)], 2);
        assert_eq!(store.folder(1).await?, series);
        assert_eq!(store.folder(0).await?, season);
        let first = store.page(0).await?;
        assert!(!first.done);
        assert_eq!(first.items.len(), SOURCE_PAGE_SIZE);
        assert_eq!(first.items[..3], [season, series, unknown]);
        let last = store.page(first.items.len()).await?;
        assert!(last.done);
        assert_eq!(last.expected_total, Some(SOURCE_PAGE_SIZE + 3));
        assert_eq!(last.items.len(), 3);
        assert_eq!(last.items[2], json!({"Id":SOURCE_PAGE_SIZE-1}));
        Ok(())
    }

    #[tokio::test]
    async fn replay_splits_large_records_and_fails_on_truncation() -> AppResult<()> {
        let mut store = HierarchyStore::default();
        for id in ["one", "two"] {
            store
                .append(vec![
                    json!({"Id":id,"Overview":"x".repeat(REPLAY_BYTES as usize / 2)}),
                ])
                .await?;
        }
        assert_eq!(store.page(0).await?.items.len(), 1);
        store
            .file
            .as_ref()
            .ok_or(AppError::MissingObject)?
            .set_len(1)
            .await?;
        assert!(store.page(1).await.is_err());
        Ok(())
    }
}
