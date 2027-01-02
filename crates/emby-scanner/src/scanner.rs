//! Library scanner — recursively discovers media files in directories.
//!
//! Uses tokio::sync::Semaphore to limit concurrent I/O operations,
//! preventing file descriptor exhaustion on large libraries.

use std::collections::{BTreeMap, HashMap, HashSet};
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use crate::error::ScannerResult;
use tokio::sync::{Semaphore, mpsc, watch};
use tracing::debug;

use crate::formats::{
    is_media_file, is_mediainfo_sidecar_file, is_nfo_file, is_strm_file, is_subtitle_file,
};

/// A discovered media file with associated metadata files.
#[derive(Debug, Clone)]
pub struct DiscoveredItem {
    /// Path to the media file (video or .strm)
    pub media_path: PathBuf,
    /// Associated NFO file (if found alongside the media file)
    pub nfo_path: Option<PathBuf>,
    /// Associated subtitle files
    pub subtitle_paths: Vec<PathBuf>,
    /// Associated image files (poster, fanart, etc.)
    pub image_paths: Vec<PathBuf>,
    /// Associated sibling `-mediainfo.json` / `.mediainfo.json` sidecar found in the same directory
    pub mediainfo_sidecar_path: Option<PathBuf>,
}

/// Complete TV folder-level metadata assets discovered in a directory after
/// reading the directory listing to EOF.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScannedDirAssets {
    pub dir: PathBuf,
    pub series_nfo: Option<PathBuf>,
    pub series_images: Vec<PathBuf>,
    pub season_nfo: Option<PathBuf>,
    pub season_images: Vec<PathBuf>,
}

/// Streaming scan output combining discovered media items with completed
/// directory-level TV folder asset snapshots.
#[derive(Debug, Clone)]
pub enum ScanEvent {
    Item(DiscoveredItem),
    DirAssets(ScannedDirAssets),
}

/// Result of a directory scan.
#[derive(Debug, Default)]
pub struct ScanResult {
    #[cfg(test)]
    pub items: Vec<DiscoveredItem>,
    pub total_files_scanned: usize,
    /// A disappearing entry may be harmless for discovery, but does not
    /// prove absence for a destructive incremental reconciliation.
    pub incomplete: bool,
    pub errors: Vec<String>,
    /// Directory timeouts that stopped traversal of the current target.
    pub timed_out_directories: Vec<PathBuf>,
    /// Logical path prefixes deterministically skipped during traversal
    /// (empty/multi-stream `BDMV/STREAM` directories, confirmed active-ancestor
    /// symlink cycles, and dangling symlinks) that reconciliation must preserve.
    pub excluded_prefixes: Vec<PathBuf>,
}

/// Scan options derived from LibraryOptions.
#[derive(Debug, Clone, Default)]
pub struct ScanOptions {
    /// Skip hidden files/directories (IgnoreHiddenFiles)
    pub ignore_hidden: bool,
    /// File extensions to skip, e.g. ["iso", "img"] (IgnoreFileExtensions)
    pub ignore_extensions: Vec<String>,
    /// Ignore non-STRM sample video files smaller than this byte threshold (SampleIgnoreSize).
    /// 0 disables sample filtering.
    pub sample_ignore_size: u64,
}

pub fn discovery_options(options: &serde_json::Value) -> ScanOptions {
    ScanOptions {
        ignore_hidden: emby_core::library_options::library_option_bool(
            options,
            "IgnoreHiddenFiles",
            false,
        ),
        ignore_extensions: options
            .get("IgnoreFileExtensions")
            .and_then(serde_json::Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(serde_json::Value::as_str)
            .map(String::from)
            .collect(),
        sample_ignore_size: options
            .get("SampleIgnoreSize")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0),
    }
}

impl ScanOptions {
    /// Missing filtered entries are not evidence of physical deletion. Sample
    /// filtering needs a size check, so conservatively preserve such rows.
    pub fn covers_media_path(&self, root: &Path, path: &Path) -> bool {
        let Ok(relative) = path.strip_prefix(root) else {
            return false;
        };
        is_media_file(path)
            && !relative
                .components()
                .any(|c| matches!(c, std::path::Component::ParentDir))
            && !self.excludes_by_name(root, path)
            && !self.requires_sample_size(path)
    }

    /// Only explicit name filters authorize eviction of a still-present file.
    pub fn excludes_by_name(&self, root: &Path, path: &Path) -> bool {
        let hidden = self.ignore_hidden
            && path
                .strip_prefix(root)
                .is_ok_and(|relative| relative.ancestors().any(is_hidden));
        hidden
            || path
                .extension()
                .and_then(|ext| ext.to_str())
                .filter(|ext| !ext.is_empty())
                .is_some_and(|ext| {
                    self.ignore_extensions.iter().any(|ignored| {
                        ignored
                            .trim()
                            .trim_start_matches('.')
                            .eq_ignore_ascii_case(ext)
                    })
                })
    }

    pub fn requires_sample_size(&self, path: &Path) -> bool {
        self.sample_ignore_size > 0 && !is_strm_file(path) && is_sample_media_path(path)
    }
}

/// A scan root specifying whether traversal should recurse into subdirectories.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ScanTarget {
    /// Recursively scan this directory and all nested subdirectories.
    RecursiveDir(PathBuf),
    /// Scan only immediate files inside this directory (never recurse into subdirs).
    ShallowDir(PathBuf),
}

impl ScanTarget {
    pub fn path(&self) -> &Path {
        match self {
            Self::RecursiveDir(path) | Self::ShallowDir(path) => path.as_path(),
        }
    }

    pub fn is_recursive(&self) -> bool {
        matches!(self, Self::RecursiveDir(_))
    }
}

/// Recursively scan a directory for media files.
#[cfg(test)]
pub async fn scan_directory(
    root: &Path,
    semaphore: Arc<Semaphore>,
    options: &ScanOptions,
) -> ScannerResult<ScanResult> {
    let (sender, mut receiver) = mpsc::channel(1);
    let scan = async move {
        scan_targets_stream_with_options_cancelable(
            &[ScanTarget::RecursiveDir(root.to_path_buf())],
            semaphore,
            options,
            &sender,
            None,
        )
        .await
    };
    let collect = async {
        let mut items = Vec::new();
        while let Some(item) = receiver.recv().await {
            items.push(item);
        }
        items
    };
    let (result, items) = tokio::join!(scan, collect);
    Ok(ScanResult { items, ..result? })
}

#[derive(Clone, Copy)]
enum ScanEventSink<'a> {
    Items(&'a mpsc::Sender<DiscoveredItem>),
    Events(&'a mpsc::Sender<ScanEvent>),
}

impl ScanEventSink<'_> {
    fn collect_dir_assets(self) -> bool {
        matches!(self, Self::Events(_))
    }

    async fn send_item(self, item: DiscoveredItem) -> bool {
        match self {
            Self::Items(tx) => tx.send(item).await.is_ok(),
            Self::Events(tx) => tx.send(ScanEvent::Item(item)).await.is_ok(),
        }
    }

    async fn send_dir_assets(self, assets: ScannedDirAssets) -> bool {
        match self {
            Self::Items(_) => true,
            Self::Events(tx) => tx.send(ScanEvent::DirAssets(assets)).await.is_ok(),
        }
    }
}

/// Cancel-aware streaming scan supporting both recursive and shallow directory targets.
pub async fn scan_targets_stream_with_options_cancelable(
    targets: &[ScanTarget],
    semaphore: Arc<Semaphore>,
    options: &ScanOptions,
    sender: &mpsc::Sender<DiscoveredItem>,
    cancel_rx: Option<watch::Receiver<bool>>,
) -> ScannerResult<ScanResult> {
    scan_targets_stream_inner(
        targets,
        semaphore,
        options,
        ScanEventSink::Items(sender),
        cancel_rx,
    )
    .await
}

/// Cancel-aware streaming scan that also emits a [`ScannedDirAssets`] record
/// after each directory completes reading to EOF without missing entries,
/// allowing TV hierarchy ingestion to reuse directory entries without a second
/// `read_dir`.
pub async fn scan_targets_stream_with_assets_cancelable(
    targets: &[ScanTarget],
    semaphore: Arc<Semaphore>,
    options: &ScanOptions,
    sender: &mpsc::Sender<ScanEvent>,
    cancel_rx: Option<watch::Receiver<bool>>,
) -> ScannerResult<ScanResult> {
    scan_targets_stream_inner(
        targets,
        semaphore,
        options,
        ScanEventSink::Events(sender),
        cancel_rx,
    )
    .await
}

async fn scan_targets_stream_inner(
    targets: &[ScanTarget],
    semaphore: Arc<Semaphore>,
    options: &ScanOptions,
    sink: ScanEventSink<'_>,
    cancel_rx: Option<watch::Receiver<bool>>,
) -> ScannerResult<ScanResult> {
    let mut combined = ScanResult::default();
    let ignored_extensions = normalized_ignored_extensions(options);
    for target in targets {
        if cancel_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
            combined.incomplete = true;
            break;
        }
        if !scan_tree(
            target.path(),
            target.is_recursive(),
            &semaphore,
            &mut combined,
            options,
            &ignored_extensions,
            sink,
            cancel_rx.as_ref(),
        )
        .await
        {
            combined.incomplete = true;
            break;
        }
    }
    Ok(combined)
}

const TRAVERSAL_TIMEOUT: Duration = Duration::from_secs(10);

pub(crate) async fn traversal_io<T>(
    timeout: Duration,
    operation: impl Future<Output = std::io::Result<T>>,
) -> std::io::Result<T> {
    tokio::time::timeout(timeout, operation)
        .await
        .map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::TimedOut, "Filesystem probe timed out")
        })?
}

fn directory_error(result: &mut ScanResult, dir: &Path, error: std::io::Error) {
    if error.kind() == std::io::ErrorKind::TimedOut {
        result.timed_out_directories.push(dir.to_path_buf());
    }
    result
        .errors
        .push(format!("Cannot enumerate {}: {error}", dir.display()));
}

#[derive(Default)]
struct DirTvAssets {
    series_nfo: Option<PathBuf>,
    series_images: Vec<PathBuf>,
    season_nfo: Option<PathBuf>,
    season_images: Vec<PathBuf>,
}

#[derive(Default)]
struct DirectoryFiles {
    media: Vec<PathBuf>,
    companions: Vec<PathBuf>,
    subdirs: Vec<PathBuf>,
    tv_assets: DirTvAssets,
}

fn record_tv_folder_asset(assets: &mut DirTvAssets, path: &Path) {
    let Some(file_name) = path.file_name().and_then(|name| name.to_str()) else {
        return;
    };
    if file_name.eq_ignore_ascii_case("tvshow.nfo") {
        if assets
            .series_nfo
            .as_ref()
            .is_none_or(|current| path < current.as_path())
        {
            assets.series_nfo = Some(path.to_path_buf());
        }
        return;
    }
    if file_name.eq_ignore_ascii_case("season.nfo") {
        if assets
            .season_nfo
            .as_ref()
            .is_none_or(|current| path < current.as_path())
        {
            assets.season_nfo = Some(path.to_path_buf());
        }
        return;
    }
    if is_tv_folder_artwork(path, "Series") {
        assets.series_images.push(path.to_path_buf());
    }
    if is_tv_folder_artwork(path, "Season") {
        assets.season_images.push(path.to_path_buf());
    }
}

async fn classify_file(
    files: &mut DirectoryFiles,
    path: PathBuf,
    options: &ScanOptions,
    ignored_extensions: &HashSet<String>,
    collect_tv_assets: bool,
    timeout: Duration,
) -> std::io::Result<()> {
    // IgnoreFileExtensions
    if !ignored_extensions.is_empty() {
        let ext = path
            .extension()
            .and_then(|e| e.to_str())
            .map(|e| e.trim_start_matches('.').to_ascii_lowercase())
            .unwrap_or_default();
        if ignored_extensions.contains(&ext) {
            debug!("Skipping ignored extension: {}", path.display());
            return Ok(());
        }
    }
    if is_media_file(&path) {
        if options.requires_sample_size(&path) {
            let meta = traversal_io(timeout, tokio::fs::metadata(&path)).await?;
            if meta.len() < options.sample_ignore_size {
                debug!(
                    size = meta.len(),
                    "Skipping sample video file: {}",
                    path.display()
                );
                return Ok(());
            }
        }
        files.media.push(path);
    } else {
        if collect_tv_assets {
            record_tv_folder_asset(&mut files.tv_assets, &path);
        }
        if is_nfo_file(&path)
            || is_subtitle_file(&path)
            || crate::formats::is_image_file(&path)
            || is_mediainfo_sidecar_file(&path)
        {
            files.companions.push(path);
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn process_directory_entry(
    dir: &Path,
    entry: tokio::fs::DirEntry,
    files: &mut DirectoryFiles,
    result: &mut ScanResult,
    options: &ScanOptions,
    ignored_extensions: &HashSet<String>,
    collect_tv_assets: bool,
    timeout: Duration,
) -> Option<()> {
    let path = entry.path();
    if crate::is_linlang_atomic_temp_path(&path) {
        return Some(());
    }
    result.total_files_scanned += 1;
    if options.ignore_hidden && is_hidden(&path) {
        return Some(());
    }
    let ft = match traversal_io(timeout, entry.file_type()).await {
        Ok(ft) => ft,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            result.incomplete = true;
            debug!(
                "Skipping vanished directory entry {}: {error}",
                path.display()
            );
            return Some(());
        }
        Err(error) => {
            directory_error(result, dir, error);
            return None;
        }
    };
    if ft.is_dir() {
        files.subdirs.push(path);
    } else if ft.is_symlink() {
        let target_meta: std::fs::Metadata =
            match traversal_io(timeout, tokio::fs::metadata(&path)).await {
                Ok(meta) => meta,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    // Preserve deletion protection for dangling symlinks (e.g.
                    // unmounted NAS volumes) at their logical path without
                    // marking unrelated directories in the library incomplete.
                    debug!(
                        "Skipping broken/dangling symlink {}: {error}",
                        path.display()
                    );
                    result.excluded_prefixes.push(path);
                    return Some(());
                }
                Err(error) if error.kind() == std::io::ErrorKind::TimedOut => {
                    directory_error(result, dir, error);
                    return None;
                }
                // Record non-NotFound I/O failures (PermissionDenied, EIO, ESTALE, ELOOP)
                // so full-scan orphan deletion is blocked while readable siblings continue.
                Err(error) => {
                    directory_error(result, dir, error);
                    return Some(());
                }
            };
        if target_meta.is_dir() {
            files.subdirs.push(path);
        } else if target_meta.is_file()
            && let Err(error) = classify_file(
                files,
                path,
                options,
                ignored_extensions,
                collect_tv_assets,
                timeout,
            )
            .await
        {
            if error.kind() == std::io::ErrorKind::NotFound {
                result.incomplete = true;
                return Some(());
            }
            directory_error(result, dir, error);
            return None;
        }
    } else if ft.is_file()
        && let Err(error) = classify_file(
            files,
            path,
            options,
            ignored_extensions,
            collect_tv_assets,
            timeout,
        )
        .await
    {
        if error.kind() == std::io::ErrorKind::NotFound {
            result.incomplete = true;
            return Some(());
        }
        directory_error(result, dir, error);
        return None;
    }
    Some(())
}

enum DirEntryStream {
    Fs(tokio::fs::ReadDir),
    #[cfg(test)]
    Scripted(std::vec::IntoIter<ScriptedDirItem>),
}

#[cfg(test)]
enum ScriptedDirItem {
    Entry(tokio::fs::DirEntry),
    Error(std::io::Error),
    Hang,
    Pause {
        entered: tokio::sync::oneshot::Sender<()>,
    },
    Trigger(Box<dyn FnOnce() + Send>),
}

impl DirEntryStream {
    async fn next_entry(&mut self) -> std::io::Result<Option<tokio::fs::DirEntry>> {
        match self {
            Self::Fs(entries) => entries.next_entry().await,
            #[cfg(test)]
            Self::Scripted(items) => loop {
                match items.next() {
                    Some(ScriptedDirItem::Entry(entry)) => return Ok(Some(entry)),
                    Some(ScriptedDirItem::Error(err)) => return Err(err),
                    Some(ScriptedDirItem::Hang) => return std::future::pending().await,
                    Some(ScriptedDirItem::Pause { entered }) => {
                        let _ = entered.send(());
                        return std::future::pending().await;
                    }
                    Some(ScriptedDirItem::Trigger(fire)) => {
                        fire();
                    }
                    None => return Ok(None),
                }
            },
        }
    }
}

fn is_cancelled(cancel_rx: Option<&watch::Receiver<bool>>) -> bool {
    cancel_rx.is_some_and(|rx| *rx.borrow())
}

trait DirStreamOpener {
    fn open<'a>(
        &'a mut self,
        dir: &'a Path,
    ) -> impl Future<Output = std::io::Result<DirEntryStream>> + Send + 'a;
}

struct FsDirStreamOpener;

impl DirStreamOpener for FsDirStreamOpener {
    async fn open(&mut self, dir: &Path) -> std::io::Result<DirEntryStream> {
        traversal_io(TRAVERSAL_TIMEOUT, tokio::fs::read_dir(dir))
            .await
            .map(DirEntryStream::Fs)
    }
}

#[allow(clippy::too_many_arguments)]
async fn read_directory_files(
    dir: &Path,
    result: &mut ScanResult,
    options: &ScanOptions,
    ignored_extensions: &HashSet<String>,
    collect_tv_assets: bool,
    cancel_rx: Option<&watch::Receiver<bool>>,
    opener: &mut impl DirStreamOpener,
) -> Option<DirectoryFiles> {
    if is_cancelled(cancel_rx) {
        return None;
    }
    let open_result = emby_core::concurrency::until_cancelled(cancel_rx, opener.open(dir)).await?;
    let stream = match open_result {
        Ok(stream) => stream,
        Err(error) => {
            directory_error(result, dir, error);
            return None;
        }
    };
    // Only EOF confirms a complete companion set. A partial listing could
    // otherwise make existing external subtitles look deleted, while transient
    // NotFound on a single deleted temp file is safely skipped.
    read_directory_files_with(
        dir,
        result,
        options,
        ignored_extensions,
        collect_tv_assets,
        TRAVERSAL_TIMEOUT,
        stream,
        cancel_rx,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn read_directory_files_with(
    dir: &Path,
    result: &mut ScanResult,
    options: &ScanOptions,
    ignored_extensions: &HashSet<String>,
    collect_tv_assets: bool,
    timeout: Duration,
    mut stream: DirEntryStream,
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> Option<DirectoryFiles> {
    let mut files = DirectoryFiles::default();
    loop {
        if is_cancelled(cancel_rx) {
            return None;
        }
        let next_result = emby_core::concurrency::until_cancelled(
            cancel_rx,
            traversal_io(timeout, stream.next_entry()),
        )
        .await?;
        let entry = match next_result {
            Ok(Some(entry)) => entry,
            Ok(None) => break,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                result.incomplete = true;
                continue;
            }
            Err(error) => {
                directory_error(result, dir, error);
                return None;
            }
        };
        if is_cancelled(cancel_rx) {
            return None;
        }
        let processed = emby_core::concurrency::until_cancelled(
            cancel_rx,
            process_directory_entry(
                dir,
                entry,
                &mut files,
                result,
                options,
                ignored_extensions,
                collect_tv_assets,
                timeout,
            ),
        )
        .await?;
        processed?;
    }
    if is_cancelled(cancel_rx) {
        return None;
    }
    Some(files)
}

const MAX_SCAN_DIRECTORY_DEPTH: usize = 64;

#[cfg(unix)]
#[derive(Clone, PartialEq, Eq, Hash)]
struct VisitedDirKey(u64, u64);
#[cfg(not(unix))]
#[derive(Clone, PartialEq, Eq, Hash)]
struct VisitedDirKey(PathBuf);

enum TraversalStep {
    Enter { dir: PathBuf, depth: usize },
    Exit(VisitedDirKey),
}

async fn resolve_visited_dir_key(
    dir: &Path,
    is_root: bool,
    result: &mut ScanResult,
) -> Result<Option<VisitedDirKey>, bool> {
    match traversal_io(TRAVERSAL_TIMEOUT, tokio::fs::metadata(dir)).await {
        #[cfg(unix)]
        Ok(meta) => Ok((meta.ino() != 0).then_some(VisitedDirKey(meta.dev(), meta.ino()))),
        #[cfg(not(unix))]
        Ok(_) => Ok(
            traversal_io(TRAVERSAL_TIMEOUT, tokio::fs::canonicalize(dir))
                .await
                .ok()
                .map(VisitedDirKey),
        ),
        Err(error) if !is_root && error.kind() == std::io::ErrorKind::NotFound => {
            result.incomplete = true;
            debug!("Skipping vanished subdirectory {}: {error}", dir.display());
            Err(false)
        }
        Err(error) if error.kind() == std::io::ErrorKind::TimedOut => {
            directory_error(result, dir, error);
            Err(true)
        }
        Err(error) if !is_root => {
            directory_error(result, dir, error);
            Err(false)
        }
        // Let `read_directory_files` report root enumeration errors consistently.
        Err(_) => Ok(None),
    }
}

async fn emit_discovered_directory_items(
    dir: &Path,
    media_files: Vec<PathBuf>,
    companion_files: Vec<PathBuf>,
    sink: ScanEventSink<'_>,
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> bool {
    if media_files.is_empty() {
        return true;
    }
    let companion_index = CompanionIndex::for_directory(&media_files, companion_files);
    for media_path in media_files {
        let item = build_discovered_item(dir, media_path, &companion_index);
        if !emby_core::concurrency::until_cancelled(cancel_rx, sink.send_item(item))
            .await
            .unwrap_or(false)
        {
            return false;
        }
    }
    true
}

async fn acquire_scan_permit<'a>(
    dir: &Path,
    semaphore: &'a Semaphore,
    result: &mut ScanResult,
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> Option<tokio::sync::SemaphorePermit<'a>> {
    let permit_result =
        emby_core::concurrency::until_cancelled(cancel_rx, semaphore.acquire()).await?;
    match permit_result {
        Ok(permit) => Some(permit),
        Err(error) => {
            result.errors.push(format!(
                "Cannot scan {} because the I/O limiter is closed: {error}",
                dir.display()
            ));
            None
        }
    }
}

enum EnterDirectory<'a> {
    Proceed(tokio::sync::SemaphorePermit<'a>),
    Skip,
    Break,
    Abort,
}

async fn enter_directory<'a>(
    dir: &Path,
    depth: usize,
    semaphore: &'a Semaphore,
    visited_dirs: &mut HashSet<VisitedDirKey>,
    stack: &mut Vec<TraversalStep>,
    result: &mut ScanResult,
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> EnterDirectory<'a> {
    let Some(permit) = acquire_scan_permit(dir, semaphore, result, cancel_rx).await else {
        return EnterDirectory::Abort;
    };
    let Some(visited_key) = emby_core::concurrency::until_cancelled(
        cancel_rx,
        resolve_visited_dir_key(dir, depth == 0, result),
    )
    .await
    else {
        return EnterDirectory::Abort;
    };
    match visited_key {
        Ok(Some(key)) => {
            if !visited_dirs.insert(key.clone()) {
                // Record the symlink's logical path (never the canonical
                // ancestor target) so reconciliation preserves only this
                // cyclic subtree without wedging unrelated deletions.
                debug!(
                    "Skipping active ancestor directory (symlink cycle): {}",
                    dir.display()
                );
                result.excluded_prefixes.push(dir.to_path_buf());
                return EnterDirectory::Skip;
            }
            stack.push(TraversalStep::Exit(key));
            EnterDirectory::Proceed(permit)
        }
        Ok(None) => EnterDirectory::Proceed(permit),
        Err(true) => EnterDirectory::Break,
        Err(false) => EnterDirectory::Skip,
    }
}

async fn emit_dir_assets_if_complete(
    dir: &Path,
    mut tv_assets: DirTvAssets,
    sink: ScanEventSink<'_>,
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> bool {
    tv_assets.series_images.sort();
    tv_assets.season_images.sort();
    emby_core::concurrency::until_cancelled(
        cancel_rx,
        sink.send_dir_assets(ScannedDirAssets {
            dir: dir.to_path_buf(),
            series_nfo: tv_assets.series_nfo,
            series_images: tv_assets.series_images,
            season_nfo: tv_assets.season_nfo,
            season_images: tv_assets.season_images,
        }),
    )
    .await
    .unwrap_or(false)
}

fn push_recursive_subdirs(
    stack: &mut Vec<TraversalStep>,
    dir: &Path,
    depth: usize,
    recursive: bool,
    subdirs: Vec<PathBuf>,
) {
    if !recursive || subdirs.is_empty() {
        return;
    }
    if depth >= MAX_SCAN_DIRECTORY_DEPTH {
        debug!(
            depth,
            "Skipping subdirectories beyond max recursion depth: {}",
            dir.display()
        );
        return;
    }
    // Push subdirectories in reverse sorted order so stack.pop() visits them
    // in ascending alphabetical order, matching recursive traversal.
    for subdir in subdirs.into_iter().rev() {
        stack.push(TraversalStep::Enter {
            dir: subdir,
            depth: depth + 1,
        });
    }
}

/// Iterative depth-first directory traversal with active-ancestor cycle
/// detection (preserves deterministic sorted pre-order traversal without
/// heap-boxing recursive async frames or skipping non-cyclic sibling links).
#[allow(clippy::too_many_arguments)]
async fn scan_tree(
    root: &Path,
    recursive: bool,
    semaphore: &Arc<Semaphore>,
    result: &mut ScanResult,
    options: &ScanOptions,
    ignored_extensions: &HashSet<String>,
    sink: ScanEventSink<'_>,
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> bool {
    scan_tree_with(
        root,
        recursive,
        semaphore,
        result,
        options,
        ignored_extensions,
        sink,
        cancel_rx,
        FsDirStreamOpener,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn scan_tree_with(
    root: &Path,
    recursive: bool,
    semaphore: &Arc<Semaphore>,
    result: &mut ScanResult,
    options: &ScanOptions,
    ignored_extensions: &HashSet<String>,
    sink: ScanEventSink<'_>,
    cancel_rx: Option<&watch::Receiver<bool>>,
    mut opener: impl DirStreamOpener,
) -> bool {
    let mut stack = vec![TraversalStep::Enter {
        dir: root.to_path_buf(),
        depth: 0,
    }];
    let mut visited_dirs = HashSet::<VisitedDirKey>::new();

    while let Some(step) = stack.pop() {
        let (dir, depth) = match step {
            TraversalStep::Exit(key) => {
                visited_dirs.remove(&key);
                continue;
            }
            TraversalStep::Enter { dir, depth } => (dir, depth),
        };
        if is_cancelled(cancel_rx) {
            return false;
        }
        // A Blu-ray title is a package, not one movie per transport-stream segment.
        // Keep ordinary `STREAM` directories scannable. A canonical BDMV package
        // with one stream is unambiguous; packages with multiple streams need a
        // playlist-aware reader before a main title can be selected safely.
        let is_bdmv_stream = is_bdmv_stream_directory(&dir);

        let _permit = match enter_directory(
            &dir,
            depth,
            semaphore,
            &mut visited_dirs,
            &mut stack,
            result,
            cancel_rx,
        )
        .await
        {
            EnterDirectory::Proceed(permit) => permit,
            EnterDirectory::Skip => continue,
            EnterDirectory::Break => break,
            EnterDirectory::Abort => return false,
        };

        let timeouts_before = result.timed_out_directories.len();
        let incomplete_before = result.incomplete;
        let errors_before = result.errors.len();
        let collect_tv_assets = sink.collect_dir_assets();
        let Some(DirectoryFiles {
            media: mut media_files,
            companions: mut companion_files,
            mut subdirs,
            tv_assets,
        }) = read_directory_files(
            &dir,
            result,
            options,
            ignored_extensions,
            collect_tv_assets,
            cancel_rx,
            &mut opener,
        )
        .await
        else {
            if is_cancelled(cancel_rx) {
                return false;
            }
            if result.timed_out_directories.len() != timeouts_before {
                // Stop this target's stack, but let the caller scan sibling roots.
                break;
            }
            continue;
        };
        drop(_permit);
        if is_cancelled(cancel_rx) {
            return false;
        }

        media_files.sort_unstable();
        companion_files.sort_unstable();
        subdirs.sort_unstable();

        if is_bdmv_stream && media_files.len() != 1 {
            // Both multi-stream and empty `BDMV/STREAM` directories are
            // deterministically skipped; protect the `STREAM` prefix so
            // previously indexed single-stream items are not silently dropped.
            debug!(
                streams = media_files.len(),
                "Skipping ambiguous Blu-ray transport stream directory: {}",
                dir.display()
            );
            result.excluded_prefixes.push(dir);
            continue;
        }

        if collect_tv_assets
            && result.incomplete == incomplete_before
            && result.errors.len() == errors_before
            && !emit_dir_assets_if_complete(&dir, tv_assets, sink, cancel_rx).await
        {
            return false;
        }

        if !emit_discovered_directory_items(&dir, media_files, companion_files, sink, cancel_rx)
            .await
        {
            return false;
        }

        if recursive && depth >= MAX_SCAN_DIRECTORY_DEPTH && !subdirs.is_empty() {
            result.incomplete = true;
        }
        push_recursive_subdirs(&mut stack, &dir, depth, recursive, subdirs);
    }

    true
}

fn build_discovered_item(
    dir: &Path,
    media_path: PathBuf,
    companion_index: &CompanionIndex,
) -> DiscoveredItem {
    let stem = media_path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("");

    let normalized_stem = stem.to_ascii_lowercase();
    let episode = is_tv_episode_in_directory(dir, stem, companion_index);
    let (nfo_path, image_paths) = companion_index.file_metadata(&normalized_stem, episode, false);

    let subtitle_paths = companion_index.subtitles(stem);

    let file_name_lower = media_path
        .file_name()
        .and_then(|s| s.to_str())
        .map(str::to_ascii_lowercase)
        .unwrap_or_default();
    let mediainfo_sidecar_path = companion_index
        .mediainfo_by_file_name
        .get(&format!("{normalized_stem}-mediainfo.json"))
        .or_else(|| {
            companion_index
                .mediainfo_by_file_name
                .get(&format!("{normalized_stem}.mediainfo.json"))
        })
        .or_else(|| {
            (!file_name_lower.is_empty())
                .then(|| {
                    companion_index
                        .mediainfo_by_file_name
                        .get(&format!("{file_name_lower}-mediainfo.json"))
                })
                .flatten()
        })
        .cloned();

    debug!("Discovered: {}", media_path.display());
    DiscoveredItem {
        media_path,
        nfo_path,
        subtitle_paths,
        image_paths,
        mediainfo_sidecar_path,
    }
}

const DIRECTORY_IMAGE_STEMS: [&str; 14] = [
    "poster",
    "folder",
    "cover",
    "fanart",
    "backdrop",
    "background",
    "banner",
    "thumb",
    "landscape",
    "logo",
    "clearlogo",
    "disc",
    "art",
    "clearart",
];

/// Classify a lower-case artwork stem or a suffix after a media file name.
pub fn named_image_type(stem: &str) -> Option<&'static str> {
    if stem.starts_with("season") && stem.ends_with("-poster") {
        return Some("Primary");
    }
    let base = stem
        .trim_end_matches(|character: char| character.is_ascii_digit())
        .trim_end_matches(['-', '_', '.']);
    match base {
        "poster" | "folder" | "cover" | "tvshow" | "season" | "show" | "movie" | "default" => {
            Some("Primary")
        }
        "fanart" | "backdrop" | "background" | "extrafanart" => Some("Backdrop"),
        "logo" | "clearlogo" => Some("Logo"),
        "thumb" | "thumbnail" | "landscape" => Some("Thumb"),
        "banner" => Some("Banner"),
        "disc" | "discart" | "cdart" => Some("Disc"),
        "art" | "clearart" => Some("Art"),
        _ => None,
    }
}

/// TV folders additionally accept legacy TBN files, numbered backdrops
/// and season posters. Keep the scanner's existing folder-only policy.
pub fn is_tv_folder_artwork(path: &Path, item_type: &str) -> bool {
    let Some(ext) = path.extension().and_then(|ext| ext.to_str()) else {
        return false;
    };
    if !ext.eq_ignore_ascii_case("tbn")
        && (ext.eq_ignore_ascii_case("tiff") || !crate::formats::is_image_file(path))
    {
        return false;
    }
    let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
        return false;
    };
    let stem = stem.to_ascii_lowercase();
    (stem != "background" && DIRECTORY_IMAGE_STEMS.contains(&stem.as_str()))
        || matches!(
            stem.as_str(),
            "default" | "movie" | "show" | "extrafanart" | "discart"
        )
        || stem.starts_with("fanart")
        || stem.starts_with("backdrop")
        || (item_type.eq_ignore_ascii_case("Season")
            && stem.starts_with("season")
            && stem.contains("poster"))
}

fn is_tv_episode_in_directory(dir: &Path, media_stem: &str, companions: &CompanionIndex) -> bool {
    if companions.nfo_by_stem.contains_key("tvshow")
        || companions.nfo_by_stem.contains_key("season")
    {
        return true;
    }
    if companions.nfo_by_stem.contains_key("movie") {
        return false;
    }
    dir.file_name()
        .and_then(|name| name.to_str())
        .and_then(crate::naming::parse_season_directory)
        .is_some()
        || looks_like_episode_stem(media_stem)
}

fn looks_like_episode_stem(stem: &str) -> bool {
    static EPISODE_STEM_RE: LazyLock<Option<regex::Regex>> = LazyLock::new(|| {
        regex::Regex::new(
            r"(?ix)
                (?:^|[\s._(\[{-])s[0-9]{1,4}[\s._-]*e(?:p)?[0-9]{1,4}(?:e(?:p)?[0-9]{1,4})*(?:v[0-9]{1,2})?(?:$|[^a-z0-9])
                |第[\s._-]*[0-9一二三四五六七八九十百零〇两兩]+[\s._-]*[集话話回期]
            ",
        )
        .ok()
    });
    crate::provider_ids::x_episode_marker(stem).is_some()
        || EPISODE_STEM_RE.as_ref().is_some_and(|re| re.is_match(stem))
}

fn is_sample_media_path(path: &Path) -> bool {
    let dir_is_sample = path
        .parent()
        .and_then(|parent| parent.file_name())
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.eq_ignore_ascii_case("sample"));
    if dir_is_sample {
        return true;
    }
    let Some(stem) = path.file_stem().and_then(|stem| stem.to_str()) else {
        return false;
    };
    stem.split(|ch: char| !ch.is_alphanumeric())
        .any(|token| token.eq_ignore_ascii_case("sample"))
}

pub struct CompanionIndex {
    one_movie: bool,
    media_stems: HashSet<String>,
    nfo_by_stem: HashMap<String, PathBuf>,
    subtitles_by_stem: BTreeMap<String, Vec<PathBuf>>,
    images_by_stem: BTreeMap<String, Vec<PathBuf>>,
    mediainfo_by_file_name: HashMap<String, PathBuf>,
}

impl CompanionIndex {
    pub fn subtitles(&self, stem: &str) -> Vec<PathBuf> {
        let normalized_stem = stem.to_ascii_lowercase();
        let mut subtitle_paths = self
            .subtitles_by_stem
            .get(&normalized_stem)
            .cloned()
            .unwrap_or_default();
        subtitle_paths.extend(companions_with_prefix(
            &self.subtitles_by_stem,
            &normalized_stem,
            '.',
            |candidate, _| self.owns(&normalized_stem, candidate, &['.']),
        ));
        subtitle_paths.sort_unstable();
        subtitle_paths.dedup();
        subtitle_paths
    }

    pub fn for_directory(media: &[PathBuf], paths: Vec<PathBuf>) -> Self {
        let mut index = Self {
            one_movie: directory_contains_one_movie(media),
            media_stems: media
                .iter()
                .filter_map(|path| path.file_stem()?.to_str())
                .map(str::to_ascii_lowercase)
                .collect(),
            nfo_by_stem: HashMap::new(),
            subtitles_by_stem: BTreeMap::new(),
            images_by_stem: BTreeMap::new(),
            mediainfo_by_file_name: HashMap::new(),
        };
        for path in paths {
            if is_mediainfo_sidecar_file(&path) {
                if let Some(file_name) = path.file_name().and_then(|name| name.to_str()) {
                    index
                        .mediainfo_by_file_name
                        .entry(file_name.to_ascii_lowercase())
                        .or_insert(path);
                }
                continue;
            }
            let Some(stem) = path.file_stem().and_then(|stem| stem.to_str()) else {
                continue;
            };
            let stem = stem.to_ascii_lowercase();
            if is_nfo_file(&path) {
                index.nfo_by_stem.entry(stem).or_insert(path);
            } else if is_subtitle_file(&path) {
                index.subtitles_by_stem.entry(stem).or_default().push(path);
            } else if crate::formats::is_image_file(&path) {
                index.images_by_stem.entry(stem).or_default().push(path);
            }
        }
        index
    }

    /// A longer, real sibling stem wins over suffix parsing (Film vs Film.1080p).
    /// Equal stems across containers intentionally share the same companions.
    fn owns(&self, stem: &str, candidate: &str, separators: &[char]) -> bool {
        !self.media_stems.contains(candidate)
            && !candidate
                .rmatch_indices(separators)
                .take_while(|(at, _)| *at > stem.len())
                .any(|(at, _)| self.media_stems.contains(&candidate[..at]))
    }

    pub async fn folder_for(path: &Path) -> std::io::Result<Option<&Path>> {
        match traversal_io(TRAVERSAL_TIMEOUT, tokio::fs::metadata(path)).await {
            Ok(meta) if meta.is_dir() => Ok(Some(path)),
            Ok(_) => Ok(path.parent()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(err) => Err(err),
        }
    }

    pub async fn read(dir: &Path, options: &ScanOptions) -> std::io::Result<Self> {
        let entries = match traversal_io(TRAVERSAL_TIMEOUT, tokio::fs::read_dir(dir)).await {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Ok(Self::for_directory(&[], Vec::new()));
            }
            Err(e) => return Err(e),
        };
        let mut result = ScanResult::default();
        let files = read_directory_files_with(
            dir,
            &mut result,
            options,
            &normalized_ignored_extensions(options),
            false,
            TRAVERSAL_TIMEOUT,
            DirEntryStream::Fs(entries),
            None,
        )
        .await;
        if let Some(files) = files
            && result.errors.is_empty()
        {
            return Ok(Self::for_directory(&files.media, files.companions));
        }
        let kind = if result.timed_out_directories.is_empty() {
            std::io::ErrorKind::Other
        } else {
            std::io::ErrorKind::TimedOut
        };
        Err(std::io::Error::new(kind, result.errors.join("; ")))
    }

    pub fn nfo(&self, stem: &str) -> Option<PathBuf> {
        self.nfo_by_stem.get(&stem.to_ascii_lowercase()).cloned()
    }

    /// A folder NFO or poster belongs to the film, including all its versions.
    /// Episodes consume only companions named after the episode file.
    fn file_metadata(
        &self,
        stem: &str,
        episode: bool,
        manual: bool,
    ) -> (Option<PathBuf>, Vec<PathBuf>) {
        let shared = self.one_movie && !episode;
        let nfo = self
            .nfo(stem)
            .or_else(|| shared.then(|| self.nfo("movie")).flatten());
        (nfo, self.images_for(stem, shared, manual))
    }

    /// Manual refresh knows the stored type and additionally accepts custom image suffixes.
    pub fn refresh_metadata(&self, stem: &str, item_type: &str) -> (Option<PathBuf>, Vec<PathBuf>) {
        match item_type {
            "Series" => (self.nfo("tvshow"), self.images_for("", true, true)),
            "Season" => (self.nfo("season"), self.images_for("", true, true)),
            _ => self.file_metadata(&stem.to_ascii_lowercase(), item_type == "Episode", true),
        }
    }

    fn images_for(&self, stem: &str, shared: bool, manual: bool) -> Vec<PathBuf> {
        let mut paths = Vec::new();
        if !stem.is_empty() || !manual {
            paths.extend(self.images_by_stem.get(stem).into_iter().flatten().cloned());
            for separator in ['-', '.'] {
                paths.extend(companions_with_prefix(
                    &self.images_by_stem,
                    stem,
                    separator,
                    |candidate, suffix| {
                        (manual || is_image_sidecar_suffix(suffix))
                            && self.owns(stem, candidate, &['-', '.'])
                    },
                ));
            }
        }
        if shared {
            for (name, images) in &self.images_by_stem {
                let stem = name.as_str();
                if DIRECTORY_IMAGE_STEMS.contains(&stem)
                    || named_image_type(stem) == Some("Backdrop")
                    || (manual && matches!(stem, "tvshow" | "season" | "thumbnail"))
                {
                    paths.extend(images.iter().cloned());
                }
            }
        }
        paths.sort_unstable();
        paths.dedup();
        paths
    }
}

fn directory_contains_one_movie(media_files: &[PathBuf]) -> bool {
    use emby_core::media_name::{
        extract_provider_ids_from_text, is_movie_segment, movie_release_signature,
    };
    let [first, rest @ ..] = media_files else {
        return false;
    };
    if rest.is_empty() {
        return true;
    }
    // Never discard a conflicting year, provider tag or part number when
    // deciding whether the directory poster may be applied to every file.
    let identity = |path: &Path| {
        let stem = path.file_stem()?.to_str()?;
        if is_movie_segment(stem) {
            return None;
        }
        let signature = movie_release_signature(stem);
        (!signature.0.is_empty()).then(|| (signature, extract_provider_ids_from_text(stem)))
    };
    let Some(expected) = identity(first) else {
        return false;
    };
    rest.iter()
        .all(|file| identity(file).as_ref() == Some(&expected))
}

fn companions_with_prefix<F>(
    index: &BTreeMap<String, Vec<PathBuf>>,
    media_stem: &str,
    separator: char,
    suffix_matches: F,
) -> Vec<PathBuf>
where
    F: Fn(&str, &str) -> bool,
{
    let prefix = format!("{media_stem}{separator}");
    index
        .range(prefix.clone()..)
        .take_while(|(stem, _)| stem.starts_with(&prefix))
        .filter(|(stem, _)| suffix_matches(stem, &stem[prefix.len()..]))
        .flat_map(|(_, paths)| paths.iter().cloned())
        .collect()
}

fn is_image_sidecar_suffix(suffix: &str) -> bool {
    DIRECTORY_IMAGE_STEMS.iter().any(|stem| {
        suffix == *stem
            || suffix
                .strip_prefix(stem)
                .map(|number| number.trim_start_matches(['-', '_', '.']))
                .is_some_and(|number| {
                    !number.is_empty() && number.bytes().all(|b| b.is_ascii_digit())
                })
    })
}

fn normalized_ignored_extensions(options: &ScanOptions) -> HashSet<String> {
    options
        .ignore_extensions
        .iter()
        .map(|extension| {
            extension
                .trim()
                .trim_start_matches('.')
                .to_ascii_lowercase()
        })
        .filter(|extension| !extension.is_empty())
        .collect()
}

pub(crate) fn is_bdmv_stream_directory(path: &Path) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.eq_ignore_ascii_case("stream"))
        && path
            .parent()
            .and_then(Path::file_name)
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.eq_ignore_ascii_case("bdmv"))
}

/// Returns true if the path is a hidden file/directory (starts with '.').
fn is_hidden(path: &Path) -> bool {
    path.file_name()
        .and_then(|n| n.to_str())
        .map(|n| n.starts_with('.'))
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reconciliation_preserves_files_excluded_by_scan_options() {
        let options = ScanOptions {
            ignore_hidden: true,
            ignore_extensions: vec![" .mp4 ".into()],
            sample_ignore_size: 10,
        };
        for path in [
            "/lib/.hidden/a.mkv",
            "/lib/b.MP4",
            "/lib/sample.mkv",
            "/lib/../x.mkv",
            "/other/a.mkv",
        ] {
            assert!(
                !options.covers_media_path(Path::new("/lib"), Path::new(path)),
                "{path}"
            );
        }
        assert!(options.covers_media_path(Path::new("/lib"), Path::new("/lib/title.mkv")));
    }

    #[test]
    fn shared_movie_companions_require_one_release_for_scan_and_refresh() {
        for (first, second, shared) in [
            ("Dune (2021) - 1080p", "Dune (2021) - 4K", true),
            ("Dune (2021)", "Dune (1984)", false),
            ("Film.1080p {tmdb-1}", "Film.2160p {tmdb-2}", false),
            ("Movie.Part1", "Movie.Part2", false),
            ("Film.1080p", "Different.2160p", false),
        ] {
            let media = [first, second].map(|stem| PathBuf::from(format!("{stem}.mkv")));
            let index = CompanionIndex::for_directory(
                &media,
                vec!["movie.nfo".into(), "poster.jpg".into()],
            );
            for (path, stem) in media.into_iter().zip([first, second]) {
                let scanned = build_discovered_item(Path::new("."), path, &index);
                let refreshed = index.refresh_metadata(stem, "Movie");
                assert_eq!(refreshed.0.is_some(), shared, "{stem}");
                assert_eq!(!refreshed.1.is_empty(), shared, "{stem}");
                assert_eq!((scanned.nfo_path, scanned.image_paths), refreshed, "{stem}");
            }
        }
    }

    #[test]
    fn numbered_backdrops_follow_the_same_movie_boundary_as_folder_posters() {
        for (other, shared) in [("Dune (2021) - 4K", true), ("Dune (1984)", false)] {
            let first = "Dune (2021) - 1080p";
            let media = [first, other].map(|stem| PathBuf::from(format!("{stem}.mkv")));
            let first_only = PathBuf::from(format!("{first}-fanart-2.jpg"));
            let folder = ["fanart.jpg", "fanart1.jpg", "backdrop_2.png"].map(PathBuf::from);
            let mut images = folder.to_vec();
            images.push(first_only.clone());
            let index = CompanionIndex::for_directory(&media, images);
            for (path, stem) in media.into_iter().zip([first, other]) {
                let scanned = build_discovered_item(Path::new("."), path, &index).image_paths;
                assert_eq!(scanned, index.refresh_metadata(stem, "Movie").1);
                assert_eq!(scanned.contains(&first_only), stem == first);
                for image in &folder {
                    assert_eq!(scanned.contains(image), shared, "{stem}: {image:?}");
                }
            }
        }
    }

    #[test]
    fn hidden_detection() {
        assert!(is_hidden(Path::new("/media/.hidden")));
        assert!(!is_hidden(Path::new("/media/movie")));
        assert!(!is_hidden(Path::new("/media/movie.mkv")));
    }

    #[test]
    fn manual_refresh_keeps_episode_artwork_separate_from_shared_folder_art() {
        let index = CompanionIndex::for_directory(
            &[PathBuf::from("ep01.mkv")],
            [
                "EP01.NFO",
                "EP01.custom.jpg",
                "ep010.jpg",
                "folder.png",
                "tvshow.nfo",
            ]
            .into_iter()
            .map(PathBuf::from)
            .collect(),
        );
        assert_eq!(index.nfo("ep01"), Some(PathBuf::from("EP01.NFO")));
        assert_eq!(index.nfo("ep02"), None);
        assert_eq!(
            index.refresh_metadata("ep01", "Episode").1,
            [PathBuf::from("EP01.custom.jpg")]
        );
        assert_eq!(
            index.refresh_metadata("", "Series").1,
            [PathBuf::from("folder.png")]
        );
        let poster = Path::new("Season01-poster.tbn");
        assert!(is_tv_folder_artwork(poster, "Season"));
        assert!(!is_tv_folder_artwork(poster, "Series"));
    }

    #[test]
    fn longest_existing_media_stem_owns_companions() {
        let media = ["Movie.mkv", "Movie.mp4", "movie.1080p.mkv"].map(PathBuf::from);
        let index = CompanionIndex::for_directory(
            &media,
            [
                "Movie.en.srt",
                "Movie.1080P.zh.srt",
                "movie.1080p.jpg",
                "movie.1080p-poster.jpg",
            ]
            .map(PathBuf::from)
            .to_vec(),
        );
        for (idx, path) in media.into_iter().enumerate() {
            let item = build_discovered_item(Path::new("."), path, &index);
            assert_eq!(
                item.subtitle_paths,
                [PathBuf::from(if idx == 2 {
                    "Movie.1080P.zh.srt"
                } else {
                    "Movie.en.srt"
                })]
            );
            assert_eq!(item.image_paths.len(), if idx == 2 { 2 } else { 0 });
        }
        assert!(index.refresh_metadata("Movie", "Movie").1.is_empty());
    }

    #[test]
    fn subtitle_companion_matching_is_case_insensitive_and_boundary_aware() {
        let index = CompanionIndex::for_directory(
            &[],
            [
                "movie.en.srt",
                "电影.zh-CN.srt",
                "Movie 2.en.srt",
                "MovieExtra.srt",
            ]
            .map(PathBuf::from)
            .to_vec(),
        );
        for (media, expected) in [
            ("Movie.mkv", "movie.en.srt"),
            ("电影.mkv", "电影.zh-CN.srt"),
        ] {
            let item = build_discovered_item(Path::new("."), media.into(), &index);
            assert_eq!(item.subtitle_paths, [PathBuf::from(expected)]);
        }
    }

    #[tokio::test]
    async fn incomplete_directory_listing_discards_partial_entries() -> std::io::Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path();
        tokio::fs::write(root.join("Movie.mkv"), b"video").await?;

        for timeout in [false, true] {
            let mut entries = tokio::fs::read_dir(root).await?;
            let movie = entries.next_entry().await?;
            let mut result = ScanResult::default();
            // The listing fails before a matching subtitle could be discovered.
            let mut scripted = Vec::new();
            if let Some(entry) = movie {
                scripted.push(ScriptedDirItem::Entry(entry));
            }
            scripted.push(if timeout {
                ScriptedDirItem::Hang
            } else {
                ScriptedDirItem::Error(std::io::Error::other("interrupted directory listing"))
            });
            let batch = tokio::time::timeout(
                Duration::from_secs(1),
                read_directory_files_with(
                    root,
                    &mut result,
                    &ScanOptions::default(),
                    &HashSet::new(),
                    false,
                    Duration::from_millis(10),
                    DirEntryStream::Scripted(scripted.into_iter()),
                    None,
                ),
            )
            .await
            .expect("directory enumeration did not stop after the failed entry");

            assert_eq!(result.total_files_scanned, 1);
            assert_eq!(result.errors.len(), 1, "{:?}", result.errors);
            assert!(batch.is_none(), "partial batch escaped (timeout={timeout})");
            assert_eq!(!result.timed_out_directories.is_empty(), timeout);
        }
        Ok(())
    }

    #[tokio::test]
    async fn directory_movie_nfo_is_shared_by_multiple_versions() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();
        let movie_nfo = root.join("movie.nfo");
        std::fs::write(&movie_nfo, "<movie />").unwrap();
        std::fs::write(root.join("Train.to.Busan.2016.1080p.mkv"), "").unwrap();
        std::fs::write(root.join("Train.to.Busan.2016.2160p.mkv"), "").unwrap();

        let result = scan_directory(root, Arc::new(Semaphore::new(4)), &ScanOptions::default())
            .await
            .unwrap();

        assert_eq!(result.items.len(), 2);
        assert!(
            result
                .items
                .iter()
                .all(|item| item.nfo_path.as_deref() == Some(movie_nfo.as_path()))
        );
    }

    #[tokio::test]
    async fn directory_movie_nfo_is_not_shared_by_unrelated_flat_movies() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();
        std::fs::write(root.join("movie.nfo"), "<movie />").unwrap();
        std::fs::write(root.join("First.Movie.2020.1080p.mkv"), "").unwrap();
        std::fs::write(root.join("Second.Movie.2021.2160p.mkv"), "").unwrap();

        let result = scan_directory(root, Arc::new(Semaphore::new(2)), &ScanOptions::default())
            .await
            .unwrap();

        assert!(result.items.iter().all(|item| item.nfo_path.is_none()));
    }

    #[tokio::test]
    async fn streaming_scan_delivers_items_without_retaining_result_items() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path().to_path_buf();
        std::fs::write(root.join("One.mkv"), "").unwrap();
        std::fs::write(root.join("Two.mkv"), "").unwrap();

        let (sender, mut receiver) = mpsc::channel(1);
        let targets = vec![ScanTarget::RecursiveDir(root)];
        let task = tokio::spawn(async move {
            scan_targets_stream_with_options_cancelable(
                &targets,
                Arc::new(Semaphore::new(2)),
                &ScanOptions::default(),
                &sender,
                None,
            )
            .await
            .unwrap()
        });
        let mut discovered = Vec::new();
        while let Some(item) = receiver.recv().await {
            discovered.push(item.media_path);
        }
        let result = task.await.unwrap();

        discovered.sort();
        assert_eq!(discovered.len(), 2);
        assert!(result.items.is_empty());
        assert_eq!(result.errors, Vec::<String>::new());
    }

    #[tokio::test]
    async fn streaming_scan_stops_when_the_consumer_is_gone() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path().join("first");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(root.join("One.mkv"), "").unwrap();
        let missing_second_root = temp_dir.path().join("missing");
        let (sender, receiver) = mpsc::channel(1);
        drop(receiver);

        let result = scan_targets_stream_with_options_cancelable(
            &[
                ScanTarget::RecursiveDir(root),
                ScanTarget::RecursiveDir(missing_second_root),
            ],
            Arc::new(Semaphore::new(2)),
            &ScanOptions::default(),
            &sender,
            None,
        )
        .await
        .unwrap();

        assert!(result.errors.is_empty());
    }

    #[tokio::test]
    async fn recognizes_named_sidecar_images_and_normalized_ignored_extensions() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();
        let poster = root.join("Movie-poster.jpg");
        let fanart = root.join("Movie.fanart-1.png");
        std::fs::write(root.join("Movie.mkv"), "").unwrap();
        std::fs::write(root.join("Ignored.ISO"), "").unwrap();
        std::fs::write(&poster, "image").unwrap();
        std::fs::write(&fanart, "image").unwrap();

        let result = scan_directory(
            root,
            Arc::new(Semaphore::new(2)),
            &ScanOptions {
                ignore_extensions: vec![" .Iso ".into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();

        assert_eq!(result.items.len(), 1);
        assert_eq!(result.items[0].media_path, root.join("Movie.mkv"));
        let mut expected_images = vec![fanart, poster];
        expected_images.sort_unstable();
        assert_eq!(result.items[0].image_paths, expected_images);
    }

    #[tokio::test]
    async fn same_name_nfo_takes_precedence_over_directory_movie_nfo() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();
        let movie_nfo = root.join("movie.nfo");
        let release_nfo = root.join("Iron.Man.3.1080p.nfo");
        std::fs::write(&movie_nfo, "<movie />").unwrap();
        std::fs::write(&release_nfo, "<movie><title>Specific</title></movie>").unwrap();
        std::fs::write(root.join("Iron.Man.3.1080p.mkv"), "").unwrap();
        std::fs::write(root.join("Iron.Man.3.2160p.mkv"), "").unwrap();

        let result = scan_directory(root, Arc::new(Semaphore::new(4)), &ScanOptions::default())
            .await
            .unwrap();
        let item_by_name = |name: &str| {
            result
                .items
                .iter()
                .find(|item| item.media_path.file_name().is_some_and(|file| file == name))
                .unwrap()
        };

        assert_eq!(
            item_by_name("Iron.Man.3.1080p.mkv").nfo_path.as_deref(),
            Some(release_nfo.as_path())
        );
        assert_eq!(
            item_by_name("Iron.Man.3.2160p.mkv").nfo_path.as_deref(),
            Some(movie_nfo.as_path())
        );
    }

    #[tokio::test]
    async fn show_level_nfo_is_not_applied_to_multiple_episodes() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();
        std::fs::write(root.join("tvshow.nfo"), "<tvshow />").unwrap();
        std::fs::write(root.join("Example.S01E01.mkv"), "").unwrap();
        std::fs::write(root.join("Example.S01E02.mkv"), "").unwrap();

        let result = scan_directory(root, Arc::new(Semaphore::new(4)), &ScanOptions::default())
            .await
            .unwrap();

        assert!(result.items.iter().all(|item| item.nfo_path.is_none()));
    }

    #[tokio::test]
    async fn skips_bdmv_stream_segments_without_affecting_other_media_paths() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();
        let bdmv_stream = root.join("BdMv").join("sTrEaM");
        let ordinary_stream = root.join("extras").join("STREAM");
        std::fs::create_dir_all(&bdmv_stream).unwrap();
        std::fs::create_dir_all(&ordinary_stream).unwrap();

        std::fs::write(bdmv_stream.join("00000.strm"), "remote segment").unwrap();
        std::fs::write(bdmv_stream.join("00001.m2ts"), "segment").unwrap();
        std::fs::write(root.join("Movie.iso"), "disc image").unwrap();
        std::fs::write(root.join("Feature.m2ts"), "standalone transport stream").unwrap();
        std::fs::write(ordinary_stream.join("clip.strm"), "ordinary stream").unwrap();

        let result = scan_directory(root, Arc::new(Semaphore::new(4)), &ScanOptions::default())
            .await
            .unwrap();
        let paths = result
            .items
            .iter()
            .map(|item| item.media_path.strip_prefix(root).unwrap().to_path_buf())
            .collect::<Vec<_>>();

        assert_eq!(paths.len(), 3);
        assert!(paths.contains(&PathBuf::from("Movie.iso")));
        assert!(paths.contains(&PathBuf::from("Feature.m2ts")));
        assert!(paths.contains(&PathBuf::from("extras/STREAM/clip.strm")));
        assert!(paths.iter().all(|path| !path.starts_with("BdMv/sTrEaM")));
    }

    #[tokio::test]
    async fn ignores_small_sample_videos_without_touching_full_movies_or_strm() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();
        std::fs::create_dir_all(root.join("Sample")).unwrap();
        std::fs::write(root.join("Movie.2024.1080p.mkv"), vec![0u8; 2048]).unwrap();
        std::fs::write(root.join("Movie.2024.SAMPLE.mkv"), vec![0u8; 512]).unwrap();
        std::fs::write(root.join("Sample").join("preview.mp4"), vec![0u8; 512]).unwrap();
        std::fs::write(root.join("The.Sampler.2024.mkv"), vec![0u8; 512]).unwrap();
        std::fs::write(root.join("Movie.sample.strm"), "https://example.test/v.mp4").unwrap();

        let opts = ScanOptions {
            sample_ignore_size: 1024,
            ..Default::default()
        };
        let result = scan_directory(root, Arc::new(Semaphore::new(4)), &opts)
            .await
            .unwrap();
        let names = result
            .items
            .iter()
            .map(|item| {
                item.media_path
                    .file_name()
                    .unwrap()
                    .to_string_lossy()
                    .to_string()
            })
            .collect::<Vec<_>>();

        assert!(names.contains(&"Movie.2024.1080p.mkv".to_string()));
        assert!(names.contains(&"The.Sampler.2024.mkv".to_string()));
        assert!(names.contains(&"Movie.sample.strm".to_string()));
        assert!(!names.contains(&"Movie.2024.SAMPLE.mkv".to_string()));
        assert!(!names.contains(&"preview.mp4".to_string()));
    }

    #[tokio::test]
    async fn discovers_an_unambiguous_single_stream_bdmv_package() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();
        let bdmv_stream = root.join("BDMV").join("STREAM");
        std::fs::create_dir_all(&bdmv_stream).unwrap();
        std::fs::write(
            bdmv_stream.join("00800.strm"),
            "https://example.test/main.m2ts",
        )
        .unwrap();

        let result = scan_directory(root, Arc::new(Semaphore::new(2)), &ScanOptions::default())
            .await
            .unwrap();

        assert_eq!(result.items.len(), 1);
        assert_eq!(result.items[0].media_path, bdmv_stream.join("00800.strm"));
    }

    #[tokio::test]
    async fn single_episode_does_not_bind_tvshow_or_season_nfo_and_multiversion_movie_shares_folder_artwork()
     {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();

        // Single-episode TV season dir with tvshow.nfo and season.nfo
        let tv_dir = root.join("Show").join("Season 01");
        std::fs::create_dir_all(&tv_dir).unwrap();
        std::fs::write(tv_dir.join("Show.S01E01.mkv"), vec![0u8; 4096]).unwrap();
        std::fs::write(tv_dir.join("tvshow.nfo"), "<tvshow/>").unwrap();
        std::fs::write(tv_dir.join("season.nfo"), "<season/>").unwrap();

        // Multi-version movie folder with shared poster.jpg
        let mv_dir = root.join("Dune (2021)");
        std::fs::create_dir_all(&mv_dir).unwrap();
        std::fs::write(mv_dir.join("Dune (2021) - 1080p.mkv"), vec![0u8; 4096]).unwrap();
        std::fs::write(mv_dir.join("Dune (2021) - 4K.mkv"), vec![0u8; 4096]).unwrap();
        std::fs::write(mv_dir.join("poster.jpg"), vec![0xff, 0xd8, 0xff, 0xe0]).unwrap();

        let result = scan_directory(root, Arc::new(Semaphore::new(4)), &ScanOptions::default())
            .await
            .unwrap();
        let ep = result
            .items
            .iter()
            .find(|i| i.media_path.ends_with("Show.S01E01.mkv"))
            .unwrap();
        assert_eq!(
            ep.nfo_path, None,
            "Single-episode TV folder must NEVER attach tvshow.nfo or season.nfo to an episode"
        );

        let mv_items: Vec<_> = result
            .items
            .iter()
            .filter(|i| i.media_path.parent() == Some(mv_dir.as_path()))
            .collect();
        assert_eq!(mv_items.len(), 2);
        for mv in mv_items {
            assert!(
                mv.image_paths.iter().any(|p| p.ends_with("poster.jpg")),
                "Multi-version movie folder must share folder-level poster.jpg, got {:?}",
                mv.image_paths
            );
        }
    }

    #[tokio::test]
    async fn shallow_dir_target_discovers_root_files_without_recursing_into_subdirectories() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();
        std::fs::write(root.join("RootMovie.mkv"), vec![0u8; 4096]).unwrap();
        let nested = root.join("NestedMovie");
        std::fs::create_dir_all(&nested).unwrap();
        std::fs::write(nested.join("NestedMovie.mkv"), vec![0u8; 4096]).unwrap();

        let (tx, mut rx) = mpsc::channel(16);
        let _ = scan_targets_stream_with_options_cancelable(
            &[ScanTarget::ShallowDir(root.to_path_buf())],
            Arc::new(Semaphore::new(4)),
            &ScanOptions::default(),
            &tx,
            None,
        )
        .await
        .unwrap();
        drop(tx);

        let mut discovered = Vec::new();
        while let Some(item) = rx.recv().await {
            discovered.push(item.media_path);
        }
        assert_eq!(discovered, vec![root.join("RootMovie.mkv")]);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn follows_symlinked_subdirectories_and_breaks_symlink_cycles() {
        let temp_dir = tempfile::tempdir().unwrap();
        let library_root = temp_dir.path().join("library");
        let external_nas = temp_dir.path().join("nas_volume").join("SciFi");
        std::fs::create_dir_all(&library_root).unwrap();
        std::fs::create_dir_all(&external_nas).unwrap();
        let nas_movie = external_nas.join("Interstellar (2014).mkv");
        std::fs::write(&nas_movie, b"video").unwrap();

        // Symlinked subdirectory into external volume + cycle back to library root + dangling symlink
        let linked_subdir = library_root.join("MountedSciFi");
        std::os::unix::fs::symlink(&external_nas, &linked_subdir).unwrap();
        std::os::unix::fs::symlink(&library_root, external_nas.join("cycle_back_to_root")).unwrap();
        std::os::unix::fs::symlink(
            temp_dir.path().join("nonexistent_target"),
            library_root.join("dangling_link"),
        )
        .unwrap();

        let result = scan_directory(
            &library_root,
            Arc::new(Semaphore::new(4)),
            &ScanOptions::default(),
        )
        .await
        .unwrap();

        assert!(result.errors.is_empty(), "errors: {:?}", result.errors);
        assert_eq!(result.items.len(), 1);
        assert_eq!(
            result.items[0].media_path,
            linked_subdir.join("Interstellar (2014).mkv")
        );
    }

    #[tokio::test]
    async fn transient_not_found_entry_does_not_abort_directory_scan() -> std::io::Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path();
        let keep_movie = root.join("KeepMovie.mkv");
        let keep_sub = root.join("KeepMovie.zh.srt");
        let temp_part = root.join("Transient.mkv");
        tokio::fs::write(&keep_movie, b"video").await?;
        tokio::fs::write(&keep_sub, b"1\n00:00:01,000 --> 00:00:02,000\nHi\n").await?;
        tokio::fs::write(&temp_part, b"part").await?;

        let mut entries = tokio::fs::read_dir(root).await?;
        let mut collected = Vec::new();
        while let Some(entry) = entries.next_entry().await? {
            collected.push(entry);
        }
        // Unlink the transient file after readdir snapshot and also inject a NotFound from next_entry.
        tokio::fs::remove_file(&temp_part).await?;

        let mut scripted = vec![ScriptedDirItem::Error(std::io::Error::from(
            std::io::ErrorKind::NotFound,
        ))];
        scripted.extend(collected.into_iter().map(ScriptedDirItem::Entry));
        let mut result = ScanResult::default();
        let batch = read_directory_files_with(
            root,
            &mut result,
            &ScanOptions {
                sample_ignore_size: 1024,
                ..Default::default()
            },
            &HashSet::new(),
            false,
            Duration::from_secs(1),
            DirEntryStream::Scripted(scripted.into_iter()),
            None,
        )
        .await
        .expect("transient NotFound must not abort directory listing");
        assert!(
            result.incomplete,
            "vanished entries cannot authorize scoped deletion"
        );

        assert!(result.errors.is_empty(), "{:?}", result.errors);
        assert!(batch.media.contains(&keep_movie));
        assert!(batch.companions.contains(&keep_sub));
        Ok(())
    }

    #[tokio::test]
    async fn single_episode_in_season_folder_never_inherits_directory_poster_as_primary() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();
        let season_dir = root.join("Severance (2022)").join("Season 01");
        std::fs::create_dir_all(&season_dir).unwrap();
        std::fs::write(season_dir.join("Severance.S01E01.mkv"), b"video").unwrap();
        std::fs::write(season_dir.join("poster.jpg"), b"season-2x3-poster").unwrap();
        std::fs::write(season_dir.join("fanart.jpg"), b"season-backdrop").unwrap();
        let ep_thumb = season_dir.join("Severance.S01E01-thumb.jpg");
        std::fs::write(&ep_thumb, b"episode-16x9-still").unwrap();

        // Also check flat single-episode folder without "Season 01" name
        let flat_show_dir = root.join("MiniSeries");
        std::fs::create_dir_all(&flat_show_dir).unwrap();
        std::fs::write(flat_show_dir.join("MiniSeries.S01E01.mkv"), b"video").unwrap();
        std::fs::write(flat_show_dir.join("poster.jpg"), b"show-2x3-poster").unwrap();

        let result = scan_directory(root, Arc::new(Semaphore::new(4)), &ScanOptions::default())
            .await
            .unwrap();
        assert_eq!(result.items.len(), 2);

        let s01e01 = result
            .items
            .iter()
            .find(|item| item.media_path.ends_with("Severance.S01E01.mkv"))
            .unwrap();
        assert_eq!(
            s01e01.image_paths,
            vec![ep_thumb],
            "Episode must keep its own -thumb sidecar but never inherit Season poster.jpg/fanart.jpg"
        );

        let flat_ep = result
            .items
            .iter()
            .find(|item| item.media_path.ends_with("MiniSeries.S01E01.mkv"))
            .unwrap();
        assert!(
            flat_ep.image_paths.is_empty(),
            "Single S01E01 episode in show folder must not inherit show poster.jpg, got {:?}",
            flat_ep.image_paths
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn ancestor_cycle_detection_allows_non_cyclic_sibling_symlinks_and_caps_depth() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path().join("library");
        let shared = temp_dir.path().join("external_shared");
        std::fs::create_dir_all(root.join("branch_a")).unwrap();
        std::fs::create_dir_all(root.join("branch_b")).unwrap();
        std::fs::create_dir_all(&shared).unwrap();
        std::fs::write(shared.join("SharedMovie.mkv"), b"video").unwrap();

        // Both sibling branches link to the same external folder (DAG, not an ancestor cycle).
        std::os::unix::fs::symlink(&shared, root.join("branch_a").join("linked")).unwrap();
        std::os::unix::fs::symlink(&shared, root.join("branch_b").join("linked")).unwrap();

        // Also build a chain deeper than MAX_SCAN_DIRECTORY_DEPTH to verify ceiling enforcement.
        let mut cursor = root.join("deep");
        for idx in 0..=(MAX_SCAN_DIRECTORY_DEPTH + 4) {
            cursor = cursor.join(format!("d{idx}"));
        }
        std::fs::create_dir_all(&cursor).unwrap();
        std::fs::write(cursor.join("TooDeep.mkv"), b"video").unwrap();

        let result = scan_directory(&root, Arc::new(Semaphore::new(4)), &ScanOptions::default())
            .await
            .unwrap();
        assert!(result.errors.is_empty(), "{:?}", result.errors);
        let discovered: Vec<PathBuf> = result.items.into_iter().map(|i| i.media_path).collect();
        assert!(
            discovered.contains(&root.join("branch_a/linked/SharedMovie.mkv"))
                && discovered.contains(&root.join("branch_b/linked/SharedMovie.mkv")),
            "non-cyclic sibling symlinks must both be discovered: {discovered:?}"
        );
        assert!(
            discovered.iter().all(|p| !p.ends_with("TooDeep.mkv")),
            "files beyond MAX_SCAN_DIRECTORY_DEPTH must be skipped: {discovered:?}"
        );
    }

    #[tokio::test]
    async fn s_prefixed_movie_folders_and_movie_nfo_directories_inherit_folder_poster() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();

        // 1. Movie folder starting with "S-21 ..." without movie.nfo must not be treated as a season.
        let s21_dir = root.join("S-21 The Khmer Rouge Killing Machine (2003)");
        std::fs::create_dir_all(&s21_dir).unwrap();
        std::fs::write(
            s21_dir.join("S-21 The Khmer Rouge Killing Machine (2003).mkv"),
            b"video",
        )
        .unwrap();
        let s21_poster = s21_dir.join("poster.jpg");
        std::fs::write(&s21_poster, b"poster").unwrap();

        // 2. Folder explicitly marked with movie.nfo (and no tvshow/season.nfo) inherits poster.jpg.
        let explicit_movie_dir = root.join("Season of the Witch (2011)");
        std::fs::create_dir_all(&explicit_movie_dir).unwrap();
        std::fs::write(explicit_movie_dir.join("1x1_feature.mkv"), b"video").unwrap();
        std::fs::write(explicit_movie_dir.join("movie.nfo"), b"<movie/>").unwrap();
        let explicit_poster = explicit_movie_dir.join("poster.jpg");
        std::fs::write(&explicit_poster, b"poster").unwrap();

        // 3. Compact "S01" season directory still acts as TV season folder (does not attach poster.jpg).
        let s01_dir = root.join("Show").join("S01");
        std::fs::create_dir_all(&s01_dir).unwrap();
        std::fs::write(s01_dir.join("01 - Pilot.mkv"), b"video").unwrap();
        std::fs::write(s01_dir.join("poster.jpg"), b"season-poster").unwrap();

        let result = scan_directory(root, Arc::new(Semaphore::new(4)), &ScanOptions::default())
            .await
            .unwrap();
        let s21 = result
            .items
            .iter()
            .find(|i| i.media_path.parent() == Some(s21_dir.as_path()))
            .unwrap();
        assert_eq!(s21.image_paths, vec![s21_poster]);

        let explicit = result
            .items
            .iter()
            .find(|i| i.media_path.parent() == Some(explicit_movie_dir.as_path()))
            .unwrap();
        assert_eq!(explicit.image_paths, vec![explicit_poster]);

        let ep = result
            .items
            .iter()
            .find(|i| i.media_path.parent() == Some(s01_dir.as_path()))
            .unwrap();
        assert!(ep.image_paths.is_empty());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn non_not_found_symlink_and_subdir_io_errors_are_counted_without_dropping_readable_siblings()
     {
        use std::os::unix::fs::PermissionsExt;

        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path().join("library");
        std::fs::create_dir_all(&root).unwrap();
        let readable_movie = root.join("Readable (2024).mkv");
        std::fs::write(&readable_movie, b"video").unwrap();

        // 1. Dangling symlink (`ErrorKind::NotFound`) must still be silently skipped.
        std::os::unix::fs::symlink(
            temp_dir.path().join("missing_target.mkv"),
            root.join("dangling.mkv"),
        )
        .unwrap();

        // 2. Non-NotFound symlink I/O error (`ENOTDIR` via regular-file parent, works even as root).
        let regular_file = temp_dir.path().join("not_a_dir");
        std::fs::write(&regular_file, b"file").unwrap();
        std::os::unix::fs::symlink(
            regular_file.join("Child.mkv"),
            root.join("broken_mount_symlink.mkv"),
        )
        .unwrap();

        // 3. Self-referential symlink (`ELOOP`, non-NotFound) must also increment `result.errors`.
        let loop_link = root.join("self_loop_dir");
        std::os::unix::fs::symlink(&loop_link, &loop_link).unwrap();

        // 4. Optional `PermissionDenied` target parent when running as non-root.
        let locked_parent = temp_dir.path().join("locked_mount");
        let locked_sub = locked_parent.join("Movies");
        std::fs::create_dir_all(&locked_sub).unwrap();
        std::fs::write(locked_sub.join("HiddenByPerms.mkv"), b"video").unwrap();
        let perm_link = root.join("inaccessible_nas");
        std::os::unix::fs::symlink(&locked_sub, &perm_link).unwrap();
        std::fs::set_permissions(&locked_parent, std::fs::Permissions::from_mode(0o000)).unwrap();
        let perm_denied_active = std::fs::metadata(&perm_link).is_err();

        let result = scan_directory(&root, Arc::new(Semaphore::new(4)), &ScanOptions::default())
            .await
            .unwrap();

        // Restore permissions so `temp_dir` cleans up cleanly on drop.
        let _ = std::fs::set_permissions(&locked_parent, std::fs::Permissions::from_mode(0o755));

        let expected_min_errors = if perm_denied_active { 3 } else { 2 };
        assert!(
            result.errors.len() >= expected_min_errors,
            "expected at least {expected_min_errors} recorded scan errors, got {:?}",
            result.errors
        );
        assert!(
            result
                .items
                .iter()
                .any(|item| item.media_path == readable_movie),
            "readable sibling movie in the same directory must still be discovered"
        );
    }

    #[test]
    fn episode_stem_detection_accepts_chained_multi_episode_and_version_suffixes() {
        for stem in [
            "Show.S01E01E02",
            "Show.S01E01E02E03.1080p",
            "Show.S01E01v2",
            "Show.S01E01V12.WEB-DL",
            "Show.S01E01E02v2",
            "Show.S01E01-S01E02",
        ] {
            assert!(looks_like_episode_stem(stem), "{stem}");
            let media = PathBuf::from(format!("{stem}.mkv"));
            let index = CompanionIndex::for_directory(
                std::slice::from_ref(&media),
                vec![PathBuf::from("poster.jpg")],
            );
            let item = build_discovered_item(Path::new("/tv/Show"), media, &index);
            assert!(
                item.image_paths.is_empty(),
                "{stem} must be classified as an episode and not inherit folder poster"
            );
        }
        for non_episode in ["Show.S01E01abc", "Show.S01E01v2abc", "Movie.2024.1080p"] {
            assert!(!looks_like_episode_stem(non_episode), "{non_episode}");
        }
    }

    #[tokio::test]
    async fn bdmv_multi_and_empty_stream_dirs_record_excluded_prefixes_without_incomplete() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();
        let multi = root.join("Multi").join("BDMV").join("STREAM");
        let empty = root.join("Empty").join("BDMV").join("STREAM");
        std::fs::create_dir_all(&multi).unwrap();
        std::fs::create_dir_all(&empty).unwrap();
        std::fs::write(multi.join("00001.m2ts"), b"a").unwrap();
        std::fs::write(multi.join("00002.m2ts"), b"b").unwrap();
        std::fs::write(root.join("Movie.mkv"), b"video").unwrap();

        let result = scan_directory(root, Arc::new(Semaphore::new(4)), &ScanOptions::default())
            .await
            .unwrap();
        assert!(!result.incomplete);
        assert!(result.errors.is_empty(), "{:?}", result.errors);
        assert_eq!(result.items.len(), 1);
        assert!(result.excluded_prefixes.contains(&multi));
        assert!(result.excluded_prefixes.contains(&empty));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn active_ancestor_cycles_and_dangling_symlinks_record_logical_excluded_prefixes() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path().join("library");
        let external = temp_dir.path().join("external");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&external).unwrap();
        std::fs::write(external.join("Clip.mkv"), b"video").unwrap();

        let linked = root.join("Mounted");
        let cycle = external.join("loop_to_root");
        let dangling = root.join("unmounted_nas");
        std::os::unix::fs::symlink(&external, &linked).unwrap();
        std::os::unix::fs::symlink(&root, &cycle).unwrap();
        std::os::unix::fs::symlink(temp_dir.path().join("missing"), &dangling).unwrap();

        let result = scan_directory(&root, Arc::new(Semaphore::new(4)), &ScanOptions::default())
            .await
            .unwrap();
        assert!(!result.incomplete);
        assert!(result.errors.is_empty(), "{:?}", result.errors);
        assert_eq!(result.items.len(), 1);
        assert!(
            result
                .excluded_prefixes
                .contains(&linked.join("loop_to_root"))
        );
        assert!(result.excluded_prefixes.contains(&dangling));
        assert!(
            !result.excluded_prefixes.contains(&root),
            "must record logical cycle path, never the ancestor target root"
        );
    }

    #[tokio::test]
    async fn asset_stream_emits_tv_dir_assets_before_items_including_tbn_and_empty_dirs() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path();
        let show = root.join("Show");
        let season1 = show.join("Season 1");
        let empty_show = root.join("EmptyShow");
        std::fs::create_dir_all(&season1).unwrap();
        std::fs::create_dir_all(&empty_show).unwrap();

        let tvshow_nfo = show.join("tvshow.nfo");
        let show_poster_tbn = show.join("poster.tbn");
        let show_tiff = show.join("poster.tiff");
        let season_nfo = season1.join("season.nfo");
        let season_poster_tbn = season1.join("Season01-poster.tbn");
        let episode = season1.join("Show S01E01.mkv");
        std::fs::write(&tvshow_nfo, "<tvshow/>").unwrap();
        std::fs::write(&show_poster_tbn, b"img").unwrap();
        std::fs::write(&show_tiff, b"tiff").unwrap();
        std::fs::write(&season_nfo, "<season/>").unwrap();
        std::fs::write(&season_poster_tbn, b"img").unwrap();
        std::fs::write(&episode, b"video").unwrap();

        let (tx, mut rx) = mpsc::channel(32);
        let root_target = root.to_path_buf();
        let scan = async move {
            scan_targets_stream_with_assets_cancelable(
                &[ScanTarget::RecursiveDir(root_target)],
                Arc::new(Semaphore::new(4)),
                &ScanOptions::default(),
                &tx,
                None,
            )
            .await
        };
        let collect = async {
            let mut events = Vec::new();
            while let Some(event) = rx.recv().await {
                events.push(event);
            }
            events
        };
        let (result, events) = tokio::join!(scan, collect);
        let result = result.unwrap();
        assert!(!result.incomplete);
        assert!(result.errors.is_empty(), "{:?}", result.errors);

        let show_pos = events
            .iter()
            .position(|e| matches!(e, ScanEvent::DirAssets(a) if a.dir == show))
            .expect("Show DirAssets emitted");
        let season_pos = events
            .iter()
            .position(|e| matches!(e, ScanEvent::DirAssets(a) if a.dir == season1))
            .expect("Season 1 DirAssets emitted");
        let episode_pos = events
            .iter()
            .position(|e| matches!(e, ScanEvent::Item(i) if i.media_path == episode))
            .expect("Episode item emitted");
        assert!(show_pos < season_pos && season_pos < episode_pos);

        let ScanEvent::DirAssets(show_assets) = &events[show_pos] else {
            panic!("expected DirAssets for Show");
        };
        assert_eq!(show_assets.series_nfo.as_ref(), Some(&tvshow_nfo));
        assert_eq!(show_assets.series_images, vec![show_poster_tbn.clone()]);
        assert!(
            !show_assets.series_images.contains(&show_tiff),
            "TV folder artwork policy excludes .tiff"
        );

        let ScanEvent::DirAssets(season_assets) = &events[season_pos] else {
            panic!("expected DirAssets for Season 1");
        };
        assert_eq!(season_assets.season_nfo.as_ref(), Some(&season_nfo));
        assert_eq!(season_assets.season_images, vec![season_poster_tbn.clone()]);
        assert!(
            !season_assets.series_images.contains(&season_poster_tbn),
            "season*-poster.* belongs to Season artwork only"
        );

        assert!(events.iter().any(|e| matches!(
            e,
            ScanEvent::DirAssets(a)
                if a.dir == empty_show
                    && a.series_nfo.is_none()
                    && a.series_images.is_empty()
                    && a.season_nfo.is_none()
                    && a.season_images.is_empty()
        )));
    }

    struct ScriptedTreeOpener {
        dir_a: PathBuf,
        dir_b: PathBuf,
        dir_a_items: Option<Vec<ScriptedDirItem>>,
        visited_dir_b: Arc<std::sync::atomic::AtomicBool>,
    }

    impl DirStreamOpener for ScriptedTreeOpener {
        async fn open(&mut self, dir: &Path) -> std::io::Result<DirEntryStream> {
            if dir == self.dir_a {
                return Ok(DirEntryStream::Scripted(
                    self.dir_a_items.take().unwrap_or_default().into_iter(),
                ));
            }
            if dir == self.dir_b {
                self.visited_dir_b
                    .store(true, std::sync::atomic::Ordering::SeqCst);
            }
            Ok(DirEntryStream::Fs(tokio::fs::read_dir(dir).await?))
        }
    }

    async fn read_dir_entries_for_test(dir: &Path) -> std::io::Result<Vec<tokio::fs::DirEntry>> {
        let mut entries = Vec::new();
        let mut rd = tokio::fs::read_dir(dir).await?;
        while let Some(entry) = rd.next_entry().await? {
            entries.push(entry);
        }
        Ok(entries)
    }

    #[tokio::test]
    async fn mid_directory_cancellation_stops_read_directory_files_without_partial_batch()
    -> std::io::Result<()> {
        let temp = tempfile::tempdir()?;
        let dir = temp.path();
        tokio::fs::write(dir.join("tvshow.nfo"), b"<tvshow/>").await?;
        tokio::fs::write(dir.join("S01E01.mkv"), b"video1").await?;
        tokio::fs::write(dir.join("S01E02.mkv"), b"video2").await?;

        let mut iter = read_dir_entries_for_test(dir).await?.into_iter();
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let mut scripted = vec![ScriptedDirItem::Entry(iter.next().unwrap())];
        scripted.push(ScriptedDirItem::Trigger(Box::new(move || {
            let _ = cancel_tx.send(true);
        })));
        scripted.extend(iter.map(ScriptedDirItem::Entry));

        let mut result = ScanResult::default();
        let batch = read_directory_files_with(
            dir,
            &mut result,
            &ScanOptions::default(),
            &HashSet::new(),
            true,
            Duration::from_secs(5),
            DirEntryStream::Scripted(scripted.into_iter()),
            Some(&cancel_rx),
        )
        .await;
        assert!(batch.is_none(), "cancelled directory must return None");
        assert_eq!(result.total_files_scanned, 1);
        assert!(result.errors.is_empty(), "{:?}", result.errors);
        Ok(())
    }

    #[tokio::test]
    async fn mid_directory_cancellation_aborts_scan_tree_without_partial_emissions_or_sibling_visit()
    -> std::io::Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path();
        let dir_a = root.join("01_ShowA");
        let dir_b = root.join("02_ShowB");
        tokio::fs::create_dir_all(&dir_a).await?;
        tokio::fs::create_dir_all(&dir_b).await?;
        tokio::fs::write(dir_a.join("tvshow.nfo"), b"<tvshow/>").await?;
        tokio::fs::write(dir_a.join("poster.jpg"), b"poster").await?;
        tokio::fs::write(dir_a.join("S01E01.mkv"), b"video1").await?;
        tokio::fs::write(dir_b.join("S01E01.mkv"), b"video2").await?;

        let (entered_tx, mut entered_rx) = tokio::sync::oneshot::channel();
        let first_two: Vec<ScriptedDirItem> = read_dir_entries_for_test(&dir_a)
            .await?
            .into_iter()
            .take(2)
            .map(ScriptedDirItem::Entry)
            .chain(std::iter::once(ScriptedDirItem::Pause {
                entered: entered_tx,
            }))
            .collect();

        let visited_dir_b = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let (event_tx, mut event_rx) = mpsc::channel(32);
        let mut scan_result = ScanResult::default();
        let opener = ScriptedTreeOpener {
            dir_a: dir_a.clone(),
            dir_b: dir_b.clone(),
            dir_a_items: Some(first_two),
            visited_dir_b: Arc::clone(&visited_dir_b),
        };
        let sem = Arc::new(Semaphore::new(4));
        let opts = ScanOptions::default();
        let ignored = HashSet::new();
        let completed = {
            let scan_fut = scan_tree_with(
                root,
                true,
                &sem,
                &mut scan_result,
                &opts,
                &ignored,
                ScanEventSink::Events(&event_tx),
                Some(&cancel_rx),
                opener,
            );
            tokio::pin!(scan_fut);
            tokio::select! {
                done = &mut scan_fut => done,
                _ = &mut entered_rx => {
                    let _ = cancel_tx.send(true);
                    scan_fut.await
                }
            }
        };
        assert!(!completed, "mid-directory cancel must return false");
        assert!(
            !visited_dir_b.load(std::sync::atomic::Ordering::SeqCst),
            "scan_tree must not continue to sibling dir_b after cancellation"
        );
        drop(event_tx);
        let mut emitted = Vec::new();
        while let Some(ev) = event_rx.recv().await {
            emitted.push(ev);
        }
        assert!(
            emitted.iter().all(|ev| !matches!(
                ev,
                ScanEvent::DirAssets(a) if a.dir == dir_a || a.dir == dir_b
            )),
            "must never emit partial DirAssets for cancelled dir_a or unvisited dir_b: {emitted:?}"
        );
        assert!(
            emitted.iter().all(|ev| !matches!(ev, ScanEvent::Item(_))),
            "must never emit partial items for cancelled dir_a: {emitted:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn cancellation_unblocks_waiting_semaphore_acquire_immediately() -> std::io::Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path();
        tokio::fs::write(root.join("Movie.mkv"), b"video").await?;

        let busy_sem = Arc::new(Semaphore::new(1));
        let _held_permit = busy_sem.clone().acquire_owned().await.unwrap();
        let (sem_cancel_tx, sem_cancel_rx) = watch::channel(false);
        let (sem_tx, mut sem_rx) = mpsc::channel(8);
        let targets = [ScanTarget::RecursiveDir(root.to_path_buf())];
        let sem_opts = ScanOptions::default();
        let sem_scan = scan_targets_stream_with_assets_cancelable(
            &targets,
            busy_sem,
            &sem_opts,
            &sem_tx,
            Some(sem_cancel_rx),
        );
        tokio::pin!(sem_scan);
        let first_poll =
            std::future::poll_fn(|cx| std::task::Poll::Ready(sem_scan.as_mut().poll(cx))).await;
        assert!(
            first_poll.is_pending(),
            "scan must wait on exhausted semaphore before cancellation"
        );
        let _ = sem_cancel_tx.send(true);
        let sem_res = sem_scan.await.unwrap();
        assert!(sem_res.incomplete);
        assert!(sem_res.errors.is_empty(), "{:?}", sem_res.errors);
        assert!(sem_rx.try_recv().is_err());
        Ok(())
    }

    #[tokio::test]
    async fn skips_linlang_atomic_temp_files_before_file_type_regardless_of_ignore_hidden()
    -> std::io::Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path();
        let keep_movie = root.join("KeepMovie.mkv");
        let hidden_movie = root.join(".hidden.mkv");
        let vanished_tmp = root.join(".linlang-0123456789abcdef0123456789abcdef.tmp");
        let legacy_tmp = root.join(".movie.nfo.linlang-0123456789abcdef0123456789abcdef.tmp");
        tokio::fs::write(&keep_movie, b"video").await?;
        tokio::fs::write(&hidden_movie, b"hidden-video").await?;
        tokio::fs::write(&vanished_tmp, b"staging").await?;
        tokio::fs::write(&legacy_tmp, b"legacy-staging").await?;
        #[cfg(unix)]
        {
            let dangling_tmp = root.join(".linlang-fedcba9876543210fedcba9876543210.tmp");
            std::os::unix::fs::symlink(root.join("missing_target"), &dangling_tmp)?;
        }

        let collected = read_dir_entries_for_test(root).await?;
        // Unlink the staging temp file after readdir snapshot to simulate concurrent atomic rename.
        tokio::fs::remove_file(&vanished_tmp).await?;

        let scripted: Vec<_> = collected.into_iter().map(ScriptedDirItem::Entry).collect();
        let mut result = ScanResult::default();
        let batch = read_directory_files_with(
            root,
            &mut result,
            &ScanOptions {
                ignore_hidden: false,
                ..Default::default()
            },
            &HashSet::new(),
            false,
            Duration::from_secs(1),
            DirEntryStream::Scripted(scripted.into_iter()),
            None,
        )
        .await
        .expect("directory scan must succeed");

        assert!(
            !result.incomplete,
            "vanished .linlang-*.tmp must never mark directory scan incomplete"
        );
        assert!(result.errors.is_empty(), "{:?}", result.errors);
        assert!(
            result.excluded_prefixes.is_empty(),
            "skipped .linlang-*.tmp must never reach file_type/symlink probing: {:?}",
            result.excluded_prefixes
        );
        assert_eq!(result.total_files_scanned, 2);
        assert_eq!(batch.media.len(), 2);
        assert!(batch.media.contains(&keep_movie));
        assert!(batch.media.contains(&hidden_movie));

        // Also verify ignore_hidden = true still skips atomic temp files cleanly.
        let hidden_opts = ScanOptions {
            ignore_hidden: true,
            ..Default::default()
        };
        let scan_res = scan_directory(root, Arc::new(Semaphore::new(2)), &hidden_opts)
            .await
            .unwrap();
        assert!(!scan_res.incomplete);
        assert!(scan_res.errors.is_empty(), "{:?}", scan_res.errors);
        assert_eq!(scan_res.items.len(), 1);
        assert_eq!(scan_res.items[0].media_path, keep_movie);
        Ok(())
    }
}
