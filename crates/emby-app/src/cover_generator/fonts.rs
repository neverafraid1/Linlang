//! Discovery, caching, upload and removal of cover fonts.

use std::sync::{LazyLock, Mutex};
use std::time::{Duration, SystemTime};
use tokio::sync::Notify;
use tokio::time::Instant;

#[cfg(unix)]
use std::os::unix::fs::MetadataExt;

use emby_cover_render::{
    CoverFontBytes, LoadedCoverFonts, chain_missing_any_glyph, validate_font_bytes,
    validate_font_metrics,
};
use serde::{Deserialize, Serialize};

use super::*;

/// Environment variable pointing to bundled open-source cover fonts.
pub const LINLANG_FONTS_DIR_ENV: &str = "LINLANG_FONTS_DIR";

/// Evict cached raw font file bytes after 60 seconds of inactivity so idle
/// server processes retain zero font file buffers in RAM.
pub(super) const FONT_CACHE_IDLE_TTL: Duration = Duration::from_secs(60);

/// Cap concurrent raw font file buffers retained during rapid preview switching.
pub(super) const MAX_CACHED_FONTS: usize = 4;

#[derive(Debug, Clone, Copy)]
struct BuiltinFontSpec {
    id: &'static str,
    name: &'static str,
    file_name: &'static str,
    supports_cjk: bool,
}

const BUNDLED_FONT_SPECS: &[BuiltinFontSpec] = &[
    BuiltinFontSpec {
        id: "smiley-sans",
        name: "得意黑 · Smiley Sans",
        file_name: "SmileySans-Oblique.ttf",
        supports_cjk: true,
    },
    BuiltinFontSpec {
        id: "noto-sans-black",
        name: "思源黑体极粗 · Noto Sans SC Black",
        file_name: "NotoSansCJKsc-Black.otf",
        supports_cjk: true,
    },
    BuiltinFontSpec {
        id: "wdxl-lubrifont",
        name: "滑油海报体 · WD-XL Lubrifont",
        file_name: "WD-XLLubrifontSC-Regular.otf",
        supports_cjk: true,
    },
    BuiltinFontSpec {
        id: "zcool-xiaowei",
        name: "站酷小薇体 · ZCOOL XiaoWei",
        file_name: "ZCOOLXiaoWei-Regular.ttf",
        supports_cjk: true,
    },
    BuiltinFontSpec {
        id: "zcool-kuaile",
        name: "站酷快乐体 · ZCOOL KuaiLe",
        file_name: "ZCOOLKuaiLe-Regular.ttf",
        supports_cjk: true,
    },
    BuiltinFontSpec {
        id: "lxgw-wenkai",
        name: "霞鹜文楷粗体 · LXGW WenKai Bold",
        file_name: "LXGWWenKai-Bold.ttf",
        supports_cjk: true,
    },
    BuiltinFontSpec {
        id: "noto-serif",
        name: "思源宋体粗体 · Noto Serif SC Bold",
        file_name: "NotoSerifCJKsc-Bold.otf",
        supports_cjk: true,
    },
    BuiltinFontSpec {
        id: "montserrat",
        name: "Montserrat Bold（现代几何大写）",
        file_name: "Montserrat-Bold.ttf",
        supports_cjk: false,
    },
    BuiltinFontSpec {
        id: "bebas-neue",
        name: "Bebas Neue（高挑大片标题）",
        file_name: "BebasNeue-Regular.ttf",
        supports_cjk: false,
    },
    BuiltinFontSpec {
        id: "montserrat-black-italic",
        name: "Montserrat Black Italic（极粗动感斜体）",
        file_name: "Montserrat-BlackItalic.ttf",
        supports_cjk: false,
    },
    BuiltinFontSpec {
        id: "cinzel-decorative",
        name: "Cinzel Decorative Bold（古典史诗衬线）",
        file_name: "CinzelDecorative-Bold.ttf",
        supports_cjk: false,
    },
];

const SYSTEM_CJK_FALLBACKS: &[&str] = &[
    "/usr/share/fonts/opentype/noto/NotoSansCJK-Bold.ttc",
    "/usr/share/fonts/noto-cjk/NotoSansCJK-Bold.ttc",
    "/usr/share/fonts/truetype/noto/NotoSansCJK-Bold.ttc",
    "/usr/share/fonts/opentype/noto/NotoSerifCJK-Bold.ttc",
    "/usr/share/fonts/truetype/wqy/wqy-zenhei.ttc",
    "/usr/share/fonts/truetype/wqy/wqy-microhei.ttc",
    "/usr/share/fonts/truetype/droid/DroidSansFallbackFull.ttf",
    "/usr/share/fonts/truetype/ukai/ukai.ttc",
    "/usr/share/fonts/truetype/uming/uming.ttc",
];

const SYSTEM_LATIN_FALLBACKS: &[&str] = &[
    "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
    "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",
    "/usr/share/fonts/truetype/noto/NotoSans-Bold.ttf",
    "/usr/share/fonts/truetype/freefont/FreeSansBold.ttf",
    "/usr/share/fonts/opentype/urw-base35/NimbusSans-Bold.otf",
    "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
];

/// Public metadata for an available or built-in cover font.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct CoverFontInfo {
    pub id: String,
    pub name: String,
    pub file_name: String,
    pub builtin: bool,
    pub supports_cjk: bool,
    pub available: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct FontCacheKey {
    pub(super) path: PathBuf,
    len: u64,
    modified: Option<SystemTime>,
    #[cfg(unix)]
    dev_ino: (u64, u64),
}

pub(super) struct CachedFontEntry {
    bytes: CoverFontBytes,
    pub(super) last_used: Instant,
}

#[derive(Default)]
pub(super) struct FontCacheState {
    pub(super) entries: HashMap<FontCacheKey, CachedFontEntry>,
    sweeper_running: bool,
    scheduled_deadline: Option<Instant>,
}

#[derive(Default)]
pub(super) struct FontCacheStore {
    state: Mutex<FontCacheState>,
    notify: Notify,
    #[cfg(test)]
    sweeper_stopped: Notify,
}

impl FontCacheStore {
    pub(super) fn lock(&self) -> std::sync::MutexGuard<'_, FontCacheState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    #[cfg(test)]
    pub(super) fn is_sweeper_running(&self) -> bool {
        self.lock().sweeper_running
    }

    #[cfg(test)]
    pub(super) async fn wait_for_sweeper_stop(&self) {
        loop {
            let notified = self.sweeper_stopped.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if !self.is_sweeper_running() {
                return;
            }
            notified.await;
        }
    }
}

static FONT_CACHE: OnceLock<FontCacheStore> = OnceLock::new();
static SYSTEM_CJK_FALLBACK_PATH: OnceLock<Option<PathBuf>> = OnceLock::new();
static SYSTEM_LATIN_FALLBACK_PATH: OnceLock<Option<PathBuf>> = OnceLock::new();

fn font_cache() -> &'static FontCacheStore {
    FONT_CACHE.get_or_init(FontCacheStore::default)
}

fn evict_expired_entries_with_ttl(
    map: &mut HashMap<FontCacheKey, CachedFontEntry>,
    now: Instant,
    idle_ttl: Duration,
) {
    map.retain(|_, entry| now.saturating_duration_since(entry.last_used) < idle_ttl);
}

#[cfg(test)]
fn evict_expired_entries(map: &mut HashMap<FontCacheKey, CachedFontEntry>, now: Instant) {
    evict_expired_entries_with_ttl(map, now, FONT_CACHE_IDLE_TTL);
}

fn earliest_expiry(
    map: &HashMap<FontCacheKey, CachedFontEntry>,
    idle_ttl: Duration,
) -> Option<Instant> {
    map.values().map(|entry| entry.last_used + idle_ttl).min()
}

pub(super) fn ensure_font_cache_sweeper_for(
    store: &'static FontCacheStore,
    idle_ttl: Duration,
) -> Option<tokio::task::JoinHandle<()>> {
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return None;
    };
    let should_notify = {
        let mut guard = store.lock();
        let now = Instant::now();
        evict_expired_entries_with_ttl(&mut guard.entries, now, idle_ttl);
        let Some(earliest) = earliest_expiry(&guard.entries, idle_ttl) else {
            if guard.sweeper_running {
                guard.scheduled_deadline = None;
                drop(guard);
                store.notify.notify_one();
            }
            return None;
        };
        if !guard.sweeper_running {
            guard.sweeper_running = true;
            guard.scheduled_deadline = Some(earliest);
            drop(guard);
            return Some(handle.spawn(run_font_cache_sweeper_loop(store, idle_ttl)));
        }
        guard
            .scheduled_deadline
            .is_none_or(|scheduled| earliest < scheduled)
    };
    if should_notify {
        store.notify.notify_one();
    }
    None
}

async fn run_font_cache_sweeper_loop(store: &'static FontCacheStore, idle_ttl: Duration) {
    loop {
        let notified = store.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let deadline = {
            let now = Instant::now();
            let mut guard = store.lock();
            evict_expired_entries_with_ttl(&mut guard.entries, now, idle_ttl);
            let Some(earliest) = earliest_expiry(&guard.entries, idle_ttl) else {
                guard.sweeper_running = false;
                guard.scheduled_deadline = None;
                drop(guard);
                #[cfg(test)]
                store.sweeper_stopped.notify_waiters();
                return;
            };
            guard.scheduled_deadline = Some(earliest);
            earliest
        };

        tokio::select! {
            _ = notified => {}
            _ = tokio::time::sleep_until(deadline) => {}
        }
    }
}

/// Sweep any cached raw font buffers that have been idle for at least
/// [`FONT_CACHE_IDLE_TTL`] (60 seconds) as of `now`.
#[cfg(test)]
pub(super) fn evict_expired_cached_fonts(store: &FontCacheStore, now: Instant) {
    let mut guard = store.lock();
    evict_expired_entries(&mut guard.entries, now);
}

pub(super) fn evict_cached_font_in(store: &FontCacheStore, path: &Path, idle_ttl: Duration) {
    let should_notify = {
        let mut guard = store.lock();
        evict_expired_entries_with_ttl(&mut guard.entries, Instant::now(), idle_ttl);
        guard.entries.retain(|key, _| key.path != path);
        if guard.sweeper_running && guard.entries.is_empty() {
            guard.scheduled_deadline = None;
            true
        } else {
            false
        }
    };
    if should_notify {
        store.notify.notify_one();
    }
}

/// Evict any cached font entries associated with `path` (e.g. after overwriting
/// or deleting a custom font file).
pub fn evict_cached_font(path: &Path) {
    evict_cached_font_in(font_cache(), path, FONT_CACHE_IDLE_TTL);
}

/// Ordered search paths checked for built-in open-source fonts.
pub fn builtin_font_search_dirs() -> Vec<PathBuf> {
    let mut dirs = Vec::with_capacity(3);
    if let Ok(env_dir) = std::env::var(LINLANG_FONTS_DIR_ENV) {
        let trimmed = env_dir.trim();
        if !trimmed.is_empty() {
            dirs.push(PathBuf::from(trimmed));
        }
    }
    dirs.push(PathBuf::from("/app/fonts"));
    dirs.push(PathBuf::from("./assets/fonts"));
    dirs
}

/// Locate a bundled font file across configured font directories.
pub fn resolve_builtin_font_path(file_name: &str) -> Option<PathBuf> {
    for dir in builtin_font_search_dirs() {
        let candidate = dir.join(file_name);
        // runtime-guard: allow-blocking(spawn_blocking-cover-fonts)
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

/// Locate a validated custom uploaded font file under `{data_dir}/fonts/`.
pub fn resolve_custom_font_path(data_dir: &Path, file_name: &str) -> Option<PathBuf> {
    if data_dir.as_os_str().is_empty() {
        return None;
    }
    let clean = sanitize_custom_font_filename(file_name).ok()?;
    let candidate = data_dir.join("fonts").join(clean);
    // runtime-guard: allow-blocking(spawn_blocking-cover-fonts)
    candidate.is_file().then_some(candidate)
}

/// List all built-in fonts (with live availability status) plus any valid custom
/// fonts stored under `{data_dir}/fonts/`.
pub fn list_available_fonts(data_dir: &Path) -> Vec<CoverFontInfo> {
    let mut fonts: Vec<CoverFontInfo> = BUNDLED_FONT_SPECS
        .iter()
        .map(|spec| CoverFontInfo {
            id: spec.id.to_string(),
            name: spec.name.to_string(),
            file_name: spec.file_name.to_string(),
            builtin: true,
            supports_cjk: spec.supports_cjk,
            available: resolve_builtin_font_path(spec.file_name).is_some(),
        })
        .collect();

    if data_dir.as_os_str().is_empty() {
        return fonts;
    }

    let custom_dir = data_dir.join("fonts");
    // runtime-guard: allow-blocking(spawn_blocking-cover-fonts)
    let Ok(entries) = std::fs::read_dir(&custom_dir) else {
        return fonts;
    };

    let mut custom_files: Vec<String> = entries
        .filter_map(Result::ok)
        .filter_map(|entry| {
            let path = entry.path();
            // runtime-guard: allow-blocking(spawn_blocking-cover-fonts)
            if !path.is_file() {
                return None;
            }
            let raw_name = entry.file_name().to_str()?.to_string();
            sanitize_custom_font_filename(&raw_name).ok()
        })
        .collect();
    custom_files.sort();

    for file_name in custom_files {
        let display_name = Path::new(&file_name)
            .file_stem()
            .and_then(|s| s.to_str())
            .filter(|s| !s.is_empty())
            .unwrap_or(&file_name)
            .to_string();
        fonts.push(CoverFontInfo {
            id: format!("{CUSTOM_FONT_PREFIX}{file_name}"),
            name: display_name,
            file_name,
            builtin: false,
            supports_cjk: true,
            available: true,
        });
    }

    fonts
}

/// Load ordered title and subtitle font fallback chains. Never panics even if
/// bundled fonts are absent; gracefully degrades to system fonts or an empty chain.
#[cfg(test)]
pub(super) fn load_cover_fonts(
    title_font_id: &str,
    subtitle_font_id: &str,
    data_dir: &Path,
) -> LoadedCoverFonts {
    load_cover_fonts_for_text(title_font_id, subtitle_font_id, data_dir, "", "")
}

/// Load title and subtitle font chains, lazily resolving CJK/Latin backup fonts
/// only when the primary fonts are missing or lack glyphs for `title_text`/`subtitle_text`.
pub fn load_cover_fonts_for_text(
    title_font_id: &str,
    subtitle_font_id: &str,
    data_dir: &Path,
    title_text: &str,
    subtitle_text: &str,
) -> LoadedCoverFonts {
    let primary = load_font_by_id(title_font_id, data_dir);
    let english = load_font_by_id(subtitle_font_id, data_dir);

    let mut title_chain = Vec::new();
    push_unique_font(&mut title_chain, primary.clone());
    push_unique_font(&mut title_chain, english.clone());

    let mut subtitle_chain = Vec::new();
    push_unique_font(&mut subtitle_chain, english);
    push_unique_font(&mut subtitle_chain, primary);

    let need_title_fallback =
        title_chain.is_empty() || chain_missing_any_glyph(&title_chain, title_text);
    let need_subtitle_fallback =
        subtitle_chain.is_empty() || chain_missing_any_glyph(&subtitle_chain, subtitle_text);

    if need_title_fallback || need_subtitle_fallback {
        append_fallback_fonts(
            &mut title_chain,
            &mut subtitle_chain,
            title_font_id,
            subtitle_font_id,
            title_text,
            subtitle_text,
            need_subtitle_fallback,
        );
    }

    LoadedCoverFonts {
        title_chain,
        subtitle_chain,
    }
}

fn append_fallback_fonts(
    title_chain: &mut Vec<CoverFontBytes>,
    subtitle_chain: &mut Vec<CoverFontBytes>,
    title_font_id: &str,
    subtitle_font_id: &str,
    title_text: &str,
    subtitle_text: &str,
    need_subtitle_fallback: bool,
) {
    if need_subtitle_fallback {
        let builtin_latin_backup = BUNDLED_FONT_SPECS
            .iter()
            .filter(|spec| !spec.supports_cjk && !spec.id.eq_ignore_ascii_case(subtitle_font_id))
            .find_map(|spec| {
                resolve_builtin_font_path(spec.file_name).and_then(|p| load_cached_font(&p))
            });
        push_unique_font(subtitle_chain, builtin_latin_backup);
    }

    let still_missing_title =
        title_chain.is_empty() || chain_missing_any_glyph(title_chain, title_text);
    let still_missing_subtitle =
        subtitle_chain.is_empty() || chain_missing_any_glyph(subtitle_chain, subtitle_text);

    if still_missing_title || still_missing_subtitle {
        let builtin_cjk_backup = BUNDLED_FONT_SPECS
            .iter()
            .filter(|spec| spec.supports_cjk && !spec.id.eq_ignore_ascii_case(title_font_id))
            .find_map(|spec| {
                resolve_builtin_font_path(spec.file_name).and_then(|p| load_cached_font(&p))
            });
        if still_missing_title {
            push_unique_font(title_chain, builtin_cjk_backup.clone());
        }
        if still_missing_subtitle {
            push_unique_font(subtitle_chain, builtin_cjk_backup);
        }
    }

    let still_missing_title =
        title_chain.is_empty() || chain_missing_any_glyph(title_chain, title_text);
    let still_missing_subtitle =
        subtitle_chain.is_empty() || chain_missing_any_glyph(subtitle_chain, subtitle_text);

    if still_missing_title || still_missing_subtitle {
        let system_cjk = load_cached_system_cjk();
        let system_latin = load_cached_system_latin();
        if still_missing_title {
            push_unique_font(title_chain, system_cjk.clone());
            push_unique_font(title_chain, system_latin.clone());
        }
        if still_missing_subtitle {
            push_unique_font(subtitle_chain, system_latin);
            push_unique_font(subtitle_chain, system_cjk);
        }
    }
}

fn load_cached_system_cjk() -> Option<CoverFontBytes> {
    let path = SYSTEM_CJK_FALLBACK_PATH
        .get_or_init(|| find_first_existing_path(SYSTEM_CJK_FALLBACKS))
        .as_deref()?;
    load_cached_font(path)
}

fn load_cached_system_latin() -> Option<CoverFontBytes> {
    let path = SYSTEM_LATIN_FALLBACK_PATH
        .get_or_init(|| {
            find_first_existing_path(SYSTEM_LATIN_FALLBACKS)
                .or_else(|| find_any_system_font_path(Path::new("/usr/share/fonts"), 3))
        })
        .as_deref()?;
    load_cached_font(path)
}

fn load_font_by_id(font_id: &str, data_dir: &Path) -> Option<CoverFontBytes> {
    let trimmed = font_id.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Some(custom_res) = parse_custom_font_id(trimmed) {
        let clean_name = custom_res.ok()?;
        let path = resolve_custom_font_path(data_dir, &clean_name)?;
        return load_cached_font(&path);
    }
    let spec = BUNDLED_FONT_SPECS
        .iter()
        .find(|spec| spec.id.eq_ignore_ascii_case(trimmed))?;
    let path = resolve_builtin_font_path(spec.file_name)?;
    load_cached_font(&path)
}

fn find_first_existing_path(candidates: &[&str]) -> Option<PathBuf> {
    for raw in candidates {
        let path = Path::new(raw);
        // runtime-guard: allow-blocking(spawn_blocking-cover-fonts)
        if path.is_file() {
            return Some(path.to_path_buf());
        }
    }
    None
}

fn find_any_system_font_path(root: &Path, max_depth: usize) -> Option<PathBuf> {
    // runtime-guard: allow-blocking(spawn_blocking-cover-fonts)
    if !root.is_dir() {
        return None;
    }
    let mut stack = vec![(root.to_path_buf(), 0usize)];
    let mut visited = 0usize;
    while let Some((dir, depth)) = stack.pop() {
        // runtime-guard: allow-blocking(spawn_blocking-cover-fonts)
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.filter_map(Result::ok) {
            visited += 1;
            if visited > 256 {
                return None;
            }
            let path = entry.path();
            // runtime-guard: allow-blocking(spawn_blocking-cover-fonts)
            if path.is_dir() {
                if depth < max_depth {
                    stack.push((path, depth + 1));
                }
                continue;
            }
            if is_supported_font_extension(&path) {
                return Some(path);
            }
        }
    }
    None
}

fn is_supported_font_extension(path: &Path) -> bool {
    path.extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| matches!(ext.to_ascii_lowercase().as_str(), "ttf" | "otf" | "ttc"))
}

fn load_cached_font(path: &Path) -> Option<CoverFontBytes> {
    load_cached_font_in(path, font_cache(), FONT_CACHE_IDLE_TTL)
}

pub(super) fn load_cached_font_in(
    path: &Path,
    store: &'static FontCacheStore,
    idle_ttl: Duration,
) -> Option<CoverFontBytes> {
    // runtime-guard: allow-blocking(spawn_blocking-cover-fonts)
    let metadata = std::fs::metadata(path).ok()?;
    if !metadata.is_file() || metadata.len() == 0 || metadata.len() > MAX_FONT_FILE_BYTES as u64 {
        return None;
    }
    let key = FontCacheKey {
        path: path.to_path_buf(),
        len: metadata.len(),
        modified: metadata.modified().ok(),
        #[cfg(unix)]
        dev_ino: (metadata.dev(), metadata.ino()),
    };

    {
        let now = Instant::now();
        let mut guard = store.lock();
        evict_expired_entries_with_ttl(&mut guard.entries, now, idle_ttl);
        if let Some(cached) = guard.entries.get_mut(&key) {
            cached.last_used = now;
            let bytes = Arc::clone(&cached.bytes);
            drop(guard);
            ensure_font_cache_sweeper_for(store, idle_ttl);
            return Some(bytes);
        }
    }

    // runtime-guard: allow-blocking(spawn_blocking-cover-fonts)
    let raw_bytes = std::fs::read(path).ok()?;
    if let Err(error) = validate_font_metrics(&raw_bytes) {
        warn!(path = %path.display(), %error, "Failed to validate cover generator font");
        return None;
    }
    let shared: CoverFontBytes = Arc::from(raw_bytes.into_boxed_slice());

    let insert_now = Instant::now();
    let mut guard = store.lock();
    evict_expired_entries_with_ttl(&mut guard.entries, insert_now, idle_ttl);
    if let Some(existing) = guard.entries.get_mut(&key) {
        existing.last_used = insert_now;
        let bytes = Arc::clone(&existing.bytes);
        drop(guard);
        ensure_font_cache_sweeper_for(store, idle_ttl);
        return Some(bytes);
    }
    // Remove stale entries for the same path before inserting the updated file.
    guard
        .entries
        .retain(|existing_key, _| existing_key.path != path);
    while guard.entries.len() >= MAX_CACHED_FONTS {
        let oldest_key = guard
            .entries
            .iter()
            .min_by_key(|(_, entry)| entry.last_used)
            .map(|(k, _)| k.clone());
        if let Some(oldest_key) = oldest_key {
            guard.entries.remove(&oldest_key);
        } else {
            break;
        }
    }
    guard.entries.insert(
        key,
        CachedFontEntry {
            bytes: Arc::clone(&shared),
            last_used: insert_now,
        },
    );
    drop(guard);
    ensure_font_cache_sweeper_for(store, idle_ttl);
    Some(shared)
}

fn push_unique_font(chain: &mut Vec<CoverFontBytes>, candidate: Option<CoverFontBytes>) {
    let Some(font) = candidate else {
        return;
    };
    if !chain.iter().any(|existing| Arc::ptr_eq(existing, &font)) {
        chain.push(font);
    }
}

pub async fn list_fonts(data_dir: &Path) -> AppResult<Vec<CoverFontInfo>> {
    let dir = data_dir.to_path_buf();
    tokio::task::spawn_blocking(move || list_available_fonts(&dir))
        .await
        .map_err(|error| AppError::InternalError(format!("Font listing task failed: {error}")))
}

static FONT_UPDATES: LazyLock<KeyedAsyncLocks<PathBuf>> = LazyLock::new(KeyedAsyncLocks::default);

pub async fn save_custom_font(
    data_dir: &Path,
    raw_filename: &str,
    bytes: Vec<u8>,
) -> AppResult<CoverFontInfo> {
    let clean_name =
        sanitize_custom_font_filename(raw_filename).map_err(AppError::ValidationError)?;
    let fonts_dir = data_dir.join("fonts");
    let final_path = fonts_dir.join(&clean_name);
    let guard = FONT_UPDATES.lock_for(final_path.clone()).lock_owned().await;
    let permit = FONT_SLOTS
        .acquire()
        .await
        .map_err(|_| AppError::InternalError("Font semaphore closed".into()))?;
    tokio::task::spawn_blocking(move || -> AppResult<()> {
        use std::io::Write;
        let _guard = guard;
        let _permit = permit;
        validate_font_bytes(&bytes).map_err(AppError::ValidationError)?;
        // runtime-guard: allow-blocking(spawn_blocking-cover-fonts)
        std::fs::create_dir_all(&fonts_dir)?;
        let mut temp = tempfile::NamedTempFile::new_in(&fonts_dir)?;
        temp.write_all(&bytes)?;
        temp.persist(&final_path).map_err(|error| error.error)?;
        evict_cached_font(&final_path);
        Ok(())
    })
    .await
    .map_err(|error| AppError::InternalError(format!("Font upload task failed: {error}")))??;

    let display_name = Path::new(&clean_name)
        .file_stem()
        .and_then(|stem| stem.to_str())
        .filter(|stem| !stem.is_empty())
        .unwrap_or(&clean_name)
        .to_string();

    Ok(CoverFontInfo {
        id: format!("{CUSTOM_FONT_PREFIX}{clean_name}"),
        name: display_name,
        file_name: clean_name,
        builtin: false,
        supports_cjk: true,
        available: true,
    })
}

pub async fn delete_custom_font(state: &ImageStore, raw_filename_or_id: &str) -> AppResult<()> {
    let clean_name = parse_deletable_custom_font_filename(raw_filename_or_id)?;
    let path = state.data_dir().join("fonts").join(&clean_name);
    let jobs = state.jobs.clone();
    let state = state.clone();
    jobs.run_owned(async move {
        let _guard = FONT_UPDATES.lock_for(path.clone()).lock_owned().await;
        let missing = || AppError::NotFound(format!("Custom font '{clean_name}' not found"));
        match tokio::fs::symlink_metadata(&path).await {
            Ok(metadata) if metadata.is_file() => {}
            Ok(_) => return Err(missing()),
            Err(error) if error.kind() == ErrorKind::NotFound => return Err(missing()),
            Err(error) => return Err(error.into()),
        }
        // Keep the original available for rollback until every saved reference
        // has been cleared. A failed settings edit must leave the font usable.
        let pending = path.with_file_name(format!(".{}.tmp", Uuid::new_v4()));
        tokio::fs::rename(&path, &pending).await?;
        let id = format!("{CUSTOM_FONT_PREFIX}{clean_name}");
        if let Err(error) = cleanup_deleted_font_references(&state, &id).await {
            tokio::fs::rename(&pending, &path)
                .await
                .map_err(|restore| {
                    AppError::InternalError(format!(
                        "Font settings edit failed ({error}), cannot restore {}: {restore}",
                        pending.display()
                    ))
                })?;
            return Err(error);
        }
        evict_cached_font(&path);
        crate::temp_file::TempFileGuard::new(pending)
            .remove_now()
            .await;
        Ok(())
    })
    .await
}

async fn cleanup_deleted_font_references(state: &ImageStore, font_id: &str) -> AppResult<()> {
    save_config(state, |cfg| {
        if cfg.default_font == font_id {
            cfg.default_font = DEFAULT_COVER_FONT.to_string();
        }
        if cfg.default_english_font == font_id {
            cfg.default_english_font = DEFAULT_COVER_ENGLISH_FONT.to_string();
        }
        for target in cfg.targets.values_mut() {
            if target.font.as_deref() == Some(font_id) {
                target.font = None;
            }
            if target.english_font.as_deref() == Some(font_id) {
                target.english_font = None;
            }
        }
        Ok(())
    })
    .await?;
    Ok(())
}

fn parse_deletable_custom_font_filename(raw: &str) -> AppResult<String> {
    let stripped = raw.strip_prefix(CUSTOM_FONT_PREFIX).unwrap_or(raw);
    sanitize_custom_font_filename(stripped).map_err(AppError::ValidationError)
}
