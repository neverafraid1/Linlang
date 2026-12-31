use super::*;
use emby_metadata::provider::ProviderBundle;

mod persisted;
pub(crate) use persisted::{persisted_options, validate_options};

/// Per-image-type download constraint from `TypeOptions[].ImageOptions`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImageOptionConfig {
    pub image_type: String,
    pub limit: usize,
    pub min_width: u32,
}

/// 刮削选项，从媒体库 LibraryOptions 读取
#[derive(Debug, Clone, Default)]
pub struct ScrapeOptions {
    pub library_name: Option<String>,
    /// 是否读取本地元数据（NFO reader）。Emby 默认启用；可由媒体库配置禁用。
    pub read_local_metadata: bool,
    /// 是否将元数据写入 NFO 文件（SaveLocalMetadata）
    pub save_local_metadata: bool,
    /// 是否将下载到的图片同步保存到媒体文件夹（SaveArtworkIntoMediaFolders）
    pub save_artwork_into_media_folders: bool,
    /// 刮削源顺序，如 ["TheMovieDb", "TheTvDb"]（来自 TypeOptions）。
    /// 当 `metadata_fetchers_configured` 为 false 时，空数组表示调用方没有
    /// 指定下载器，保留旧的默认源行为；为 true 时则表示用户明确关闭全部。
    pub metadata_fetcher_order: Vec<String>,
    pub metadata_fetchers_configured: bool,
    /// 图片源顺序，如 ["TheMovieDb", "FanArt"]（来自 TypeOptions）。
    /// 与元数据下载器相同，需要区分缺省和用户明确关闭全部的空数组。
    pub image_fetcher_order: Vec<String>,
    pub image_fetchers_configured: bool,
    /// 图片类型抓取数量与最小宽度配置（来自 TypeOptions[].ImageOptions）。
    /// 空数组表示使用 Emby 默认策略。
    pub image_options: Vec<ImageOptionConfig>,
    /// 首选图片语言（来自 PreferredImageLanguage；"none" 表示无字图优先）。
    pub preferred_image_language: Option<String>,
    /// 是否允许搜索成人内容元数据（EnableAdultMetadata）。
    pub enable_adult_metadata: bool,
    /// 电影刮削后是否自动导入 TMDB 合集（ImportCollections）。
    pub import_collections: bool,
    /// 自动创建合集所需最少电影数量（MinCollectionItems，默认 2）。
    pub min_collection_items: usize,
    /// Scanner-only repair mode: ignore a previously scraped provider identity
    /// after the parser's stable title/search hint changes.
    pub force_title_search: bool,
    /// Forced metadata refresh: replace unlocked fields with freshly fetched
    /// metadata only after remote/NFO retrieval succeeds.
    pub replace_metadata: bool,
    /// Forced image refresh: download fresh artwork first, then atomically
    /// replace stored entity artwork and clean up old unreferenced blobs.
    pub replace_images: bool,
    /// Watcher-triggered local sidecar artwork refresh: replace ONLY the slots
    /// matched by these specific paths when the file content hash differs from
    /// the stored tag, leaving all other slots (e.g. Posterizarr/manual art) intact.
    pub replace_local_image_paths: Vec<PathBuf>,
    /// Catch-up fill-missing mode: populate only empty/placeholder fields and
    /// missing images without overwriting non-empty existing metadata.
    pub fill_missing_only: bool,
    /// Under `fill_missing_only`, replace a non-Chinese episode title when a
    /// remote provider supplies a Chinese title containing Hanzi.
    pub refresh_non_chinese_title: bool,
    /// Defer automatic TMDB collection syncing so batch scanners can sync each
    /// touched collection ID once per scan instead of once per movie.
    pub defer_collection_sync: bool,
    /// Allow scanner-ingested versions to reuse an already-complete canonical
    /// entity without making redundant remote provider calls. Kept `false` for
    /// manual refreshes so editing a local NFO and clicking Refresh always
    /// applies the updated local metadata.
    pub reuse_existing_canonical: bool,
    /// Local NFO / sidecar image import only: never resolve or delete pending
    /// remote retry rows in `metadata_scrape_queue` or overwrite `scrape_status`.
    pub local_sidecar_only: bool,
    /// Outbound destination IP policy for artwork downloads. Always defaults
    /// to `OutboundPolicy::PublicOnly` in production and is never deserialized
    /// from persisted or API config; tests targeting local mock HTTP servers
    /// opt in explicitly via `OutboundPolicy::AllowLoopbackForTests`.
    pub outbound_policy: emby_metadata::provider::OutboundPolicy,
}

impl ScrapeOptions {
    /// Build canonical scrape options from a library's `LibraryOptions` JSON
    /// for the given Emby item type (`"Movie"`, `"Series"`, `"Season"`, `"Episode"`).
    pub fn from_library_options(lib_opts: &serde_json::Value, item_type: &str) -> Self {
        // Legacy callers cannot return a configuration error. Disable all sources
        // on invalid input. Persisted entry points validate before hydration.
        Self::try_from_library_options(lib_opts, item_type).unwrap_or_else(|error| {
            tracing::error!(%error, "Disabling invalid scrape configuration");
            Self {
                metadata_fetchers_configured: true,
                image_fetchers_configured: true,
                ..Self::default()
            }
        })
    }

    pub fn try_from_library_options(
        lib_opts: &serde_json::Value,
        item_type: &str,
    ) -> Result<Self, crate::execution::ScrapeError> {
        validate_options(lib_opts)?;
        Ok(Self::from_validated_options(lib_opts, item_type))
    }

    pub(crate) fn from_validated_options(lib_opts: &serde_json::Value, item_type: &str) -> Self {
        let type_options = matching_type_options(lib_opts, item_type);
        let (metadata_fetcher_order, metadata_fetchers_configured) = type_options
            .map(|opts| configured_fetcher_order(opts, "MetadataFetcherOrder", "MetadataFetchers"))
            .unwrap_or_default();
        let (mut image_fetcher_order, image_fetchers_configured) = type_options
            .map(|opts| configured_fetcher_order(opts, "ImageFetcherOrder", "ImageFetchers"))
            .unwrap_or_default();
        // Other providers historically inherit the first TypeOptions entry.
        // Never infer a Posterizarr opt-in from a different item type.
        if !type_options.is_some_and(|entry| {
            entry["Type"]
                .as_str()
                .is_some_and(|t| t.eq_ignore_ascii_case(item_type))
        }) {
            image_fetcher_order.retain(|name| !fetcher_matches(name, "Posterizarr"));
        }
        let image_options = type_options
            .and_then(|opts| opts.get("ImageOptions"))
            .and_then(serde_json::Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|entry| {
                        let image_type = entry
                            .get("Type")
                            .and_then(serde_json::Value::as_str)?
                            .trim()
                            .to_string();
                        if image_type.is_empty() {
                            return None;
                        }
                        let limit = entry
                            .get("Limit")
                            .and_then(serde_json::Value::as_u64)
                            .and_then(|v| usize::try_from(v).ok())
                            .unwrap_or(1)
                            .min(10);
                        let min_width = entry
                            .get("MinWidth")
                            .and_then(serde_json::Value::as_u64)
                            .and_then(|v| u32::try_from(v).ok())
                            .unwrap_or(0);
                        Some(ImageOptionConfig {
                            image_type,
                            limit,
                            min_width,
                        })
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let disabled_readers = string_array(lib_opts, "DisabledLocalMetadataReaders");
        let local_reader_order = string_array(lib_opts, "LocalMetadataReaderOrder");
        let nfo_reader_enabled = !disabled_readers
            .iter()
            .any(|name| name.eq_ignore_ascii_case("Nfo"))
            && (local_reader_order.is_empty()
                || local_reader_order
                    .iter()
                    .any(|name| name.eq_ignore_ascii_case("Nfo")));
        let preferred_image_language = lib_opts
            .get("PreferredImageLanguage")
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_string);
        let min_collection_items = lib_opts
            .get("MinCollectionItems")
            .and_then(serde_json::Value::as_u64)
            .and_then(|v| usize::try_from(v).ok())
            .unwrap_or(2)
            .clamp(1, 50);

        Self {
            library_name: None,
            read_local_metadata: nfo_reader_enabled,
            save_local_metadata: lib_opts
                .get("SaveLocalMetadata")
                .and_then(|v| v.as_bool())
                .unwrap_or(false),
            save_artwork_into_media_folders: lib_opts
                .get("SaveArtworkIntoMediaFolders")
                .and_then(|v| v.as_bool())
                .unwrap_or(false),
            metadata_fetcher_order,
            metadata_fetchers_configured,
            image_fetcher_order,
            image_fetchers_configured,
            image_options,
            preferred_image_language,
            enable_adult_metadata: lib_opts
                .get("EnableAdultMetadata")
                .and_then(|v| v.as_bool())
                .unwrap_or(false),
            import_collections: lib_opts
                .get("ImportCollections")
                .and_then(|v| v.as_bool())
                .unwrap_or(false),
            min_collection_items,
            force_title_search: false,
            replace_metadata: false,
            replace_images: false,
            replace_local_image_paths: Vec::new(),
            fill_missing_only: false,
            refresh_non_chinese_title: false,
            defer_collection_sync: false,
            reuse_existing_canonical: false,
            local_sidecar_only: false,
            outbound_policy: emby_metadata::provider::OutboundPolicy::PublicOnly,
        }
    }

    pub fn image_limit(&self, image_type: &str) -> usize {
        if let Some(opt) = self
            .image_options
            .iter()
            .find(|o| o.image_type.eq_ignore_ascii_case(image_type))
        {
            return opt.limit;
        }
        match image_type {
            "Primary" | "Backdrop" | "Logo" | "Thumb" | "Banner" => 1,
            _ => 0,
        }
    }

    pub fn image_min_width(&self, image_type: &str) -> u32 {
        if let Some(opt) = self
            .image_options
            .iter()
            .find(|o| o.image_type.eq_ignore_ascii_case(image_type))
        {
            return opt.min_width;
        }
        0
    }
}

pub fn matching_type_options<'a>(
    lib_opts: &'a serde_json::Value,
    item_type: &str,
) -> Option<&'a serde_json::Value> {
    lib_opts
        .get("TypeOptions")
        .and_then(|v| v.as_array())
        .and_then(|arr| {
            arr.iter()
                .find(|opts| {
                    opts.get("Type")
                        .and_then(|v| v.as_str())
                        .map(|t| t.eq_ignore_ascii_case(item_type))
                        .unwrap_or(false)
                })
                .or_else(|| arr.first())
        })
}

pub fn configured_fetcher_order(
    type_options: &serde_json::Value,
    order_key: &str,
    enabled_key: &str,
) -> (Vec<String>, bool) {
    let explicit_order = type_options
        .get(order_key)
        .and_then(serde_json::Value::as_array)
        .map(|_| string_array(type_options, order_key));
    let enabled = type_options
        .get(enabled_key)
        .and_then(serde_json::Value::as_array)
        .map(|_| string_array(type_options, enabled_key));
    let is_explicitly_configured = explicit_order.is_some() || enabled.is_some();

    let selected = match (explicit_order, enabled) {
        (Some(order), Some(enabled)) if !order.is_empty() => order
            .into_iter()
            .filter(|name| {
                enabled
                    .iter()
                    .any(|configured| configured.eq_ignore_ascii_case(name))
            })
            .collect(),
        (Some(_), Some(enabled)) | (None, Some(enabled)) => enabled,
        (Some(order), None) => order,
        (None, None) => Vec::new(),
    };

    (selected, is_explicitly_configured)
}

pub fn string_array(value: &serde_json::Value, key: &str) -> Vec<String> {
    value
        .get(key)
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str())
                .map(String::from)
                .collect()
        })
        .unwrap_or_default()
}

/// 单个刮削源
pub struct ScrapeSource<'a> {
    pub name: &'a str,
    pub priority: u32,
    pub provider: &'a dyn MetadataProvider,
}

pub trait ScrapeSources {
    fn scrape_sources(&self) -> Vec<ScrapeSource<'_>>;
    fn manual_sources(&self) -> Vec<ScrapeSource<'_>>;
    fn has_effective_sources_for_options(&self, options: &ScrapeOptions) -> bool;
    fn has_effective_sources_for_library(
        &self,
        lib_opts: &serde_json::Value,
        content_type: &str,
    ) -> bool;
}

impl ScrapeSources for ProviderBundle {
    fn scrape_sources(&self) -> Vec<ScrapeSource<'_>> {
        // Preserve scan priorities even when an earlier provider is disabled.
        self.available()
            .map(|provider| {
                let name = provider.name();
                let priority = FETCHERS
                    .iter()
                    .find(|(canonical, _, _)| *canonical == name)
                    .map_or_else(|| provider.priority(), |(_, priority, _)| *priority);
                ScrapeSource {
                    name,
                    priority,
                    provider,
                }
            })
            .collect()
    }

    /// Manual refresh uses provider defaults when the library omits its order.
    fn manual_sources(&self) -> Vec<ScrapeSource<'_>> {
        self.available()
            .map(|provider| ScrapeSource {
                name: provider.name(),
                priority: provider.priority(),
                provider,
            })
            .collect()
    }

    fn has_effective_sources_for_options(&self, options: &ScrapeOptions) -> bool {
        let all = self.scrape_sources();
        !ordered_metadata_sources(&all, options, false).is_empty()
            || !ordered_images(&all, options).is_empty()
    }

    fn has_effective_sources_for_library(
        &self,
        lib_opts: &serde_json::Value,
        content_type: &str,
    ) -> bool {
        let item_types: &[&str] = if content_type.eq_ignore_ascii_case("tvshows") {
            &["Series", "Season", "Episode"]
        } else {
            &["Movie"]
        };
        item_types.iter().any(|item_type| {
            self.has_effective_sources_for_options(&ScrapeOptions::from_library_options(
                lib_opts, item_type,
            ))
        })
    }
}

pub(super) fn ordered_metadata_sources<'a>(
    providers: &'a [ScrapeSource<'a>],
    options: &ScrapeOptions,
    lock_data: bool,
) -> Vec<&'a ScrapeSource<'a>> {
    let mut sources = order_sources(
        providers,
        &options.metadata_fetcher_order,
        !options.metadata_fetchers_configured,
    );
    sources.retain(|s| !lock_data && s.provider.posterizarr().is_none());
    if !options.metadata_fetchers_configured {
        sources.retain(|item| !fetcher_matches(item.name, "Bangumi"));
    }
    sources
}

pub(super) fn ordered_images<'a>(
    providers: &'a [ScrapeSource<'a>],
    options: &ScrapeOptions,
) -> Vec<&'a ScrapeSource<'a>> {
    let mut sources = order_sources(
        providers,
        &options.image_fetcher_order,
        !options.image_fetchers_configured,
    );
    if !options.image_fetchers_configured {
        sources.retain(|item| {
            !fetcher_matches(item.name, "Posterizarr") && !fetcher_matches(item.name, "Bangumi")
        });
    }
    sources
}

pub(super) fn order_sources<'a>(
    providers: &'a [ScrapeSource<'a>],
    fetcher_order: &[String],
    use_default_when_empty: bool,
) -> Vec<&'a ScrapeSource<'a>> {
    if fetcher_order.is_empty() && use_default_when_empty {
        return providers.iter().collect();
    }

    fetcher_order
        .iter()
        .filter_map(|fetcher_name| {
            providers
                .iter()
                .find(|p| fetcher_matches(fetcher_name, p.name))
        })
        .collect()
}

pub(super) fn metadata_result_priority(
    options: &ScrapeOptions,
    source_index: usize,
    fallback_priority: u32,
) -> u32 {
    if options.metadata_fetchers_configured {
        source_index as u32 + 1
    } else {
        fallback_priority
    }
}

const FETCHERS: &[(&str, u32, &[&str])] = &[
    ("TheMovieDb", 1, &[]),
    ("TheTvDb", 2, &["the tvdb"]),
    ("FanArt", 3, &["fanart.tv", "fanarttv"]),
    ("Bangumi", 4, &["bgm", "bgm.tv"]),
    ("Posterizarr", 4, &[]),
];

pub fn fetcher_matches(configured_name: &str, provider_name: &str) -> bool {
    configured_name.eq_ignore_ascii_case(provider_name)
        || FETCHERS.iter().any(|(provider, _, aliases)| {
            provider_name.eq_ignore_ascii_case(provider)
                && aliases
                    .iter()
                    .any(|alias| configured_name.eq_ignore_ascii_case(alias))
        })
}
