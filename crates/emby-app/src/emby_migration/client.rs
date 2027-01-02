use emby_db::repo::playstate;
use reqwest::{Client, StatusCode, Url, header};

use super::*;

#[derive(Clone)]
pub struct SourceEmby {
    pub(super) client: Client,
    pub(super) base_url: Url,
    pub(super) api_key: String,
    pub(super) image_semaphore: Arc<Semaphore>,
}

pub(super) static SOURCE_EMBY_HTTP_CLIENT: LazyLock<Result<Client, String>> = LazyLock::new(|| {
    Client::builder()
        .no_proxy()
        .dns_resolver(emby_media::strm::metadata_blocking_dns_resolver())
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(90))
        // Never forward the source API key through an arbitrary redirect.
        // Administrators should enter the final Emby base URL explicitly.
        .redirect(reqwest::redirect::Policy::none())
        .user_agent("Linlang Emby Migration")
        .build()
        .map_err(|error| error.to_string())
});

pub(super) static SOURCE_IMAGE_SEMAPHORE: LazyLock<Arc<Semaphore>> =
    LazyLock::new(|| Arc::new(Semaphore::new(IMPORT_IMAGE_CONCURRENCY)));

static PREVIEW_BUDGET: LazyLock<Arc<Semaphore>> = LazyLock::new(|| Arc::new(Semaphore::new(4)));

pub(super) const MAX_SOURCE_JSON_BYTES: usize = 32 * 1024 * 1024;
pub(super) const MAX_PAGINATION_PAGES: usize = 2_000;
const MAX_CONSECUTIVE_PLAYBACK_HISTORY_TIMEOUTS: usize = 2;
pub(super) const MAX_SOURCE_ITEM_TARGETS_CACHE: usize = 100_000;
pub(super) const MAX_SERIES_PROVIDER_IDS_CACHE: usize = 100_000;

#[derive(Debug, Clone)]
pub(super) struct SourceUserItemState {
    pub(super) media: SourceMediaDescriptor,
    pub(super) watch: playstate::WatchStateSnapshot,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum UserStateQueryKind {
    Played,
    Resumable,
    Favorites,
}

#[derive(Debug, Clone)]
pub(super) struct SourcePlaylistSummary {
    pub(super) id: String,
    pub(super) name: String,
    pub(super) media_type: Option<String>,
}

#[derive(Debug, Clone)]
pub struct SourcePlaybackHistoryRow {
    pub date: String,
    pub(super) time: String,
    pub(super) user_id: String,
    pub(super) item_id: String,
    pub(super) item_name: String,
    pub(super) item_type: String,
    pub(super) duration_secs: i32,
    pub(super) remote_address: String,
}

/// Keep status and transport evidence until the portrait retry decision.
/// Other image consumers retain the same public AppError classification.
#[derive(Debug)]
pub(super) struct ImageFetchError {
    pub(super) error: AppError,
    pub(super) retryable: bool,
}

impl ImageFetchError {
    fn http(status: StatusCode, base_url: &Url) -> Self {
        Self {
            retryable: crate::error::transient_http_status(status),
            error: classify_source_http_status("image download", status, base_url),
        }
    }
}

impl From<AppError> for ImageFetchError {
    fn from(error: AppError) -> Self {
        Self {
            error,
            retryable: false,
        }
    }
}

#[derive(Debug)]
pub enum JsonFetchError {
    Http(StatusCode, AppError),
    TooLarge,
    Timeout(String),
    Other(AppError),
}

impl From<JsonFetchError> for AppError {
    fn from(value: JsonFetchError) -> Self {
        match value {
            JsonFetchError::TooLarge => {
                AppError::BadGateway("源 Emby 返回的数据超过 32 MiB 限制".into())
            }
            JsonFetchError::Timeout(msg) => AppError::GatewayTimeout(msg),
            JsonFetchError::Other(err) | JsonFetchError::Http(_, err) => err,
        }
    }
}

pub(super) fn is_loopback_host(url: &Url) -> bool {
    let Some(host) = url.host_str() else {
        return false;
    };
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    bare.eq_ignore_ascii_case("localhost")
        || bare.eq_ignore_ascii_case("localhost.")
        || bare
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

pub fn classify_source_http_status(
    operation: &str,
    status: StatusCode,
    base_url: &Url,
) -> AppError {
    if status == StatusCode::UNAUTHORIZED {
        if is_loopback_host(base_url) {
            return AppError::ValidationError(
                "源 Emby 认证失败（HTTP 401）：请检查 API Key 是否有效；若 Linlang 运行在 Docker 容器内，请勿填写 127.0.0.1 / localhost（会指向容器自身），请改用宿主机局域网 IP 或 host.docker.internal".into(),
            );
        }
        return AppError::ValidationError(
            "源 Emby 认证失败（HTTP 401）：请检查 API Key 是否正确且未被吊销".into(),
        );
    }
    if status == StatusCode::FORBIDDEN {
        return AppError::ValidationError(
            "源 Emby 拒绝访问（HTTP 403）：请确认使用的是具有管理员权限的 API Key".into(),
        );
    }
    if status.is_redirection() {
        return AppError::ValidationError(format!(
            "源 Emby 地址发生了重定向（HTTP {}），请直接填写最终的 http/https 地址",
            status.as_u16()
        ));
    }
    if status == StatusCode::NOT_FOUND {
        return AppError::ValidationError(format!(
            "源 Emby {operation} 返回 404，请检查服务器地址是否正确（请填基础地址，无需附带 /web 等路径）"
        ));
    }
    if status == StatusCode::TOO_MANY_REQUESTS {
        return AppError::ServiceUnavailable(format!(
            "源 Emby {operation} 请求过于频繁（HTTP 429），请稍后重试"
        ));
    }
    AppError::BadGateway(format!("源 Emby {operation} 返回异常状态（HTTP {status}）"))
}

fn classify_source_transport_error(
    operation: &str,
    error: reqwest::Error,
    base_url: &Url,
) -> JsonFetchError {
    let is_timeout = error.is_timeout();
    let is_connect = error.is_connect();
    tracing::warn!(
        operation,
        error = %error.without_url(),
        "Source Emby transport error"
    );
    if is_timeout {
        return JsonFetchError::Timeout(format!(
            "连接源 Emby {operation} 超时，请检查网络或服务器负载"
        ));
    }
    if is_connect {
        if is_loopback_host(base_url) {
            return JsonFetchError::Other(AppError::BadGateway(
                "无法连接到源 Emby：若 Linlang 运行在 Docker 容器内，请勿使用 127.0.0.1 / localhost，请改用宿主机局域网 IP 或 host.docker.internal".into(),
            ));
        }
        return JsonFetchError::Other(AppError::BadGateway(format!(
            "无法连接到源 Emby 服务器（{operation}），请检查地址、端口与网络连通性"
        )));
    }
    JsonFetchError::Other(AppError::BadGateway(format!(
        "请求源 Emby {operation} 失败，请检查网络连接或反代配置"
    )))
}

impl SourceEmby {
    pub fn new(server_url: &str, api_key: &str) -> AppResult<Self> {
        let api_key = api_key.trim();
        if api_key.is_empty() {
            return Err(AppError::ValidationError("ApiKey is required".into()));
        }
        let mut base_url = emby_core::outbound::validate_http_url(server_url.trim())
            .map_err(|_| AppError::ValidationError("ServerUrl is not a valid URL".into()))?;
        if base_url.host_str().is_none()
            || base_url.query().is_some()
            || base_url.fragment().is_some()
        {
            return Err(AppError::ValidationError(
                "ServerUrl must be a server base URL without query or fragment".into(),
            ));
        }
        let path = format!("{}/", base_url.path().trim_end_matches('/'));
        base_url.set_path(&path);
        let client = SOURCE_EMBY_HTTP_CLIENT
            .as_ref()
            .map(Clone::clone)
            .map_err(|error| {
                AppError::InternalError(format!("Cannot create Emby client: {error}"))
            })?;
        Ok(Self {
            client,
            base_url,
            api_key: api_key.to_owned(),
            image_semaphore: Arc::clone(&SOURCE_IMAGE_SEMAPHORE),
        })
    }

    #[doc(hidden)]
    pub fn endpoint(&self, segments: &[&str]) -> AppResult<Url> {
        let mut url = self.base_url.clone();
        {
            let mut path = url.path_segments_mut().map_err(|_| {
                AppError::ValidationError("ServerUrl cannot be used as a base URL".into())
            })?;
            path.pop_if_empty();
            for segment in segments {
                if matches!(segment.trim(), "" | "." | "..")
                    || segment.contains(['/', '\\'])
                    || segment.chars().any(char::is_control)
                {
                    return Err(AppError::ValidationError(
                        "Invalid source Emby endpoint segment".into(),
                    ));
                }
                path.push(segment);
            }
        }
        Ok(url)
    }

    #[doc(hidden)]
    pub async fn get_json_bounded(
        &self,
        url: Url,
        operation: &str,
        timeout_override: Option<Duration>,
    ) -> Result<Value, JsonFetchError> {
        if url.origin() != self.base_url.origin()
            || emby_core::outbound::validate_http_url(url.as_str()).is_err()
            || !url.path().starts_with(self.base_url.path())
        {
            return Err(JsonFetchError::Other(AppError::ValidationError(
                "Invalid source request URL".into(),
            )));
        }
        let mut req = self
            .client
            .get(url)
            .header("X-Emby-Token", &self.api_key)
            .header(header::ACCEPT, "application/json");
        if let Some(timeout) = timeout_override {
            req = req.timeout(timeout);
        }
        let response = req
            .send()
            .await
            .map_err(|error| classify_source_transport_error(operation, error, &self.base_url))?;
        if !response.status().is_success() {
            return Err(JsonFetchError::Http(
                response.status(),
                classify_source_http_status(operation, response.status(), &self.base_url),
            ));
        }
        if response
            .content_length()
            .is_some_and(|len| len > MAX_SOURCE_JSON_BYTES as u64)
        {
            return Err(JsonFetchError::TooLarge);
        }
        let mut stream = response.bytes_stream();
        let mut bytes = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|error| {
                let is_timeout = error.is_timeout();
                tracing::warn!(operation, error = %error.without_url(), "Source Emby body read error");
                if is_timeout {
                    JsonFetchError::Timeout(format!("读取源 Emby {operation} 响应超时"))
                } else {
                    JsonFetchError::Other(AppError::BadGateway(format!(
                        "读取源 Emby {operation} 响应失败"
                    )))
                }
            })?;
            if bytes
                .len()
                .checked_add(chunk.len())
                .is_none_or(|size| size > MAX_SOURCE_JSON_BYTES)
            {
                return Err(JsonFetchError::TooLarge);
            }
            bytes.extend_from_slice(&chunk);
        }
        serde_json::from_slice::<Value>(&bytes).map_err(|error| {
            tracing::warn!(operation, %error, "Source Emby returned invalid JSON");
            JsonFetchError::Other(AppError::BadGateway(format!(
                "源 Emby {operation} 返回了无效的 JSON 响应，请确认填写的是 Emby 服务器地址而非网页或网关登录页"
            )))
        })
    }

    pub(super) async fn get_json(&self, url: Url, operation: &str) -> AppResult<Value> {
        self.get_json_bounded(url, operation, None)
            .await
            .map_err(AppError::from)
    }

    /// Probes whether the source Emby exposes the official Playback Reporting
    /// read-only API. Any non-200 or invalid response degrades cleanly to `false`.
    pub(super) async fn has_playback_reporting(&self) -> bool {
        let Ok(url) = self.endpoint(&["user_usage_stats", "type_filter_list"]) else {
            return false;
        };
        match self
            .get_json_bounded(
                url,
                "playback reporting probe",
                Some(Duration::from_secs(5)),
            )
            .await
        {
            Ok(value) => value.is_array(),
            Err(_) => false,
        }
    }

    /// Generic safe paginator for Emby list endpoints that converts each page
    /// on the fly using [`PageTracker`] instead of retaining raw JSON across pages.
    pub(super) async fn fetch_paginated_mapped<T, F, M>(
        &self,
        operation: &str,
        mut build_url: F,
        mut map_item: M,
    ) -> AppResult<Vec<T>>
    where
        F: FnMut(usize) -> AppResult<Url>,
        M: FnMut(&Value) -> AppResult<T>,
    {
        let mut out = Vec::new();
        let mut cursor = SourcePageCursor::new(operation);
        while let Some(page) = cursor
            .next_mapped(
                |start| {
                    let url = build_url(start);
                    async move { self.list_page(url?, operation).await }
                },
                |items| {
                    items
                        .iter()
                        .map(&mut map_item)
                        .collect::<AppResult<Vec<T>>>()
                },
            )
            .await?
        {
            out.extend(page.items);
        }
        Ok(out)
    }

    async fn list_page(&self, url: Url, operation: &str) -> AppResult<SourcePageData> {
        SourcePageData::parse(self.get_json(url, operation).await?, operation)
    }

    #[doc(hidden)]
    pub async fn fetch_paginated_items<F>(
        &self,
        operation: &str,
        build_url: F,
    ) -> AppResult<Vec<Value>>
    where
        F: FnMut(usize) -> AppResult<Url>,
    {
        self.fetch_paginated_mapped(operation, build_url, |item| Ok(item.clone()))
            .await
    }

    async fn user_page(&self, start: usize) -> AppResult<SourcePageData> {
        let mut url = self.endpoint(&["Users", "Query"])?;
        url.query_pairs_mut()
            .append_pair("StartIndex", &start.to_string())
            .append_pair("Limit", &SOURCE_PAGE_SIZE.to_string());
        match self.get_json_bounded(url, "user listing", None).await {
            Ok(value) => SourcePageData::parse(value, "user listing"),
            Err(JsonFetchError::Http(
                StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED,
                _,
            )) if start == 0 => {
                // The legacy endpoint returns one complete list without offsets.
                let mut page = self
                    .list_page(self.endpoint(&["Users"])?, "user listing")
                    .await?;
                if page.total.is_some_and(|n| n > 0 && n != page.items.len()) {
                    return Err(AppError::BadGateway(
                        "Incomplete legacy user listing".into(),
                    ));
                }
                page.total = Some(page.items.len());
                Ok(page)
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn preview_users(&self) -> AppResult<Vec<SourceUser>> {
        let mut users = Vec::new();
        let mut ids = HashSet::new();
        let mut cursor = SourcePageCursor::new("user listing");
        while let Some(page) = cursor.next(|start| self.user_page(start)).await? {
            for item in &page.items {
                let user = source_user(item)
                    .filter(|user| ids.insert(user.id.clone()))
                    .ok_or_else(|| {
                        AppError::BadGateway("Invalid or duplicate source user identity".into())
                    })?;
                users.push(user);
            }
        }
        Ok(users)
    }

    async fn preview_libraries(&self) -> AppResult<Vec<SourceLibrary>> {
        let folders = self
            .get_json(
                self.endpoint(&["Library", "VirtualFolders"])?,
                "library listing",
            )
            .await?;
        let libraries = strict_value_items(&folders, "library listing")?
            .iter()
            .map(|item| {
                source_library(item)
                    .ok_or_else(|| AppError::BadGateway("Invalid source library identity".into()))
            })
            .collect::<AppResult<Vec<_>>>()?;
        validate_library_aliases(&libraries)?;
        Ok(libraries)
    }

    pub async fn preview(&self) -> AppResult<MigrationPreview> {
        self.checked_preview(None).await
    }

    pub(super) async fn checked_preview(
        &self,
        own_id: Option<&str>,
    ) -> AppResult<MigrationPreview> {
        let system = self
            .get_json(self.endpoint(&["System", "Info"])?, "system info")
            .await?;
        let server_id = string_field(&system, "Id")
            .ok_or_else(|| AppError::BadGateway("Missing source Emby System/Info.Id".into()))?;
        if let Some(own_id) = own_id {
            reject_self_source_server(&server_id, own_id)?;
        }
        let (libraries, users, playback_reporting_available) = tokio::join!(
            self.preview_libraries(),
            self.preview_users(),
            self.has_playback_reporting()
        );
        Ok(MigrationPreview {
            server_name: string_field(&system, "ServerName")
                .or_else(|| string_field(&system, "Name"))
                .unwrap_or_else(|| "Emby".into()),
            server_version: string_field(&system, "Version").unwrap_or_default(),
            server_id,
            libraries: libraries?,
            users: users?,
            existing_users: Vec::new(),
            playback_reporting_available,
            current_playback_retention_days: 0,
        })
    }

    pub(super) async fn preview_with_images(&self, own_id: &str) -> AppResult<MigrationPreview> {
        let mut preview = self.checked_preview(Some(own_id)).await?;
        let thumbnail_jobs = preview
            .libraries
            .iter()
            .enumerate()
            .filter(|(_, library)| library.primary_image_tag.is_some())
            .take(64)
            .map(|(index, library)| {
                (
                    index,
                    library
                        .primary_image_item_id
                        .clone()
                        .unwrap_or_else(|| library.item_id.clone()),
                )
            })
            .collect::<Vec<_>>();
        let thumbnails = futures_util::stream::iter(
            thumbnail_jobs
                .into_iter()
                .map(|(index, item_id)| {
                    let source = self.clone();
                    async move {
                        let Ok(permit) = PREVIEW_BUDGET.clone().acquire_owned().await else {
                            return (index, None);
                        };
                        let image = source
                            .image_resized(
                                "Items",
                                &item_id,
                                "Primary",
                                0,
                                Some(PREVIEW_IMAGE_SIZE),
                                MAX_PREVIEW_IMAGE_BYTES,
                            )
                            .await;
                        let data_url = match image {
                            Ok(Some(image)) => tokio::task::spawn_blocking(move || {
                                let _permit = permit;
                                preview_image_data_url(image)
                            }).await.ok().flatten(),
                            Ok(None) => None,
                            Err(error) => {
                                tracing::debug!(%error, source_item_id = %item_id, "Cannot load Emby library preview image");
                                None
                            }
                        };
                        (index, data_url)
                    }
                }),
        )
        .buffer_unordered(IMPORT_IMAGE_CONCURRENCY)
        .collect::<Vec<_>>()
        .await;
        for (index, data_url) in thumbnails {
            preview.libraries[index].primary_image_data_url = data_url;
        }
        Ok(preview)
    }

    #[doc(hidden)]
    pub async fn item_page(
        &self,
        parent_id: &str,
        include_types: &str,
        start_index: usize,
    ) -> AppResult<SourcePageData> {
        let mut url = self.endpoint(&["Items"])?;
        url.query_pairs_mut()
            .append_pair("ParentId", parent_id)
            .append_pair("Recursive", "true")
            .append_pair("IncludeItemTypes", include_types)
            // Emby may group multiple physical versions at the query layer.
            // Import each version so Linlang can rebuild the same canonical
            // work with independently addressable media sources.
            .append_pair("GroupItems", "false");
        self.finish_page(url, start_index, SOURCE_ITEM_FIELDS, "item listing")
            .await
    }

    pub(super) async fn collection_page(
        &self,
        parent_id: &str,
        start_index: usize,
    ) -> AppResult<SourcePageData> {
        let mut url = self.endpoint(&["Items"])?;
        url.query_pairs_mut()
            .append_pair("ParentId", parent_id)
            .append_pair("Recursive", "true")
            .append_pair("IncludeItemTypes", "BoxSet");
        self.finish_page(
            url,
            start_index,
            SOURCE_COLLECTION_FIELDS,
            "collection listing",
        )
        .await
    }

    async fn finish_page(
        &self,
        mut url: Url,
        start_index: usize,
        fields: &str,
        operation: &str,
    ) -> AppResult<SourcePageData> {
        url.query_pairs_mut()
            .append_pair("EnableTotalRecordCount", "true")
            .append_pair("Fields", fields)
            .append_pair("StartIndex", &start_index.to_string())
            .append_pair("Limit", &SOURCE_PAGE_SIZE.to_string())
            .append_pair(
                "EnableImageTypes",
                "Primary,Backdrop,Thumb,Logo,Banner,Art,Disc",
            );
        self.list_page(url, operation).await
    }

    pub(super) async fn collection_members(
        &self,
        collection_id: &str,
    ) -> AppResult<CollectionMembers> {
        let mut members = CollectionMembers::default();
        let mut cursor = SourcePageCursor::new("collection members");
        while let Some(page) = cursor
            .next(|start| async move {
                let mut url = self.endpoint(&["Items"])?;
                url.query_pairs_mut()
                    .append_pair("ParentId", collection_id)
                    .append_pair("Recursive", "false")
                    .append_pair("IncludeItemTypes", "Movie,Series,Episode,Video")
                    .append_pair("GroupItems", "false")
                    .append_pair("EnableTotalRecordCount", "true")
                    .append_pair("Fields", SOURCE_COLLECTION_MEMBER_FIELDS)
                    .append_pair("StartIndex", &start.to_string())
                    .append_pair("Limit", &SOURCE_PAGE_SIZE.to_string())
                    .append_pair("EnableImages", "false");
                self.list_page(url, "collection members").await
            })
            .await?
        {
            members.extend(page);
        }
        Ok(members)
    }

    /// Batch-fetches `ProviderIds` for parent Series IDs (or generic item IDs)
    /// so Episode/Season coordinate keys can be derived without N+1 requests.
    pub(super) async fn items_provider_ids_by_ids(
        &self,
        ids: &[String],
    ) -> AppResult<HashMap<String, Value>> {
        let mut out = HashMap::new();
        for chunk in ids.chunks(PERSON_BATCH_SIZE) {
            let mut url = self.endpoint(&["Items"])?;
            url.query_pairs_mut()
                .append_pair("Ids", &chunk.join(","))
                .append_pair("Fields", "ProviderIds")
                .append_pair("Limit", &chunk.len().to_string())
                .append_pair("EnableImages", "false");
            let value = self.get_json(url, "parent provider IDs").await?;
            for item in strict_value_items(&value, "parent provider IDs")? {
                if let Some(id) = string_field(item, "Id") {
                    out.insert(
                        id,
                        item.get("ProviderIds")
                            .cloned()
                            .unwrap_or_else(|| json!({})),
                    );
                }
            }
        }
        Ok(out)
    }

    /// Queries one slice of a source user's item states (played / resumable /
    /// favorites) using Emby 4.8+ compatible `UserDataPlayCount,UserDataLastPlayedDate`
    /// fields and converts each page immediately into compact DTOs.
    pub(super) async fn user_items_by_filter(
        &self,
        source_user_id: &str,
        kind: UserStateQueryKind,
    ) -> AppResult<Vec<SourceUserItemState>> {
        let op = match kind {
            UserStateQueryKind::Played => "user played items",
            UserStateQueryKind::Resumable => "user resumable items",
            UserStateQueryKind::Favorites => "user favorite items",
        };
        let parsed = self
            .fetch_paginated_mapped(
                op,
                |start| {
                    let mut url = self.endpoint(&["Users", source_user_id, "Items"])?;
                    let mut pairs = url.query_pairs_mut();
                    pairs
                        .append_pair("Recursive", "true")
                        .append_pair("GroupItems", "false")
                        .append_pair("GroupItemsIntoCollections", "false")
                        .append_pair("EnableUserData", "true")
                        .append_pair("EnableImages", "false")
                        .append_pair("EnableTotalRecordCount", "true")
                        .append_pair(
                            "Fields",
                            "Path,ProviderIds,SeriesId,ParentIndexNumber,IndexNumber,IndexNumberEnd,RunTimeTicks,UserDataPlayCount,UserDataLastPlayedDate",
                        )
                        .append_pair("StartIndex", &start.to_string())
                        .append_pair("Limit", &SOURCE_PAGE_SIZE.to_string());
                    match kind {
                        UserStateQueryKind::Played => {
                            pairs
                                .append_pair("IsPlayed", "true")
                                .append_pair("IncludeItemTypes", "Movie,Episode,Video");
                        }
                        UserStateQueryKind::Resumable => {
                            pairs
                                .append_pair("Filters", "IsResumable")
                                .append_pair("IncludeItemTypes", "Movie,Episode,Video");
                        }
                        UserStateQueryKind::Favorites => {
                            pairs
                                .append_pair("IsFavorite", "true")
                                .append_pair(
                                    "IncludeItemTypes",
                                    "Movie,Episode,Video,Series,Season",
                                );
                        }
                    }
                    drop(pairs);
                    Ok(url)
                },
                |item| Ok(parse_source_user_item_state(item)),
            )
            .await?;

        Ok(parsed.into_iter().flatten().collect())
    }

    /// Queries the user's favorite BoxSets independently so both Emby and
    /// Linlang collection branches are reliably exercised.
    pub(super) async fn user_favorite_boxset_ids(
        &self,
        source_user_id: &str,
    ) -> AppResult<Vec<String>> {
        let parsed = self
            .fetch_paginated_mapped(
                "user favorite collections",
                |start| {
                    let mut url = self.endpoint(&["Users", source_user_id, "Items"])?;
                    url.query_pairs_mut()
                        .append_pair("Recursive", "true")
                        .append_pair("IncludeItemTypes", "BoxSet")
                        .append_pair("IsFavorite", "true")
                        .append_pair("EnableUserData", "true")
                        .append_pair("EnableImages", "false")
                        .append_pair("EnableTotalRecordCount", "true")
                        .append_pair("StartIndex", &start.to_string())
                        .append_pair("Limit", &SOURCE_PAGE_SIZE.to_string());
                    Ok(url)
                },
                |item| Ok(string_field(item, "Id")),
            )
            .await?;
        Ok(parsed.into_iter().flatten().collect())
    }

    pub(super) async fn user_playlists(
        &self,
        source_user_id: &str,
    ) -> AppResult<Vec<SourcePlaylistSummary>> {
        let parsed = self
            .fetch_paginated_mapped(
                "user playlists",
                |start| {
                    let mut url = self.endpoint(&["Users", source_user_id, "Items"])?;
                    url.query_pairs_mut()
                        .append_pair("Recursive", "true")
                        .append_pair("IncludeItemTypes", "Playlist")
                        .append_pair("Fields", "MediaType")
                        .append_pair("EnableImages", "false")
                        .append_pair("EnableTotalRecordCount", "true")
                        .append_pair("StartIndex", &start.to_string())
                        .append_pair("Limit", &SOURCE_PAGE_SIZE.to_string());
                    Ok(url)
                },
                |item| {
                    Ok(string_field(item, "Id").map(|id| SourcePlaylistSummary {
                        id,
                        name: string_field(item, "Name").unwrap_or_else(|| "未命名播放列表".into()),
                        media_type: string_field(item, "MediaType"),
                    }))
                },
            )
            .await?;
        Ok(parsed.into_iter().flatten().collect())
    }

    /// Returns `(valid_members, malformed_count)` so incomplete DTOs
    /// are counted as unresolved instead of silently dropped before container replacement.
    pub(super) async fn playlist_items(
        &self,
        source_user_id: &str,
        playlist_id: &str,
    ) -> AppResult<(Vec<SourceMediaDescriptor>, usize)> {
        let parsed = self
            .fetch_paginated_mapped(
                "playlist items",
                |start| {
                    let mut url = self.endpoint(&["Playlists", playlist_id, "Items"])?;
                    url.query_pairs_mut()
                        .append_pair("UserId", source_user_id)
                        .append_pair("Fields", SOURCE_COLLECTION_MEMBER_FIELDS)
                        .append_pair("EnableImages", "false")
                        .append_pair("EnableTotalRecordCount", "true")
                        .append_pair("StartIndex", &start.to_string())
                        .append_pair("Limit", &SOURCE_PAGE_SIZE.to_string());
                    Ok(url)
                },
                |item| Ok(playlist_member(item)),
            )
            .await?;
        let mut members = Vec::with_capacity(parsed.len());
        let mut malformed = 0usize;
        for entry in parsed {
            match entry {
                Some(m) => members.push(m),
                None => malformed += 1,
            }
        }
        Ok((members, malformed))
    }

    pub(super) fn playback_history_cursor(
        &self,
        win_start: chrono::NaiveDate,
        win_end: chrono::NaiveDate,
    ) -> PlaybackHistoryWindowCursor {
        PlaybackHistoryWindowCursor::new(win_start, win_end)
    }

    /// Fetches Playback Reporting `UserPlaylist` rows for the exact closed local
    /// date interval `[win_start, win_end]`. Automatically bisects the window
    /// (down to 1 day) on oversized responses and up to a bounded consecutive
    /// timeout streak.
    #[doc(hidden)]
    pub async fn user_playback_history_window(
        &self,
        source_user_id_raw: &str,
        win_start: chrono::NaiveDate,
        win_end: chrono::NaiveDate,
    ) -> AppResult<Vec<SourcePlaybackHistoryRow>> {
        let mut cursor = self.playback_history_cursor(win_start, win_end);
        let mut out = Vec::new();
        while let Some(rows) = cursor.next(self, source_user_id_raw).await? {
            out.extend(rows);
        }
        Ok(out)
    }

    pub(super) async fn people_by_ids(&self, ids: &[&str]) -> AppResult<Vec<Value>> {
        let mut url = self.endpoint(&["Items"])?;
        url.query_pairs_mut()
            .append_pair("Ids", &ids.join(","))
            .append_pair("Fields", SOURCE_PERSON_FIELDS)
            .append_pair("Limit", &ids.len().to_string())
            .append_pair("EnableImageTypes", "Primary");
        let value = self.get_json(url, "person metadata").await?;
        Ok(strict_value_items(&value, "person metadata")?.to_vec())
    }

    pub(super) async fn image(
        &self,
        prefix: &str,
        item_id: &str,
        image_type: &str,
        index: i32,
    ) -> AppResult<Option<DownloadedImage>> {
        self.image_classified(prefix, item_id, image_type, index)
            .await
            .map_err(|failure| failure.error)
    }

    pub(super) async fn image_classified(
        &self,
        prefix: &str,
        item_id: &str,
        image_type: &str,
        index: i32,
    ) -> Result<Option<DownloadedImage>, ImageFetchError> {
        let _permit =
            self.image_semaphore.acquire().await.map_err(|_| {
                AppError::ServiceUnavailable("源 Emby 图片下载并发队列暂不可用".into())
            })?;
        self.fetch_image(
            prefix,
            item_id,
            image_type,
            index,
            None,
            MAX_SOURCE_IMAGE_BYTES,
        )
        .await
    }

    pub(super) async fn image_resized(
        &self,
        prefix: &str,
        item_id: &str,
        image_type: &str,
        index: i32,
        max_size: Option<u32>,
        max_bytes: usize,
    ) -> AppResult<Option<DownloadedImage>> {
        self.fetch_image(prefix, item_id, image_type, index, max_size, max_bytes)
            .await
            .map_err(|failure| failure.error)
    }

    async fn fetch_image(
        &self,
        prefix: &str,
        item_id: &str,
        image_type: &str,
        index: i32,
        max_size: Option<u32>,
        max_bytes: usize,
    ) -> Result<Option<DownloadedImage>, ImageFetchError> {
        let index_text = index.to_string();
        let indexed_image = image_type.eq_ignore_ascii_case("Backdrop")
            || image_type.eq_ignore_ascii_case("Chapter");
        let segments = if index == 0 && !indexed_image {
            vec![prefix, item_id, "Images", image_type]
        } else {
            vec![prefix, item_id, "Images", image_type, &index_text]
        };
        let mut url = self.endpoint(&segments)?;
        if let Some(max_size) = max_size {
            url.query_pairs_mut()
                .append_pair("maxWidth", &max_size.to_string())
                .append_pair("maxHeight", &max_size.to_string())
                .append_pair("quality", "85");
        }
        let mut request = self.client.get(url).header("X-Emby-Token", &self.api_key);
        if max_size.is_some() {
            request = request.timeout(Duration::from_secs(15));
        }
        let response = request.send().await.map_err(|error| ImageFetchError {
            retryable: crate::error::transient_http_transport(&error),
            error: classify_source_transport_error("image download", error, &self.base_url).into(),
        })?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !response.status().is_success() {
            return Err(ImageFetchError::http(response.status(), &self.base_url));
        }
        if response
            .content_length()
            .is_some_and(|length| length > max_bytes as u64)
        {
            return Err(AppError::ValidationError(format!(
                "Source image exceeds {max_bytes} bytes"
            ))
            .into());
        }
        let content_type = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let mut stream = response.bytes_stream();
        let mut bytes = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|error| ImageFetchError {
                retryable: crate::error::transient_http_transport(&error),
                error: if error.is_timeout() {
                    AppError::GatewayTimeout("读取源 Emby 图片响应超时".into())
                } else {
                    AppError::BadGateway("读取源 Emby 图片响应失败".into())
                },
            })?;
            if bytes
                .len()
                .checked_add(chunk.len())
                .is_none_or(|size| size > max_bytes)
            {
                return Err(AppError::ValidationError(format!(
                    "Source image exceeds {max_bytes} bytes"
                ))
                .into());
            }
            bytes.extend_from_slice(&chunk);
        }
        // Some stale Emby image records return HTTP 200 with an empty body.
        // Treat that exactly like a missing optional image instead of storing
        // the SHA-256 tag of an invalid zero-byte blob.
        if bytes.is_empty() {
            return Ok(None);
        }
        Ok(Some(DownloadedImage {
            bytes,
            content_type,
        }))
    }
}

pub(super) fn playlist_member(item: &Value) -> Option<SourceMediaDescriptor> {
    match string_field(item, "Type")?.as_str() {
        // Recognized non-video members are intentionally ignored later.
        "Movie" | "Episode" | "Video" | "Audio" | "MusicAlbum" | "MusicArtist" | "MusicVideo"
        | "Photo" | "PhotoAlbum" | "AudioBook" | "Book" | "Trailer" | "Series" | "Season"
        | "Folder" | "BoxSet" | "Playlist" | "Channel" | "LiveTvChannel" | "Program"
        | "Recording" => SourceMediaDescriptor::from_value(item),
        _ => None,
    }
}

pub struct SourcePageData {
    items: Vec<Value>,
    total: Option<usize>,
}

impl SourcePageData {
    fn parse(mut value: Value, operation: &str) -> AppResult<Self> {
        let total = usize_field(&value, "TotalRecordCount");
        if total.is_none() && value.get("TotalRecordCount").is_some_and(|v| !v.is_null()) {
            return Err(AppError::BadGateway(format!("Invalid {operation} count")));
        }
        let items = match &mut value {
            Value::Array(items) => Some(items),
            Value::Object(object) => object.get_mut("Items").and_then(Value::as_array_mut),
            _ => None,
        }
        .ok_or_else(|| {
            AppError::BadGateway(format!(
                "源 Emby {operation} 响应缺少 Items 数组，请确认源服务器接口正常"
            ))
        })?;
        Ok(Self {
            items: std::mem::take(items),
            total,
        })
    }
}

pub struct SourcePage<T = Value> {
    // The streaming adapter's public test API calls this offset "start".
    pub start: usize,
    pub items: Vec<T>,
    pub expected_total: Option<usize>,
    pub(super) done: bool,
}

impl SourcePage {
    pub(super) fn pass_total(&self) -> usize {
        self.expected_total
            .unwrap_or(0)
            .max(self.start.saturating_add(self.items.len()))
    }
}

pub(super) struct SourcePageCursor {
    tracker: PageTracker,
    done: bool,
}

impl SourcePageCursor {
    pub(super) fn new(operation: impl Into<String>) -> Self {
        Self {
            tracker: PageTracker::new(operation),
            done: false,
        }
    }

    pub(super) async fn next<Fut>(
        &mut self,
        fetch: impl FnOnce(usize) -> Fut,
    ) -> AppResult<Option<SourcePage>>
    where
        Fut: Future<Output = AppResult<SourcePageData>>,
    {
        self.next_mapped(fetch, Ok).await
    }

    async fn next_mapped<T, Fut>(
        &mut self,
        fetch: impl FnOnce(usize) -> Fut,
        convert: impl FnOnce(Vec<Value>) -> AppResult<Vec<T>>,
    ) -> AppResult<Option<SourcePage<T>>>
    where
        Fut: Future<Output = AppResult<SourcePageData>>,
    {
        if self.done {
            return Ok(None);
        }
        // Errors are terminal. Only a validated non-final page reopens the cursor.
        self.done = true;
        let start = self.tracker.next_start()?;
        let SourcePageData { items, total } = fetch(start).await?;
        let done = self.tracker.record_page(&items, total)? == PageDecision::Done;
        let items = convert(items)?;
        self.done = done;
        Ok(Some(SourcePage {
            start,
            items,
            expected_total: self.tracker.expected_total(),
            done,
        }))
    }
}

#[derive(Default)]
pub(super) struct CollectionMembers {
    pub(super) descriptors: Vec<SourceMediaDescriptor>,
    pub(super) malformed: usize,
}

impl CollectionMembers {
    fn extend(&mut self, page: SourcePage) {
        for item in page.items {
            match SourceMediaDescriptor::from_value(&item) {
                Some(descriptor) => self.descriptors.push(descriptor),
                None => self.malformed += 1,
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PageDecision {
    Continue,
    Done,
}

/// Validation and offset state for `SourcePageCursor`.
///
/// Guarantees:
/// - Rejects exceeding `MAX_PAGINATION_PAGES`.
/// - Rejects early empty pages before reaching a reported positive `TotalRecordCount`.
/// - Continues when `TotalRecordCount` is absent/zero until an empty page arrives.
/// - Rejects adjacent or non-adjacent repeated pages (keyed by `(Id, PlaylistItemId)`
///   so legitimate duplicate playlist entries remain valid).
pub struct PageTracker {
    operation: String,
    start_index: usize,
    pages_fetched: usize,
    expected_total: Option<usize>,
    seen_sigs: HashSet<[u8; 32]>,
}

impl PageTracker {
    pub fn new(operation: impl Into<String>) -> Self {
        Self {
            operation: operation.into(),
            start_index: 0,
            pages_fetched: 0,
            expected_total: None,
            seen_sigs: HashSet::new(),
        }
    }

    pub(super) fn expected_total(&self) -> Option<usize> {
        self.expected_total
    }

    pub fn next_start(&mut self) -> AppResult<usize> {
        if self.pages_fetched >= MAX_PAGINATION_PAGES {
            return Err(AppError::BadGateway(format!(
                "源 Emby {} 分页数量超过安全上限（{MAX_PAGINATION_PAGES} 页）",
                self.operation
            )));
        }
        self.pages_fetched += 1;
        Ok(self.start_index)
    }

    pub fn record_page(
        &mut self,
        items: &[Value],
        total: Option<usize>,
    ) -> AppResult<PageDecision> {
        if let Some(t) = total.filter(|t| *t > 0) {
            self.expected_total = Some(self.expected_total.map_or(t, |prev| prev.max(t)));
        }
        if items.is_empty() {
            if let Some(expected) = self.expected_total
                && self.start_index < expected
            {
                return Err(AppError::BadGateway(format!(
                    "源 Emby {} 分页响应提前截断（StartIndex={}，TotalRecordCount={expected}）",
                    self.operation, self.start_index
                )));
            }
            return Ok(PageDecision::Done);
        }
        let mut hash = Sha256::new();
        for item in items {
            for field in ["Id", "PlaylistItemId"] {
                let id = string_field(item, field).unwrap_or_default();
                hash.update((id.len() as u64).to_be_bytes());
                hash.update(id.as_bytes());
            }
        }
        let sig = hash.finalize().into();
        if !self.seen_sigs.insert(sig) {
            return Err(AppError::BadGateway(format!(
                "源 Emby {} 在 StartIndex={} 返回了重复分页",
                self.operation, self.start_index
            )));
        }
        self.start_index = self.start_index.saturating_add(items.len());
        if let Some(expected) = self.expected_total
            && self.start_index >= expected
        {
            return Ok(PageDecision::Done);
        }
        Ok(PageDecision::Continue)
    }
}

pub struct DownloadedImage {
    pub bytes: Vec<u8>,
    pub content_type: Option<String>,
}

pub(super) struct PlaybackHistoryWindowCursor {
    stack: Vec<(chrono::NaiveDate, chrono::NaiveDate)>,
    consecutive_timeouts: usize,
}

impl PlaybackHistoryWindowCursor {
    pub(super) fn new(win_start: chrono::NaiveDate, win_end: chrono::NaiveDate) -> Self {
        Self {
            stack: vec![(win_start, win_end)],
            consecutive_timeouts: 0,
        }
    }

    pub(super) async fn next(
        &mut self,
        source: &SourceEmby,
        source_user_id_raw: &str,
    ) -> AppResult<Option<Vec<SourcePlaybackHistoryRow>>> {
        self.next_with(|start, end| async move {
            let days_span = (end - start).num_days().max(0);
            let end_str = end.format("%Y-%m-%d").to_string();
            let mut url = source
                .endpoint(&["user_usage_stats", "UserPlaylist"])
                .map_err(JsonFetchError::Other)?;
            url.query_pairs_mut()
                .append_pair("days", &days_span.to_string())
                .append_pair("end_date", &end_str)
                .append_pair("user_id", source_user_id_raw)
                .append_pair("aggregate_data", "false");
            source.get_json_bounded(url, "playback history", None).await
        })
        .await
    }

    pub(super) async fn next_with<F, Fut>(
        &mut self,
        mut fetch: F,
    ) -> AppResult<Option<Vec<SourcePlaybackHistoryRow>>>
    where
        F: FnMut(chrono::NaiveDate, chrono::NaiveDate) -> Fut,
        Fut: Future<Output = Result<Value, JsonFetchError>>,
    {
        while let Some((start, end)) = self.stack.pop() {
            let days_span = (end - start).num_days().max(0);
            match fetch(start, end).await {
                Ok(value) => {
                    self.consecutive_timeouts = 0;
                    match parse_clipped_playback_history_rows(&value, start, end) {
                        Ok(rows) => return Ok(Some(rows)),
                        Err(err) => {
                            self.stack.clear();
                            return Err(err);
                        }
                    }
                }
                Err(JsonFetchError::TooLarge) if days_span > 0 => {
                    self.consecutive_timeouts = 0;
                    self.bisect(start, end, days_span);
                }
                Err(JsonFetchError::Timeout(_))
                    if days_span > 0
                        && self.consecutive_timeouts
                            < MAX_CONSECUTIVE_PLAYBACK_HISTORY_TIMEOUTS =>
                {
                    self.consecutive_timeouts += 1;
                    self.bisect(start, end, days_span);
                }
                Err(err) => {
                    self.stack.clear();
                    return Err(err.into());
                }
            }
        }
        Ok(None)
    }

    fn bisect(&mut self, start: chrono::NaiveDate, end: chrono::NaiveDate, days_span: i64) {
        let mid = start + chrono::Duration::days(days_span / 2);
        // Push right half first so left half is processed first (oldest -> newest).
        if mid < end {
            self.stack.push((mid + chrono::Duration::days(1), end));
        }
        self.stack.push((start, mid));
    }
}

fn parse_clipped_playback_history_rows(
    value: &Value,
    start: chrono::NaiveDate,
    end: chrono::NaiveDate,
) -> AppResult<Vec<SourcePlaybackHistoryRow>> {
    let rows = value.as_array().ok_or_else(|| {
        AppError::BadGateway("源 Emby 播放统计历史接口未返回有效的 JSON 数组".into())
    })?;
    let mut out = Vec::new();
    for row in rows {
        if let Some(parsed) = parse_source_playback_history_row(row) {
            // Clip immediately to this sub-window `[start, end]` so a server
            // that clamps `days=0` to `1` never duplicates the previous day's
            // rows across adjacent bisected windows.
            let Ok(row_date) = chrono::NaiveDate::parse_from_str(parsed.date.trim(), "%Y-%m-%d")
            else {
                continue;
            };
            if row_date < start || row_date > end {
                continue;
            }
            out.push(parsed);
        }
    }
    Ok(out)
}

#[derive(Default)]
pub(super) struct MigrationImportCache {
    pub(super) imported_images: Arc<ImportedImageCache>,
    pub(super) people: PersonImportCache,
    pub(super) source_item_targets: HashMap<String, i64>,
    pub(super) series_provider_ids: HashMap<String, Value>,
}

impl MigrationImportCache {
    pub(super) fn release_people(&mut self) {
        self.people.clear();
        self.people.shrink_to_fit();
    }

    pub(super) fn record_source_item_target(&mut self, source_id: String, version_id: i64) {
        self.record_source_item_target_with_limit(
            source_id,
            version_id,
            MAX_SOURCE_ITEM_TARGETS_CACHE,
        );
    }

    pub(super) fn record_source_item_target_with_limit(
        &mut self,
        source_id: String,
        version_id: i64,
        limit: usize,
    ) -> bool {
        if let Some(existing) = self.source_item_targets.get_mut(&source_id) {
            *existing = version_id;
            return true;
        }
        if self.source_item_targets.len() >= limit {
            return false;
        }
        self.source_item_targets.insert(source_id, version_id);
        true
    }
}

fn parse_source_user_item_state(item: &Value) -> Option<SourceUserItemState> {
    let ud = item.get("UserData")?;
    let played = ud.get("Played").and_then(Value::as_bool).unwrap_or(false);
    let play_count = i32_field(ud, "PlayCount").unwrap_or(0).max(0);
    let playback_position_ticks = i64_field(ud, "PlaybackPositionTicks").unwrap_or(0).max(0);
    let is_favorite = ud
        .get("IsFavorite")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let last_played_date = date_field(ud, "LastPlayedDate");
    let rating = f32_field(ud, "Rating");
    let hide_from_resume = ud.get("HideFromResume").and_then(Value::as_bool);
    if !played
        && play_count == 0
        && playback_position_ticks == 0
        && !is_favorite
        && last_played_date.is_none()
        && rating.is_none()
        && hide_from_resume.is_none()
    {
        return None;
    }
    Some(SourceUserItemState {
        media: SourceMediaDescriptor::from_value(item)?,
        watch: playstate::WatchStateSnapshot {
            played,
            play_count,
            playback_position_ticks,
            is_favorite,
            last_played_date,
            rating,
            hide_from_resume,
        },
    })
}

fn string_or_i64_field(value: &Value, key: &str) -> Option<String> {
    value.get(key).and_then(|v| {
        if let Some(s) = v.as_str() {
            let trimmed = s.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_owned())
        } else {
            v.as_i64().map(|n| n.to_string())
        }
    })
}

fn parse_source_playback_history_row(row: &Value) -> Option<SourcePlaybackHistoryRow> {
    let date = string_field(row, "date")?;
    let time = string_field(row, "time")?;
    let user_id = string_field(row, "user_id")?;
    let item_id = string_or_i64_field(row, "item_id").unwrap_or_default();
    let item_name = string_field(row, "item_name")?;
    let item_type = string_field(row, "item_type").unwrap_or_else(|| "Video".into());
    let duration_secs = i32_field(row, "duration").unwrap_or(0);
    if duration_secs < 0 {
        return None;
    }
    let remote_address = string_field(row, "remote_address").unwrap_or_default();
    Some(SourcePlaybackHistoryRow {
        date,
        time,
        user_id,
        item_id,
        item_name,
        item_type,
        duration_secs,
        remote_address,
    })
}

#[derive(Default)]
pub(super) struct ImportedImageCache {
    pub(super) locks: emby_core::concurrency::KeyedAsyncLocks<(&'static str, i64)>,
}

#[derive(Default)]
pub struct LibraryImportContext {
    pub(super) hierarchy: HierarchyCoordinator,
    pub(super) prefetched: HierarchyStore,
    pub source_series_targets: HashMap<String, i64>,
    pub source_season_targets: HashMap<String, items::MigrationSeasonTarget>,
    pub source_series_season_targets: HashMap<(String, i32), i64>,
    /// Markerless synthetic placeholders keyed by the local series version.
    pub implicit_season_targets: HashMap<i64, i64>,
    /// Explicit ownership takes precedence over a shared series/number coordinate.
    pub explicit_season_owners: HashMap<i64, String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn portrait_http_retry_allowlist_is_independent_of_gateway_messages() -> anyhow::Result<()> {
        let url = Url::parse("https://source.test/")?;
        for code in [
            400, 401, 403, 404, 410, 413, 415, 422, 408, 429, 500, 501, 502, 503, 504, 505, 599,
        ] {
            let failure = ImageFetchError::http(StatusCode::from_u16(code)?, &url);
            assert_eq!(
                failure.retryable,
                matches!(code, 408 | 429 | 500 | 502 | 503 | 504)
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn preview_enforces_the_byte_budget_even_without_content_length() -> anyhow::Result<()> {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let client = SourceEmby::new(&format!("http://{}", listener.local_addr()?), "test")?;
        let server = async {
            let (stream, _) = listener.accept().await?;
            let mut stream = BufReader::new(stream);
            let mut line = String::new();
            loop {
                line.clear();
                let len = stream.read_line(&mut line).await?;
                if len == 0 || line == "\r\n" {
                    break;
                }
            }
            stream.get_mut().write_all(
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n4\r\nabcd\r\n1\r\ne\r\n0\r\n\r\n",
            ).await
        };
        let request = client.image_resized("Items", "id", "Primary", 0, Some(96), 4);
        let (sent, result) = tokio::join!(server, request);
        sent?;
        assert!(
            matches!(result, Err(AppError::ValidationError(msg)) if msg.contains("exceeds 4 bytes"))
        );
        Ok(())
    }

    #[tokio::test]
    async fn cursor_advances_by_received_length_and_maps_members_before_the_next_fetch()
    -> AppResult<()> {
        let mut members = CollectionMembers::default();
        let mut cursor = SourcePageCursor::new("members");
        let mut starts = Vec::new();
        while let Some(page) = cursor
            .next(|start| {
                starts.push(start);
                let response = match start {
                    0 => json!({"Items":[{"Id":"b","Overview":"unused"},{}],"TotalRecordCount":3}),
                    2 => json!({"Items":[{"Id":"a"}],"TotalRecordCount":2}),
                    _ => panic!("cursor fetched beyond completion"),
                };
                std::future::ready(SourcePageData::parse(response, "members"))
            })
            .await?
        {
            assert_eq!(page.expected_total, Some(3));
            assert_eq!(page.done, page.start == 2);
            members.extend(page);
            assert_eq!(members.malformed, 1);
        }
        assert_eq!(starts, [0, 2]);
        assert_eq!(members.descriptors[0].source_item_id, "b");
        assert_eq!(members.descriptors[1].source_item_id, "a");
        Ok(())
    }

    #[tokio::test]
    async fn cursor_rejects_truncation_and_cycles_and_stops_after_an_error() -> AppResult<()> {
        for items in [vec![], vec![json!({"Id":"a"})]] {
            let mut cursor = SourcePageCursor::new("test");
            cursor
                .next(|_| async {
                    Ok(SourcePageData {
                        items: vec![json!({"Id":"a"})],
                        total: Some(2),
                    })
                })
                .await?;
            assert!(
                cursor
                    .next(|_| async move { Ok(SourcePageData { items, total: None }) })
                    .await
                    .is_err()
            );
            assert!(
                cursor
                    .next(|_| std::future::ready(Err(AppError::MissingObject)))
                    .await?
                    .is_none()
            );
        }
        Ok(())
    }

    #[test]
    fn user_state_skips_empty_data_but_preserves_explicit_resume_visibility() {
        let mut item = json!({
            "Id": "42",
            "UserData": {"PlayCount": -1, "PlaybackPositionTicks": -1}
        });
        assert!(parse_source_user_item_state(&item).is_none());
        item["UserData"]["HideFromResume"] = json!(false);
        let Some(state) = parse_source_user_item_state(&item) else {
            panic!("explicit HideFromResume must survive");
        };
        assert_eq!(state.media.source_item_id, "42");
        assert_eq!(state.media.item_type, "Video");
        assert_eq!(state.watch.hide_from_resume, Some(false));
        assert_eq!(state.watch.play_count, 0);
        assert_eq!(state.watch.playback_position_ticks, 0);
    }

    fn mock_history_row(date: &str) -> Value {
        json!({
            "date": date,
            "time": "20:00:00",
            "user_id": "u1",
            "item_id": "m1",
            "item_name": "Movie",
            "item_type": "Movie",
            "duration": 120
        })
    }

    #[tokio::test]
    async fn playback_history_cursor_fails_fast_after_consecutive_timeout_limit()
    -> anyhow::Result<()> {
        let start = chrono::NaiveDate::from_ymd_opt(2026, 1, 1)
            .ok_or_else(|| anyhow::anyhow!("valid start date"))?;
        let end = chrono::NaiveDate::from_ymd_opt(2026, 6, 29)
            .ok_or_else(|| anyhow::anyhow!("valid end date"))?;
        let mut cursor = PlaybackHistoryWindowCursor::new(start, end);
        let mut attempts = Vec::new();
        let err = cursor
            .next_with(|s, e| {
                attempts.push((s, e));
                std::future::ready(Err(JsonFetchError::Timeout("source hung".into())))
            })
            .await
            .err()
            .ok_or_else(|| anyhow::anyhow!("expected GatewayTimeout"))?;
        assert!(matches!(err, AppError::GatewayTimeout(_)));
        assert_eq!(
            attempts.len(),
            MAX_CONSECUTIVE_PLAYBACK_HISTORY_TIMEOUTS + 1
        );
        // After returning an error, the cursor stops without issuing further fetches.
        assert!(
            cursor
                .next_with(|_, _| std::future::ready(Err(JsonFetchError::TooLarge)))
                .await?
                .is_none()
        );
        Ok(())
    }

    #[tokio::test]
    async fn playback_history_cursor_streams_subwindows_and_bisects_oversized_unconditionally()
    -> anyhow::Result<()> {
        let d = |day| {
            chrono::NaiveDate::from_ymd_opt(2026, 12, day)
                .ok_or_else(|| anyhow::anyhow!("valid day {day}"))
        };

        // 1. Streaming per sub-window + resetting timeout streak after a successful window.
        let mut cursor = PlaybackHistoryWindowCursor::new(d(20)?, d(23)?);
        let mut streamed_batches: Vec<Vec<String>> = Vec::new();
        while let Some(rows) = cursor
            .next_with(|start, end| {
                let span = (end - start).num_days();
                let reply = if span >= 3 {
                    Err(JsonFetchError::TooLarge)
                } else if span >= 1 {
                    Err(JsonFetchError::Timeout("slow 2-day slice".into()))
                } else {
                    let prev = (start - chrono::Duration::days(1))
                        .format("%Y-%m-%d")
                        .to_string();
                    let cur = start.format("%Y-%m-%d").to_string();
                    Ok(json!([mock_history_row(&prev), mock_history_row(&cur)]))
                };
                std::future::ready(reply)
            })
            .await?
        {
            streamed_batches.push(rows.into_iter().map(|r| r.date).collect());
        }
        assert_eq!(
            streamed_batches,
            vec![
                vec!["2026-12-20".to_string()],
                vec!["2026-12-21".to_string()],
                vec!["2026-12-22".to_string()],
                vec!["2026-12-23".to_string()],
            ]
        );

        // 2. TooLarge bisects unconditionally beyond the timeout streak limit (16d -> 1d).
        let mut big_cursor = PlaybackHistoryWindowCursor::new(d(1)?, d(16)?);
        let mut days_seen = 0usize;
        while let Some(rows) = big_cursor
            .next_with(|start, end| {
                let reply = if end > start {
                    Err(JsonFetchError::TooLarge)
                } else {
                    Ok(json!([mock_history_row(
                        &start.format("%Y-%m-%d").to_string()
                    )]))
                };
                std::future::ready(reply)
            })
            .await?
        {
            assert_eq!(rows.len(), 1);
            days_seen += 1;
        }
        assert_eq!(days_seen, 16);
        Ok(())
    }

    #[test]
    fn migration_import_cache_releases_people_and_bounds_source_item_targets() {
        let mut cache = MigrationImportCache::default();
        for idx in 0..32 {
            cache.people.insert(
                format!("p-{idx}"),
                CachedPerson {
                    identity: format!("name:p-{idx}"),
                    id: Some(idx),
                    tag: None,
                    profile_completed: true,
                    portrait: PortraitImportState::NotDeclared,
                },
            );
        }
        assert_eq!(cache.people.len(), 32);
        assert!(cache.people.capacity() >= 32);
        cache.release_people();
        assert!(cache.people.is_empty());
        assert_eq!(cache.people.capacity(), 0);

        assert!(cache.record_source_item_target_with_limit("a".into(), 1, 2));
        assert!(cache.record_source_item_target_with_limit("b".into(), 2, 2));
        // Updating an existing entry succeeds without exceeding capacity.
        assert!(cache.record_source_item_target_with_limit("a".into(), 10, 2));
        assert_eq!(cache.source_item_targets.get("a"), Some(&10));
        // Entries beyond the cap are skipped so callers fall back to DB marker lookups.
        assert!(!cache.record_source_item_target_with_limit("c".into(), 3, 2));
        assert_eq!(cache.source_item_targets.len(), 2);
        assert!(!cache.source_item_targets.contains_key("c"));
    }
}
