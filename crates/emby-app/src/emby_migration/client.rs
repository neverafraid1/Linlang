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
        let mut tracker = PageTracker::new(operation);
        loop {
            let start_index = tracker.next_start()?;
            let url = build_url(start_index)?;
            let value = self.get_json(url, operation).await?;
            let page = strict_value_items(&value, operation)?;
            let total = usize_field(&value, "TotalRecordCount").filter(|t| *t > 0);
            let decision = tracker.record_page(page, total)?;
            out.reserve(page.len());
            for item in page {
                out.push(map_item(item)?);
            }
            if matches!(decision, PageDecision::Done) {
                return Ok(out);
            }
        }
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

    async fn preview_users(&self) -> AppResult<Vec<SourceUser>> {
        let mut users = Vec::new();
        let mut ids = HashSet::new();
        let mut tracker = PageTracker::new("user listing");
        loop {
            let start = tracker.next_start()?;
            let mut url = self.endpoint(&["Users", "Query"])?;
            url.query_pairs_mut()
                .append_pair("StartIndex", &start.to_string())
                .append_pair("Limit", &SOURCE_PAGE_SIZE.to_string());
            let (value, legacy) = match self.get_json_bounded(url, "user listing", None).await {
                Ok(value) => (value, false),
                Err(JsonFetchError::Http(
                    StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED,
                    _,
                )) if start == 0 => (
                    self.get_json(self.endpoint(&["Users"])?, "user listing")
                        .await?,
                    true,
                ),
                Err(error) => return Err(error.into()),
            };
            let page = strict_value_items(&value, "user listing")?;
            let total = usize_field(&value, "TotalRecordCount");
            if total.is_none() && value.get("TotalRecordCount").is_some_and(|v| !v.is_null()) {
                return Err(AppError::BadGateway("Invalid user listing count".into()));
            }
            let decision = tracker.record_page(page, total)?;
            for item in page {
                let user = source_user(item)
                    .filter(|user| ids.insert(user.id.clone()))
                    .ok_or_else(|| {
                        AppError::BadGateway("Invalid or duplicate source user identity".into())
                    })?;
                users.push(user);
            }
            if legacy
                && tracker
                    .expected_total()
                    .is_some_and(|total| total != users.len())
            {
                return Err(AppError::BadGateway(
                    "Incomplete legacy user listing".into(),
                ));
            }
            if legacy || decision == PageDecision::Done {
                return Ok(users);
            }
        }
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
    ) -> AppResult<SourcePage> {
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
    ) -> AppResult<SourcePage> {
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
    ) -> AppResult<SourcePage> {
        url.query_pairs_mut()
            .append_pair("EnableTotalRecordCount", "true")
            .append_pair("Fields", fields)
            .append_pair("StartIndex", &start_index.to_string())
            .append_pair("Limit", &SOURCE_PAGE_SIZE.to_string())
            .append_pair(
                "EnableImageTypes",
                "Primary,Backdrop,Thumb,Logo,Banner,Art,Disc",
            );
        let value = self.get_json(url, operation).await?;
        let items = strict_value_items(&value, operation)?.to_vec();
        Ok(SourcePage {
            total: usize_field(&value, "TotalRecordCount").filter(|t| *t > 0),
            items,
        })
    }

    pub(super) async fn collection_members(&self, collection_id: &str) -> AppResult<Vec<Value>> {
        self.fetch_paginated_items("collection members", |start| {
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
            Ok(url)
        })
        .await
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

    /// Fetches Playback Reporting `UserPlaylist` rows for the exact closed local
    /// date interval `[win_start, win_end]`. Automatically bisects the window
    /// (down to 1 day) if the response exceeds 32 MiB or times out.
    #[doc(hidden)]
    pub async fn user_playback_history_window(
        &self,
        source_user_id_raw: &str,
        win_start: chrono::NaiveDate,
        win_end: chrono::NaiveDate,
    ) -> AppResult<Vec<SourcePlaybackHistoryRow>> {
        let mut stack = vec![(win_start, win_end)];
        let mut out = Vec::new();
        while let Some((start, end)) = stack.pop() {
            let days_span = (end - start).num_days().max(0);
            let end_str = end.format("%Y-%m-%d").to_string();
            let mut url = self.endpoint(&["user_usage_stats", "UserPlaylist"])?;
            url.query_pairs_mut()
                .append_pair("days", &days_span.to_string())
                .append_pair("end_date", &end_str)
                .append_pair("user_id", source_user_id_raw)
                .append_pair("aggregate_data", "false");
            match self.get_json_bounded(url, "playback history", None).await {
                Ok(value) => {
                    let rows = value.as_array().ok_or_else(|| {
                        AppError::BadGateway(
                            "源 Emby 播放统计历史接口未返回有效的 JSON 数组".into(),
                        )
                    })?;
                    for row in rows {
                        if let Some(parsed) = parse_source_playback_history_row(row) {
                            // Clip immediately to this sub-window `[start, end]` so a server
                            // that clamps `days=0` to `1` never duplicates the previous day's
                            // rows across adjacent bisected windows.
                            let Ok(row_date) =
                                chrono::NaiveDate::parse_from_str(parsed.date.trim(), "%Y-%m-%d")
                            else {
                                continue;
                            };
                            if row_date < start || row_date > end {
                                continue;
                            }
                            out.push(parsed);
                        }
                    }
                }
                Err(JsonFetchError::TooLarge | JsonFetchError::Timeout(_)) if days_span > 0 => {
                    let mid = start + chrono::Duration::days(days_span / 2);
                    // Push right half first so left half is processed first (oldest -> newest).
                    if mid < end {
                        stack.push((mid + chrono::Duration::days(1), end));
                    }
                    stack.push((start, mid));
                }
                Err(err) => return Err(err.into()),
            }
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
        let _permit =
            self.image_semaphore.acquire().await.map_err(|_| {
                AppError::ServiceUnavailable("源 Emby 图片下载并发队列暂不可用".into())
            })?;
        self.image_resized(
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
        let response = request.send().await.map_err(|error| {
            AppError::from(classify_source_transport_error(
                "image download",
                error,
                &self.base_url,
            ))
        })?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !response.status().is_success() {
            return Err(classify_source_http_status(
                "image download",
                response.status(),
                &self.base_url,
            ));
        }
        if response
            .content_length()
            .is_some_and(|length| length > max_bytes as u64)
        {
            return Err(AppError::ValidationError(format!(
                "Source image exceeds {max_bytes} bytes"
            )));
        }
        let content_type = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let mut stream = response.bytes_stream();
        let mut bytes = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|error| {
                let is_timeout = error.is_timeout();
                tracing::warn!(error = %error.without_url(), "Source Emby image body read failed");
                if is_timeout {
                    AppError::GatewayTimeout("读取源 Emby 图片响应超时".into())
                } else {
                    AppError::BadGateway("读取源 Emby 图片响应失败".into())
                }
            })?;
            if bytes
                .len()
                .checked_add(chunk.len())
                .is_none_or(|size| size > max_bytes)
            {
                return Err(AppError::ValidationError(format!(
                    "Source image exceeds {max_bytes} bytes"
                )));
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

pub struct SourcePage {
    pub(super) items: Vec<Value>,
    pub(super) total: Option<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PageDecision {
    Continue,
    Done,
}

/// Shared safe pagination state machine used by both `fetch_paginated_mapped`
/// and streaming library/collection page loops in `engine.rs`.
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

#[derive(Default)]
pub(super) struct MigrationImportCache {
    pub(super) imported_images: Arc<ImportedImageCache>,
    pub(super) people: PersonImportCache,
    pub(super) source_item_targets: HashMap<String, i64>,
    pub(super) series_provider_ids: HashMap<String, Value>,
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
    pub(super) committed_folders: HashMap<i64, ObservedScrapeIdentity>,
    pub source_series_targets: HashMap<String, i64>,
    pub source_season_targets: HashMap<String, items::MigrationSeasonTarget>,
    pub source_series_season_targets: HashMap<(String, i32), i64>,
    /// Markerless synthetic placeholders keyed by the local series version.
    pub implicit_season_targets: HashMap<i64, i64>,
    /// Explicit ownership takes precedence over a shared series/number coordinate.
    pub explicit_season_owners: HashMap<i64, String>,
    pub source_series_items: HashMap<String, usize>,
    pub source_season_items: HashMap<String, usize>,
    pub source_series_season_items: HashMap<(String, Option<i32>), usize>,
    pub prefetched_hierarchy_items: Vec<Value>,
}

impl LibraryImportContext {
    pub(super) fn prefetched_series(&self, id: &str) -> Option<&Value> {
        self.prefetched_hierarchy_items
            .get(*self.source_series_items.get(id)?)
    }

    pub(super) fn prefetched_season(&self, id: &str) -> Option<&Value> {
        self.prefetched_hierarchy_items
            .get(*self.source_season_items.get(id)?)
    }

    pub fn record_prefetched_hierarchy_item(&mut self, mut item: Value) {
        // Keep all fields consumed by hierarchy resolution and finalization.
        // Folder metadata never uses per-file tracks or alternate sources.
        if let Some(object) = item.as_object_mut() {
            for field in [
                "MediaSources",
                "MediaStreams",
                "UserData",
                "UserDataList",
                "ChildItems",
            ] {
                object.remove(field);
            }
        }
        let position = self.prefetched_hierarchy_items.len();
        match string_field(&item, "Type").as_deref() {
            Some("Series") => {
                if let Some(id) = string_field(&item, "Id") {
                    self.source_series_items.insert(id, position);
                }
            }
            Some("Season") => {
                if let Some(id) = string_field(&item, "Id") {
                    self.source_season_items.insert(id, position);
                }
                if let Some(series_id) = string_field(&item, "SeriesId") {
                    let key = (series_id, i32_field(&item, "IndexNumber"));
                    self.source_series_season_items.insert(key, position);
                }
            }
            _ => {}
        }
        // Keep source order and account for every item, including skipped folders.
        self.prefetched_hierarchy_items.push(item);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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

    #[test]
    fn prefetch_indexes_hierarchy_without_creating_targets_or_reordering_items() {
        let mut context = LibraryImportContext::default();
        let series = json!({"Type": "Series", "Id": "s"});
        let season = json!({"Type": "Season", "Id": "a", "SeriesId": "s", "IndexNumber": "0"});
        let unknown = json!({"Type": "Season", "Id": "b", "SeriesId": "s"});
        for item in [&season, &series, &unknown] {
            context.record_prefetched_hierarchy_item(item.clone());
        }

        assert_eq!(context.source_series_items["s"], 1);
        assert_eq!(context.source_season_items["a"], 0);
        assert_eq!(
            context.source_series_season_items[&("s".into(), Some(0))],
            0
        );
        assert_eq!(context.source_series_season_items[&("s".into(), None)], 2);
        assert_eq!(context.prefetched_series("s"), Some(&series));
        assert_eq!(context.prefetched_season("a"), Some(&season));
        assert_eq!(hierarchy_target(&series, &context), None);
        assert_eq!(hierarchy_target(&season, &context), None);
        assert_eq!(
            context.prefetched_hierarchy_items,
            [season, series, unknown]
        );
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
}
