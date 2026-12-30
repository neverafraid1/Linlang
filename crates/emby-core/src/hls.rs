/// Authorization and request-scope metadata captured when an HLS session starts,
/// allowing subsequent `.ts` segment fetches and `main.m3u8` refreshes to verify
/// ownership in memory without hitting PostgreSQL unless epochs advance.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct HlsRequestMetadata {
    pub requested_item_id: String,
    pub media_source_id: Option<String>,
    pub access_epoch: u64,
    pub catalog_epoch: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlaylistOutcome {
    Ready(String),
    HardwareFailed,
    Failed(String),
    NotReady,
}
