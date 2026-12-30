use serde::Serialize;

#[derive(Debug, Clone, Copy, Serialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
pub enum HealthKind {
    Task,
    SmartCollection,
    Mount,
    Directory,
    Database,
    Cache,
    Tmdb,
    Probe,
}

#[derive(Debug, Clone, Copy, Serialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
pub enum HealthStatus {
    Ok,
    Error,
    Skipped,
}

#[derive(Debug, Serialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "PascalCase")]
pub struct SystemHealthItem {
    pub kind: HealthKind,
    pub status: HealthStatus,
    pub name: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub id: Option<String>,
}

#[derive(Debug, Serialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "PascalCase")]
pub struct SystemHealthReport {
    pub items: Vec<SystemHealthItem>,
}
