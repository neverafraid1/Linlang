//! Input parsing shared by virtual libraries and external charts.
use crate::{ApiError, ApiResult};

pub(crate) fn parse_positive_ids(values: &[String], field_name: &str) -> Result<Vec<i64>, String> {
    let mut ids = Vec::with_capacity(values.len());
    for raw in values {
        let trimmed = raw.trim();
        let id = trimmed
            .parse::<i64>()
            .ok()
            .filter(|&id| id > 0)
            .ok_or_else(|| {
                format!("Invalid {field_name} ID '{raw}': must be a positive integer")
            })?;
        ids.push(id);
    }
    Ok(ids)
}

pub(crate) fn resolve_overview_update(raw: Option<&str>) -> (Option<&str>, bool) {
    match raw {
        Some(ov) => {
            let trimmed = ov.trim();
            if trimmed.is_empty() {
                (None, true)
            } else {
                (Some(trimmed), true)
            }
        }
        None => (None, false),
    }
}

pub(crate) fn parse_optional_adopt_collection_id(raw: Option<&str>) -> ApiResult<Option<i64>> {
    let Some(trimmed) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let id = trimmed
        .parse::<i64>()
        .ok()
        .filter(|&id| id > 0)
        .ok_or_else(|| {
            ApiError::ValidationError(format!("无效的合集 ID '{trimmed}'：必须为正整数"))
        })?;
    Ok(Some(id))
}
