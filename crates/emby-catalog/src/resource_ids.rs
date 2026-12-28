//! Numeric IDs used by catalog queries and item projections.

/// Emby's reserved system root folder IDs (`1` = root, `2` = user views root,
/// `3` = default virtual root).
pub fn is_emby_system_item_id(value: &str) -> bool {
    matches!(value.trim(), "1" | "2" | "3")
}

/// Returns whether a token is syntactically an integer ID.
///
/// Several read-only Emby endpoints accept unknown numeric IDs (including `0`
/// and negative values) and return an empty result set while rejecting
/// non-numeric strings.
pub fn is_well_formed_media_id(token: &str) -> bool {
    token.trim().parse::<i64>().is_ok()
}

/// Parses a positive non-system decimal media resource ID.
pub fn parse_media_id(token: &str) -> Option<i64> {
    let trimmed = token.trim();
    if is_emby_system_item_id(trimmed) {
        return None;
    }
    trimmed.parse::<i64>().ok().filter(|id| *id > 0)
}
