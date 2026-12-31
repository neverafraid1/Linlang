use emby_db::DbResult;

use crate::access::UserAccessContext;

pub fn physical_library_matches_collection_type(lib_type: &str, collection_type: &str) -> bool {
    let normalized_lib = lib_type.trim().to_ascii_lowercase();
    if matches!(normalized_lib.as_str(), "music" | "playlists" | "boxsets") {
        return false;
    }
    match collection_type.trim().to_ascii_lowercase().as_str() {
        "movies" => normalized_lib != "tvshows",
        "tvshows" => normalized_lib != "movies",
        _ => true,
    }
}

/// Loads all viewer-authorized physical libraries together with their stored
/// collection types for batched virtual-library source resolution.
pub async fn visible_physical_library_sources(
    pool: &emby_db::PgPool,
    access: &UserAccessContext,
) -> DbResult<Vec<(i64, String)>> {
    emby_db::repo::libraries::physical_sources(
        pool,
        None,
        Some(access.visible_library_ids.as_slice()),
    )
    .await
}

/// Selects effective physical source library IDs from preloaded
/// `(library_id, library_type)` pairs. Explicit `explicit_source_ids` override
/// automatic collection-type filtering while staying within `visible_physical`.
pub fn select_physical_source_ids(
    visible_physical: &[(i64, String)],
    explicit_source_ids: &[i64],
    collection_type: &str,
) -> Vec<i64> {
    let has_explicit = !explicit_source_ids.is_empty();
    visible_physical
        .iter()
        .filter(|(id, kind)| {
            if has_explicit {
                explicit_source_ids.contains(id)
            } else {
                physical_library_matches_collection_type(kind, collection_type)
            }
        })
        .map(|(id, _)| *id)
        .collect()
}

/// Explicit sources override automatic collection-type selection, but never
/// expose virtual libraries or libraries outside a viewer's grants.
pub async fn physical_library_ids(
    pool: &emby_db::PgPool,
    source_ids: Option<&[i64]>,
    access: Option<&UserAccessContext>,
    automatic_type: Option<&str>,
) -> DbResult<Vec<i64>> {
    let visible = access.map(|ctx| ctx.visible_library_ids.as_slice());
    let libraries = emby_db::repo::libraries::physical_sources(pool, source_ids, visible).await?;
    Ok(libraries
        .into_iter()
        .filter(|(_, kind)| {
            source_ids.is_some()
                || automatic_type
                    .is_none_or(|ty| physical_library_matches_collection_type(kind, ty))
        })
        .map(|(id, _)| id)
        .collect())
}

pub async fn visible_physical_library_ids(
    pool: &emby_db::PgPool,
    source_ids: Option<&[i64]>,
    access: &UserAccessContext,
) -> DbResult<Vec<i64>> {
    physical_library_ids(pool, source_ids, Some(access), None).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn physical_library_type_matching_respects_collection_type() {
        assert!(physical_library_matches_collection_type("movies", "movies"));
        assert!(physical_library_matches_collection_type("mixed", "movies"));
        assert!(!physical_library_matches_collection_type(
            "tvshows", "movies"
        ));
        assert!(!physical_library_matches_collection_type("music", "movies"));

        assert!(physical_library_matches_collection_type(
            "tvshows", "tvshows"
        ));
        assert!(physical_library_matches_collection_type("mixed", "tvshows"));
        assert!(!physical_library_matches_collection_type(
            "movies", "tvshows"
        ));

        assert!(physical_library_matches_collection_type("movies", "mixed"));
        assert!(physical_library_matches_collection_type("tvshows", "mixed"));
        assert!(physical_library_matches_collection_type("mixed", "mixed"));
        assert!(!physical_library_matches_collection_type(
            "playlists",
            "mixed"
        ));
    }

    #[test]
    fn select_physical_source_ids_respects_automatic_type_and_explicit_override() {
        let libs = vec![
            (1, "movies".to_owned()),
            (2, "tvshows".to_owned()),
            (3, "mixed".to_owned()),
            (4, "music".to_owned()),
            (5, "boxsets".to_owned()),
        ];
        assert_eq!(select_physical_source_ids(&libs, &[], "movies"), vec![1, 3]);
        assert_eq!(
            select_physical_source_ids(&libs, &[], "tvshows"),
            vec![2, 3]
        );
        assert_eq!(
            select_physical_source_ids(&libs, &[], "mixed"),
            vec![1, 2, 3]
        );
        // Explicit sources override automatic collection-type filtering.
        assert_eq!(select_physical_source_ids(&libs, &[2], "movies"), vec![2]);
        assert_eq!(
            select_physical_source_ids(&libs, &[99], "movies"),
            Vec::<i64>::new()
        );
        // Empty visible sources stay empty regardless of explicit selection.
        assert_eq!(
            select_physical_source_ids(&[], &[1], "movies"),
            Vec::<i64>::new()
        );
    }
}
