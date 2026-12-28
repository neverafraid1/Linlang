use super::*;

#[test]
fn trakt_provider_mapping_and_presets_are_consistent() {
    assert_eq!(
        provider_to_str(ExternalListProviderDto::TraktList),
        "trakt_list"
    );
    assert_eq!(
        provider_from_str("trakt_list"),
        ExternalListProviderDto::TraktList
    );
    assert_eq!(
        provider_from_str("trakt"),
        ExternalListProviderDto::TraktList
    );
    assert_eq!(
        provider_from_str("TRAKT_LIST"),
        ExternalListProviderDto::TraktList
    );

    let presets = trakt_builtin_presets();
    assert_eq!(presets.len(), 2);
    assert_eq!(presets[0].id, "trakt_trending_movies");
    assert_eq!(presets[0].name, "Trakt 全球实时热门电影");
    assert_eq!(presets[0].source_url, "https://trakt.tv/movies/trending");
    assert_eq!(presets[0].collection_type, "movies");
    assert_eq!(presets[1].id, "trakt_trending_shows");
    assert_eq!(presets[1].name, "Trakt 全球实时热门剧集");
    assert_eq!(presets[1].source_url, "https://trakt.tv/shows/trending");
    assert_eq!(presets[1].collection_type, "tvshows");
}
