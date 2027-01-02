use super::*;

mod provider_tests {
    use std::collections::HashMap;
    use std::path::Path;

    use async_trait::async_trait;
    use emby_metadata::error::ProviderResult;

    use super::{
        ScrapeOptions, ScrapeSource, ScrapeSources, SearchMatch, best_search_hit,
        clean_title_and_year, image_requirements_satisfied, local_image_type,
        metadata_result_priority, order_sources, person_id,
    };
    use emby_metadata::provider::{
        MediaType, MetadataProvider, MetadataResult, MetadataSearchQuery, MetadataSearchResult,
        PersonInfo, RemoteImageResult,
    };

    struct TestProvider(&'static str);

    #[derive(Default)]
    struct SearchFixture(std::sync::Mutex<Vec<(String, Option<i32>)>>);

    #[async_trait]
    impl MetadataProvider for SearchFixture {
        fn name(&self) -> &str {
            "test"
        }
        fn priority(&self) -> u32 {
            1
        }
        fn supports(&self, _: MediaType) -> bool {
            true
        }

        async fn search(
            &self,
            query: &MetadataSearchQuery,
        ) -> ProviderResult<Vec<MetadataSearchResult>> {
            self.0
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push((query.name.clone(), query.year));
            let hit = |name: &str, id: &str, year| MetadataSearchResult {
                name: name.into(),
                year: Some(year),
                external_id: id.into(),
                provider_name: self.name().into(),
                provider_ids: HashMap::new(),
                original_name: None,
                alternate_names: Vec::new(),
                premiere_date: None,
                overview: None,
                image_url: None,
            };
            let mut results = vec![hit("Unrelated", "1", 2020)];
            if query.name == "Dune" && query.year.is_none() {
                results.push(hit("Dune", "2", 1984));
                results.push(hit("Dune", "3", 2021));
            }
            Ok(results)
        }

        async fn get_metadata(
            &self,
            _: &str,
            _: MediaType,
            _: Option<&str>,
        ) -> ProviderResult<MetadataResult> {
            Ok(MetadataResult::default())
        }

        async fn get_images(
            &self,
            _: &str,
            _: MediaType,
        ) -> ProviderResult<Vec<RemoteImageResult>> {
            Ok(Vec::new())
        }
    }

    #[tokio::test]
    async fn bilingual_search_retries_without_filter_but_retains_year_evidence()
    -> ProviderResult<()> {
        let provider = SearchFixture::default();
        let query = MetadataSearchQuery {
            name: "沙丘 Dune".into(),
            year: Some(2020),
            ..Default::default()
        };
        let hit = super::search_candidates(&provider, query).await?;
        assert!(matches!(hit, SearchMatch::Unique { external_id, .. } if external_id == "3"));
        let calls = provider.0.into_inner().unwrap_or_else(|e| e.into_inner());
        let expected = [Some(2020), None]
            .into_iter()
            .flat_map(|year| ["沙丘 Dune", "沙丘", "Dune"].map(|title| (title.to_owned(), year)))
            .collect::<Vec<_>>();
        assert_eq!(calls, expected);
        Ok(())
    }

    #[tokio::test]
    async fn unrelated_hits_never_produce_a_lookup() -> ProviderResult<()> {
        let provider = SearchFixture::default();
        let query = MetadataSearchQuery {
            name: "Missing".into(),
            year: Some(2020),
            ..Default::default()
        };
        assert_eq!(
            super::search_candidates(&provider, query).await?,
            SearchMatch::Missing
        );
        Ok(())
    }

    #[test]
    fn title_matching_uses_distinct_ids_at_the_best_eligible_rank() {
        let query = MetadataSearchQuery {
            name: "Dune".into(),
            year: Some(2021),
            ..Default::default()
        };
        let hit = |id: &str, year| MetadataSearchResult {
            name: query.name.clone(),
            year: Some(year),
            external_id: id.into(),
            ..Default::default()
        };
        let mut results = vec![hit("2", 2020), hit("1", 2020), hit(" ", 2021)];
        for _ in 0..2 {
            assert_eq!(
                best_search_hit(&query, results.clone()),
                SearchMatch::Ambiguous(vec!["1".into(), "2".into()])
            );
            results.reverse();
        }
        results.extend([hit("3", 2021), hit(" 3 ", 2021)]);
        for _ in 0..2 {
            assert!(matches!(best_search_hit(&query, results.clone()),
                SearchMatch::Unique { external_id, .. } if external_id == "3"));
            results.reverse();
        }
        assert_eq!(
            best_search_hit(&query, vec![hit("1", 1984), hit("2", 1984)]),
            SearchMatch::Missing
        );
    }

    #[test]
    fn crosswalks_outrank_titles_but_do_not_break_ties_by_response_order() {
        let query = MetadataSearchQuery {
            name: "Dune".into(),
            provider_ids: HashMap::from([("Imdb".into(), "tt1".into())]),
            ..Default::default()
        };
        let crosswalk = |id: &str, imdb: &str| MetadataSearchResult {
            name: "沙丘".into(),
            external_id: id.into(),
            provider_ids: HashMap::from([("Imdb".into(), imdb.into())]),
            ..Default::default()
        };
        let mut hits = vec![
            MetadataSearchResult {
                name: "Dune".into(),
                external_id: "1".into(),
                ..Default::default()
            },
            crosswalk("2", "tt1"),
            crosswalk("3", "tt2"),
        ];
        assert!(matches!(best_search_hit(&query, hits.clone()),
            SearchMatch::Unique { external_id, .. } if external_id == "2"));
        hits.push(crosswalk("4", "tt1"));
        for _ in 0..2 {
            assert_eq!(
                best_search_hit(&query, hits.clone()),
                SearchMatch::Ambiguous(vec!["2".into(), "4".into()])
            );
            hits.reverse();
        }
    }

    #[async_trait]
    impl MetadataProvider for TestProvider {
        fn name(&self) -> &str {
            self.0
        }

        fn priority(&self) -> u32 {
            0
        }

        fn supports(&self, _media_type: MediaType) -> bool {
            true
        }

        async fn search(
            &self,
            _query: &MetadataSearchQuery,
        ) -> ProviderResult<Vec<MetadataSearchResult>> {
            Ok(Vec::new())
        }

        async fn get_metadata(
            &self,
            _external_id: &str,
            _media_type: MediaType,
            _language: Option<&str>,
        ) -> ProviderResult<MetadataResult> {
            Ok(MetadataResult::default())
        }

        async fn get_images(
            &self,
            _external_id: &str,
            _media_type: MediaType,
        ) -> ProviderResult<Vec<RemoteImageResult>> {
            Ok(Vec::new())
        }
    }

    #[test]
    fn cleans_series_title_with_parenthesized_year() {
        assert_eq!(
            clean_title_and_year("DOTA Dragon's Blood (2021)"),
            ("DOTA Dragon's Blood".to_string(), Some(2021))
        );
    }

    #[test]
    fn cleans_movie_filename_with_quality_suffix() {
        assert_eq!(
            clean_title_and_year(
                "The Super Mario Galaxy Movie (2026) - 1080p.SDR.H.264.24fps.AC3 2.0"
            ),
            ("The Super Mario Galaxy Movie".to_string(), Some(2026))
        );
    }

    #[test]
    fn cleans_episode_filename_to_series_title() {
        assert_eq!(
            clean_title_and_year(
                "DOTA： Dragon's Blood.2021.S01E02.1080p.WEB-DL.DV.HDR.H.264.24fps-PALEALE"
            ),
            ("DOTA： Dragon's Blood".to_string(), Some(2021))
        );
    }

    #[test]
    fn cleans_title_preserving_embedded_decimal_numbers() {
        assert_eq!(
            clean_title_and_year("0.5的男人 (2023)"),
            ("0.5的男人".to_string(), Some(2023))
        );
        assert_eq!(
            clean_title_and_year("0.5的男人.S01E01.1080p"),
            ("0.5的男人".to_string(), None)
        );
        assert_eq!(
            clean_title_and_year("The.Matrix.1999.1080p"),
            ("The Matrix".to_string(), Some(1999))
        );
    }

    #[test]
    fn cleans_yearless_releases_without_removing_title_numbers() {
        for tag in [
            "4K", "2160p", "1080p", "720p", "WEB-DL", "WebRip", "Bluray", "BDRip", "REMUX", "x265",
            "x264", "HEVC", "AVC", "H265", "H264", "10bit", "HDR", "HDR10", "DV", "DoVi", "atmos",
            "truehd", "DTS", "AAC", "FLAC", "中字", "国语", "双语", "繁中", "简中", "CD1", "Disc2",
            "Part3",
        ] {
            for raw in [format!("Some.{tag}.Movie"), format!("Some.Movie.{tag}")] {
                assert_eq!(
                    clean_title_and_year(&raw),
                    ("Some Movie".into(), None),
                    "{raw}"
                );
            }
        }
        for (raw, expected) in [
            ("Dune.2160p.WEB-DL.HDR10.10bit.HEVC-GROUP", "Dune"),
            ("Movie.1080p-GROUP", "Movie"),
            ("Movie.WEB-DL-GROUP", "Movie"),
            ("X-MEN", "X-MEN"),
            ("THE A-TEAM", "THE A-TEAM"),
            ("G-FORCE", "G-FORCE"),
            ("Movie [1080p]", "Movie"),
            ("[4K] Movie (双语)", "Movie"),
            ("Some.Movie [双语] [1080P] x265-Team", "Some Movie"),
            ("2001 A Space Odyssey", "2001 A Space Odyssey"),
            ("0.5的男人.1080p.国语", "0.5的男人"),
            ("99.9", "99.9"),
            ("Blade Runner 2049", "Blade Runner 2049"),
            ("Show.1x02.Title", "Show"),
        ] {
            assert_eq!(clean_title_and_year(raw), (expected.into(), None), "{raw}");
        }
    }

    #[test]
    fn classifies_named_and_numbered_local_sidecar_images() {
        let media = Path::new("/media/Movie.mkv");
        assert_eq!(
            local_image_type(
                MediaType::Movie,
                Some(media),
                Path::new("/media/Movie-poster.jpg")
            ),
            Some("Primary")
        );
        assert_eq!(
            local_image_type(
                MediaType::Movie,
                Some(media),
                Path::new("/media/Movie.fanart-2.png")
            ),
            Some("Backdrop")
        );
        assert_eq!(
            local_image_type(MediaType::Movie, Some(media), Path::new("/media/logo.png")),
            Some("Logo")
        );
        assert_eq!(
            local_image_type(
                MediaType::Movie,
                Some(media),
                Path::new("/media/Movie-trailer.jpg")
            ),
            None
        );
        assert_eq!(
            local_image_type(
                MediaType::Episode,
                Some(Path::new("/tv/Show/Season 01/Show S01E01.mkv")),
                Path::new("/tv/Show/Season 01/Show S01E01-thumb.jpg")
            ),
            Some("Primary")
        );
        assert_eq!(
            local_image_type(
                MediaType::Movie,
                Some(media),
                Path::new("/media/Movie-thumb.jpg")
            ),
            Some("Thumb")
        );
        assert_eq!(
            local_image_type(MediaType::Series, None, Path::new("/tv/Show/show.jpg")),
            Some("Primary")
        );
        assert_eq!(
            local_image_type(
                MediaType::Season,
                None,
                Path::new("/tv/Show/season01-poster.jpg")
            ),
            Some("Primary")
        );
        assert_eq!(
            local_image_type(MediaType::Movie, None, Path::new("/media/discart.png")),
            Some("Disc")
        );
        assert_eq!(
            local_image_type(MediaType::Movie, None, Path::new("/media/extrafanart.jpg")),
            Some("Backdrop")
        );
    }

    #[test]
    fn remote_image_fetch_stops_only_after_every_supported_type_is_filled() {
        let defaults = ScrapeOptions::default();
        let tags = HashMap::from([
            ("Primary".into(), "primary".into()),
            ("Logo".into(), "logo".into()),
            ("Thumb".into(), "thumb".into()),
            ("Banner".into(), "banner".into()),
        ]);
        assert!(!image_requirements_satisfied(&tags, &[], &defaults));
        assert!(image_requirements_satisfied(
            &tags,
            &["backdrop".into()],
            &defaults
        ));

        let multi_backdrop = ScrapeOptions {
            image_options: vec![
                super::ImageOptionConfig {
                    image_type: "Primary".into(),
                    limit: 1,
                    min_width: 0,
                },
                super::ImageOptionConfig {
                    image_type: "Backdrop".into(),
                    limit: 2,
                    min_width: 1280,
                },
                super::ImageOptionConfig {
                    image_type: "Logo".into(),
                    limit: 0,
                    min_width: 0,
                },
                super::ImageOptionConfig {
                    image_type: "Thumb".into(),
                    limit: 0,
                    min_width: 0,
                },
                super::ImageOptionConfig {
                    image_type: "Banner".into(),
                    limit: 0,
                    min_width: 0,
                },
            ],
            ..Default::default()
        };
        let only_primary = HashMap::from([("Primary".into(), "p".into())]);
        assert!(!image_requirements_satisfied(
            &only_primary,
            &["b1".into()],
            &multi_backdrop
        ));
        assert!(image_requirements_satisfied(
            &only_primary,
            &["b1".into(), "b2".into()],
            &multi_backdrop
        ));

        // Partial Emby-style override (only Backdrop configured) keeps default Primary limit = 1.
        let partial_override = ScrapeOptions {
            image_options: vec![super::ImageOptionConfig {
                image_type: "Backdrop".into(),
                limit: 3,
                min_width: 1280,
            }],
            ..Default::default()
        };
        assert_eq!(partial_override.image_limit("Primary"), 1);
        assert_eq!(partial_override.image_limit("Backdrop"), 3);
        assert_eq!(partial_override.image_limit("Disc"), 0);
    }

    #[test]
    fn staged_image_prefers_measured_dimensions_and_falls_back_per_axis() {
        let remote = RemoteImageResult {
            url: "https://example.test/poster.jpg".into(),
            thumbnail_url: None,
            image_type: "Primary".into(),
            width: Some(1000),
            height: Some(1500),
            language: None,
            provider_name: "TheMovieDb".into(),
            rating: None,
            vote_count: None,
        };
        let mut stored = super::StoredImageBlob {
            path: "poster.jpg".into(),
            tag: "poster".into(),
            width: Some(600),
            height: Some(900),
            size: 128,
            format: "jpg".into(),
            already_existed: false,
        };
        let staged = super::stage_image("Primary", 0, &stored, Some(&remote));
        assert_eq!((staged.width, staged.height), (Some(600), Some(900)));

        stored.height = None;
        let staged = super::stage_image("Primary", 0, &stored, Some(&remote));
        assert_eq!((staged.width, staged.height), (Some(600), Some(1500)));
    }

    #[test]
    fn textless_backdrops_localized_posters_and_established_ratings_rank_first() {
        let sample = |language: Option<&str>, rating, votes| RemoteImageResult {
            url: String::new(),
            thumbnail_url: None,
            image_type: "Primary".into(),
            width: Some(1920),
            height: None,
            language: language.map(str::to_owned),
            provider_name: "test".into(),
            rating: Some(rating),
            vote_count: Some(votes),
        };
        let textless = sample(None, 1.0, 1);
        let local = sample(Some("zh-CN"), 9.0, 100);
        let base = sample(Some("zh"), 9.5, 100);
        let english = sample(Some("en"), 9.8, 100);
        let score =
            |image: &RemoteImageResult, kind: &str| super::remote_image_score(image, kind, "zh-CN");
        assert!(score(&textless, "Backdrop") > score(&local, "Backdrop"));
        for kind in ["Primary", "Logo", "Banner"] {
            assert!(score(&local, kind) > score(&base, kind));
            assert!(score(&base, kind) > score(&textless, kind));
        }
        assert!(score(&local, "Backdrop") > score(&base, "Backdrop"));
        assert!(score(&base, "Backdrop") > score(&english, "Backdrop"));
        let popular = sample(None, 8.5, 200);
        let rare = sample(None, 10.0, 1);
        assert!(score(&popular, "Primary") > score(&rare, "Primary"));
    }

    #[test]
    fn image_ranking_respects_min_width_and_textless_preference() {
        let small = RemoteImageResult {
            url: "https://example.test/small.jpg".into(),
            thumbnail_url: None,
            image_type: "Backdrop".into(),
            width: Some(640),
            height: Some(360),
            language: None,
            provider_name: "TheMovieDb".into(),
            rating: Some(9.0),
            vote_count: Some(10),
        };
        let hd_zh = RemoteImageResult {
            url: "https://example.test/zh.jpg".into(),
            thumbnail_url: None,
            image_type: "Backdrop".into(),
            width: Some(1920),
            height: Some(1080),
            language: Some("zh".into()),
            provider_name: "TheMovieDb".into(),
            rating: Some(6.0),
            vote_count: Some(5),
        };
        let hd_textless = RemoteImageResult {
            url: "https://example.test/none.jpg".into(),
            thumbnail_url: None,
            image_type: "Backdrop".into(),
            width: Some(1920),
            height: Some(1080),
            language: None,
            provider_name: "TheMovieDb".into(),
            rating: Some(7.0),
            vote_count: Some(8),
        };

        let images = [small, hd_zh, hd_textless];
        let ranked_zh = super::ranked_remote_images(&images, "Backdrop", "zh-CN", 1280);
        assert_eq!(ranked_zh.len(), 2);
        assert_eq!(ranked_zh[0].url, "https://example.test/none.jpg");
        assert_eq!(ranked_zh[1].url, "https://example.test/zh.jpg");

        let ranked_none = super::ranked_remote_images(&images, "Backdrop", "none", 1280);
        assert_eq!(ranked_none.len(), 2);
        assert_eq!(ranked_none[0].url, "https://example.test/none.jpg");
    }

    #[test]
    fn local_artwork_destination_handles_movie_series_season_and_episode() {
        use std::path::PathBuf;
        assert_eq!(
            super::local_artwork_destination(
                Path::new("/media/movies/Matrix (1999)/Matrix.mkv"),
                "Movie",
                "Primary",
                0,
                "jpg",
                false,
                false
            ),
            Some(PathBuf::from("/media/movies/Matrix (1999)/poster.jpg"))
        );
        assert_eq!(
            super::local_artwork_destination(
                Path::new("/media/movies/Matrix.mkv"),
                "Movie",
                "Primary",
                0,
                "jpg",
                false,
                true
            ),
            Some(PathBuf::from("/media/movies/Matrix-poster.jpg"))
        );
        assert_eq!(
            super::local_artwork_destination(
                Path::new("/media/movies/Matrix (1999)/Matrix.mkv"),
                "Movie",
                "Backdrop",
                1,
                "jpg",
                false,
                false
            ),
            Some(PathBuf::from("/media/movies/Matrix (1999)/fanart1.jpg"))
        );
        assert_eq!(
            super::local_artwork_destination(
                Path::new("/media/movies/Matrix.mkv"),
                "Movie",
                "Backdrop",
                0,
                "jpg",
                false,
                true
            ),
            Some(PathBuf::from("/media/movies/Matrix-fanart.jpg"))
        );
        assert_eq!(
            super::local_artwork_destination(
                Path::new("/media/tv/Breaking Bad"),
                "Series",
                "Logo",
                0,
                "png",
                false,
                false
            ),
            Some(PathBuf::from("/media/tv/Breaking Bad/clearlogo.png"))
        );
        assert_eq!(
            super::local_artwork_destination(
                Path::new("/media/tv/Breaking Bad/Season 1"),
                "Season",
                "Primary",
                0,
                "jpg",
                false,
                false
            ),
            Some(PathBuf::from("/media/tv/Breaking Bad/Season 1/poster.jpg"))
        );
        assert_eq!(
            super::local_artwork_destination(
                Path::new("/media/tv/Breaking Bad/Season 1/S01E01.mkv"),
                "Episode",
                "Primary",
                0,
                "jpg",
                false,
                false
            ),
            Some(PathBuf::from(
                "/media/tv/Breaking Bad/Season 1/S01E01-thumb.jpg"
            ))
        );
        assert_eq!(
            super::local_artwork_destination(
                Path::new("/media/tv/Breaking Bad/Season 1/S01E01.mkv"),
                "Episode",
                "Backdrop",
                0,
                "jpg",
                false,
                false
            ),
            None
        );
    }

    #[test]
    fn credits_preserve_group_order_roles_and_actor_only_sort_order() {
        let person = PersonInfo {
            name: "Alex".into(),
            role: Some("Story".into()),
            order: Some(2),
            provider_ids: HashMap::from([("Tmdb".into(), "7".into())]),
            ..Default::default()
        };
        let credits = super::people_json(&MetadataResult {
            actors: vec![person.clone()],
            directors: vec![person.clone()],
            writers: vec![person],
            ..Default::default()
        });
        assert_eq!(credits[0]["Type"], "Actor");
        assert_eq!(credits[0]["Id"], "tmdb-person-7");
        assert_eq!(credits[0]["Role"], "Story");
        assert_eq!(credits[0]["SortOrder"], 2);
        assert_eq!(credits[1]["Type"], "Director");
        assert_eq!(credits[1]["Role"], "Director");
        assert!(credits[1].get("SortOrder").is_none());
        assert_eq!(credits[2]["Type"], "Writer");
        assert_eq!(credits[2]["Role"], "Story");
        assert!(credits[2].get("SortOrder").is_none());
    }

    #[test]
    fn unidentified_people_do_not_share_identity_by_name() {
        let first = PersonInfo {
            name: " Matt Damon ".into(),
            ..Default::default()
        };
        let second = PersonInfo {
            name: "matt damon".into(),
            ..Default::default()
        };
        assert_ne!(person_id(&first), person_id(&second));
        assert_ne!(person_id(&first), person_id(&first));
    }

    #[test]
    fn explicit_empty_provider_order_does_not_reenable_all_sources() {
        let tmdb = TestProvider("TheMovieDb");
        let tvdb = TestProvider("TheTvDb");
        let sources = [
            ScrapeSource {
                name: "TheMovieDb",
                priority: 2,
                provider: &tmdb,
            },
            ScrapeSource {
                name: "TheTvDb",
                priority: 3,
                provider: &tvdb,
            },
        ];

        assert!(order_sources(&sources, &[], false).is_empty());
        let defaults = order_sources(&sources, &[], true);
        assert_eq!(defaults.len(), 2);
        assert_eq!(defaults[0].name, "TheMovieDb");
        assert_eq!(defaults[1].name, "TheTvDb");
    }

    #[test]
    fn background_misses_only_dispatch_for_explicit_replacement() {
        assert!(super::dispatch_on_miss("Primary", false));
        assert!(super::dispatch_on_miss("Primary", true));
        assert!(!super::dispatch_on_miss("Backdrop", false));
        assert!(super::dispatch_on_miss("Backdrop", true));
        assert!(!super::dispatch_on_miss("Thumb", true));
    }

    #[test]
    fn posterizarr_is_explicit_and_preserves_order() {
        let stub = TestProvider("Stub");
        let providers = ["TheMovieDb", "Posterizarr", "FanArt"].map(|name| ScrapeSource {
            name,
            priority: 1,
            provider: &stub,
        });
        for order in [
            vec!["Posterizarr", "FanArt", "TheMovieDb"],
            vec!["FanArt", "Posterizarr"],
            vec!["Posterizarr"],
        ] {
            let lib =
                serde_json::json!({"TypeOptions": [{"Type": "Movie", "ImageFetchers": order}]});
            let opts = ScrapeOptions::from_library_options(&lib, "Movie");
            let names = super::ordered_images(&providers, &opts)
                .iter()
                .map(|s| s.name)
                .collect::<Vec<_>>();
            assert_eq!(names, order);
            let other = ScrapeOptions::from_library_options(&lib, "Episode");
            assert!(!other.image_fetcher_order.iter().any(|s| s == "Posterizarr"));
        }
        let defaults = super::ordered_images(&providers, &ScrapeOptions::default());
        assert_eq!(defaults.len(), 2);
        assert!(defaults.iter().all(|s| s.name != "Posterizarr"));
    }

    #[test]
    fn configured_fetcher_order_controls_metadata_merge_priority() {
        let configured = ScrapeOptions {
            metadata_fetchers_configured: true,
            ..Default::default()
        };
        assert_eq!(metadata_result_priority(&configured, 0, 3), 1);
        assert_eq!(metadata_result_priority(&configured, 1, 2), 2);
        assert_eq!(metadata_result_priority(&ScrapeOptions::default(), 0, 3), 3);
    }

    #[test]
    fn bangumi_is_excluded_when_unconfigured_and_respects_explicit_order() {
        let stub = TestProvider("Stub");
        let providers = [
            ScrapeSource {
                name: "TheMovieDb",
                priority: 1,
                provider: &stub,
            },
            ScrapeSource {
                name: "TheTvDb",
                priority: 2,
                provider: &stub,
            },
            ScrapeSource {
                name: "FanArt",
                priority: 3,
                provider: &stub,
            },
            ScrapeSource {
                name: "Bangumi",
                priority: 4,
                provider: &stub,
            },
        ];

        // Unconfigured library must exclude Bangumi from both metadata and image sources
        let defaults = ScrapeOptions::default();
        let default_meta: Vec<_> = super::ordered_metadata_sources(&providers, &defaults, false)
            .iter()
            .map(|s| s.name)
            .collect();
        let default_img: Vec<_> = super::ordered_images(&providers, &defaults)
            .iter()
            .map(|s| s.name)
            .collect();
        assert!(!default_meta.contains(&"Bangumi"));
        assert!(!default_img.contains(&"Bangumi"));

        // Explicitly configured ["Bangumi", "TheMovieDb"] places Bangumi first
        let lib = serde_json::json!({
            "TypeOptions": [{
                "Type": "Series",
                "MetadataFetchers": ["Bangumi", "TheMovieDb"],
                "MetadataFetcherOrder": ["Bangumi", "TheMovieDb"],
                "ImageFetchers": ["bgm", "TheMovieDb"]
            }]
        });
        let opts = ScrapeOptions::from_library_options(&lib, "Series");
        let meta_names: Vec<_> = super::ordered_metadata_sources(&providers, &opts, false)
            .iter()
            .map(|s| s.name)
            .collect();
        let img_names: Vec<_> = super::ordered_images(&providers, &opts)
            .iter()
            .map(|s| s.name)
            .collect();
        assert_eq!(meta_names, vec!["Bangumi", "TheMovieDb"]);
        assert_eq!(img_names, vec!["Bangumi", "TheMovieDb"]);
    }

    #[test]
    fn provider_bundle_effective_sources_respect_bangumi_opt_in() {
        let bangumi_only = emby_metadata::provider::ProviderBundle {
            bangumi: Some(std::sync::Arc::new(
                emby_metadata::bangumi::BangumiProvider::new(
                    None,
                    reqwest::Client::new(),
                    std::sync::Arc::new(emby_metadata::provider::ProviderRateLimiter::new(
                        2,
                        std::time::Duration::ZERO,
                    )),
                ),
            )),
            ..Default::default()
        };

        // Raw scrape_sources() includes Bangumi, but unconfigured libraries must remain inactive.
        assert!(!bangumi_only.scrape_sources().is_empty());
        assert!(!bangumi_only.has_effective_sources_for_options(&ScrapeOptions::default()));
        assert!(!bangumi_only.has_effective_sources_for_library(&serde_json::json!({}), "movies"));
        assert!(!bangumi_only.has_effective_sources_for_library(&serde_json::json!({}), "tvshows"));

        // Configured non-Bangumi libraries (e.g. default TMDB-only without an API key) remain inactive.
        let tmdb_only_lib = serde_json::json!({
            "TypeOptions": [{
                "Type": "Movie",
                "MetadataFetchers": ["TheMovieDb"],
                "ImageFetchers": ["TheMovieDb"]
            }]
        });
        assert!(!bangumi_only.has_effective_sources_for_library(&tmdb_only_lib, "movies"));
        assert!(!bangumi_only.has_effective_sources_for_options(
            &ScrapeOptions::from_library_options(&tmdb_only_lib, "Movie")
        ));

        // Enabling Bangumi in MetadataFetchers activates matching options and TV library.
        let bangumi_meta_lib = serde_json::json!({
            "TypeOptions": [
                {
                    "Type": "Series",
                    "MetadataFetchers": [],
                    "ImageFetchers": []
                },
                {
                    "Type": "Episode",
                    "MetadataFetchers": ["Bangumi"],
                    "ImageFetchers": []
                }
            ]
        });
        assert!(!bangumi_only.has_effective_sources_for_options(
            &ScrapeOptions::from_library_options(&bangumi_meta_lib, "Series")
        ));
        assert!(bangumi_only.has_effective_sources_for_options(
            &ScrapeOptions::from_library_options(&bangumi_meta_lib, "Episode")
        ));
        assert!(bangumi_only.has_effective_sources_for_library(&bangumi_meta_lib, "tvshows"));

        // Enabling Bangumi in ImageFetchers alone also activates the options and movie library.
        let bangumi_image_lib = serde_json::json!({
            "TypeOptions": [{
                "Type": "Movie",
                "MetadataFetchers": [],
                "ImageFetchers": ["Bangumi"]
            }]
        });
        assert!(bangumi_only.has_effective_sources_for_options(
            &ScrapeOptions::from_library_options(&bangumi_image_lib, "Movie")
        ));
        assert!(bangumi_only.has_effective_sources_for_library(&bangumi_image_lib, "movies"));
    }

    #[test]
    fn bangumi_external_urls_and_nfo_export_include_bangumi_id() {
        let series = MetadataResult {
            provider_ids: HashMap::from([("Bangumi".into(), "400602".into())]),
            ..Default::default()
        };
        let series_urls = super::build_external_urls(&series, MediaType::Series);
        assert_eq!(
            series_urls,
            serde_json::json!([{"Name": "Bangumi", "Url": "https://bgm.tv/subject/400602"}])
        );
        let nfo = super::build_nfo_data(&series, "Series");
        assert_eq!(nfo.bangumi_id.as_deref(), Some("400602"));

        let episode = MetadataResult {
            provider_ids: HashMap::from([("Bangumi".into(), "900203".into())]),
            ..Default::default()
        };
        let ep_urls = super::build_external_urls(&episode, MediaType::Episode);
        assert_eq!(
            ep_urls,
            serde_json::json!([{"Name": "Bangumi", "Url": "https://bgm.tv/ep/900203"}])
        );
    }
}

mod decoupling_unit_tests {
    use super::*;
    use chrono::Utc;
    use serde_json::json;
    use uuid::Uuid;

    fn sample_row(item_type: &str) -> MediaItemRow {
        MediaItemRow {
            id: 100,
            entity_id: 200,
            content_id: 400,
            presentation_id: 300,
            content_revision: 0,
            guid: None,
            etag: None,
            name: "Inception".into(),
            original_title: None,
            sort_name: None,
            r#type: item_type.into(),
            parent_id: None,
            series_entity_id: None,
            series_id: None,
            season_id: None,
            series_name: None,
            season_name: None,
            index_number: None,
            index_number_end: None,
            parent_index_number: None,
            production_year: Some(2010),
            community_rating: Some(8.8),
            official_rating: None,
            date_created: Utc::now(),
            date_modified: None,
            premiere_date: None,
            end_date: None,
            run_time_ticks: None,
            is_folder: false,
            path: Some("/movies/Inception.mkv".into()),
            library_id: 10,
            overview: Some("A thief who steals corporate secrets.".into()),
            tagline: None,
            video_codec: None,
            audio_codec: None,
            width: None,
            height: None,
            average_frame_rate: None,
            container: None,
            size: None,
            media_sources: json!([]),
            media_streams: json!([]),
            provider_ids: json!({ "Tmdb": "27205", "Imdb": "tt1375666" }),
            image_tags: json!({ "Primary": "abc123" }),
            backdrop_image_tags: json!([]),
            people: json!([]),
            genres: json!(["Sci-Fi"]),
            studios: json!([]),
            tags: json!([]),
            chapters: json!([]),
            external_urls: json!([{"Name": "TheMovieDb", "Url": "https://www.themoviedb.org/movie/27205"}]),
            remote_trailers: json!([]),
            locked_fields: json!([]),
            extra_data: json!({}),
            is_locked: false,
            tmdb_collection_id: None,
            tmdb_collection_name: None,
            strm_target: None,
            intro_start_ticks: None,
            intro_end_ticks: None,
            credits_start_ticks: None,
        }
    }

    #[test]
    fn nfo_locks_prevent_remote_backfill_and_merge_with_existing_locks() -> anyhow::Result<()> {
        let local = nfo_to_metadata_result(emby_scanner::nfo::parse_str(
            "<movie><title>Local</title><lockedfields>Overview|Tags</lockedfields></movie>",
        )?);
        let remote = MetadataResult {
            overview: Some("Remote".into()),
            tagline: Some("Allowed".into()),
            tags: vec!["Remote".into()],
            ..Default::default()
        };
        let combined = merge(vec![(0, local.clone()), (1, remote.clone())]);
        assert!(combined.overview.is_none());
        assert!(combined.tags.is_empty());
        assert_eq!(combined.tagline.as_deref(), Some("Allowed"));
        assert_eq!(
            merged_lock_fields(&["Name".into(), "overview".into()], &combined.locked_fields),
            Some(json!(["Name", "overview", "Tags"]))
        );
        let locked = MetadataResult {
            lock_data: true,
            ..local
        };
        let result = merge(vec![(0, locked), (1, remote)]);
        assert!(result.lock_data);
        assert!(result.tagline.is_none());
        assert_eq!(result.title.as_deref(), Some("Local"));
        Ok(())
    }

    #[test]
    fn repeated_local_nfo_credits_defer_identity_allocation_to_the_entity() -> anyhow::Result<()> {
        let xml = "<movie><actor><name>Alex</name><role>Host</role></actor><director>Alex</director></movie>";
        let parse = || emby_scanner::nfo::parse_str(xml).map(nfo_to_metadata_result);
        let credits = people_json(&parse()?);
        assert_eq!(credits, people_json(&parse()?));
        assert!(credits[0]["Id"].is_null());
        assert_eq!(credits[0]["Role"], "Host");
        assert_eq!(credits[1]["Type"], "Director");
        Ok(())
    }

    #[tokio::test]
    async fn nfo_person_and_collection_survive_scrape_and_export() -> anyhow::Result<()> {
        let nfo = emby_scanner::nfo::parse_str(
            r#"<movie>
            <country>Japan</country><set><name>Collection</name><tmdbid>55</tmdbid></set>
            <actor><name>Local</name><imdbid>nm123</imdbid><role>Host</role></actor>
        </movie>"#,
        )?;
        let tmdb = MetadataResult {
            actors: vec![PersonInfo {
                name: "Local".into(),
                image_url: Some("profile.jpg".into()),
                provider_ids: HashMap::from([("Tmdb".into(), "42".into())]),
                ..Default::default()
            }],
            ..Default::default()
        };
        let merged = merge(vec![(0, nfo_to_metadata_result(nfo)), (1, tmdb)]);
        assert_eq!(merged.collection_id.as_deref(), Some("55"));
        assert_eq!(merged.collection_name.as_deref(), Some("Collection"));
        assert_eq!(merged.production_locations, ["Japan"]);
        assert_eq!(merged.actors.len(), 1);
        assert_eq!(person_id(&merged.actors[0]), "tmdb-person-42");
        assert_eq!(merged.actors[0].image_url.as_deref(), Some("profile.jpg"));
        let data = build_nfo_data(&merged, "Movie");
        let tmp_dir = tempfile::tempdir()?;
        let nfo_path = tmp_dir.path().join("movie.nfo");
        emby_scanner::nfo_writer::write_nfo(&nfo_path, &data).await?;
        let xml = tokio::fs::read_to_string(&nfo_path).await?;
        let parsed = emby_scanner::nfo::parse_str(&xml)?;
        assert_eq!(parsed.actors[0].provider_ids["Imdb"], "nm123");
        assert_eq!(parsed.actors[0].provider_ids["Tmdb"], "42");
        assert_eq!(parsed.actors[0].thumb.as_deref(), Some("profile.jpg"));
        assert_eq!(parsed.collection_tmdb_id.as_deref(), Some("55"));
        Ok(())
    }

    #[tokio::test]
    async fn failed_nfo_reads_block_writes_and_absent_files_allow_them() -> anyhow::Result<()> {
        let dir = std::env::temp_dir().join(format!("linlang-nfo-{}", Uuid::new_v4()));
        tokio::fs::create_dir(&dir).await?;
        let options = ScrapeOptions {
            read_local_metadata: true,
            save_local_metadata: true,
            ..Default::default()
        };
        for (kind, media, sidecar) in [
            ("Series", dir.clone(), "tvshow.nfo"),
            ("Movie", dir.join("Film.mkv"), "Film.nfo"),
            ("Episode", dir.join("S01E01.mkv"), "S01E01.nfo"),
        ] {
            let path = dir.join(sidecar);
            tokio::fs::create_dir(&path).await?;
            assert!(matches!(
                LocalNfo::prepare(Some(&media), None, kind, &options).await,
                Err(emby_scanner::ScannerError::IoError(_))
            ));
            tokio::fs::remove_dir(&path).await?;
            let absent = LocalNfo::prepare(Some(&media), None, kind, &options).await?;
            let remote = MetadataResult {
                title: Some("Remote".into()),
                ..Default::default()
            };
            save_local_nfo(absent.write_path.as_deref(), &remote, kind).await?;
            assert_eq!(parse_file(&path).await?.title.as_deref(), Some("Remote"));
            let invalid = "<title>Original</broken>";
            tokio::fs::write(&path, invalid).await?;
            let failed = LocalNfo::prepare(Some(&media), None, kind, &options).await?;
            assert!(failed.metadata.is_none());
            save_local_nfo(failed.write_path.as_deref(), &remote, kind).await?;
            assert_eq!(tokio::fs::read_to_string(&path).await?, invalid);

            tokio::fs::write(&path, "<movie><title>Original</title></movie>").await?;
            let loaded = LocalNfo::prepare(Some(&media), None, kind, &options).await?;
            assert_eq!(loaded.write_path.as_ref(), Some(&path));
            assert_eq!(
                loaded
                    .metadata
                    .as_ref()
                    .and_then(|meta| meta.title.as_deref()),
                Some("Original")
            );
        }
        tokio::fs::remove_dir_all(dir).await?;
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn dangling_nfo_symlink_blocks_automatic_write() -> anyhow::Result<()> {
        let media = std::env::temp_dir().join(format!("linlang-{}.mkv", Uuid::new_v4()));
        let path = media.with_extension("nfo");
        let target = media.with_extension("missing");
        tokio::fs::symlink(&target, &path).await?;
        for read_local_metadata in [true, false] {
            let options = ScrapeOptions {
                read_local_metadata,
                save_local_metadata: true,
                ..Default::default()
            };
            let local = LocalNfo::prepare(Some(&media), None, "Movie", &options).await?;
            assert!(local.write_path.is_none());
            save_local_nfo(
                local.write_path.as_deref(),
                &MetadataResult::default(),
                "Movie",
            )
            .await?;
            assert_eq!(tokio::fs::read_link(&path).await?, target);
        }
        tokio::fs::remove_file(path).await?;
        Ok(())
    }

    #[tokio::test]
    async fn alternate_reader_cannot_bypass_failed_destination_check() -> anyhow::Result<()> {
        let dir = std::env::temp_dir().join(format!("linlang-nfo-{}", Uuid::new_v4()));
        tokio::fs::create_dir(&dir).await?;
        let media = dir.join("film.mkv");
        let alternate = dir.join("movie.nfo");
        tokio::fs::write(&alternate, "<movie><title>Local</title></movie>").await?;
        tokio::fs::write(dir.join("film.nfo"), [0xff]).await?;
        for read_local_metadata in [true, false] {
            let options = ScrapeOptions {
                read_local_metadata,
                save_local_metadata: true,
                ..Default::default()
            };
            let local =
                LocalNfo::prepare(Some(&media), Some(&alternate), "Movie", &options).await?;
            assert_eq!(local.metadata.is_some(), read_local_metadata);
            assert!(local.write_path.is_none());
        }
        tokio::fs::remove_dir_all(dir).await?;
        Ok(())
    }

    #[tokio::test]
    async fn oversized_nfo_disables_automatic_write() -> anyhow::Result<()> {
        let media = std::env::temp_dir().join(format!("linlang-{}.mkv", Uuid::new_v4()));
        let path = media.with_extension("nfo");
        let file = tokio::fs::File::create(&path).await?;
        file.set_len(8 * 1024 * 1024 + 1).await?;
        drop(file);
        let options = ScrapeOptions {
            read_local_metadata: true,
            save_local_metadata: true,
            ..Default::default()
        };
        let local = LocalNfo::prepare(Some(&media), None, "Movie", &options).await?;
        tokio::fs::remove_file(path).await?;
        assert!(local.write_path.is_none());
        assert!(local.metadata.is_none());
        Ok(())
    }

    // Any unexpected SQL (early canonical attach, stale series fallback or
    // catalogue replacement) fails the test without needing a running server.
    async fn closed_pool() -> anyhow::Result<PgPool> {
        let pool = PgPool::connect_lazy("postgres://localhost:1/unused")?;
        pool.close().await;
        Ok(pool)
    }

    fn artwork_session<'a>(
        pool: &'a PgPool,
        row: &'a MediaItemRow,
        options: &'a ScrapeOptions,
        cache_dir: &'a Path,
    ) -> ScrapeSession<'a> {
        ScrapeSession {
            artwork: &NoArtwork,
            pool,
            row,
            observed_identity: ObservedScrapeIdentity::from_row(row).unwrap(),
            item_id: row.id,
            name: &row.name,
            item_type: "Movie",
            media_type: MediaType::Movie,
            media_path: None,
            expected_version_path: row.path.as_deref(),
            local_image_paths: &[],
            cache_dir,
            lang: "en",
            proxy_url: None,
            options,
            cancel_rx: None,
            local_cancel_rx: None,
            shutdown_rx: None,
            actor_enrichment: None,
            collection_provider: None,
            has_image_providers: true,
            tvdb_available: false,
            allow_dedup_reuse: false,
            retrying: false,
            catalog_written: Default::default(),
            stale_snapshot: AtomicBool::new(false),
            provider_guard: None,
            preserved_field_lock: false,
            queue_settlement: QueueSettlement::Manual(None),
            library_roots: tokio::sync::OnceCell::new(),
        }
    }

    #[test]
    fn settlement_distinguishes_cancellation_locks_and_retry_budgets() {
        let cancelled = Err(MetadataError::Cancelled("cancelled".into()).into());
        assert!(settlement_result(&cancelled, false, "").is_none());
        let locked = Ok(ScrapeOutcome::SkippedLocked);
        assert!(matches!(
            settlement_result(&locked, true, ""),
            Some(ScrapeResult::FieldLocked)
        ));
        assert!(matches!(
            settlement_result(&locked, false, ""),
            Some(ScrapeResult::Locked)
        ));
        let timeout = Err(MetadataError::IoError(std::io::ErrorKind::TimedOut.into()).into());
        assert!(matches!(
            settlement_result(&timeout, false, "timeout"),
            Some(ScrapeResult::RetryableFailure("timeout"))
        ));
        let invalid = Err(emby_db::DbError::ValidationError("invalid".into()).into());
        assert!(matches!(
            settlement_result(&invalid, false, "bad"),
            Some(ScrapeResult::PermanentFailure("bad"))
        ));
    }

    #[tokio::test]
    async fn forced_refresh_respects_persisted_nfo_aliases() -> anyhow::Result<()> {
        let pool = closed_pool().await?;
        let options = ScrapeOptions {
            replace_metadata: true,
            ..Default::default()
        };
        for (overview, rating) in [
            ("outline", "certification"),
            ("description", "contentrating"),
        ] {
            let xml = format!(
                "<movie><lockedfields>{overview}|{rating}|releasedate|writer</lockedfields></movie>"
            );
            let imported = nfo_to_metadata_result(emby_scanner::nfo::parse_str(&xml)?);
            let mut row = sample_row("Movie");
            row.locked_fields = json!(imported.locked_fields);
            let session = artwork_session(&pool, &row, &options, Path::new("."));
            let update = metadata_update(
                &session,
                &row,
                &MetadataResult {
                    overview: Some("remote".into()),
                    actors: vec![PersonInfo {
                        name: "Remote".into(),
                        ..Default::default()
                    }],
                    official_rating: Some("R".into()),
                    premiere_date: Some("2025-01-01".into()),
                    ..Default::default()
                },
            );
            assert!(update.overview.is_none());
            assert!(update.official_rating.is_none());
            assert!(update.premiere_date.is_none());
            assert!(update.people.is_none());
        }
        Ok(())
    }

    #[tokio::test]
    async fn locked_nfo_imports_local_values_without_replacing_database_locks() -> anyhow::Result<()>
    {
        let pool = closed_pool().await?;
        let mut row = sample_row("Movie");
        row.locked_fields = json!(["Overview"]);
        let options = ScrapeOptions {
            replace_metadata: true,
            ..Default::default()
        };
        let session = artwork_session(&pool, &row, &options, Path::new("."));
        let local = nfo_to_metadata_result(emby_scanner::nfo::parse_str(
            "<movie><lockdata>true</lockdata><lockedfields>Name|Cast</lockedfields>\
             <title>Local</title><plot>Sidecar</plot><country>China</country>\
             <set><name>Films</name><tmdbid>90</tmdbid></set></movie>",
        )?);
        let update = metadata_update(&session, &row, &local);
        assert_eq!(update.is_locked, Some(true));
        assert_eq!(
            update.locked_fields,
            Some(json!(["Overview", "Name", "Cast"]))
        );
        assert_eq!(update.name.as_deref(), Some("Local"));
        assert!(update.overview.is_none());
        assert!(update.people.is_none());
        assert!(update.genres.is_none());
        assert_eq!(
            update.extra_data,
            Some(json!({"ProductionLocations": ["China"]}))
        );
        assert_eq!(update.tmdb_collection_id.as_deref(), Some("90"));
        assert_eq!(update.tmdb_collection_name.as_deref(), Some("Films"));
        Ok(())
    }

    #[test]
    fn provider_failure_preserves_retry_cause_and_interrupts_on_cancel() -> anyhow::Result<()> {
        let mut failure = None;
        for error in [
            MetadataError::BadGateway("bad payload".into()),
            MetadataError::GatewayTimeout("timeout".into()),
            MetadataError::ValidationError("bad ID".into()),
        ] {
            remember_provider_failure(&mut failure, "test", "search", error)?;
        }
        let cause = failure
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("missing failure"))?;
        assert!(retryable_scrape_error(cause));
        assert!(cause.to_string().contains("timeout"));
        let result = remember_provider_failure(
            &mut failure,
            "test",
            "get_metadata",
            MetadataError::Cancelled("stopped".into()),
        );
        assert!(
            matches!(result, Err(err) if err.downcast_ref::<MetadataError>().is_some_and(MetadataError::is_cancelled))
        );
        Ok(())
    }

    #[tokio::test]
    async fn path_tag_binds_even_when_title_would_fail_scoring() -> anyhow::Result<()> {
        let pool = closed_pool().await?;
        let row = sample_row("Movie");
        let options = ScrapeOptions::from_library_options(&json!({}), "Movie");
        assert!(options.read_local_metadata);
        let session = artwork_session(&pool, &row, &options, Path::new("."));
        let source = ScrapeSource {
            name: "TheMovieDb",
            priority: 1,
            provider: &FixtureProvider("TheMovieDb"),
        };
        let folder = "/films/Dressing Up () {tmdb-947819}/Dressing Up () - 720p.mp4";
        for (path, expected) in [("/films/Other [tmdbid=123].mkv", "123"), (folder, "947819")] {
            let identity =
                IdentityResolution::new(&json!({}), None, Some(Path::new(path)), "Movie", &options);
            let mut error = None;
            let result = session
                .provider_lookup(
                    &SeriesLookup::new(&pool, 1),
                    &source,
                    &identity,
                    "Other",
                    None,
                    &mut error,
                )
                .await?;
            assert!(matches!(result, Some(ProviderLookup::ById(id)) if id == expected));
            assert!(error.is_none());
        }
        for manual in [
            ScrapeOptions {
                force_title_search: true,
                ..options.clone()
            },
            ScrapeOptions {
                replace_metadata: true,
                ..options.clone()
            },
            ScrapeOptions::from_library_options(
                &json!({"DisabledLocalMetadataReaders":["Nfo"]}),
                "Movie",
            ),
        ] {
            let identity = IdentityResolution::new(
                &json!({}),
                None,
                Some(Path::new(folder)),
                "Movie",
                &manual,
            );
            assert!(!identity.is_anchored());
        }
        Ok(())
    }

    fn artwork_png() -> anyhow::Result<Vec<u8>> {
        let mut png = std::io::Cursor::new(Vec::new());
        image::DynamicImage::new_rgb8(2, 2).write_to(&mut png, image::ImageFormat::Png)?;
        Ok(png.into_inner())
    }

    async fn serve_artwork(
        listener: tokio::net::TcpListener,
        batches: &[usize],
    ) -> anyhow::Result<Vec<String>> {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let mut seen = Vec::new();
        let png = artwork_png()?;
        for &count in batches {
            let mut sockets = Vec::new();
            for _ in 0..count {
                let (socket, _) = listener.accept().await?;
                sockets.push(BufReader::new(socket));
            }
            for mut socket in sockets {
                let mut request = String::new();
                while !request.ends_with("\r\n\r\n") {
                    anyhow::ensure!(socket.read_line(&mut request).await? > 0);
                }
                let path = request.split_whitespace().nth(1).unwrap_or_default();
                seen.push(path.to_owned());
                let (status, body): (&str, &[u8]) = match path {
                    "/missing" => ("404 Not Found", b""),
                    "/broken" => ("200 OK", b"invalid"),
                    _ => ("200 OK", &png),
                };
                let headers = format!(
                    "HTTP/1.1 {status}\r\nConnection: close\r\nContent-Type: image/png\r\nContent-Length: {}\r\n\r\n",
                    body.len()
                );
                socket.get_mut().write_all(headers.as_bytes()).await?;
                socket.get_mut().write_all(body).await?;
            }
        }
        Ok(seen)
    }

    fn remote_artwork(address: std::net::SocketAddr, kind: &str, path: &str) -> RemoteImageResult {
        RemoteImageResult {
            url: format!("http://{address}/{path}"),
            thumbnail_url: None,
            image_type: kind.into(),
            width: None,
            height: None,
            language: None,
            provider_name: "test".into(),
            rating: None,
            vote_count: None,
        }
    }

    fn staged_artwork(row: &MediaItemRow) -> anyhow::Result<ArtworkRefresh<'_>> {
        Ok(ArtworkRefresh {
            client: reqwest::Client::builder().no_proxy().build()?,
            observed: row,
            tags: HashMap::new(),
            backdrops: Vec::new(),
            downloaded: HashSet::new(),
            staged: Vec::new(),
            changed: false,
        })
    }

    #[tokio::test]
    async fn cache_write_errors_stop_remote_and_posterizarr_artwork() -> anyhow::Result<()> {
        let pool = closed_pool().await?;
        let row = sample_row("Movie");
        let mut artwork = staged_artwork(&row)?;
        let dir = tempfile::tempdir()?;
        let blocked = dir.path().join("images");
        tokio::fs::write(&blocked, b"keep").await?;
        let options = ScrapeOptions {
            replace_images: true,
            outbound_policy: emby_metadata::provider::OutboundPolicy::AllowLoopbackForTests,
            ..Default::default()
        };
        let session = artwork_session(&pool, &row, &options, dir.path());
        let posterizarr = artwork
            .store_asset(&session, "Primary", artwork_png()?, "image/png")
            .await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let images = [remote_artwork(listener.local_addr()?, "Primary", "ok")];
        let (seen, remote) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(
                serve_artwork(listener, &[1]),
                artwork.fill(&session, &images, "en")
            )
        })
        .await?;
        assert_eq!(seen?, ["/ok"]);
        for result in [posterizarr, remote] {
            let Err(error) = result else {
                anyhow::bail!("cache write failure was reported as success");
            };
            assert!(matches!(
                error.downcast_ref::<MetadataError>(),
                Some(MetadataError::IoError(_))
            ));
            assert!(!retryable_scrape_error(&error));
        }
        assert!(artwork.staged.is_empty() && artwork.tags.is_empty());
        assert_eq!(tokio::fs::read(&blocked).await?, b"keep");
        tokio::fs::remove_file(blocked).await?;
        artwork
            .store_asset(&session, "Primary", artwork_png()?, "image/png")
            .await?;
        assert_eq!(artwork.staged.len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn downloads_four_slots_concurrently_and_falls_back_in_rank_order() -> anyhow::Result<()>
    {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let image = |kind: &str, path: &str| remote_artwork(address, kind, path);
        let images = [
            image("Primary", "missing"),
            image("Primary", "missing"),
            image("Primary", "broken"),
            image("Primary", "ok"),
            image("Primary", "unused"),
            image("Primary", "over-limit"),
            image("Logo", "logo"),
            image("Thumb", "thumb"),
            image("Banner", "banner"),
        ];
        let row = sample_row("Movie");
        let mut artwork = staged_artwork(&row)?;
        let dir = std::env::temp_dir().join(format!("art-{}", Uuid::new_v4()));
        let pool = closed_pool().await?;
        let options = ScrapeOptions {
            replace_images: true,
            outbound_policy: emby_metadata::provider::OutboundPolicy::AllowLoopbackForTests,
            ..Default::default()
        };
        let session = artwork_session(&pool, &row, &options, &dir);
        // A complete frame header with no pixel data must not occupy a slot
        // or prevent another provider from supplying a valid poster.
        let truncated = b"\xff\xd8\xff\xc0\x00\x0b\x08\x00\x01\x00\x01\x01\x01\x11\x00";
        assert_eq!(
            emby_metadata::images::read_image_dimensions_with_limits(truncated)?,
            (1, 1)
        );
        artwork
            .store_asset(&session, "Primary", truncated.to_vec(), "image/jpeg")
            .await?;
        assert!(artwork.staged.is_empty() && !artwork.tags.contains_key("Primary"));
        assert_eq!(artwork.plan(&images, "en", &options)[0].candidates.len(), 4);
        let (seen, published) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(
                // Require all four independent types before sending any response.
                serve_artwork(listener, &[4, 1, 1]),
                artwork.fill(&session, &images, "en")
            )
        })
        .await?;
        published?;
        let seen = seen?;
        assert!(seen[..4].iter().any(|path| path == "/missing"));
        assert_eq!(seen[4..], ["/broken", "/ok"]);
        let order: Vec<_> = artwork
            .staged
            .iter()
            .map(|s| s.image_type.as_str())
            .collect();
        assert_eq!(order, ["Primary", "Logo", "Thumb", "Banner"]);
        assert_eq!(artwork.staged[0].width, Some(2));
        // The server is now gone. A repeated request must reuse the 404.
        let missing = emby_metadata::images::download_image_with_policy(
            &artwork.client,
            &images[0].url,
            &dir,
            emby_metadata::provider::OutboundPolicy::AllowLoopbackForTests,
        )
        .await;
        assert!(matches!(missing, Err(MetadataError::NotFound(_))));
        tokio::fs::remove_dir_all(dir).await?;
        Ok(())
    }

    struct ImageOnlyProvider(&'static str, std::net::SocketAddr);

    #[async_trait::async_trait]
    impl MetadataProvider for ImageOnlyProvider {
        fn name(&self) -> &str {
            self.0
        }
        fn priority(&self) -> u32 {
            1
        }
        fn supports(&self, _: MediaType) -> bool {
            true
        }
        async fn search(
            &self,
            _: &MetadataSearchQuery,
        ) -> ProviderResult<Vec<MetadataSearchResult>> {
            panic!("image-only configuration must not search by title")
        }
        async fn get_metadata(
            &self,
            _: &str,
            _: MediaType,
            _: Option<&str>,
        ) -> ProviderResult<MetadataResult> {
            panic!("metadata disabled")
        }
        async fn get_images(
            &self,
            id: &str,
            _: MediaType,
        ) -> ProviderResult<Vec<RemoteImageResult>> {
            assert_eq!(id, "111");
            Ok(vec![remote_artwork(self.1, "Primary", "poster")])
        }
    }

    #[tokio::test]
    async fn image_only_sources_use_the_stored_movie_id_and_download_artwork() -> anyhow::Result<()>
    {
        let pool = closed_pool().await?;
        let mut row = sample_row("Movie");
        row.provider_ids = json!({"TMDB":"111"});
        let dir = tempfile::tempdir()?;
        for name in ["TheMovieDb", "FanArt"] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let provider = ImageOnlyProvider(name, listener.local_addr()?);
            let sources = [ScrapeSource {
                name,
                priority: 1,
                provider: &provider,
            }];
            let mut options = ScrapeOptions::from_library_options(
                &json!({"TypeOptions":[{
                    "Type":"Movie","MetadataFetchers":[],"ImageFetchers":[name]
                }]}),
                "Movie",
            );
            options.replace_images = true;
            options.outbound_policy =
                emby_metadata::provider::OutboundPolicy::AllowLoopbackForTests;
            assert!(ordered_metadata_sources(&sources, &options, false).is_empty());
            let providers = ordered_images(&sources, &options);
            let mut session = artwork_session(&pool, &row, &options, dir.path());
            let series = SeriesLookup::new(&pool, row.id);
            let Some(stored) = session.image_only_metadata(&series, &providers).await? else {
                anyhow::bail!("no image source for {name}");
            };
            let mut artwork = staged_artwork(&row)?;
            let (seen, result) = tokio::join!(
                tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    serve_artwork(listener, &[1])
                ),
                artwork.fill_providers(&mut session, &series, &providers, &stored, "en")
            );
            result?;
            assert_eq!(seen??, ["/poster"]);
            assert_eq!(artwork.staged.len(), 1);
        }
        Ok(())
    }

    struct FixtureProvider(&'static str);

    #[async_trait::async_trait]
    impl MetadataProvider for FixtureProvider {
        fn name(&self) -> &str {
            self.0
        }

        fn priority(&self) -> u32 {
            1
        }

        fn supports(&self, _: MediaType) -> bool {
            true
        }

        async fn search(
            &self,
            query: &MetadataSearchQuery,
        ) -> ProviderResult<Vec<emby_metadata::provider::MetadataSearchResult>> {
            assert_eq!(self.name(), "TheTvDb");
            assert_eq!(query.provider_ids["Tmdb"], "111");
            Ok(vec![emby_metadata::provider::MetadataSearchResult {
                provider_name: self.name().into(),
                external_id: "77".into(),
                name: query.name.clone(),
                original_name: None,
                alternate_names: Vec::new(),
                year: query.year,
                premiere_date: None,
                overview: None,
                image_url: None,
                provider_ids: HashMap::from([("Tvdb".into(), "77".into())]),
            }])
        }

        async fn get_metadata(
            &self,
            id: &str,
            _: MediaType,
            _: Option<&str>,
        ) -> ProviderResult<MetadataResult> {
            let provider_ids = match self.name() {
                "TheTvDb" => {
                    HashMap::from([("Tmdb".into(), "222".into()), ("Tvdb".into(), id.into())])
                }
                _ => HashMap::from([("Tmdb".into(), id.into())]),
            };
            Ok(MetadataResult {
                title: Some(format!("{} #{id}", self.name())),
                provider_ids,
                ..Default::default()
            })
        }

        async fn get_images(
            &self,
            _: &str,
            _: MediaType,
        ) -> ProviderResult<Vec<RemoteImageResult>> {
            Ok(Vec::new())
        }

        async fn get_episode_catalog(
            &self,
            _: &str,
            _: Option<&str>,
        ) -> ProviderResult<Vec<EpisodeCatalogEntry>> {
            match self.name() {
                "TheMovieDb" => Err(MetadataError::BadGateway("Season lookup failed".into())),
                _ => Ok(vec![EpisodeCatalogEntry::default(); 2]),
            }
        }
    }

    #[tokio::test]
    async fn tvdb_first_title_hit_cannot_redirect_stored_tmdb_lookup() -> anyhow::Result<()> {
        let pool = closed_pool().await?;
        let mut row = sample_row("Movie");
        row.provider_ids = json!({"TMDB": "111"});
        let options = ScrapeOptions {
            reuse_existing_canonical: true,
            metadata_fetchers_configured: true,
            ..Default::default()
        };
        let mut session = ScrapeSession {
            artwork: &NoArtwork,
            pool: &pool,
            item_id: row.id,
            row: &row,
            observed_identity: ObservedScrapeIdentity::from_row(&row).unwrap(),
            name: &row.name,
            item_type: "Movie",
            media_type: MediaType::Movie,
            media_path: None,
            expected_version_path: row.path.as_deref(),
            local_image_paths: &[],
            cache_dir: Path::new("."),
            lang: "en",
            proxy_url: None,
            options: &options,
            cancel_rx: None,
            local_cancel_rx: None,
            shutdown_rx: None,
            actor_enrichment: None,
            collection_provider: None,
            has_image_providers: false,
            tvdb_available: true,
            allow_dedup_reuse: true,
            retrying: false,
            catalog_written: Default::default(),
            stale_snapshot: AtomicBool::new(false),
            provider_guard: None,
            preserved_field_lock: false,
            queue_settlement: QueueSettlement::Manual(None),
            library_roots: tokio::sync::OnceCell::new(),
        };
        let tvdb = ScrapeSource {
            name: "TheTvDb",
            priority: 1,
            provider: &FixtureProvider("TheTvDb"),
        };
        let tmdb = ScrapeSource {
            name: "TheMovieDb",
            priority: 2,
            provider: &FixtureProvider("TheMovieDb"),
        };
        let mut identity =
            IdentityResolution::new(&row.provider_ids, None, None, "Movie", &options);
        let mut results = Vec::new();
        let outcome = session
            .resolve_providers(
                &[&tvdb, &tmdb],
                Some(2010),
                &mut identity,
                &mut results,
                &[],
            )
            .await?;
        assert!(outcome.is_none());
        assert_eq!(results.len(), 1);
        let merged = merge(results);
        assert_eq!(merged.title.as_deref(), Some("TheMovieDb #111"));
        assert_eq!(merged.provider_ids["Tmdb"], "111");
        assert!(!identity.ids.contains_key("Tvdb"));
        Ok(())
    }

    #[tokio::test]
    async fn episode_artwork_and_metadata_use_the_same_series_coordinates() -> anyhow::Result<()> {
        let pool = closed_pool().await?;
        let series = SeriesLookup::new(&pool, 42);
        let row = emby_db::repo::items::SeriesHierarchy {
            provider_ids: json!({"Tmdb": "12", "Tvdb": "34"}),
            parent_index_number: Some(0),
            index_number: Some(5),
        };
        assert!(series.row.set(Some(SeriesContext::try_from(row)?)).is_ok());
        let media = MediaType::Episode;
        let metadata = MetadataResult::default();
        assert_eq!(series.key(media, "Tmdb").await?.as_deref(), Some("12:0:5"));
        let tvdb = image_external_id(&series, media, "TheTvDb", &metadata).await?;
        assert_eq!(tvdb.as_deref(), Some("34:0:5"));
        let fanart = image_external_id(&series, media, "FanArt", &metadata).await?;
        assert_eq!(fanart, tvdb);
        assert!(series.key(media, "Bangumi").await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn manual_child_identify_promotes_tmdb_and_tvdb_lookup_keys() -> anyhow::Result<()> {
        let pool = closed_pool().await?;
        let options = ScrapeOptions {
            read_local_metadata: false,
            replace_metadata: true,
            ..Default::default()
        };
        for (kind, media_type, external_id, episode) in [
            ("Season", MediaType::Season, "42:1", None),
            ("Episode", MediaType::Episode, "42:1:2", Some(2)),
        ] {
            for provider in ["Tmdb", "Tvdb"] {
                let mut stored = json!({ (provider): external_id });
                if provider == "Tmdb" {
                    stored["TmdbSeries"] = json!("42");
                }
                let mut identity = IdentityResolution::new(&stored, None, None, kind, &options);
                assert!(identity.is_anchored());
                assert!(!identity.ids.contains_key(provider));
                let lookup = identity
                    .lookup_key(&SeriesLookup::new(&pool, 1), media_type, provider)
                    .await?
                    .unwrap();
                assert_eq!(lookup.external_id(), external_id);
                let mut detail = MetadataResult {
                    season_number: Some(2),
                    episode_number: episode,
                    provider_ids: provider_ids_json_to_map(&stored),
                    ..Default::default()
                };
                detail.provider_ids.insert(provider.into(), "98765".into());
                assert!(!identity.accept(&lookup, &detail));
                assert!(!identity.replaces_bindings());
                detail.season_number = Some(1);
                assert!(identity.accept(&lookup, &detail));
                assert!(identity.replaces_bindings());
                assert_eq!(identity.ids[provider], "98765");
                detail.provider_ids.insert(provider.into(), "222".into());
                assert!(!identity.accept(&lookup, &detail));
                assert_eq!(identity.ids[provider], "98765");
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn cross_provider_child_ids_do_not_redirect_the_second_lookup() -> anyhow::Result<()> {
        let pool = closed_pool().await?;
        let mut identity = IdentityResolution::new(
            &json!({"Tmdb":"42:1:2", "TmdbSeries":"42", "Tvdb":"73:1:2"}),
            None,
            None,
            "Episode",
            &ScrapeOptions::default(),
        );
        let mut detail = MetadataResult {
            season_number: Some(1),
            episode_number: Some(2),
            provider_ids: HashMap::from([
                ("Tmdb".into(), "111".into()),
                ("Tvdb".into(), "222".into()),
            ]),
            ..Default::default()
        };
        for (provider, expected) in [("Tmdb", "42:1:2"), ("Tvdb", "73:1:2")] {
            let lookup = identity
                .lookup_key(&SeriesLookup::new(&pool, 1), MediaType::Episode, provider)
                .await?
                .unwrap();
            assert_eq!(lookup.external_id(), expected);
            assert!(identity.accept(&lookup, &detail));
            detail.provider_ids.insert("Tmdb".into(), "333".into());
            assert!(!identity.accept(&lookup, &detail));
            detail.provider_ids.insert("Tmdb".into(), "111".into());
        }
        Ok(())
    }

    #[test]
    fn manual_identify_keeps_selected_id_until_explicit_title_reset() {
        let stored = json!({"Tmdb": "222"});
        let path = Some(Path::new("/movies/Film [tmdbid-111].mkv"));
        let manual = ScrapeOptions {
            read_local_metadata: false,
            replace_metadata: true,
            ..Default::default()
        };
        let refresh = ScrapeOptions {
            read_local_metadata: true,
            ..Default::default()
        };
        for options in [&manual, &refresh] {
            let identity = IdentityResolution::new(&stored, None, path, "Movie", options);
            assert!(!identity.replace_stored);
            assert_eq!(identity.ids["Tmdb"], "222");
        }
        let reset = ScrapeOptions {
            force_title_search: true,
            ..refresh
        };
        let mut identity = IdentityResolution::new(&stored, None, path, "Movie", &reset);
        assert!(identity.replace_stored);
        assert!(!identity.is_anchored());
        let corrected = MetadataResult {
            provider_ids: HashMap::from([("Tmdb".into(), "333".into())]),
            ..Default::default()
        };
        let lookup = ProviderLookup::Search {
            external_id: "333".into(),
            evidence: corrected.provider_ids.clone(),
        };
        assert!(identity.accept(&lookup, &corrected));
        assert_eq!(identity.ids["Tmdb"], "333");
    }

    #[test]
    fn search_needs_positive_corroboration_and_no_conflicting_alias() {
        let mut identity = IdentityResolution::new(
            &json!({"Tmdb": "111", "Imdb": "tt42"}),
            None,
            None,
            "Movie",
            &ScrapeOptions::default(),
        );
        let lookup = ProviderLookup::Search {
            external_id: "77".into(),
            evidence: HashMap::from([("Tvdb".into(), "77".into())]),
        };
        let mut detail = MetadataResult {
            provider_ids: HashMap::from([("Tvdb".into(), "77".into())]),
            ..Default::default()
        };
        assert!(!identity.accept(&lookup, &detail));
        detail.provider_ids.insert("Imdb".into(), "tt42".into());
        detail.provider_ids.insert("Tmdb".into(), "222".into());
        assert!(!identity.accept(&lookup, &detail));
        detail.provider_ids.insert("Tmdb".into(), "111".into());
        assert!(identity.accept(&lookup, &detail));
        assert_eq!(identity.ids["Tvdb"], "77");
    }

    #[test]
    fn bangumi_and_tmdb_searches_complement_each_other_in_both_orders() {
        // Order 1: Bangumi first, then TMDB search
        let mut bangumi_first = IdentityResolution::new(
            &json!({"Bangumi": "400602"}),
            None,
            None,
            "Series",
            &ScrapeOptions::default(),
        );
        let tmdb_lookup = ProviderLookup::Search {
            external_id: "209867".into(),
            evidence: HashMap::from([("Tmdb".into(), "209867".into())]),
        };
        let tmdb_detail = MetadataResult {
            provider_ids: HashMap::from([
                ("Tmdb".into(), "209867".into()),
                ("Imdb".into(), "tt22248376".into()),
            ]),
            ..Default::default()
        };
        assert!(bangumi_first.accept(&tmdb_lookup, &tmdb_detail));
        assert_eq!(bangumi_first.ids["Bangumi"], "400602");
        assert_eq!(bangumi_first.ids["Tmdb"], "209867");

        // Once both families are present, an uncorroborated TVDB search is still rejected
        let uncorroborated_tvdb = ProviderLookup::Search {
            external_id: "99999".into(),
            evidence: HashMap::from([("Tvdb".into(), "99999".into())]),
        };
        let tvdb_detail = MetadataResult {
            provider_ids: HashMap::from([("Tvdb".into(), "99999".into())]),
            ..Default::default()
        };
        assert!(!bangumi_first.accept(&uncorroborated_tvdb, &tvdb_detail));

        // Order 2: TMDB first, then Bangumi search
        let mut tmdb_first = IdentityResolution::new(
            &json!({"Tmdb": "209867", "Imdb": "tt22248376"}),
            None,
            None,
            "Series",
            &ScrapeOptions::default(),
        );
        let bgm_lookup = ProviderLookup::Search {
            external_id: "400602".into(),
            evidence: HashMap::from([("Bangumi".into(), "400602".into())]),
        };
        let bgm_detail = MetadataResult {
            provider_ids: HashMap::from([("Bangumi".into(), "400602".into())]),
            ..Default::default()
        };
        assert!(tmdb_first.accept(&bgm_lookup, &bgm_detail));
        assert_eq!(tmdb_first.ids["Tmdb"], "209867");
        assert_eq!(tmdb_first.ids["Bangumi"], "400602");

        // Conflicting Bangumi ID is still rejected
        let conflicting_bgm = ProviderLookup::Search {
            external_id: "111111".into(),
            evidence: HashMap::from([("Bangumi".into(), "111111".into())]),
        };
        let conflicting_detail = MetadataResult {
            provider_ids: HashMap::from([("Bangumi".into(), "111111".into())]),
            ..Default::default()
        };
        assert!(!tmdb_first.accept(&conflicting_bgm, &conflicting_detail));
    }

    #[tokio::test]
    async fn corrected_series_nfo_cannot_reacquire_stored_tvdb_id() -> anyhow::Result<()> {
        let pool = closed_pool().await?;
        let nfo = MetadataResult {
            provider_ids: HashMap::from([("Tmdb".into(), "222".into())]),
            ..Default::default()
        };
        let identity = IdentityResolution::new(
            &json!({"Tmdb": "111", "Tvdb": "77"}),
            Some(&nfo),
            None,
            "Series",
            &ScrapeOptions::default(),
        );
        assert!(identity.replace_stored);
        assert_eq!(identity.ids["Tmdb"], "222");
        let key = identity
            .lookup_key(&SeriesLookup::new(&pool, 1), MediaType::Series, "Tvdb")
            .await?;
        assert!(key.is_none());
        let artwork = image_external_id(
            &SeriesLookup::new(&pool, 1),
            MediaType::Series,
            "TheTvDb",
            &nfo,
        )
        .await?;
        assert!(artwork.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn incomplete_catalogs_never_reach_database_replacement() -> anyhow::Result<()> {
        let pool = closed_pool().await?;
        let tmdb = ScrapeSource {
            name: "TheMovieDb",
            priority: 1,
            provider: &FixtureProvider("TheMovieDb"),
        };
        let tvdb = ScrapeSource {
            name: "TheTvDb",
            priority: 2,
            provider: &FixtureProvider("TheTvDb"),
        };
        let series = MetadataResult {
            provider_ids: HashMap::from([
                ("Tmdb".into(), "111".into()),
                ("Tvdb".into(), "77".into()),
            ]),
            ..Default::default()
        };
        persist_series_episode_catalog(&pool, 1, &[&tmdb, &tvdb], &series, "en").await?;
        let valid = EpisodeCatalogEntry {
            season_number: 1,
            episode_number: 1,
            ..Default::default()
        };
        let invalid = EpisodeCatalogEntry {
            season_number: -1,
            episode_number: 1,
            ..Default::default()
        };
        assert!(catalog_for_replacement(vec![valid.clone(), invalid]).is_err());
        assert!(catalog_for_replacement(vec![EpisodeCatalogEntry::default()]).is_err());
        assert!(catalog_for_replacement(Vec::new())?.is_empty());
        assert!(catalog_for_replacement(vec![valid]).is_ok());
        Ok(())
    }

    #[test]
    fn entity_completeness_respects_refresh_flags_artwork_and_crosswalk() {
        let mut row = sample_row("Movie");
        let mut opts = ScrapeOptions::default();

        // Manual refresh default (`reuse_existing_canonical = false`) must never skip
        assert!(!entity_metadata_is_complete(&row, &opts, true, false));
        opts.reuse_existing_canonical = true;

        // Complete Movie with Primary poster & no TVDB available
        assert!(entity_metadata_is_complete(&row, &opts, true, false));

        // Forced refresh flags must never short-circuit
        opts.replace_metadata = true;
        assert!(!entity_metadata_is_complete(&row, &opts, true, false));
        opts.replace_metadata = false;
        opts.fill_missing_only = true;
        assert!(!entity_metadata_is_complete(&row, &opts, true, false));
        opts.fill_missing_only = false;

        // Movie missing TVDB crosswalk when TVDB is available & enabled -> incomplete
        assert!(!entity_metadata_is_complete(&row, &opts, true, true));
        // Once TVDB ID is present -> complete
        row.provider_ids = json!({ "Tmdb": "27205", "Tvdb": "999" });
        assert!(entity_metadata_is_complete(&row, &opts, true, true));

        // Step-3 interrupted stub (provider IDs only, no overview/external_urls/etc.) -> incomplete
        let mut stub = sample_row("Movie");
        stub.overview = None;
        stub.community_rating = None;
        stub.genres = json!([]);
        stub.external_urls = json!([]);
        assert!(!entity_metadata_is_complete(&stub, &opts, false, false));

        // Movie missing Primary image when remote image providers exist -> incomplete
        let mut no_poster = sample_row("Movie");
        no_poster.image_tags = json!({});
        assert!(!entity_metadata_is_complete(&no_poster, &opts, true, false));
        // Without remote image providers, NFO-scraped movie without poster IS complete
        assert!(entity_metadata_is_complete(&no_poster, &opts, false, false));

        // Episode without still image is still considered complete after Step-5 scrape
        let mut ep = sample_row("Episode");
        ep.image_tags = json!({});
        assert!(entity_metadata_is_complete(&ep, &opts, true, true));
    }

    #[test]
    fn conflicting_provider_id_detection_catches_mismatches() {
        let existing = json!({ "Tmdb": "27205", "Imdb": "tt1375666" });
        let matching = HashMap::from([("Tmdb".to_string(), "27205".to_string())]);
        assert!(!has_conflicting_provider_id(&existing, &matching));

        let conflicting = HashMap::from([("Tmdb".to_string(), "157336".to_string())]);
        assert!(has_conflicting_provider_id(&existing, &conflicting));

        let complementary = HashMap::from([("Tvdb".to_string(), "81189".to_string())]);
        assert!(!has_conflicting_provider_id(&existing, &complementary));
    }

    #[test]
    fn clean_title_and_year_strips_provider_id_tags() {
        assert_eq!(
            clean_title_and_year("Inception (2010) [tmdbid-27205] {imdb-tt1375666}"),
            ("Inception".to_string(), Some(2010))
        );
    }

    #[tokio::test]
    async fn single_flight_serializes_same_key_and_prunes_after_drop() {
        let gate = ScrapeSingleFlight::new();
        let g1 = gate.lock("movie:27205").await;
        assert_eq!(gate.live_entries(), 1);

        let mut wait = std::pin::pin!(gate.lock("movie:27205"));
        assert!(futures_util::poll!(&mut wait).is_pending());

        drop(g1);
        let g2 = wait.await;
        assert_eq!(gate.live_entries(), 1);
        drop(g2);
        assert_eq!(gate.live_entries(), 0);
    }

    #[tokio::test]
    async fn compute_tag_uses_content_hash_and_detects_byte_changes() -> std::io::Result<()> {
        let dir = tempfile::tempdir()?;
        let roots = [dir.path().to_path_buf()];
        let file = dir.path().join("poster.jpg");
        tokio::fs::write(&file, b"not a picture").await?;
        assert!(
            compute_tag_blocking(&file, &roots)
                .is_err_and(|e| e.kind() == std::io::ErrorKind::InvalidData)
        );
        tokio::fs::write(&file, b"\xff\xd8\xffposter-bytes-v1").await?;
        let tag = compute_tag_blocking(&file, &roots)?.0;
        tokio::fs::write(&file, b"\xff\xd8\xffposter-bytes-v1").await?;
        assert_eq!(tag, compute_tag_blocking(&file, &roots)?.0);
        tokio::fs::write(&file, b"\xff\xd8\xffposter-bytes-v2").await?;
        assert_ne!(tag, compute_tag_blocking(&file, &roots)?.0);
        Ok(())
    }

    #[tokio::test]
    async fn staged_no_clobber_artwork_write_publishes_atomically_and_preserves_existing()
    -> std::io::Result<()> {
        let dir = std::env::temp_dir().join(format!("linlang-art-write-{}", Uuid::new_v4()));
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let dest = dir.join("poster.jpg");

        tokio::fs::create_dir(&dest).await?;
        assert!(write_artwork_copy(&dest, b"blocked", false).await.is_err());
        tokio::fs::remove_dir(&dest).await?;
        write_artwork_copy(&dest, b"initial-artwork-bytes", false).await?;
        assert_eq!(
            tokio::fs::read(&dest).await.unwrap(),
            b"initial-artwork-bytes"
        );
        assert!(emby_scanner::is_recent_linlang_self_write_sync(&dest));

        // Second no-clobber write must leave existing bytes untouched and leave no staging temp files.
        write_artwork_copy(&dest, b"replacement-bytes", false).await?;
        assert_eq!(
            tokio::fs::read(&dest).await.unwrap(),
            b"initial-artwork-bytes"
        );
        assert!(emby_scanner::is_recent_linlang_self_write_sync(&dest));
        let mut entries = tokio::fs::read_dir(&dir).await.unwrap();
        let mut names = Vec::new();
        while let Some(entry) = entries.next_entry().await.unwrap() {
            names.push(entry.file_name().to_string_lossy().into_owned());
        }
        assert_eq!(names, vec!["poster.jpg"]);

        tokio::fs::remove_dir_all(&dir).await
    }

    #[tokio::test]
    async fn full_refresh_respects_existing_row_locked_images_and_lock_data() -> anyhow::Result<()>
    {
        let pool = closed_pool().await?;
        let full_refresh_opts = ScrapeOptions {
            replace_metadata: true,
            replace_images: true,
            ..Default::default()
        };
        let merged = MetadataResult {
            provider_ids: HashMap::from([("Tmdb".into(), "27205".into())]),
            primary_image_url: Some("http://127.0.0.1:9/never-fetched.jpg".into()),
            ..Default::default()
        };
        let tmdb_source = ScrapeSource {
            name: "TheMovieDb",
            priority: 1,
            provider: &FixtureProvider("TheMovieDb"),
        };

        // Case-insensitive "Images" in existing_row.locked_fields must block FullRefresh artwork replacement.
        for variant in ["Images", "images", " IMAGES "] {
            let mut locked_images_row = sample_row("Movie");
            locked_images_row.locked_fields = json!([variant]);
            assert!(artwork_is_locked(&locked_images_row, &merged));

            let mut session = artwork_session(
                &pool,
                &locked_images_row,
                &full_refresh_opts,
                Path::new("."),
            );
            let outcome = refresh_artwork(
                &mut session,
                &locked_images_row,
                &[&tmdb_source],
                "zh-CN",
                &merged,
            )
            .await?;
            assert!(!outcome.changed);
            assert!(!outcome.dispatch);
        }

        // `existing_row.is_locked = true` must also block FullRefresh artwork replacement.
        let mut locked_row = sample_row("Movie");
        locked_row.is_locked = true;
        assert!(artwork_is_locked(&locked_row, &merged));
        let mut session = artwork_session(&pool, &locked_row, &full_refresh_opts, Path::new("."));
        let outcome =
            refresh_artwork(&mut session, &locked_row, &[&tmdb_source], "zh-CN", &merged).await?;
        assert!(!outcome.changed);
        assert!(!outcome.dispatch);

        // Unlocked row without "Images" in locked_fields is NOT blocked.
        let mut unlocked_row = sample_row("Movie");
        unlocked_row.locked_fields = json!(["Name", "Overview"]);
        assert!(!artwork_is_locked(&unlocked_row, &merged));

        Ok(())
    }

    #[tokio::test]
    async fn local_sidecar_only_scrape_skips_finish_scrape_attempt_queue_deletion()
    -> anyhow::Result<()> {
        let pool = closed_pool().await?;
        let sidecar_opts = ScrapeOptions {
            local_sidecar_only: true,
            ..Default::default()
        };
        // With `local_sidecar_only = true`, `scrape_tracked` skips
        // `settle_scrape_attempt` (never resolving/deleting `metadata_scrape_queue` rows).
        let err = scrape_tracked(
            &pool,
            Path::new("."),
            &NoArtwork,
            ScrapeRequest {
                item_id: 1,
                name: "Sample",
                year: Some(2024),
                item_type: "Movie",
                sources: &[],
                media_path: None,
                nfo_path: None,
                image_paths: &[],
                language: "zh-CN",
                proxy_url: None,
                options: &sidecar_opts,
            },
            None,
            ScrapeAdmission {
                queue: QueueSettlement::Manual(None),
                observed_version_path: None,
                cancel: None,
                shutdown: None,
                catalog_written: Default::default(),
            },
        )
        .await
        .result
        .expect_err("closed pool fails initial row load");
        assert!(err.to_string().to_ascii_lowercase().contains("closed"));
        Ok(())
    }

    #[tokio::test]
    async fn locked_provider_ids_blocks_conflicting_nfo_and_unanchored_search() -> anyhow::Result<()>
    {
        let pool = closed_pool().await?;
        let conflicting_nfo = MetadataResult {
            title: Some("Wrong Film".into()),
            overview: Some("Wrong Plot".into()),
            provider_ids: HashMap::from([("Tmdb".into(), "222".into())]),
            ..Default::default()
        };
        let options = ScrapeOptions {
            read_local_metadata: true,
            force_title_search: true,
            ..Default::default()
        };
        let path = Path::new("/movies/Other [tmdbid-333].mkv");
        let identity = IdentityResolution::new_with_lock(
            &json!({"Tmdb": "111"}),
            Some(&conflicting_nfo),
            Some(path),
            "Movie",
            &options,
            true,
        );
        assert!(identity.provider_ids_locked);
        assert!(!identity.replace_stored);
        assert!(!identity.replaces_bindings());
        assert_eq!(identity.ids.get("Tmdb").map(String::as_str), Some("111"));
        assert!(!identity.ids.contains_key("Imdb"));

        // Conflicting NFO is dropped before merge when DB ProviderIds is locked.
        let mut row = sample_row("Movie");
        row.provider_ids = json!({"Tmdb": "111"});
        row.locked_fields = json!(["ProviderIds"]);
        let mut all_results = vec![(0, conflicting_nfo)];
        drop_conflicting_locked_nfo(&mut all_results, &row, true);
        assert!(all_results.is_empty());

        // When DB ProviderIds is locked empty, provider_lookup must not search remotely.
        let empty_locked = IdentityResolution::new_with_lock(
            &json!({}),
            None,
            Some(path),
            "Movie",
            &options,
            true,
        );
        assert!(!empty_locked.is_anchored());
        let session = artwork_session(&pool, &row, &options, Path::new("."));
        let source = ScrapeSource {
            name: "TheMovieDb",
            priority: 1,
            provider: &FixtureProvider("TheMovieDb"),
        };
        let mut error = None;
        let lookup = session
            .provider_lookup(
                &SeriesLookup::new(&pool, 1),
                &source,
                &empty_locked,
                "Other",
                Some(2020),
                &mut error,
            )
            .await?;
        assert!(lookup.is_none());
        assert!(error.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn locked_external_urls_and_nfo_writeback_respect_db_locks_without_writing_db_locks_to_disk()
    -> anyhow::Result<()> {
        let pool = closed_pool().await?;
        let mut row = sample_row("Movie");
        row.name = "DB Locked Name".into();
        row.overview = Some("DB Locked Overview".into());
        row.genres = json!(["DB Locked Genre"]);
        row.provider_ids = json!({"Tmdb": "111"});
        row.external_urls = json!([{"Name": "Custom", "Url": "https://keep.example/1"}]);
        row.extra_data = json!({"Status": "Ended", "ProductionLocations": ["Japan"]});
        row.tmdb_collection_id = Some("55".into());
        row.tmdb_collection_name = Some("DB Collection".into());
        row.people = json!([{
            "Name": "DB Actor",
            "Type": "Actor",
            "Role": "Hero",
            "SortOrder": 0,
            "ProviderIds": {"Tmdb": "42"}
        }]);
        row.locked_fields = json!([
            "Name",
            "Overview",
            "Genres",
            "ProviderIds",
            "ExternalUrls",
            "Status",
            "ProductionLocations",
            "Collection",
            "Cast"
        ]);
        let options = ScrapeOptions {
            replace_metadata: true,
            ..Default::default()
        };
        let session = artwork_session(&pool, &row, &options, Path::new("."));
        let scraped = MetadataResult {
            title: Some("Scraped Name".into()),
            overview: Some("Scraped Overview".into()),
            tagline: Some("Unlocked Tagline".into()),
            genres: vec!["Scraped Genre".into()],
            status: Some("Continuing".into()),
            production_locations: vec!["USA".into()],
            collection_id: Some("999".into()),
            collection_name: Some("Scraped Collection".into()),
            actors: vec![PersonInfo {
                name: "Scraped Actor".into(),
                role: Some("Villain".into()),
                ..Default::default()
            }],
            provider_ids: HashMap::from([
                ("Tmdb".into(), "222".into()),
                ("Imdb".into(), "tt9999999".into()),
            ]),
            ..Default::default()
        };

        let update = metadata_update(&session, &row, &scraped);
        assert!(update.name.is_none());
        assert!(update.overview.is_none());
        assert!(update.genres.is_none());
        assert!(update.external_urls.is_none());
        assert!(update.extra_data.is_none());
        assert!(update.tmdb_collection_id.is_none());
        assert!(update.tmdb_collection_name.is_none());
        assert!(update.people.is_none());
        assert_eq!(update.tagline.as_deref(), Some("Unlocked Tagline"));

        // NFO writeback uses DB-locked values rather than rejected scraped
        // candidates and never serializes DB-only locks into <lockedfields>.
        let nfo_data = build_effective_nfo_data(&row, &scraped, &update, "Movie");
        let tmp_dir = tempfile::tempdir()?;
        let fresh_path = tmp_dir.path().join("fresh.nfo");
        emby_scanner::nfo_writer::write_nfo(&fresh_path, &nfo_data).await?;
        let fresh_xml = tokio::fs::read_to_string(&fresh_path).await?;
        assert!(!fresh_xml.contains("<lockedfields>"));
        let parsed = emby_scanner::nfo::parse_str(&fresh_xml)?;
        assert_eq!(parsed.title.as_deref(), Some("DB Locked Name"));
        assert_eq!(parsed.plot.as_deref(), Some("DB Locked Overview"));
        assert_eq!(parsed.tagline.as_deref(), Some("Unlocked Tagline"));
        assert_eq!(parsed.genres, vec!["DB Locked Genre"]);
        assert_eq!(parsed.status.as_deref(), Some("Ended"));
        assert_eq!(parsed.countries, vec!["Japan"]);
        assert_eq!(parsed.collection_tmdb_id.as_deref(), Some("55"));
        assert_eq!(parsed.collection_name.as_deref(), Some("DB Collection"));
        assert_eq!(parsed.actors.len(), 1);
        assert_eq!(parsed.actors[0].name, "DB Actor");
        assert_eq!(
            parsed.provider_ids.get("Tmdb").map(String::as_str),
            Some("111")
        );
        assert!(!parsed.provider_ids.contains_key("Imdb"));
        assert!(parsed.locked_fields.is_empty());

        // Existing disk NFO with no <lockedfields> keeps DB-locked values intact
        // and still does not gain a <lockedfields> tag.
        let existing_xml = "<movie><title>DB Locked Name</title><plot>DB Locked Overview</plot><tmdbid>111</tmdbid></movie>";
        let existing_path = tmp_dir.path().join("existing.nfo");
        tokio::fs::write(&existing_path, existing_xml).await?;
        emby_scanner::nfo_writer::write_nfo(&existing_path, &nfo_data).await?;
        let patched = tokio::fs::read_to_string(&existing_path).await?;
        assert!(!patched.contains("<lockedfields>"));
        assert!(!patched.contains("Scraped Name"));
        assert!(!patched.contains("Scraped Overview"));
        assert!(patched.contains("<tagline>Unlocked Tagline</tagline>"));
        Ok(())
    }

    #[tokio::test]
    async fn fill_missing_preserves_non_empty_extra_data_sort_name_external_urls_and_collection()
    -> anyhow::Result<()> {
        let pool = closed_pool().await?;
        let mut row = sample_row("Episode");
        row.name = "Pilot".into();
        row.sort_name = Some("custom-sort-key".into());
        row.external_urls = json!([{"Name": "Existing", "Url": "https://existing.example/ep"}]);
        row.extra_data = json!({
            "Status": "Continuing",
            "ProductionLocations": ["Japan"]
        });
        row.tmdb_collection_id = Some("10".into());
        row.tmdb_collection_name = Some("Existing Collection".into());
        row.locked_fields = json!([]);

        let options = ScrapeOptions {
            fill_missing_only: true,
            refresh_non_chinese_title: true,
            ..Default::default()
        };
        let session = ScrapeSession {
            item_type: "Episode",
            media_type: MediaType::Episode,
            ..artwork_session(&pool, &row, &options, Path::new("."))
        };
        let scraped = MetadataResult {
            title: Some("试播集".into()),
            sort_title: Some("new-sort".into()),
            status: Some("Ended".into()),
            production_locations: vec!["USA".into()],
            collection_id: Some("99".into()),
            collection_name: Some("New Collection".into()),
            season_number: Some(1),
            episode_number: Some(1),
            provider_ids: HashMap::from([
                ("Tmdb".into(), "27205".into()),
                ("TmdbSeries".into(), "100".into()),
            ]),
            ..Default::default()
        };

        // Even with zero field locks, FillMissing must preserve non-empty fields.
        let update = metadata_update(&session, &row, &scraped);
        drop(session);
        assert_eq!(update.name.as_deref(), Some("试播集"));
        assert_eq!(update.sort_name, None);
        assert_eq!(update.extra_data, None);
        assert_eq!(update.external_urls, None);
        assert_eq!(update.tmdb_collection_id, None);
        assert_eq!(update.tmdb_collection_name, None);

        // Individual missing keys inside extra_data, empty sort_name, and empty
        // external_urls ARE filled without touching already-populated siblings.
        row.sort_name = None;
        row.external_urls = json!([]);
        row.extra_data = json!({"Status": "Continuing"});
        row.tmdb_collection_id = None;
        row.tmdb_collection_name = None;
        let session_missing = ScrapeSession {
            item_type: "Episode",
            media_type: MediaType::Episode,
            ..artwork_session(&pool, &row, &options, Path::new("."))
        };
        let partial_fill = metadata_update(&session_missing, &row, &scraped);
        assert_eq!(partial_fill.sort_name.as_deref(), Some("new-sort"));
        assert_eq!(
            partial_fill.extra_data,
            Some(json!({"ProductionLocations": ["USA"]}))
        );
        assert_eq!(
            partial_fill.external_urls,
            Some(json!([
                {"Name": "TheMovieDb", "Url": "https://www.themoviedb.org/tv/100/season/1/episode/1"},
                {"Name": "Trakt", "Url": "https://trakt.tv/search/tmdb/27205?id_type=show"}
            ]))
        );
        assert_eq!(partial_fill.tmdb_collection_id.as_deref(), Some("99"));
        assert_eq!(
            partial_fill.tmdb_collection_name.as_deref(),
            Some("New Collection")
        );
        Ok(())
    }

    #[test]
    fn person_provider_ids_exclude_official_website_while_keeping_external_url() {
        let provider_ids = HashMap::from([
            ("Tmdb".into(), "42".into()),
            ("Imdb".into(), "nm0000042".into()),
            (
                "Official Website".into(),
                "https://actor.example.com".into(),
            ),
            (
                " official website ".into(),
                "https://dup.example.com".into(),
            ),
        ]);
        let stored = person_provider_ids_json(&provider_ids);
        assert_eq!(stored, json!({"Tmdb": "42", "Imdb": "nm0000042"}));

        let urls = person_external_urls(&provider_ids);
        assert_eq!(
            urls,
            json!([
                {"Name": "IMDb", "Url": "https://www.imdb.com/name/nm0000042"},
                {"Name": "TheMovieDb", "Url": "https://www.themoviedb.org/person/42"},
                {"Name": "Official Website", "Url": "https://actor.example.com"}
            ])
        );

        let meta = MetadataResult {
            actors: vec![PersonInfo {
                name: "Actor".into(),
                provider_ids,
                ..Default::default()
            }],
            ..Default::default()
        };
        let credits = people_json(&meta);
        assert_eq!(
            credits[0]["ProviderIds"],
            json!({"Tmdb": "42", "Imdb": "nm0000042"})
        );
    }

    #[tokio::test]
    async fn artwork_only_parent_snapshot_detects_reidentification_and_keeps_committed_changes()
    -> anyhow::Result<()> {
        let pool = closed_pool().await?;
        let mut row = sample_row("Season");
        row.series_entity_id = Some(40);
        row.index_number = Some(1);
        let options = ScrapeOptions::default();
        let mut session = ScrapeSession {
            item_type: "Season",
            media_type: MediaType::Season,
            ..artwork_session(&pool, &row, &options, Path::new("."))
        };
        for (tmdb, matches) in [("42", true), ("43", false)] {
            let series = SeriesLookup::new(&pool, row.id);
            let parent = emby_db::repo::items::SeriesHierarchy {
                provider_ids: json!({"Tmdb": tmdb, "Tvdb": "12"}),
                parent_index_number: None,
                index_number: Some(1),
            };
            assert!(
                series
                    .row
                    .set(Some(SeriesContext::try_from(parent)?))
                    .is_ok()
            );
            assert_eq!(session.sync_series_snapshot(&series), matches);
            assert_eq!(
                session.observed_identity.parent_provider_ids,
                Some(vec![
                    ("tmdb".into(), "42".into()),
                    ("tvdb".into(), "12".into())
                ])
            );
        }
        assert!(session.stale_snapshot.load(Ordering::Relaxed));
        assert_eq!(session.stale_outcome(), ScrapeOutcome::SkippedLocked);
        session.catalog_written.store(true, Ordering::Relaxed);
        assert_eq!(session.stale_outcome(), ScrapeOutcome::LockedAfterChange);
        assert!(session.stale_outcome().catalog_changed());
        Ok(())
    }

    #[test]
    fn legacy_season_nfo_cannot_override_a_qualified_bangumi_binding() {
        let mut row = sample_row("Season");
        row.provider_ids = json!({"Bangumi": "400602:1"});
        let nfo = MetadataResult {
            title: Some("Local title".into()),
            provider_ids: HashMap::from([("bangumi".into(), "400602".into())]),
            ..Default::default()
        };
        let mut identity = IdentityResolution::new(
            &row.provider_ids,
            Some(&nfo),
            None,
            "Season",
            &ScrapeOptions::default(),
        );
        assert!(!identity.replaces_bindings());
        let lookup = ProviderLookup::Hierarchy {
            provider: "Bangumi",
            key: identity.hierarchy["Bangumi"].clone(),
        };
        let mut result = MetadataResult {
            provider_ids: HashMap::from([("Bangumi".into(), "400602".into())]),
            season_number: Some(1),
            ..Default::default()
        };
        assert!(identity.accept(&lookup, &result));
        assert!(!identity.replaces_bindings());
        result.provider_ids =
            identity.canonicalize_accepted_provider_ids(&lookup, &result.provider_ids);
        for locked in [false, true] {
            let mut results = vec![(0, nfo.clone())];
            drop_conflicting_locked_nfo(&mut results, &row, locked);
            results.push((1, result.clone()));
            let merged = merge(results);
            assert_eq!(merged.title.as_deref(), Some("Local title"));
            assert_eq!(merged.provider_ids["Bangumi"], "400602:1");
        }
    }

    #[tokio::test]
    async fn bangumi_seasons_preserve_distinct_coordinate_bindings_across_repeated_refreshes()
    -> anyhow::Result<()> {
        let pool = closed_pool().await?;
        let options = ScrapeOptions {
            read_local_metadata: false,
            replace_metadata: true,
            ..Default::default()
        };

        for (season_number, expected_coord, returned_subject) in [
            (0, "400602:0", "400602"),
            (1, "400602:1", "400602"),
            (2, "400602:2", "450000"),
        ] {
            let series = SeriesLookup::new(&pool, 400 + i64::from(season_number));
            let hierarchy_row = emby_db::repo::items::SeriesHierarchy {
                provider_ids: json!({"Bangumi": "400602"}),
                parent_index_number: None,
                index_number: Some(season_number),
            };
            assert!(
                series
                    .row
                    .set(Some(SeriesContext::try_from(hierarchy_row)?))
                    .is_ok()
            );

            // Refresh 1: initial scrape resolves via parent series coordinate.
            let mut stored = json!({});
            for refresh in 1..=2 {
                let mut identity = IdentityResolution::new(&stored, None, None, "Season", &options);
                if refresh == 2 {
                    assert!(identity.is_anchored());
                    assert!(identity.hierarchy.contains_key("Bangumi"));
                }
                let lookup = identity
                    .lookup_key(&series, MediaType::Season, "Bangumi")
                    .await?
                    .unwrap();
                assert_eq!(lookup.external_id(), expected_coord);

                // Bangumi provider returns the resolved bare subject ID alongside
                // `BangumiSeries`, matching `crates/emby-metadata/src/bangumi.rs`.
                let mut detail = MetadataResult {
                    season_number: Some(season_number),
                    title: Some(format!("Season {season_number}")),
                    provider_ids: HashMap::from([
                        ("Bangumi".into(), returned_subject.into()),
                        ("BangumiSeries".into(), "400602".into()),
                    ]),
                    ..Default::default()
                };
                assert!(identity.accept(&lookup, &detail));
                detail.provider_ids =
                    identity.canonicalize_accepted_provider_ids(&lookup, &detail.provider_ids);
                assert!(!identity.replaces_bindings());

                let merged = merge(vec![(1, detail)]);
                assert_eq!(
                    merged.provider_ids.get("Bangumi").map(String::as_str),
                    Some(expected_coord)
                );
                assert_eq!(
                    merged.provider_ids.get("BangumiSeries").map(String::as_str),
                    Some(returned_subject)
                );
                assert_eq!(
                    build_external_urls(&merged, MediaType::Season),
                    json!([{
                        "Name": "Bangumi",
                        "Url": format!("https://bgm.tv/subject/{returned_subject}")
                    }])
                );
                assert_eq!(
                    image_external_id(&series, MediaType::Season, "Bangumi", &merged)
                        .await?
                        .as_deref(),
                    Some(returned_subject)
                );

                // Persistable DB row retains only the unique normalized `Bangumi`
                // coordinate (`media_entity_provider_ids` skips `BangumiSeries`).
                stored = json!({ "Bangumi": merged.provider_ids["Bangumi"] });
            }
            assert_eq!(stored, json!({ "Bangumi": expected_coord }));
        }
        Ok(())
    }

    #[test]
    fn retryable_scrape_error_classifies_wrapped_transient_io_across_crates() {
        let sidecar_timeout = anyhow::Error::new(MetadataError::IoError(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "fuse timeout",
        )))
        .context("Cannot save Primary artwork beside the media");
        assert!(retryable_scrape_error(&sidecar_timeout));

        let nfo_timeout = anyhow::Error::new(emby_scanner::ScannerError::IoError(
            std::io::Error::new(std::io::ErrorKind::Interrupted, "smb interrupted"),
        ))
        .context("Cannot write local NFO");
        assert!(retryable_scrape_error(&nfo_timeout));

        let sidecar_denied = anyhow::Error::new(MetadataError::IoError(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "read-only mount",
        )))
        .context("Cannot save Primary artwork beside the media");
        assert!(!retryable_scrape_error(&sidecar_denied));

        let nfo_denied = anyhow::Error::new(emby_scanner::ScannerError::IoError(
            std::io::Error::new(std::io::ErrorKind::PermissionDenied, "permission denied"),
        ));
        assert!(!retryable_scrape_error(&nfo_denied));

        let nfo_invalid = anyhow::Error::new(emby_scanner::ScannerError::ValidationError(
            "bad path".into(),
        ));
        assert!(!retryable_scrape_error(&nfo_invalid));
    }

    #[test]
    fn observed_scrape_identity_matches_media_row_detects_concurrent_edits() -> anyhow::Result<()> {
        let mut base = sample_row("Episode");
        base.series_entity_id = Some(50);
        base.parent_index_number = Some(1);
        base.index_number = Some(2);
        base.index_number_end = None;
        let observed = ObservedScrapeIdentity::from_row(&base)?;
        let same = base.clone();
        assert!(observed.matches_media_row(&same)?);

        let mut moved = base.clone();
        moved.entity_id += 1;
        assert!(!observed.matches_media_row(&moved)?);

        let mut reidentified = base.clone();
        reidentified.provider_ids = json!({"Tmdb": "99999"});
        assert!(!observed.matches_media_row(&reidentified)?);

        let mut locked = base.clone();
        locked.is_locked = true;
        assert!(!observed.matches_media_row(&locked)?);

        let mut field_locked = base.clone();
        field_locked.locked_fields = json!(["ProviderIds"]);
        assert!(!observed.matches_media_row(&field_locked)?);

        let mut reparented = base.clone();
        reparented.series_entity_id = Some(51);
        assert!(!observed.matches_media_row(&reparented)?);

        let mut renumbered = base.clone();
        renumbered.index_number = Some(3);
        assert!(!observed.matches_media_row(&renumbered)?);

        let mut spanned = base.clone();
        spanned.index_number_end = Some(4);
        assert!(!observed.matches_media_row(&spanned)?);
        Ok(())
    }

    #[tokio::test]
    async fn sidecar_nfo_and_overwrite_artwork_exports_reverify_snapshot_under_held_path_lock()
    -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let nfo_path = dir.path().join("movie.nfo");
        let user_nfo = "<movie><title>User Edited Priority 0</title></movie>";
        tokio::fs::write(&nfo_path, user_nfo).await?;

        // 1. NFO export acquires `SidecarPathLock` BEFORE running snapshot verification,
        //    and skips disk write on stale snapshot (`Ok(false)`), preserving user's NFO.
        let (verify_entered_tx, verify_entered_rx) = tokio::sync::oneshot::channel();
        let (verify_resume_tx, verify_resume_rx) = tokio::sync::oneshot::channel::<bool>();
        let nfo_for_stale = nfo_path.clone();
        let stale_task = tokio::spawn(async move {
            export_local_nfo_with_verifier(
                &nfo_for_stale,
                || NfoWriteData {
                    item_type: "movie".into(),
                    title: Some("Stale Scrape Snapshot".into()),
                    ..Default::default()
                },
                || async move {
                    let _ = verify_entered_tx.send(());
                    Ok(verify_resume_rx.await.unwrap_or(false))
                },
            )
            .await
        });
        verify_entered_rx.await?;
        let _ = verify_resume_tx.send(false);
        let outcome = stale_task.await???;
        assert_eq!(outcome, VerifiedNfoExportOutcome::SkippedStaleSnapshot);
        assert_eq!(tokio::fs::read_to_string(&nfo_path).await?, user_nfo);
        // Lock was released cleanly on stale skip.
        let held = emby_scanner::sidecar::lock_sidecar_path(&nfo_path).await?;
        drop(held);

        // Fail-closed: DB verification error propagates without modifying the priority-0 NFO.
        let db_err = export_local_nfo_with_verifier(
            &nfo_path,
            || NfoWriteData {
                item_type: "movie".into(),
                title: Some("Never Written".into()),
                ..Default::default()
            },
            || async { Err(anyhow::anyhow!("transient db verification error")) },
        )
        .await;
        assert!(db_err.is_err());
        assert_eq!(tokio::fs::read_to_string(&nfo_path).await?, user_nfo);

        // 2. When snapshot verification succeeds (`Ok(true)`), held lock is reused to patch NFO.
        let fresh_outcome = export_local_nfo_with_verifier(
            &nfo_path,
            || NfoWriteData {
                item_type: "movie".into(),
                title: Some("Verified Fresh Scrape".into()),
                ..Default::default()
            },
            || async { Ok(true) },
        )
        .await??;
        assert_eq!(fresh_outcome, VerifiedNfoExportOutcome::Written);
        assert!(
            tokio::fs::read_to_string(&nfo_path)
                .await?
                .contains("<title>Verified Fresh Scrape</title>")
        );

        // 3. Overwrite artwork export re-verifies identity + slot tag per slot before replacing:
        //    slot 1 (`poster.jpg`) matches and overwrites; slot 2 (`clearlogo.png`) sees a
        //    concurrent user upload (`Ok(false)`) and leaves the user's new logo intact.
        let poster_path = dir.path().join("poster.jpg");
        let logo_path = dir.path().join("clearlogo.png");
        tokio::fs::write(&poster_path, b"old-poster").await?;
        tokio::fs::write(&logo_path, b"user-uploaded-new-logo").await?;

        let poster_written = publish_artwork_copy_with_verifier(
            &poster_path,
            b"scraped-new-poster".to_vec(),
            true,
            Some(|| async { Ok(true) }),
        )
        .await?;
        assert!(poster_written);
        assert_eq!(tokio::fs::read(&poster_path).await?, b"scraped-new-poster");

        let logo_written = publish_artwork_copy_with_verifier(
            &logo_path,
            b"stale-scraped-logo".to_vec(),
            true,
            Some(|| async { Ok(false) }),
        )
        .await?;
        assert!(!logo_written);
        assert_eq!(
            tokio::fs::read(&logo_path).await?,
            b"user-uploaded-new-logo",
            "concurrently uploaded user artwork must not be clobbered by stale batch overwrite"
        );
        Ok(())
    }
}

struct NoArtwork;
#[async_trait::async_trait]
impl crate::artwork::ArtworkPort for NoArtwork {
    async fn remove_unreferenced(
        &self,
        _: &emby_db::PgPool,
        _: &std::path::Path,
        _: &[String],
    ) -> emby_db::DbResult<u64> {
        panic!("unexpected artwork mutation")
    }
}

#[test]
fn refresh_and_replay_only_invalidate_after_catalog_changes() {
    assert!(ScrapeOutcome::locked(true).catalog_changed());
    assert!(ScrapeOutcome::ReusedExisting.catalog_changed());
    assert!(!ScrapeOutcome::locked(false).catalog_changed());
    assert!(!ScrapeOutcome::NoMatch.catalog_changed());
}
