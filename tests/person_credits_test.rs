use crate::common::{
    TestApp, empty_media_insert, insert_test_library, test_database_url, test_pool,
};
use emby_db::repo::{items, libraries, people, taxonomy, users};
use serde_json::{Value, json};
use sqlx::{Connection, Executor, Row};
use uuid::Uuid;

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn person_credits_preserve_roles_and_reject_invalid_replacements_atomically()
-> anyhow::Result<()> {
    let pool = test_pool().await;
    let library = insert_test_library(&pool, "Credits", "movies").await;
    let mut film = empty_media_insert("Credit test".into(), "Movie", library);
    let key = Uuid::new_v4().to_string();
    film.people = json!([
        {"Id":key, "Name":"Actor", "Role":"Twin 1","SortOrder":7, "Extra":"kept"},
        {"Id":key, "Name":"Actor", "Role":"Twin 2","SortOrder":7},
        {"Id":key, "Name":"Director", "Type":"Director"},
        {"Name":"Actor"}, {"Name":"Actor"}
    ]);
    let (version, entity, _) = items::insert_with_status(&pool, &film).await?;
    let cast = items::get_by_id(&pool, version).await?.unwrap().people;
    assert_eq!(cast.as_array().unwrap().len(), 5);
    assert_eq!(cast[0]["Extra"], "kept");
    assert_eq!(cast[0]["Role"], "Twin 1");
    assert_eq!(cast[1]["Role"], "Twin 2");
    assert_eq!(cast[0]["PublicId"], cast[1]["PublicId"]);
    assert_eq!(cast[0]["PublicId"], cast[2]["PublicId"]);
    assert_eq!(cast[2]["Name"], "Director");
    assert_ne!(cast[3]["PublicId"], cast[4]["PublicId"]);
    for invalid in [json!({}), json!([{"Name":"Actor","SortOrder":"bad"}])] {
        let patch = items::MediaItemUpdate {
            people: Some(invalid),
            ..Default::default()
        };
        assert!(matches!(
            items::update_metadata(&pool, version, &patch).await,
            Err(emby_db::DbError::ValidationError(_))
        ));
    }
    let patch = items::MediaItemUpdate {
        name: Some("Renamed film".into()),
        ..Default::default()
    };
    items::update_metadata(&pool, version, &patch).await?;
    assert_eq!(
        items::get_by_id(&pool, version).await?.unwrap().people,
        cast
    );
    let mut patch = items::MediaItemUpdate {
        people: Some(cast.clone()),
        provider_ids: Some(json!({"Tmdb": crate::common::unique_tmdb_id().to_string()})),
        replace_provider_ids: true,
        ..Default::default()
    };
    let stamps = || {
        sqlx::query_as::<_, (i64, i64, Vec<i64>)>(
            "SELECT e.xmin::text::bigint, b.xmin::text::bigint, ARRAY(
           SELECT xmin::text::bigint FROM person_credits WHERE entity_id=e.id ORDER BY ordinal)
         FROM media_entities e JOIN media_entity_provider_ids b ON b.entity_id=e.id WHERE e.id=$1",
        )
        .bind(entity)
        .fetch_one(&pool)
    };
    items::update_metadata(&pool, version, &patch).await?;
    let before = stamps().await?;
    items::update_metadata(&pool, version, &patch).await?;
    assert_eq!(
        stamps().await?,
        before,
        "an identical full replacement must not rewrite rows"
    );
    let mut edited = cast.clone();
    edited[1]["Role"] = json!("Updated");
    patch.people = Some(edited);
    items::update_metadata(&pool, version, &patch).await?;
    let after = stamps().await?;
    assert_ne!(after.0, before.0);
    assert_eq!(after.1, before.1);
    assert_ne!(after.2[1], before.2[1]);
    assert_eq!(after.2[0], before.2[0]);
    assert_eq!(after.2[2..], before.2[2..]);
    let observed_row = items::get_by_id(&pool, version).await?.unwrap();
    let observed = emby_db::repo::scrape_tracking::ObservedScrapeIdentity::from_row(&observed_row)?;
    patch.provider_ids = Some(json!({"Tmdb":crate::common::unique_tmdb_id().to_string()}));
    items::update_metadata(&pool, version, &patch).await?;
    let delayed = items::MediaItemUpdate {
        name: Some("Stale title".into()),
        ..Default::default()
    };
    assert!(
        delayed
            .apply_scraped_if_unchanged(&pool, &observed)
            .await?
            .is_none()
    );
    assert_eq!(
        items::get_by_id(&pool, version).await?.unwrap().name,
        "Renamed film"
    );
    libraries::delete(&pool, library).await?;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM person_credits WHERE entity_id=$1")
            .bind(entity)
            .fetch_one(&pool)
            .await?,
        0
    );
    Ok(())
}

fn response_names(body: &Value) -> Vec<String> {
    body["Items"]
        .as_array()
        .expect("response must include Items array")
        .iter()
        .map(|item| {
            item["Name"]
                .as_str()
                .expect("person item must include Name")
                .to_string()
        })
        .collect()
}

fn response_person_ids(body: &Value) -> Vec<&str> {
    body["Items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["Id"].as_str().unwrap())
        .collect()
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn virtual_person_fallback_pages_filtered_profiles_and_merges_media() -> anyhow::Result<()> {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let library = insert_test_library(&pool, "Person fallback", "movies").await;
    let other_library = insert_test_library(&pool, "Restricted credits", "movies").await;
    let username = format!("person-page-{library}");
    let policy = json!({
        "EnableAllFolders": false, "EnabledFolders": [library.to_string(), other_library.to_string()],
        "EnableAllDevices": true, "BlockedTags": ["hidden"]
    });
    let user = users::insert(&pool, &username, "", &policy, &json!({})).await?;
    let token = app.authenticate_token(&username, &username).await;
    let stubs = ["Alice", "Bravo", "Charlie", "Delta", "Echo"].map(|name| people::PersonStub {
        identity_key: format!("page-{library}-{name}"),
        name: name.into(),
        provider_ids: json!({"Tmdb": format!("{library}-{name}")}),
        image_url: None,
    });
    let rows = people::upsert_stubs(&pool, &stubs).await?;
    let mut movie = empty_media_insert("Baker".into(), "Movie", library);
    movie.path = Some(format!("/media/{library}/baker.mkv"));
    movie.run_time_ticks = Some(72_000_000_000);
    movie.production_year = Some(2001);
    let tmdb = crate::common::unique_tmdb_id().to_string();
    movie.provider_ids = json!({"Tmdb": tmdb});
    movie.people = json!(
        rows.iter()
            .map(|row| json!({
                "Id": row.identity_key, "Name": row.name, "Type": "Actor"
            }))
            .collect::<Vec<_>>()
    );
    let movie_id = items::insert(&pool, &movie).await?;
    let mut hidden = empty_media_insert("Hidden film".into(), "Movie", other_library);
    hidden.path = Some(format!("/media/{other_library}/hidden.mkv"));
    hidden.tags = json!(["Hidden"]);
    hidden.people = movie.people.clone();
    let hidden_id = items::insert(&pool, &hidden).await?;
    for (name, year) in [
        ("Alice", 1999),
        ("Bravo", 2000),
        ("Charlie", 2002),
        ("Delta", 2003),
    ] {
        sqlx::query("UPDATE people SET overview = name, premiere_date = make_date($2, 1, 1) WHERE identity_key = $1")
            .bind(format!("page-{library}-{name}")).bind(year).execute(&pool).await?;
    }
    let id = |name: &str| rows.iter().find(|row| row.name == name).unwrap().id;
    sqlx::query("UPDATE people SET overview = $2 WHERE id = $1")
        .bind(id("Echo"))
        .bind("\u{a0}\u{202f}")
        .execute(&pool)
        .await?;
    people::set_favorite(&pool, user, id("Alice"), true).await?;
    let fetch = async |url: &str| {
        let response = app.get_auth(url, &token).send().await.unwrap();
        assert_eq!(response.status(), 200, "{url}");
        response.json::<Value>().await.unwrap()
    };

    let search = "/Items?Recursive=true&IncludeItemTypes=Movie&SearchTerm=Baker";
    let lean = fetch(search).await;
    assert_eq!(response_names(&lean), ["Baker"]);
    assert!(lean["Items"][0].get("ProviderIds").is_none());
    let with_ids = fetch(&format!("{search}&Fields=ProviderIds")).await;
    assert_eq!(with_ids["Items"][0]["ProviderIds"]["Tmdb"], tmdb);

    // Favourite sorting must happen before slicing even though the projection
    // omits the sort fields. Hydration must restore original casing and IDs.
    let persons = format!("/Users/{user}/Items?Recursive=true&IncludeItemTypes=Person");
    for (params, expected) in [
        (
            "IsUnaired=false",
            vec!["Alice", "Bravo", "Charlie", "Delta"],
        ),
        ("IsUnaired=true", vec![]),
        ("HasOverview=false", vec!["Echo"]),
        (
            "HasTmdbId=true&HasTvdbId=false&NameStartsWith=c",
            vec!["Charlie"],
        ),
        (
            "NameStartsWithOrGreater=b&NameLessThan=d",
            vec!["Bravo", "Charlie"],
        ),
        ("Years=2000,2003", vec!["Bravo", "Delta"]),
    ] {
        let page = fetch(&format!("{persons}&{params}&SortBy=Name")).await;
        assert_eq!(response_names(&page), expected, "{params} {page}");
    }
    let beyond = fetch(&format!("{persons}&HasOverview=true&StartIndex=99&Limit=1")).await;
    assert_eq!(beyond["TotalRecordCount"], 0);
    let only_total = fetch(&format!("{persons}&HasOverview=true&Limit=0")).await;
    assert_eq!(only_total["TotalRecordCount"], 4);
    assert!(response_names(&only_total).is_empty());
    assert!(response_names(&beyond).is_empty());
    let hidden_people = fetch(&format!("{persons}&ParentId={other_library}")).await;
    assert!(response_names(&hidden_people).is_empty(), "{hidden_people}");
    let page = fetch(&format!(
        "{persons}&HasOverview=true&HasTmdbId=true&ExcludeItemIds={}&SortBy=IsFavorite,Name&SortOrder=Descending&StartIndex=1&Limit=1&Fields=ProviderIds&EnableImages=false",
        id("Bravo")
    )).await;
    assert_eq!(page["TotalRecordCount"], 3);
    assert_eq!(response_names(&page), ["Delta"]);
    assert_eq!(page["Items"][0]["Id"], id("Delta").to_string());
    assert_eq!(
        page["Items"][0]["ProviderIds"]["tmdb"],
        format!("{library}-Delta")
    );
    assert!(page["Items"][0].get("ImageTags").is_none());
    let favorites = fetch(&format!(
        "{persons}&IsFavorite=true&EnableUserData=false&SearchTerm=ali&SortBy=ProductionYear"
    ))
    .await;
    assert_eq!(response_names(&favorites), ["Alice"]);
    assert!(favorites["Items"][0].get("UserData").is_none());

    // Explicit IDs keep input order, but never bypass the ordinary profile,
    // user or credit predicates. A visible credit elsewhere cannot satisfy ParentId.
    let alice = id("Alice");
    let bravo = id("Bravo");
    for route in [
        persons.as_str(),
        "/Items?Recursive=true&IncludeItemTypes=Person",
    ] {
        let url = format!("{route}&Ids={bravo},{alice},{bravo}");
        let page = fetch(&url).await;
        assert_eq!(response_names(&page), ["Bravo", "Alice"], "{page}");
        assert_eq!(page["TotalRecordCount"], 2);
        for (filter, expected) in [
            ("IsFavorite=true".to_owned(), vec!["Alice"]),
            ("IsFavorite=false".to_owned(), vec!["Bravo"]),
            ("SearchTerm=Ali".to_owned(), vec!["Alice"]),
            ("IsMovie=false".to_owned(), vec![]),
            ("HasSubtitles=true".to_owned(), vec![]),
            (format!("ExcludeItemIds={bravo}"), vec!["Alice"]),
            (format!("ParentId={other_library}"), vec![]),
            (
                format!("ParentId={library}&StartIndex=1&Limit=1"),
                vec!["Alice"],
            ),
        ] {
            let page = fetch(&format!("{url}&{filter}")).await;
            assert_eq!(response_names(&page), expected, "{url}&{filter} -> {page}");
        }
    }
    // /Items shares its mixed sort with the person-only case. Apply the offset
    // exactly once and keep the date used for ordering out of the response.
    let only = fetch("/Items?Recursive=true&IncludeItemTypes=Person&SortBy=ProductionYear,Name&StartIndex=1&Limit=2&EnableImages=false").await;
    assert_eq!(only["TotalRecordCount"], 5);
    assert_eq!(response_names(&only), ["Bravo", "Charlie"]);
    for key in [
        "Overview",
        "ProductionYear",
        "PremiereDate",
        "ProviderIds",
        "ImageTags",
    ] {
        assert!(only["Items"][0].get(key).is_none(), "{key}: {only}");
    }

    // The first two people precede the movie. Offset belongs to the merged
    // list, and missing years sort last even when there is no limit.
    let mixed = "/Items?Recursive=true&IncludeItemTypes=Movie,Person&SortBy=ProductionYear,Name&StartIndex=2";
    let page = fetch(&format!("{mixed}&Limit=2")).await;
    assert_eq!(page["TotalRecordCount"], 6);
    assert_eq!(response_names(&page), ["Baker", "Charlie"]);
    assert_eq!(page["Items"][1]["Type"], "Person");
    assert_eq!(
        response_names(&fetch(mixed).await),
        ["Baker", "Charlie", "Delta", "Echo"]
    );

    // No progress or video probe exists. Neither the count nor the page
    // should include a credit for a filter requiring playable media.
    for route in ["/Items?Recursive=true", &persons] {
        for filter in [
            "Filters=IsResumable",
            "IsResumable=true",
            "IsHD=true",
            "IsHD=false",
            "Is4K=true",
            "Is4K=false",
            "VideoCodecs=hevc",
            "Containers=mp4",
        ] {
            let page = fetch(&format!("{route}&{filter}")).await;
            assert_eq!(page["TotalRecordCount"], 0, "{route}&{filter} -> {page}");
            assert!(response_names(&page).is_empty());
        }
    }
    let unplayed = fetch(&format!("{persons}&IsResumable=false")).await;
    assert_eq!(unplayed["TotalRecordCount"], 5);

    let repeated = fetch("/Items?Recursive=true&IncludeItemTypes=Person,person").await;
    assert_eq!(repeated["TotalRecordCount"], 5);
    assert!(
        repeated["Items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|item| item["Type"] == "Person")
    );
    // The MediaTypes intersection already removed Person. It must remain
    // excluded both on a mixed browse and on a direct ID lookup.
    for suffix in [String::new(), format!("&Ids={alice},{movie_id}")] {
        let page = fetch(&format!(
            "/Items?Recursive=true&IncludeItemTypes=Movie,Person&MediaTypes=Video{suffix}"
        ))
        .await;
        assert_eq!(response_names(&page), ["Baker"]);
        assert_eq!(page["TotalRecordCount"], 1);
    }
    // Insert in reverse name order and force equal dates. Every page must
    // be the same slice as the corresponding unpaged request.
    let mut second = empty_media_insert("Abel".into(), "Movie", library);
    second.production_year = movie.production_year;
    second.sort_name = None;
    second.width = Some(1920);
    second.height = Some(1080);
    let second_id = items::insert(&pool, &second).await?;
    crate::common::set_artwork(&pool, second_id, &[("Primary", "abel-poster")]).await;
    // The HTTP layer drops valueless parameters. A nonempty list made of
    // separators still reaches projection with no image kinds selected.
    for (option, includes_poster) in [
        ("", true),
        ("&ImageTypeLimit=0", false),
        ("&EnableImageTypes=", true),
        ("&EnableImageTypes=,", false),
    ] {
        let page = fetch(&format!(
            "/Users/{user}/Items?Recursive=true&IncludeItemTypes=Movie&Ids={second_id}&Fields=PrimaryImageAspectRatio{option}"
        )).await;
        let item = &page["Items"][0];
        assert_eq!(item["Id"], second_id.to_string());
        assert_eq!(item["PrimaryImageAspectRatio"], json!(2.0 / 3.0));
        if includes_poster {
            assert_eq!(item["ImageTags"]["Primary"], "abel-poster", "{option}");
        } else {
            assert_eq!(item["ImageTags"], json!({}), "{option}");
        }
    }

    sqlx::query("UPDATE people SET date_created = '2000-01-01' WHERE id = ANY($1)")
        .bind(rows.iter().map(|p| p.id).collect::<Vec<_>>())
        .execute(&pool)
        .await?;
    for (params, expected) in [
        (
            "Movie,Person&SortBy=ProductionYear",
            vec![
                "Alice", "Bravo", "Abel", "Baker", "Charlie", "Delta", "Echo",
            ],
        ),
        (
            "Movie,Person&SortBy=SortName",
            vec![
                "Abel", "Alice", "Baker", "Bravo", "Charlie", "Delta", "Echo",
            ],
        ),
        (
            "Movie,Person&SortBy=IsPlayed",
            vec![
                "Abel", "Alice", "Baker", "Bravo", "Charlie", "Delta", "Echo",
            ],
        ),
        (
            "Person&SortBy=DateCreated,SortName&SortOrder=Descending,Ascending",
            vec!["Alice", "Bravo", "Charlie", "Delta", "Echo"],
        ),
        (
            "Movie,Person&SortBy=ProductionYear,Name&SortOrder=Descending,Ascending",
            vec![
                "Delta", "Charlie", "Abel", "Baker", "Bravo", "Alice", "Echo",
            ],
        ),
    ] {
        let url = format!("/Items?Recursive=true&IncludeItemTypes={params}");
        let all = fetch(&url).await;
        assert_eq!(response_names(&all), expected, "{url}");
        for (index, item) in all["Items"].as_array().unwrap().iter().enumerate() {
            let page = fetch(&format!("{url}&StartIndex={index}&Limit=1")).await;
            assert_eq!(page["TotalRecordCount"], expected.len(), "{url}");
            assert_eq!(page["Items"], json!([item]), "{url} index={index}");
        }
    }
    let global = format!("/Items?UserId={user}&Recursive=true&IncludeItemTypes=Movie,Person");
    for sort in [
        "SortName",
        "SeriesPresentation,SortName",
        "IsPlayed",
        "Runtime",
        "OfficialRating",
        "CommunityRating",
        "CriticRating",
        "DatePlayed",
        "PlayCount",
        "DateLastContentAdded",
        "DateModified",
        "IsFolder",
    ] {
        let page = fetch(&format!(
            "{global}&SortBy={sort}&Limit=2&EnableUserData=false"
        ))
        .await;
        assert_eq!(page["TotalRecordCount"], 7, "{sort}");
        assert_eq!(response_names(&page).len(), 2);
        assert!(page["Items"][0].get("UserData").is_none());
        let no_total = fetch(&format!(
            "{global}&SortBy={sort}&Limit=2&EnableUserData=false&Fields=UserData&EnableTotalRecordCount=false"
        )).await;
        assert_eq!(no_total["Items"], page["Items"], "{sort}");
    }
    // With no total, each source may stop at offset + limit. The concatenated
    // pages still have to agree with an unbounded, counted mixed browse.
    let full = fetch(&format!("{global}&SortBy=SortName")).await;
    let mut paged = Vec::new();
    for offset in [0, 2, 4, 6] {
        let page = fetch(&format!(
            "{global}&SortBy=SortName&EnableTotalRecordCount=false&StartIndex={offset}&Limit=2"
        ))
        .await;
        assert_eq!(page["TotalRecordCount"], 0);
        paged.extend(response_names(&page));
    }
    assert_eq!(paged, response_names(&full));
    let count = fetch(&format!("{global}&Limit=0")).await;
    assert_eq!(count["TotalRecordCount"], 7);
    assert!(response_names(&count).is_empty());
    let page = fetch(&format!(
        "{global}&SortBy=IsFavorite&SortOrder=Descending&EnableTotalRecordCount=false&Limit=1"
    ))
    .await;
    assert_eq!(page["TotalRecordCount"], 0);
    assert_eq!(response_names(&page), ["Alice"]);
    // Search sorts on the displayed runtime. The hidden episode would
    // reverse this order if included in the series average.
    let (show, visible_eps) = crate::common::insert_test_series_and_episodes(
        &pool,
        other_library,
        "Baker Show",
        crate::common::unique_tmdb_id(),
        12_000_000_000,
        &[(1, 1, "Short")],
    )
    .await;
    let mut long = empty_media_insert("Hidden long".into(), "Episode", other_library);
    long.tags = json!(["Hidden"]);
    long.series_id = Some(show);
    long.parent_id = Some(show);
    long.parent_index_number = Some(1);
    long.index_number = Some(2);
    long.run_time_ticks = Some(180_000_000_000);
    items::insert(&pool, &long).await?;
    emby_db::repo::playstate::mark_played(&pool, user, visible_eps[0], chrono::Utc::now()).await?;
    for kinds in ["Movie,Series,Person", "Movie,Series"] {
        let url = format!(
            "/Items?Recursive=true&SearchTerm=Baker&IncludeItemTypes={kinds}&SortBy=Runtime&SortOrder=Ascending"
        );
        let all = fetch(&url).await;
        assert_eq!(response_names(&all), ["Baker Show", "Baker"]);
        assert_eq!(all["Items"][0]["RunTimeTicks"], 12_000_000_000_i64);
        let page = fetch(&format!("{url}&Limit=1&EnableTotalRecordCount=false")).await;
        assert_eq!(page["Items"], json!([all["Items"][0]]));
        // Only the visible episode counts. Reading the series' own user_data
        // would tie the two and put the alphabetically earlier movie first.
        for (direction, first) in [("Ascending", "Baker Show"), ("Descending", "Baker")] {
            let page = fetch(&format!(
                "/Items?UserId={user}&Recursive=true&SearchTerm=Baker&IncludeItemTypes={kinds}&SortBy=IsPlayed,SortName&SortOrder={direction},Ascending&Limit=1"
            )).await;
            assert_eq!(response_names(&page), [first], "{kinds} {direction}");
        }
    }
    // A filter which matches both people must not swap namesakes across
    // the indexed profile page, filtered profile page and merged Items page.
    sqlx::query("UPDATE people SET name = 'Namesake' WHERE id = ANY($1)")
        .bind(vec![alice, bravo])
        .execute(&pool)
        .await?;
    for scope in [
        "Person",
        "Person&HasOverview=true",
        "Movie,Person",
        "Movie,Person&EnableTotalRecordCount=false",
    ] {
        let page = fetch(&format!(
            "/Items?Recursive=true&IncludeItemTypes={scope}&SortBy=Name&SortOrder=Descending&Limit=2"
        )).await;
        assert_eq!(page["Items"][0]["Id"], bravo.to_string(), "{scope}");
        assert_eq!(page["Items"][1]["Id"], alice.to_string(), "{scope}");
    }
    // Page membership is settled before loading fields, independently of kind.
    let collection = emby_db::repo::collections::insert_with_items(
        &pool,
        "Selected films",
        Some(user),
        &[movie_id],
        false,
    )
    .await?;
    let ids = format!("{second_id},{hidden_id},{alice},{collection},{alice},1,{movie_id}");
    let mixed = format!("/Items?Recursive=true&Ids={ids}&Fields=Overview,People");
    for (index, expected) in [second_id, alice, collection, 1, movie_id]
        .iter()
        .enumerate()
    {
        let page = fetch(&format!("{mixed}&StartIndex={index}&Limit=1")).await;
        assert_eq!(page["TotalRecordCount"], 5, "{page}");
        assert_eq!(page["Items"].as_array().unwrap().len(), 1);
        assert_eq!(page["Items"][0]["Id"], expected.to_string(), "{page}");
    }
    let count = fetch(&format!("{mixed}&Limit=0")).await;
    assert_eq!(count["TotalRecordCount"], 5);
    assert_eq!(count["Items"], json!([]));
    let mut movies = vec![movie_id, second_id];
    for n in 2..100 {
        let row = empty_media_insert(format!("Page test {n}"), "Movie", library);
        movies.push(items::insert(&pool, &row).await?);
    }
    let ids = movies
        .iter()
        .map(i64::to_string)
        .collect::<Vec<_>>()
        .join(",");
    let page = fetch(&format!(
        "/Items?Recursive=true&Ids={ids}&StartIndex=87&Limit=1&Fields=People"
    ))
    .await;
    assert_eq!(page["TotalRecordCount"], 100, "{page}");
    assert_eq!(page["Items"][0]["Id"], movies[87].to_string());
    assert_eq!(page["Items"].as_array().unwrap().len(), 1);
    users::delete(&pool, user).await?;
    libraries::delete(&pool, other_library).await?;
    libraries::delete(&pool, library).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn persons_fast_path_ordering_dedup_visibility_paging_and_fallbacks() {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();

    let lib_a = insert_test_library(&pool, &format!("PersonsFastA_{suffix}"), "movies").await;
    let lib_b = insert_test_library(&pool, &format!("PersonsFastB_{suffix}"), "tvshows").await;
    let lib_hidden =
        insert_test_library(&pool, &format!("PersonsFastHidden_{suffix}"), "movies").await;

    let username = format!("persons_fast_{suffix}");
    let policy = json!({
        "IsAdministrator": false,
        "IsDisabled": false,
        "EnableAllFolders": false,
        "EnabledFolders": [lib_a.to_string(), lib_b.to_string()],
        "EnableAllDevices": true,
    });
    let user_id = users::insert(&pool, &username, "", &policy, &json!({}))
        .await
        .expect("Cannot create restricted user");
    let token = app
        .authenticate_token(&username, &format!("dev-{username}"))
        .await;

    let key_alice_1 = format!("pf-{suffix}-alice-1");
    let key_alice_2 = format!("pf-{suffix}-alice-2");
    let key_alice_hidden = format!("pf-{suffix}-alice-3");
    let key_bravo = format!("pf-{suffix}-bravo");
    let key_charlie = format!("pf-{suffix}-charlie");
    let key_delta = format!("pf-{suffix}-delta");
    let key_edith_1 = format!("pf-{suffix}-edith-1");
    let key_edith_2 = format!("pf-{suffix}-edith-2");
    let key_hidden = format!("pf-{suffix}-hidden");
    let key_orphan = format!("pf-{suffix}-orphan");

    let mut movie_1 = empty_media_insert(format!("MovieOne_{suffix}"), "Movie", lib_a);
    movie_1.path = Some(format!("/media/pf_{suffix}/m1.mkv"));
    movie_1.people = json!([
        {"Id": key_charlie, "Name": "Charlie", "Type": "Actor"},
        {"Id": key_alice_1, "Name": "Alice", "Type": "Actor"},
        {"Id": key_alice_1, "Name": "Alice", "Type": "Director"}
    ]);
    items::insert(&pool, &movie_1).await.unwrap();

    // A repeat credit and a different person whose name differs only in case.
    let mut movie_2 = empty_media_insert(format!("MovieTwo_{suffix}"), "Movie", lib_a);
    movie_2.path = Some(format!("/media/pf_{suffix}/m2.mkv"));
    movie_2.people = json!([
        {"Id": key_alice_1, "Name": "Alice", "Type": "Actor"},
        {"Id": key_alice_2, "Name": "alice", "Type": "Actor"},
        {"Id": key_edith_1, "Name": "Édith Piaf", "Type": "Actor"},
        {"Id": key_edith_2, "Name": "édith piaf", "Type": "Actor"}
    ]);
    items::insert(&pool, &movie_2).await.unwrap();

    // Non-Movie video type in lib_a to verify IncludeItemTypes=Movie fallback.
    let mut trailer_1 = empty_media_insert(format!("TrailerOne_{suffix}"), "Trailer", lib_a);
    trailer_1.path = Some(format!("/media/pf_{suffix}/t1.mkv"));
    trailer_1.people = json!([
        {"Id": key_bravo, "Name": "Bravo", "Type": "Actor"}
    ]);
    items::insert(&pool, &trailer_1).await.unwrap();

    // The second library has another person with the exact same display name.
    let mut series_1 = empty_media_insert(format!("SeriesOne_{suffix}"), "Series", lib_b);
    series_1.is_folder = true;
    series_1.path = Some(format!("/media/pf_{suffix}/series_one"));
    // This Alice has no movie credit. Resolving the page by display name
    // against both libraries would pick alice-1 and its unrelated user data.
    let series_key = format!("pf-{suffix}-alice-series");
    series_1.people = json!([
        {"Id": key_delta, "Name": "Delta", "Type": "Actor"},
        {"Id": series_key, "Name": "Alice", "Type": "Actor"}
    ]);
    items::insert(&pool, &series_1).await.unwrap();

    let series_alice = people::get_by_identity(&pool, &series_key)
        .await
        .unwrap()
        .unwrap();
    people::set_favorite(&pool, user_id, series_alice.id, true)
        .await
        .unwrap();

    // Hidden library actor (sorts before Alice) must stay invisible and uncounted.
    let mut hidden_movie = empty_media_insert(format!("HiddenMovie_{suffix}"), "Movie", lib_hidden);
    hidden_movie.path = Some(format!("/media/pf_{suffix}/hidden.mkv"));
    hidden_movie.people = json!([
        {"Id": key_hidden, "Name": "Aardvark Hidden", "Type": "Actor"},
        {"Id": key_alice_hidden, "Name": "ALICE", "Type": "Actor"}
    ]);
    items::insert(&pool, &hidden_movie).await.unwrap();

    // Orphan person with no credits must never appear.
    sqlx::query("INSERT INTO people (identity_key, name) VALUES ($1, 'Aaa Orphan')")
        .bind(&key_orphan)
        .execute(&pool)
        .await
        .unwrap();

    sqlx::query("UPDATE people SET primary_image_tag = 'alice-photo' WHERE identity_key=$1")
        .bind(&key_alice_1)
        .execute(&pool)
        .await
        .unwrap();
    let fetch_persons = |query: &str| {
        let app_client = app.client.clone();
        let url = format!("{}/Persons?UserId={user_id}{query}", app.base_url);
        let token = token.clone();
        async move {
            let resp = app_client
                .get(&url)
                .header("X-Emby-Token", &token)
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 200, "GET {url} failed");
            resp.json::<Value>().await.unwrap()
        }
    };

    let expected_asc = [
        "Alice",
        "alice",
        "Alice",
        "Bravo",
        "Charlie",
        "Delta",
        "Édith Piaf",
        "édith piaf",
    ];
    let ordered_keys = [
        &key_alice_1,
        &key_alice_2,
        &series_key,
        &key_bravo,
        &key_charlie,
        &key_delta,
        &key_edith_1,
        &key_edith_2,
    ];
    let expected_ids: Vec<String> = sqlx::query_scalar(
        "SELECT id::text FROM people WHERE identity_key = ANY($1::text[])
         ORDER BY array_position($1::text[], identity_key)",
    )
    .bind(ordered_keys.map(String::as_str).as_slice())
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(expected_ids.len(), expected_asc.len());
    let credits: (i64, i64) = sqlx::query_as(
        "SELECT COUNT(*), COUNT(DISTINCT entity_id)
           FROM person_credits WHERE person_id = (SELECT id FROM people WHERE identity_key = $1)",
    )
    .bind(&key_alice_1)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(credits, (3, 2));

    // 1. Skipping the total must leave the page and requested profile fields intact.
    let no_total = fetch_persons("&StartIndex=0&Limit=2&EnableTotalRecordCount=false").await;
    assert_eq!(no_total["TotalRecordCount"], 0);
    assert_eq!(response_person_ids(&no_total), expected_ids[..2]);
    assert!(no_total["Items"][0].get("UserData").is_some());
    let anonymous =
        fetch_persons("&Limit=2&EnableTotalRecordCount=false&EnableUserData=false").await;
    assert_eq!(response_names(&anonymous), response_names(&no_total));
    assert!(
        anonymous["Items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|item| item.get("UserData").is_none())
    );
    let basic = &no_total["Items"][0];
    assert_eq!(basic["ImageTags"]["Primary"], "alice-photo");
    for option in [
        "EnableImages=False",
        "ImageTypeLimit=0",
        "EnableImageTypes=Logo",
        "EnableImageTypes=Primary&ImageTypeLimit=0",
    ] {
        let page = fetch_persons(&format!("&Limit=2&EnableTotalRecordCount=false&{option}")).await;
        assert_eq!(page["TotalRecordCount"], 0);
        assert_eq!(response_names(&page), response_names(&no_total), "{option}");
        for index in 0..2 {
            let person = &page["Items"][index];
            assert_eq!(person["Id"], no_total["Items"][index]["Id"], "{option}");
            assert!(person["ImageTags"].get("Primary").is_none(), "{option}");
            assert!(person.get("PrimaryImageTag").is_none(), "{option}");
            assert!(person.get("PrimaryImageItemId").is_none(), "{option}");
            if option == "EnableImages=False" {
                assert!(person.get("ImageTags").is_none());
                assert!(person.get("BackdropImageTags").is_none());
            }
        }
    }
    let restored = fetch_persons(
        "&Limit=2&EnableTotalRecordCount=false&EnableImages=true&EnableImageTypes=Logo,Primary&ImageTypeLimit=1",
    )
    .await;
    assert_eq!(restored, no_total);
    for key in [
        "Overview",
        "ProviderIds",
        "ExternalUrls",
        "ProductionLocations",
        "DateCreated",
    ] {
        assert!(basic.get(key).is_none(), "{key} was not requested: {basic}");
    }
    let extra = fetch_persons(
        "&Limit=2&EnableTotalRecordCount=false&Fields=ProviderIds,DateCreated,ExternalUrls",
    )
    .await;
    assert_eq!(extra["Items"][0]["Id"], basic["Id"]);
    assert!(extra["Items"][0]["ProviderIds"].is_object());
    assert!(extra["Items"][0]["ExternalUrls"].is_array());
    assert!(extra["Items"][0]["DateCreated"].is_string());
    assert!(extra["Items"][0].get("Overview").is_none());

    let no_total_mixed = fetch_persons("&StartIndex=2&Limit=2&EnableTotalRecordCount=False").await;
    assert_eq!(no_total_mixed["TotalRecordCount"], 0);
    assert_eq!(response_person_ids(&no_total_mixed), expected_ids[2..4]);

    // 2. Each visible identity appears once regardless of credit count or name collisions.
    let asc = fetch_persons("&SortOrder=Ascending").await;
    assert_eq!(asc["TotalRecordCount"], 8);
    assert_eq!(response_names(&asc), expected_asc);
    assert_eq!(response_person_ids(&asc), expected_ids);
    assert_eq!(asc["Items"][2]["UserData"]["IsFavorite"], true);

    let desc = fetch_persons("&SortOrder=Descending").await;
    assert_eq!(desc["TotalRecordCount"], 8);
    let mut reversed = asc["Items"].as_array().unwrap().clone();
    reversed.reverse();
    assert_eq!(desc["Items"], Value::Array(reversed));

    // 3. A name tie spans pages in both directions, with or without a count.
    for (direction, full) in [("Ascending", &asc), ("Descending", &desc)] {
        let items = full["Items"].as_array().unwrap();
        for count in [true, false] {
            for start in (0..=items.len()).step_by(2) {
                let query = format!(
                    "&SortOrder={direction}&StartIndex={start}&Limit=2&EnableTotalRecordCount={count}"
                );
                let page = fetch_persons(&query).await;
                assert_eq!(
                    page["TotalRecordCount"],
                    if count { 8 } else { 0 },
                    "{query}"
                );
                assert_eq!(
                    page["Items"].as_array().unwrap(),
                    &items[start..(start + 2).min(items.len())],
                    "{query}"
                );
            }
        }
    }

    let zero_limit = fetch_persons("&Limit=0").await;
    assert_eq!(zero_limit["TotalRecordCount"], 8);
    assert!(response_names(&zero_limit).is_empty());

    // 4. Filtered fallbacks: ParentId, SearchTerm, and IncludeItemTypes.
    let parent_a = fetch_persons(&format!("&ParentId={lib_a}")).await;
    assert_eq!(parent_a["TotalRecordCount"], 6);
    assert_eq!(
        response_names(&parent_a),
        vec![
            "Alice",
            "alice",
            "Bravo",
            "Charlie",
            "Édith Piaf",
            "édith piaf"
        ]
    );

    let parent_b = fetch_persons(&format!("&ParentId={lib_b}")).await;
    assert_eq!(parent_b["TotalRecordCount"], 2);
    assert_eq!(response_names(&parent_b), vec!["Alice", "Delta"]);

    let searched = fetch_persons("&SearchTerm=charl").await;
    assert_eq!(searched["TotalRecordCount"], 1);
    assert_eq!(response_names(&searched), vec!["Charlie"]);
    let alices = fetch_persons("&SearchTerm=Alice").await;
    assert_eq!(alices["TotalRecordCount"], 3);
    assert_eq!(response_person_ids(&alices), expected_ids[..3]);

    let movies_only = fetch_persons("&IncludeItemTypes=Movie").await;
    assert_eq!(movies_only["TotalRecordCount"], 5);
    assert_eq!(
        response_names(&movies_only),
        vec!["Alice", "alice", "Charlie", "Édith Piaf", "édith piaf"]
    );

    let movie_page =
        fetch_persons("&IncludeItemTypes=mOvIe&Limit=5&EnableTotalRecordCount=false").await;
    assert_eq!(movie_page["Items"], movies_only["Items"]);
    assert_eq!(movie_page["TotalRecordCount"], 0);
    let movie_count = fetch_persons("&IncludeItemTypes=Movie&Limit=0").await;
    assert_eq!(movie_count["TotalRecordCount"], 5);
    assert!(response_names(&movie_count).is_empty());
    let no_matches = fetch_persons("&IncludeItemTypes=Audio&Limit=3").await;
    assert_eq!(no_matches["TotalRecordCount"], 0);
    assert!(response_names(&no_matches).is_empty());

    let series_only = fetch_persons("&IncludeItemTypes=Series").await;
    assert_eq!(series_only["TotalRecordCount"], 2);
    assert_eq!(response_names(&series_only), vec!["Alice", "Delta"]);

    let alice_id = series_alice.id.to_string();
    let searched_b = fetch_persons(&format!("&ParentId={lib_b}&SearchTerm=Alice&Limit=1")).await;
    assert_eq!(searched_b["TotalRecordCount"], 1);
    let blank = fetch_persons(&format!(
        "&ParentId={lib_b}&SearchTerm=Alice&Limit=1&IncludeItemTypes=,"
    ))
    .await;
    assert_eq!(blank, searched_b);
    for page in [&parent_b, &series_only, &searched_b] {
        assert_eq!(page["Items"][0]["Id"], alice_id, "{page}");
        assert_eq!(page["Items"][0]["UserData"]["IsFavorite"], true);
    }
    for page in [&asc, &parent_a, &movies_only] {
        assert_ne!(page["Items"][0]["Id"], alice_id);
        assert_eq!(page["Items"][0]["UserData"]["IsFavorite"], false);
    }
    // ID filters must not match another person with the same name.
    let selected = fetch_persons(&format!("&Ids={alice_id}")).await;
    assert_eq!(selected["TotalRecordCount"], 1);
    assert_eq!(selected["Items"], json!([series_only["Items"][0]]));
    let first_id = basic["Id"].as_str().unwrap();
    let both = fetch_persons(&format!("&Ids={first_id},{alice_id}")).await;
    assert_eq!(both["TotalRecordCount"], 2);
    assert_eq!(both["Items"], json!([basic, selected["Items"][0]]));
    let counted = fetch_persons(&format!("&Ids={first_id},{alice_id}&Limit=0")).await;
    assert_eq!(counted["TotalRecordCount"], 2);
    let explicit = fetch_persons(&format!(
        "&Ids={alice_id}&Limit=1&EnableTotalRecordCount=false"
    ))
    .await;
    assert_eq!(explicit["Items"], selected["Items"]);
    for args in [
        format!("Ids={alice_id}&ParentId={lib_a}"),
        format!("Ids={alice_id}&IncludeItemTypes=Movie"),
        format!("Ids={alice_id}&IsFavorite=false"),
        format!("ExcludeItemIds={alice_id}&IsFavorite=true"),
    ] {
        let empty = fetch_persons(&format!("&{args}")).await;
        assert_eq!(empty["TotalRecordCount"], 0, "{args}: {empty}");
        assert_eq!(empty["Items"], json!([]), "{args}");
    }
    let favorite = fetch_persons(&format!("&Ids={alice_id}&IsFavorite=true")).await;
    assert_eq!(favorite, selected);
    let read_json = async |path: &str| {
        app.get(path)
            .header("X-Emby-Token", &token)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json::<Value>()
            .await
            .unwrap()
    };
    // Clients may send both the public person ID and its display label.
    let works = format!(
        "/Items?UserId={user_id}&Recursive=true&IncludeItemTypes=Movie,Series&SortBy=Name&Person=Alice"
    );
    let by_credit = read_json(&works).await;
    assert_eq!(by_credit["TotalRecordCount"], 3);
    assert_eq!(
        response_names(&by_credit),
        [&movie_1.name, &movie_2.name, &series_1.name].map(String::as_str)
    );
    for (id, expected) in [
        (alice_id.as_str(), vec![series_1.name.as_str()]),
        (expected_ids[1].as_str(), vec![movie_2.name.as_str()]),
        ("9223372036854775807", vec![]),
    ] {
        let by_person = read_json(&format!("{works}&PersonIds={id}")).await;
        assert_eq!(by_person["TotalRecordCount"], expected.len(), "{by_person}");
        assert_eq!(response_names(&by_person), expected, "{by_person}");
    }
    let by_name = format!("/Persons/Alice?UserId={user_id}&ParentId={lib_b}");
    let by_id = format!("/Users/{user_id}/Items/{alice_id}");
    // The singular legacy lookup still picks one deterministic visible profile.
    let unscoped = read_json(&format!("/Persons/Alice?UserId={user_id}")).await;
    assert_eq!(unscoped["Id"], first_id);
    let detail = read_json(&by_name).await;
    let item = read_json(&by_id).await;
    assert_eq!(detail["Id"], alice_id);
    assert_eq!(detail["DateModified"], item["DateModified"]);
    assert_eq!(detail["Etag"], item["Etag"]);

    // Changing only the biography revises the profile, not its credits or identity.
    let claimed_series = people::claim_metadata_refreshes(&pool, std::slice::from_ref(&series_key))
        .await
        .unwrap()
        .pop()
        .expect("fresh series person stub must be claimable");
    people::complete_claimed_metadata_refresh(
        &pool,
        &claimed_series,
        people::PersonMetadataRefresh {
            name: "Alice",
            overview: Some("Updated profile"),
            provider_ids: &json!({}),
            external_urls: &json!([]),
            premiere_date: None,
            production_locations: &json!([]),
            image_url: None,
            image_path: None,
            primary_image_tag: None,
        },
    )
    .await
    .unwrap();
    let refreshed = read_json(&by_name).await;
    let refreshed_item = read_json(&by_id).await;
    assert_eq!(refreshed["DateCreated"], detail["DateCreated"]);
    assert_eq!(refreshed_item["DateCreated"], item["DateCreated"]);
    assert_ne!(refreshed["DateModified"], detail["DateModified"]);
    assert_ne!(refreshed["Etag"], detail["Etag"]);
    for key in ["Id", "DateModified", "Etag", "Overview"] {
        assert_eq!(refreshed[key], refreshed_item[key]);
    }
    assert_eq!(refreshed["Id"], alice_id);
    assert_eq!(refreshed["Overview"], "Updated profile");
    // Portrait identity follows the scoped detail, including indexed HEAD.
    let portrait = |path: String, head: bool| {
        let request = if head {
            app.client.head(format!("{}{path}", app.base_url))
        } else {
            app.get(&path)
        };
        let request = request.header("X-Emby-Token", &token);
        async move {
            let response = request.send().await.unwrap().error_for_status().unwrap();
            response.headers()["etag"].clone()
        }
    };
    let expected = portrait(format!("/Items/{alice_id}/Images/Primary"), false).await;
    assert_eq!(
        portrait(
            format!("/Persons/Alice/Images/Primary?ParentId={lib_b}"),
            false
        )
        .await,
        expected
    );
    assert_eq!(
        portrait(
            "/Persons/Alice/Images/Primary/0?IncludeItemTypes=Series".into(),
            true
        )
        .await,
        expected
    );
    assert_ne!(
        portrait(
            format!("/Persons/Alice/Images/Primary?ParentId={lib_a}"),
            false
        )
        .await,
        expected
    );
    assert_eq!(
        app.get_auth(
            &format!("/Persons/Alice/Images/Primary?ParentId={lib_hidden}"),
            &token
        )
        .send()
        .await
        .unwrap()
        .status(),
        404
    );
    assert_eq!(detail["UserData"]["IsFavorite"], true);

    for args in ["&Limit=0", "&StartIndex=1&Limit=1"] {
        let empty = fetch_persons(&format!("&ParentId={lib_b}&SearchTerm=Alice{args}")).await;
        assert_eq!(empty["TotalRecordCount"], 1);
        assert!(response_names(&empty).is_empty());
    }
    let uncounted = fetch_persons("&IncludeItemTypes=Series&EnableTotalRecordCount=false").await;
    assert_eq!(uncounted["TotalRecordCount"], 0);
    assert_eq!(uncounted["Items"], series_only["Items"]);

    // 5. Fast and scoped pages agree on the number of visible people.
    let visible = [lib_a, lib_b];
    let fast_total =
        taxonomy::list_person_page_fast(&pool, &visible, false, 0, 0, Default::default())
            .await
            .unwrap()
            .total_count;
    assert_eq!(fast_total, 8);
    let fast_page =
        taxonomy::list_person_page_fast(&pool, &visible, false, 1, 2, Default::default())
            .await
            .unwrap()
            .items;
    assert_eq!(
        fast_page
            .iter()
            .map(|r| r.identity_key.as_str())
            .collect::<Vec<_>>(),
        [key_alice_2.as_str(), series_key.as_str()]
    );
    let video_types = ["Movie", "Series", "Season", "Episode", "Video", "Trailer"];
    let scoped_empty_page = taxonomy::TaxonomyScope {
        visible_library_ids: &visible,
        include_item_types: None,
        parent_id: None,
        recursive: true,
        policy: Default::default(),
        entity_scope: taxonomy::EntityScope::All,
    }
    .list_person_page(
        &pool,
        &video_types,
        taxonomy::PersonPageQuery {
            search: None,
            enable_chinese_search: false,
            descending: false,
            by_date: false,
            favorite: None,
            start: 10,
            limit: 2,
            fields: Default::default(),
            ids: Default::default(),
        },
    )
    .await
    .unwrap();
    assert!(scoped_empty_page.items.is_empty());
    assert_eq!(scoped_empty_page.total_count, 8);

    // Renaming Charlie to Bravo must preserve both identities and their count.
    assert_eq!(fetch_persons("&Limit=2").await["TotalRecordCount"], 8);
    let claimed_charlie =
        people::claim_metadata_refreshes(&pool, std::slice::from_ref(&key_charlie))
            .await
            .unwrap()
            .pop()
            .expect("fresh Charlie person stub must be claimable");
    people::complete_claimed_metadata_refresh(
        &pool,
        &claimed_charlie,
        people::PersonMetadataRefresh {
            name: "Bravo",
            overview: None,
            provider_ids: &json!({}),
            external_urls: &json!([]),
            premiere_date: None,
            production_locations: &json!([]),
            image_url: None,
            image_path: None,
            primary_image_tag: None,
        },
    )
    .await
    .unwrap();
    for limit in [2, 0] {
        let page = fetch_persons(&format!("&Limit={limit}")).await;
        assert_eq!(page["TotalRecordCount"], 8);
    }
    let renamed = fetch_persons("&StartIndex=3&Limit=2").await;
    assert_eq!(response_names(&renamed), ["Bravo", "Bravo"]);
    assert_eq!(response_person_ids(&renamed), expected_ids[3..5]);

    // 6. Refreshed localized people.name differing from person_credits.credited_name must stay
    //    aligned across TotalRecordCount, Items, and GET /Persons/{name}.
    sqlx::query("UPDATE people SET name = 'Tom Cruise' WHERE identity_key = $1")
        .bind(&key_charlie)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(fetch_persons("&Limit=2").await["TotalRecordCount"], 8);
    let username_2 = format!("persons_fast_loc_{suffix}");
    let user_id_2 = users::insert(&pool, &username_2, "", &policy, &json!({}))
        .await
        .expect("Cannot create localized test user");
    let token_2 = app
        .authenticate_token(&username_2, &format!("dev-{username_2}"))
        .await;
    let loc_resp = app
        .client
        .get(format!("{}/Persons?UserId={user_id_2}", app.base_url))
        .header("X-Emby-Token", &token_2)
        .send()
        .await
        .unwrap();
    assert_eq!(loc_resp.status(), 200);
    let loc_body: Value = loc_resp.json().await.unwrap();
    let loc_names = response_names(&loc_body);
    assert_eq!(loc_body["TotalRecordCount"], loc_names.len() as i64);
    assert_eq!(
        loc_names,
        vec![
            "Alice",
            "alice",
            "Alice",
            "Bravo",
            "Delta",
            "Tom Cruise",
            "Édith Piaf",
            "édith piaf"
        ]
    );
    let detail_resp = app
        .client
        .get(format!(
            "{}/Persons/Tom%20Cruise?UserId={user_id_2}",
            app.base_url
        ))
        .header("X-Emby-Token", &token_2)
        .send()
        .await
        .unwrap();
    assert_eq!(
        detail_resp.status(),
        200,
        "GET /Persons/{{name}} must resolve refreshed people.name"
    );
    let detail_body: Value = detail_resp.json().await.unwrap();
    assert_eq!(detail_body["Name"], "Tom Cruise");
    assert_eq!(detail_body["Id"], expected_ids[4]);

    // A credit can still carry the old name after a profile refresh. It
    // resolves to the same person even if the old name is no longer canonical.
    let alias: Value = app
        .client
        .get(format!(
            "{}/Persons/Charlie?UserId={user_id_2}&ParentId={lib_a}",
            app.base_url
        ))
        .header("X-Emby-Token", &token_2)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(alias["Id"], detail_body["Id"]);
    assert_eq!(
        portrait(
            format!("/Persons/Charlie/Images/Primary?ParentId={lib_a}"),
            false
        )
        .await,
        portrait(
            format!("/Items/{}/Images/Primary", alias["Id"].as_str().unwrap()),
            false
        )
        .await
    );

    // Cleanup test fixtures.
    users::delete(&pool, user_id_2).await.unwrap();
    users::delete(&pool, user_id).await.unwrap();
    for lib_id in [lib_a, lib_b, lib_hidden] {
        libraries::delete(&pool, lib_id).await.unwrap();
    }
    sqlx::query("DELETE FROM people WHERE identity_key LIKE $1")
        .bind(format!("pf-{suffix}-%"))
        .execute(&pool)
        .await
        .unwrap();
}

async fn with_isolated_person_planner_db<F>(
    test: impl FnOnce(sqlx::PgPool, sqlx::PgPool) -> F + Send + 'static,
) where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let maintenance = test_pool().await;
    let name = format!("linlang_person_plan_{}_test", Uuid::new_v4().simple());
    let mut url = reqwest::Url::parse(&test_database_url()).unwrap();
    url.set_path(&name);
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&maintenance)
        .await
        .unwrap();

    let result = tokio::spawn(async move {
        let pool = emby_db::pool::create_pool(url.as_str(), 2).await.unwrap();
        emby_db::pool::run_migrations(&pool).await.unwrap();
        let capture = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(url.as_str())
            .await
            .unwrap();
        test(pool, capture).await;
    })
    .await;

    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE {name} WITH (FORCE)"
    )))
    .execute(&maintenance)
    .await
    .unwrap();
    if let Err(error) = result {
        std::panic::resume_unwind(error.into_panic());
    }
}

fn collect_plan_nodes(root: &Value) -> Vec<&Value> {
    let mut out = Vec::new();
    let mut stack = vec![root];
    while let Some(node) = stack.pop() {
        out.push(node);
        if let Some(children) = node["Plans"].as_array() {
            stack.extend(children.iter());
        }
    }
    out
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn persons_explain_reads_visible_credits_without_version_or_profile_expansion() {
    with_isolated_person_planner_db(|pool, capture| async move {
        let prefix = format!("plan-person-{}-", Uuid::new_v4().simple());
        let movies: i64 = sqlx::query_scalar(
            "INSERT INTO libraries (name, type) VALUES ($1, 'movies') RETURNING id",
        )
        .bind(format!("{prefix}movies"))
        .fetch_one(&pool)
        .await
        .unwrap();
        let archive: i64 = sqlx::query_scalar(
            "INSERT INTO libraries (name, type) VALUES ($1, 'movies') RETURNING id",
        )
        .bind(format!("{prefix}archive"))
        .fetch_one(&pool)
        .await
        .unwrap();

        // Pairs share a name. All 2,000 visible and 500 archive-only IDs remain distinct.
        let (_, first, _) =
            items::insert_with_status(&pool, &empty_media_insert("First".into(), "Movie", movies))
                .await
                .unwrap();
        let (_, other, _) = items::insert_with_status(
            &pool,
            &empty_media_insert("Archive".into(), "Movie", archive),
        )
        .await
        .unwrap();
        sqlx::query(
            "WITH actors AS (
               INSERT INTO people (identity_key,name,overview)
               SELECT 'person-'||n, 'Actor '||(n - (n-1)%2), repeat('biography ',60)
               FROM generate_series(1,2500) n RETURNING id,name
             ), numbered AS (SELECT *, row_number() OVER (ORDER BY id)::int AS ordinal FROM actors)
             INSERT INTO person_credits (entity_id,ordinal,person_id,credited_name,person_type)
             SELECT $1, ordinal, id, name, 'Actor' FROM numbered WHERE ordinal <= 2000
             UNION ALL SELECT $2,ordinal,id,name,'Actor' FROM numbered",
        )
        .bind(first)
        .bind(other)
        .execute(&pool)
        .await
        .unwrap();
        pool.execute("VACUUM (ANALYZE) media_entities, people, person_credits")
            .await
            .unwrap();
        let visible = vec![movies];

        let credit_statements = async || {
            sqlx::query_scalar::<_, String>(
                "SELECT statement FROM pg_prepared_statements
                 WHERE statement LIKE '%person_credits%'
                   AND statement NOT LIKE '%pg_prepared_statements%'",
            )
            .fetch_all(&capture)
            .await
            .unwrap()
        };
        for (label, descending, skip_total_count, skip_images, offset) in [
            ("Persons ASC", false, false, false, 0),
            ("Persons DESC", true, false, false, 0),
            ("Persons ASC without total", false, true, false, 0),
            ("Persons DESC without total", true, true, false, 0),
            ("Persons without images", false, true, true, 0),
            ("Persons second page", false, true, false, 50),
            ("Persons second page DESC", true, true, false, 50),
        ] {
            {
                let mut conn = capture.acquire().await.unwrap();
                conn.clear_cached_statements().await.unwrap();
            }
            let page = taxonomy::TaxonomyScope {
                visible_library_ids: &visible,
                include_item_types: None,
                parent_id: None,
                recursive: true,
                policy: Default::default(),
                entity_scope: taxonomy::EntityScope::All,
            }
            .list_person_page(
                &capture,
                &["Movie", "Series", "Season", "Episode", "Video", "Trailer"],
                taxonomy::PersonPageQuery {
                    search: None,
                    enable_chinese_search: false,
                    descending,
                    by_date: false,
                    favorite: None,
                    start: offset,
                    limit: 50,
                    fields: emby_db::repo::people::PersonListFields {
                        skip_total_count,
                        skip_images,
                        ..Default::default()
                    },
                    ids: Default::default(),
                },
            )
            .await
            .unwrap();
            assert_eq!(page.total_count, if skip_total_count { 0 } else { 2000 });
            assert_eq!(page.items.len(), 50, "{label} must return 50 people");
            let ids: std::collections::HashSet<_> = page.items.iter().map(|p| p.id).collect();
            assert_eq!(ids.len(), 50, "{label} repeated a person ID");

            let statements = credit_statements().await;
            assert_eq!(statements.len(), 1, "{label} SQL: {statements:#?}");

            let sql = statements[0].replace('"', "");
            for column in [
                "overview",
                "production_locations",
                "provider_ids",
                "external_urls",
            ] {
                assert!(!sql.contains(&format!(".{column}")), "{label}: {sql}");
            }
            assert_eq!(
                sql.contains(".primary_image_tag"),
                !skip_images,
                "{label}: {sql}"
            );
            assert_eq!(sql.contains("COUNT(*)"), !skip_total_count);
            let explain = sqlx::query(sqlx::AssertSqlSafe(format!(
                "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, FORMAT JSON) {}",
                statements[0]
            )))
            .bind(&visible)
            .bind(offset);
            let explain_row = explain.bind(50_i64).fetch_one(&pool).await.unwrap();
            let plan: Value = explain_row.get(0);
            crate::common::report_query_plan(label, &statements[0], &plan);
            let root = &plan[0]["Plan"];
            assert_eq!(
                root["Actual Rows"].as_f64(),
                Some(50.0),
                "{label} unexpected row count:\n{plan:#}"
            );

            let nodes = collect_plan_nodes(root);
            assert_eq!(
                nodes
                    .iter()
                    .filter(|node| node["Relation Name"] == "person_credits")
                    .count(),
                1,
                "{label} must share the credit scan for page and total: {plan:#}"
            );
            let relations = nodes
                .iter()
                .filter_map(|node| node["Relation Name"].as_str())
                .collect::<Vec<_>>();
            for needed in ["people", "person_credits", "media_entities"] {
                assert!(relations.contains(&needed), "{label}: {plan:#}");
            }
            if skip_total_count {
                let ordered = nodes
                    .iter()
                    .find(|n| n["Index Name"] == "people_display_order_idx")
                    .unwrap_or_else(|| panic!("{label} needs ordered, bounded access: {plan:#}"));
                assert!(
                    ordered["Actual Rows"].as_f64().unwrap() <= (offset + 50) as f64,
                    "{label}: {plan:#}"
                );
            }
            for unnecessary in ["media_versions", "images", "person_provider_ids"] {
                assert!(!relations.contains(&unnecessary), "{label}: {plan:#}");
            }
            assert!(
                nodes.iter().any(|node| node["Node Type"] == "Limit"),
                "{plan:#}"
            );
        }
        // A parent scope changes the query shape. A client declining the total
        // must not pay for a window or a second count query on later pages.
        capture
            .acquire()
            .await
            .unwrap()
            .clear_cached_statements()
            .await
            .unwrap();
        let scoped = taxonomy::TaxonomyScope {
            visible_library_ids: &[movies, archive],
            include_item_types: None,
            parent_id: Some(movies),
            recursive: true,
            policy: Default::default(),
            entity_scope: taxonomy::EntityScope::All,
        }
        .list_person_page(
            &capture,
            &["Movie"],
            taxonomy::PersonPageQuery {
                search: None,
                enable_chinese_search: false,
                descending: false,
                by_date: false,
                favorite: None,
                start: 1999,
                limit: 2,
                fields: emby_db::repo::people::PersonListFields {
                    skip_total_count: true,
                    ..Default::default()
                },
                ids: Default::default(),
            },
        )
        .await
        .unwrap();
        assert_eq!((scoped.items.len(), scoped.total_count), (1, 0));
        let statements = credit_statements().await;
        assert_eq!(statements.len(), 1, "{statements:?}");
        assert!(!statements[0].to_ascii_uppercase().contains("COUNT("));

        assert_eq!(
            taxonomy::list_person_page_fast(&capture, &visible, false, 0, 0, Default::default())
                .await
                .unwrap()
                .total_count,
            2000
        );
        assert_eq!(
            taxonomy::list_person_page_fast(&capture, &[archive], false, 0, 0, Default::default())
                .await
                .unwrap()
                .total_count,
            2500
        );
    })
    .await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn person_counts_distinguish_identities_and_names_across_visible_libraries() {
    with_isolated_person_planner_db(|pool, _| async move {
        let lib_a = insert_test_library(&pool, "A", "movies").await;
        let lib_b = insert_test_library(&pool, "B", "movies").await;
        let mut a = empty_media_insert("First".into(), "Movie", lib_a);
        a.people = json!([{"Id":"first", "Name":"Shared Name"}]);
        items::insert(&pool, &a).await.unwrap();
        let mut b = empty_media_insert("Second".into(), "Movie", lib_b);
        let ikey_b1 = "other";
        b.people = json!([{"Id":ikey_b1, "Name":"Shared Name"}, {"Id":"unique","Name":"B Actor"}]);
        items::insert(&pool, &b).await.unwrap();
        for (visible, expected) in [(vec![lib_a], 1), (vec![lib_b], 2), (vec![lib_a, lib_b], 3)] {
            assert_eq!(
                taxonomy::list_person_page_fast(&pool, &visible, false, 0, 0, Default::default())
                    .await
                    .unwrap()
                    .total_count,
                expected
            );
        }
        let (_, people_total_both) = emby_db::repo::people::people_page(
            &pool,
            &[lib_a, lib_b],
            emby_db::repo::VisibilityPolicy::default(),
            None,
            None,
            true,
            false,
            false,
            false,
            0,
            10,
            true,
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            people_total_both, 3,
            "identity-keyed people_page count must return 3 distinct identities"
        );

        // Renaming one of the two people leaves the identity count unchanged.
        sqlx::query("UPDATE people SET name = 'Renamed Distinct Actor' WHERE identity_key = $1")
            .bind(ikey_b1)
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(
            emby_db::repo::taxonomy::list_person_page_fast(
                &pool,
                &[lib_a, lib_b],
                false,
                0,
                0,
                Default::default(),
            )
            .await
            .unwrap()
            .total_count,
            3
        );
    })
    .await;
}
