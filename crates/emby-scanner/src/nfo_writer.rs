//! NFO file writer for local XML metadata.
//!
//! Writes alongside media files when SaveLocalMetadata is enabled.

use std::fmt::Write as FmtWrite;
use std::path::Path;

use crate::error::{ScannerError, ScannerResult};

use emby_core::metadata_fields::PROVIDERS;

mod patch;

/// Metadata to write into an NFO file.
#[derive(Debug, Clone, Default)]
pub struct NfoWriteData {
    pub item_type: String, // "movie" | "tvshow" | "episodedetails"
    pub title: Option<String>,
    pub original_title: Option<String>,
    pub sort_title: Option<String>,
    pub year: Option<i32>,
    pub plot: Option<String>,
    pub tagline: Option<String>,
    pub rating: Option<f32>,
    pub mpaa: Option<String>,
    pub runtime: Option<i32>,
    pub genres: Vec<String>,
    pub tags: Vec<String>,
    pub studios: Vec<String>,
    pub countries: Vec<String>,
    pub collection_name: Option<String>,
    pub collection_tmdb_id: Option<String>,
    pub directors: Vec<String>,
    pub writers: Vec<String>,
    pub actors: Vec<NfoWriteActor>,
    pub premiered: Option<String>,
    pub status: Option<String>,
    pub tmdb_id: Option<String>,
    pub imdb_id: Option<String>,
    pub tvdb_id: Option<String>,
    pub bangumi_id: Option<String>,
    pub season: Option<i32>,
    pub episode: Option<i32>,
}

pub use crate::nfo::NfoActor as NfoWriteActor;

/// Write NFO data to a file path.
///
/// Serializes the read-patch-publish cycle under a single canonical sidecar
/// path lock in two phases:
/// 1. Phase 1 performs a bounded async read (`nfo::read_xml`, 15s timeout) and
///    XML patch computation while holding the async path lock, remaining
///    cancelable before any disk write and returning immediately without
///    spawning a blocking write if the file is preserved or unchanged.
/// 2. Phase 2 hands the held path lock into an owned blocking publish task
///    (`sidecar::publish_with_held_lock`) holding the lock and `TempFileGuard`
///    until OS rename completes.
///
/// Never overwrites an existing `.nfo` file that has non-whitespace content if
/// XML patching fails (e.g. URL-only IMDb `.nfo`, hybrid XML + trailing URL,
/// or multi-root `<episodedetails>`) or if reading the existing file fails with
/// any error other than `NotFound`.
pub async fn write_nfo(path: &Path, data: &NfoWriteData) -> ScannerResult<()> {
    write_nfo_with_read(path, data, crate::nfo::read_xml(path)).await
}

/// Write or patch `path` using a [`crate::sidecar::SidecarPathLock`] already
/// acquired by the caller (e.g. so database snapshot verification and disk
/// publication share one atomic sidecar path ownership window).
pub async fn write_nfo_with_held_lock(
    lock: crate::sidecar::SidecarPathLock,
    path: &Path,
    data: &NfoWriteData,
) -> ScannerResult<()> {
    write_nfo_locked_with_read(lock, path, data, crate::nfo::read_xml(path)).await
}

async fn write_nfo_with_read(
    path: &Path,
    data: &NfoWriteData,
    read_existing: impl std::future::Future<Output = ScannerResult<String>>,
) -> ScannerResult<()> {
    let lock = crate::sidecar::lock_sidecar_path(path).await?;
    write_nfo_locked_with_read(lock, path, data, read_existing).await
}

async fn write_nfo_locked_with_read(
    lock: crate::sidecar::SidecarPathLock,
    path: &Path,
    data: &NfoWriteData,
    read_existing: impl std::future::Future<Output = ScannerResult<String>>,
) -> ScannerResult<()> {
    let existing = match read_existing.await {
        Ok(xml) => Some(xml),
        Err(ScannerError::IoError(error)) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error @ ScannerError::IoError(_)) => return Err(error),
        Err(error) => {
            tracing::warn!(
                path = %path.display(),
                %error,
                "Preserving existing NFO file without overwriting because it could not be read as UTF-8 XML"
            );
            return Ok(());
        }
    };
    let Some(xml) = resolve_nfo_write_xml(data, existing.as_deref()) else {
        tracing::warn!(
            path = %path.display(),
            "Preserving existing non-empty NFO file without overwriting because XML patching is not applicable"
        );
        return Ok(());
    };
    if existing.as_deref() == Some(xml.as_str()) {
        return Ok(());
    }
    if let Err(error) = crate::sidecar::publish_with_held_lock(
        lock,
        path,
        xml.into_bytes(),
        crate::sidecar::PublishMode::Replace,
    )
    .await
    {
        return Err(ScannerError::IoError(std::io::Error::new(
            error.kind(),
            format!("Cannot atomically write NFO {}: {error}", path.display()),
        )));
    }
    tracing::debug!("Wrote NFO: {}", path.display());
    Ok(())
}

fn resolve_nfo_write_xml(data: &NfoWriteData, existing_xml: Option<&str>) -> Option<String> {
    let generated = build_nfo_xml(data);
    match existing_xml {
        None => Some(generated),
        Some(existing) if existing.trim_start_matches('\u{FEFF}').trim().is_empty() => {
            Some(generated)
        }
        Some(existing) => patch::apply(existing, &generated),
    }
}

/// Determine the NFO path for a media file.
/// e.g. /media/Movie (2008).mkv → /media/Movie (2008).nfo
pub fn nfo_path_for_media(media_path: &Path) -> std::path::PathBuf {
    media_path.with_extension("nfo")
}

/// Determine the canonical NFO path for any media item type:
/// - `Series` folder -> `<dir>/tvshow.nfo`
/// - `Season` folder -> `<dir>/season.nfo`
/// - File-backed items (`Movie`, `Episode`, `Video`, ...) -> `<stem>.nfo`
pub fn nfo_path_for_media_item(media_path: &Path, item_type: &str) -> std::path::PathBuf {
    if item_type.eq_ignore_ascii_case("Series") {
        media_path.join("tvshow.nfo")
    } else if item_type.eq_ignore_ascii_case("Season") {
        media_path.join("season.nfo")
    } else {
        nfo_path_for_media(media_path)
    }
}

/// Build the NFO XML string.
fn build_nfo_xml(data: &NfoWriteData) -> String {
    let root = match data.item_type.trim().to_ascii_lowercase().as_str() {
        "tvshow" | "series" => "tvshow",
        "season" => "season",
        "episodedetails" | "episode" => "episodedetails",
        _ => "movie",
    };

    let mut xml = String::new();
    xml.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>\n");
    let _ = writeln!(xml, "<{root}>");

    write_opt_tag(&mut xml, "title", data.title.as_deref());
    write_opt_tag(&mut xml, "originaltitle", data.original_title.as_deref());
    write_opt_tag(&mut xml, "sorttitle", data.sort_title.as_deref());
    write_opt_tag(
        &mut xml,
        "year",
        data.year.map(|y| y.to_string()).as_deref(),
    );
    write_opt_tag(&mut xml, "plot", data.plot.as_deref());
    write_opt_tag(&mut xml, "tagline", data.tagline.as_deref());
    write_opt_tag(
        &mut xml,
        "rating",
        data.rating.map(|r| format!("{:.1}", r)).as_deref(),
    );
    write_opt_tag(&mut xml, "mpaa", data.mpaa.as_deref());
    write_opt_tag(
        &mut xml,
        "runtime",
        data.runtime.map(|r| r.to_string()).as_deref(),
    );
    write_opt_tag(&mut xml, "premiered", data.premiered.as_deref());
    write_opt_tag(&mut xml, "status", data.status.as_deref());

    for provider in PROVIDERS {
        let value = match provider.key {
            "Tmdb" => &data.tmdb_id,
            "Imdb" => &data.imdb_id,
            "Tvdb" => &data.tvdb_id,
            "Bangumi" => &data.bangumi_id,
            _ => continue,
        };
        write_opt_tag(&mut xml, provider.tag, value.as_deref());
    }

    // Episode-specific
    write_opt_tag(
        &mut xml,
        "season",
        data.season.map(|s| s.to_string()).as_deref(),
    );
    write_opt_tag(
        &mut xml,
        "episode",
        data.episode.map(|e| e.to_string()).as_deref(),
    );

    // Arrays
    for genre in &data.genres {
        let _ = writeln!(xml, "  <genre>{}</genre>", escape_xml(genre));
    }
    for tag in &data.tags {
        let _ = writeln!(xml, "  <tag>{}</tag>", escape_xml(tag));
    }
    for studio in &data.studios {
        let _ = writeln!(xml, "  <studio>{}</studio>", escape_xml(studio));
    }
    for country in &data.countries {
        write_opt_tag(&mut xml, "country", Some(country));
    }
    if data.collection_name.is_some() || data.collection_tmdb_id.is_some() {
        xml.push_str("  <set>\n");
        write_opt_tag(&mut xml, "name", data.collection_name.as_deref());
        write_opt_tag(&mut xml, "tmdbid", data.collection_tmdb_id.as_deref());
        xml.push_str("  </set>\n");
    }
    for director in &data.directors {
        let _ = writeln!(xml, "  <director>{}</director>", escape_xml(director));
    }
    for writer in &data.writers {
        let _ = writeln!(xml, "  <credits>{}</credits>", escape_xml(writer));
    }

    // Actors
    for actor in &data.actors {
        xml.push_str("  <actor>\n");
        let _ = writeln!(xml, "    <name>{}</name>", escape_xml(&actor.name));
        if let Some(ref role) = actor.role {
            let _ = writeln!(xml, "    <role>{}</role>", escape_xml(role));
        }
        if let Some(order) = actor.order {
            let _ = writeln!(xml, "    <order>{order}</order>");
        }
        for provider in PROVIDERS {
            let tag = provider.tag;
            if let Some(id) = actor.provider_ids.get(provider.key) {
                let _ = writeln!(xml, "    <{tag}>{}</{tag}>", escape_xml(id));
            }
        }
        if let Some(thumb) = &actor.thumb {
            let _ = writeln!(xml, "    <thumb>{}</thumb>", escape_xml(thumb));
        }
        xml.push_str("  </actor>\n");
    }

    let _ = writeln!(xml, "</{root}>");
    xml
}

fn write_opt_tag(xml: &mut String, tag: &str, value: Option<&str>) {
    if let Some(v) = value
        && !v.is_empty()
    {
        let _ = writeln!(xml, "  <{tag}>{}</{tag}>", escape_xml(v));
    }
}

fn escape_xml(s: &str) -> String {
    s.chars()
        .filter(|character| matches!(character, '\t' | '\n' | '\r') || (*character as u32) >= 0x20)
        .collect::<String>()
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeated_patch_preserves_extensions_comments_and_actor_details() -> ScannerResult<()> {
        let existing = r#"<?xml version="1.0"?>
<!--before--><movie custom="keep">
  <title>Old</title><genre>Old</genre><genre>Extra</genre>
  <plot>Protected</plot>
  <fileinfo><streamdetails><title>Keep</title></streamdetails></fileinfo>
  <ratings><rating name="custom"><value>7.7</value></rating></ratings>
  <set><name>Collection</name><tmdbid>99</tmdbid></set>
  <fanart><thumb>background</thumb></fanart><thumb aspect="poster">poster</thumb>
  <dateadded>2020-03-01</dateadded><lockdata>false</lockdata>
  <lockedfields>Overview|Tags</lockedfields>
  <uniqueid type="custom" default="true">abc</uniqueid>
  <!--actors--><actor person="1"><name>Pat</name><role>Old</role><tmdbid>42</tmdbid><thumb>local</thumb><!--note--><custom/></actor>
</movie><!--after-->"#;
        let data = NfoWriteData {
            title: Some("Tom & Jerry".into()),
            plot: Some("Incoming".into()),
            year: Some(2020),
            tags: vec!["hidden".into()],
            genres: vec!["Drama".into()],
            collection_name: Some("Other".into()),
            actors: vec![
                NfoWriteActor {
                    name: "Pat".into(),
                    role: Some("New".into()),
                    order: Some(1),
                    thumb: Some("remote".into()),
                    provider_ids: [("Tmdb".into(), "42".into()), ("Imdb".into(), "nm8".into())]
                        .into(),
                },
                NfoWriteActor {
                    name: "Kim".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let xml = resolve_nfo_write_xml(&data, Some(existing)).unwrap();
        for part in [
            r#"<!--before--><movie custom="keep">"#,
            "<plot>Protected</plot>",
            "<fileinfo><streamdetails><title>Keep</title></streamdetails></fileinfo>",
            r#"<ratings><rating name="custom"><value>7.7</value></rating></ratings>"#,
            "<set><name>Collection</name><tmdbid>99</tmdbid></set>",
            r#"<fanart><thumb>background</thumb></fanart><thumb aspect="poster">poster</thumb>"#,
            "<dateadded>2020-03-01</dateadded><lockdata>false</lockdata>",
            "<lockedfields>Overview|Tags</lockedfields>",
            r#"<uniqueid type="custom" default="true">abc</uniqueid>"#,
            r#"<!--actors--><actor person="1">"#,
            "<tmdbid>42</tmdbid><thumb>local</thumb><!--note--><custom/>",
            "</movie><!--after-->",
        ] {
            assert!(xml.contains(part), "lost {part} in {xml}");
        }
        let result = crate::nfo::parse_str(&xml)?;
        assert_eq!(result.title.as_deref(), Some("Tom & Jerry"));
        assert_eq!(result.year, Some(2020));
        assert_eq!(result.genres, ["Drama"]);
        assert!(result.tags.is_empty());
        assert_eq!(result.actors.len(), 2);
        assert_eq!(result.actors[0].role.as_deref(), Some("New"));
        assert_eq!(result.actors[0].provider_ids["Imdb"], "nm8");
        assert_eq!(Some(xml.clone()), resolve_nfo_write_xml(&data, Some(&xml)));
        Ok(())
    }

    #[test]
    fn locked_root_and_unset_fields_are_preserved() {
        let data = NfoWriteData {
            title: Some("New".into()),
            ..Default::default()
        };
        let locked = "<movie><lockdata>1</lockdata><title>Old</title></movie>";
        assert_eq!(
            resolve_nfo_write_xml(&data, Some(locked)).as_deref(),
            Some(locked)
        );
        let xml = resolve_nfo_write_xml(
            &data,
            Some("<movie><title/><plot>Keep</plot><extra/></movie>"),
        )
        .unwrap();
        assert_eq!(
            xml,
            "<movie><title>New</title><plot>Keep</plot><extra/></movie>"
        );
        let empty = resolve_nfo_write_xml(&data, Some("<movie id='1'/>")).unwrap();
        assert!(empty.starts_with("<movie id='1'>"));
        assert!(empty.ends_with("<title>New</title></movie>"));
    }

    #[test]
    fn invalid_xml_is_rejected_and_absent_or_blank_xml_is_generated() {
        let data = NfoWriteData {
            title: Some("Fresh".into()),
            ..Default::default()
        };
        let expected = build_nfo_xml(&data);
        for blank in [None, Some(""), Some("   \n\t "), Some("\u{FEFF}  ")] {
            assert_eq!(
                resolve_nfo_write_xml(&data, blank).as_deref(),
                Some(expected.as_str())
            );
        }
        for invalid in [
            "not XML",
            "<movie>",
            "<movie></wrong>",
            "<movie/><movie/>",
            "<movie><title>truncated",
        ] {
            assert_eq!(resolve_nfo_write_xml(&data, Some(invalid)), None);
        }
    }

    #[tokio::test]
    async fn async_writer_patches_existing_xml() -> ScannerResult<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("movie.nfo");
        tokio::fs::write(
            &path,
            "<movie><!--note--><title>Old</title><vendor/></movie>",
        )
        .await?;
        let data = NfoWriteData {
            title: Some("New".into()),
            ..Default::default()
        };
        write_nfo(&path, &data).await?;
        assert_eq!(
            tokio::fs::read_to_string(&path).await?,
            "<movie><!--note--><title>New</title><vendor/></movie>"
        );
        Ok(())
    }

    #[test]
    fn build_movie_nfo() {
        let data = NfoWriteData {
            item_type: "movie".into(),
            title: Some("Big Buck Bunny".into()),
            year: Some(2008),
            plot: Some("A large, gentle rabbit...".into()),
            genres: vec!["Animation".into(), "Comedy".into()],
            tmdb_id: Some("10378".into()),
            ..Default::default()
        };
        let xml = build_nfo_xml(&data);
        assert!(xml.contains("<movie>"));
        assert!(xml.contains("<title>Big Buck Bunny</title>"));
        assert!(xml.contains("<year>2008</year>"));
        assert!(xml.contains("<genre>Animation</genre>"));
        assert!(xml.contains("<tmdbid>10378</tmdbid>"));
        assert!(xml.contains("</movie>"));
    }

    #[test]
    fn escape_special_chars() {
        let data = NfoWriteData {
            item_type: "movie".into(),
            title: Some("Tom & Jerry <Classic>".into()),
            ..Default::default()
        };
        let xml = build_nfo_xml(&data);
        assert!(xml.contains("Tom &amp; Jerry &lt;Classic&gt;"));
    }

    #[test]
    fn strips_xml_control_characters() {
        let data = NfoWriteData {
            item_type: "movie".into(),
            title: Some("Before\u{0001}After".into()),
            ..Default::default()
        };
        let xml = build_nfo_xml(&data);
        assert!(xml.contains("BeforeAfter"));
        assert!(!xml.contains('\u{0001}'));
    }

    #[test]
    fn tvshow_root_element() {
        let data = NfoWriteData {
            item_type: "tvshow".into(),
            ..Default::default()
        };
        let xml = build_nfo_xml(&data);
        assert!(xml.contains("<tvshow>"));
        assert!(xml.contains("</tvshow>"));
    }

    #[tokio::test]
    async fn writes_nfo_via_an_atomic_same_directory_replace() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("movie.nfo");
        tokio::fs::write(&path, b"<movie><title>Old</title></movie>")
            .await
            .unwrap();

        write_nfo(
            &path,
            &NfoWriteData {
                item_type: "movie".into(),
                title: Some("Replacement".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let content = tokio::fs::read_to_string(&path).await.unwrap();
        assert!(content.contains("<title>Replacement</title>"));
        let entries = std::fs::read_dir(directory.path()).unwrap().count();
        assert_eq!(entries, 1);
    }

    #[test]
    fn season_root_element_uses_season_tag() {
        let data = NfoWriteData {
            item_type: "season".into(),
            title: Some("Season 1".into()),
            ..Default::default()
        };
        let xml = build_nfo_xml(&data);
        assert!(
            xml.contains("<season>"),
            "Expected <season> root, got: {xml}"
        );
        assert!(xml.contains("</season>"));
    }

    #[test]
    fn root_element_matches_emby_item_types_case_insensitively() {
        for (item_type, expected_tag) in [
            ("Series", "tvshow"),
            ("TVShow", "tvshow"),
            ("Season", "season"),
            ("Episode", "episodedetails"),
            ("EpisodeDetails", "episodedetails"),
            ("Movie", "movie"),
        ] {
            let xml = build_nfo_xml(&NfoWriteData {
                item_type: item_type.into(),
                title: Some("Sample".into()),
                ..Default::default()
            });
            assert!(
                xml.contains(&format!("<{expected_tag}>"))
                    && xml.contains(&format!("</{expected_tag}>")),
                "item_type={item_type} should emit <{expected_tag}>, got:\n{xml}"
            );
        }
    }

    #[test]
    fn writes_and_patches_bangumi_id_respecting_locks_and_actor_ids() -> ScannerResult<()> {
        let data = NfoWriteData {
            item_type: "tvshow".into(),
            title: Some("葬送的芙莉莲".into()),
            bangumi_id: Some("400602".into()),
            actors: vec![NfoWriteActor {
                name: "種﨑敦美".into(),
                role: Some("フリーレン".into()),
                provider_ids: [("Bangumi".into(), "7575".into())].into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let xml = build_nfo_xml(&data);
        assert!(xml.contains("<bangumiid>400602</bangumiid>"));
        let parsed = crate::nfo::parse_str(&xml)?;
        assert_eq!(parsed.provider_ids["Bangumi"], "400602");
        assert_eq!(parsed.actors[0].provider_ids["Bangumi"], "7575");

        // Unlocked patch replaces existing top-level <bangumiid> while preserving actor <bangumiid>
        let existing = r#"<tvshow>
  <title>旧标题</title>
  <bangumiid>100001</bangumiid>
  <actor><name>種﨑敦美</name><role>旧角色</role><bangumiid>7575</bangumiid></actor>
</tvshow>"#;
        let patched = resolve_nfo_write_xml(&data, Some(existing)).unwrap();
        let parsed_patched = crate::nfo::parse_str(&patched)?;
        assert_eq!(parsed_patched.provider_ids["Bangumi"], "400602");
        assert_eq!(parsed_patched.actors[0].role.as_deref(), Some("フリーレン"));
        assert_eq!(parsed_patched.actors[0].provider_ids["Bangumi"], "7575");

        // Locked ProviderIds preserves existing <bangumiid>
        let locked = "<tvshow><lockedfields>ProviderIds</lockedfields><bangumiid>100001</bangumiid></tvshow>";
        let patched_locked = resolve_nfo_write_xml(&data, Some(locked)).unwrap();
        assert!(patched_locked.contains("<bangumiid>100001</bangumiid>"));
        assert!(!patched_locked.contains("<bangumiid>400602</bangumiid>"));
        Ok(())
    }

    #[test]
    fn utf8_bom_nfo_patch_preserves_lockedfields_fileinfo_and_custom_tags() -> ScannerResult<()> {
        let bom_existing = "\u{FEFF}<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
<movie>\n  \
  <title>Old Windows Title</title>\n  \
  <plot>Locked Plot</plot>\n  \
  <lockedfields>Overview</lockedfields>\n  \
  <fileinfo><streamdetails><video><codec>hevc</codec></video></streamdetails></fileinfo>\n  \
  <custom_vendor_tag attr=\"1\">preserve-me</custom_vendor_tag>\n\
</movie>";
        let data = NfoWriteData {
            item_type: "movie".into(),
            title: Some("Patched Title".into()),
            plot: Some("Should Not Overwrite Locked Plot".into()),
            tmdb_id: Some("27205".into()),
            ..Default::default()
        };
        let patched = resolve_nfo_write_xml(&data, Some(bom_existing)).unwrap();
        assert!(!patched.starts_with('\u{FEFF}'));
        assert!(patched.contains("<lockedfields>Overview</lockedfields>"));
        assert!(patched.contains(
            "<fileinfo><streamdetails><video><codec>hevc</codec></video></streamdetails></fileinfo>"
        ));
        assert!(patched.contains(r#"<custom_vendor_tag attr="1">preserve-me</custom_vendor_tag>"#));
        assert!(patched.contains("<plot>Locked Plot</plot>"));

        let reparsed = crate::nfo::parse_str(&patched)?;
        assert_eq!(reparsed.title.as_deref(), Some("Patched Title"));
        assert_eq!(reparsed.plot.as_deref(), Some("Locked Plot"));
        assert_eq!(
            reparsed.provider_ids.get("Tmdb").map(String::as_str),
            Some("27205")
        );

        // Locked BOM NFO returns exact original content untouched
        let locked_bom = "\u{FEFF}<movie><lockdata>true</lockdata><title>Keep</title></movie>";
        assert_eq!(
            resolve_nfo_write_xml(&data, Some(locked_bom)).as_deref(),
            Some(locked_bom)
        );
        Ok(())
    }

    #[test]
    fn reidentify_removes_stale_managed_uniqueids_and_replaces_old_cast() -> ScannerResult<()> {
        let movie_a = r#"<?xml version="1.0" encoding="UTF-8"?>
<movie>
  <title>The Dark Knight</title>
  <tmdbid>155</tmdbid>
  <imdbid>tt0468569</imdbid>
  <tvdbid>81189</tvdbid>
  <uniqueid type="tmdb" default="true">155</uniqueid>
  <uniqueid type="imdb">tt0468569</uniqueid>
  <uniqueid type="tvdb">81189</uniqueid>
  <uniqueid type="bangumi">12345</uniqueid>
  <uniqueid type="custom">keep-custom-id</uniqueid>
  <actor>
    <name>Christian Bale</name>
    <role>Bruce Wayne</role>
  </actor>
  <actor custom="caine">
    <name>Michael Caine</name>
    <role>Alfred</role>
    <tmdbid>3895</tmdbid>
    <thumb>local-caine.jpg</thumb>
  </actor>
  <actor>
    <name>Heath Ledger</name>
    <role>Joker</role>
  </actor>
  <fileinfo><streamdetails><video><codec>h264</codec></video></streamdetails></fileinfo>
</movie>"#;

        let movie_b = NfoWriteData {
            item_type: "movie".into(),
            title: Some("Inception".into()),
            tmdb_id: Some("27205".into()),
            imdb_id: Some("tt1375666".into()),
            tvdb_id: None,
            bangumi_id: None,
            actors: vec![
                NfoWriteActor {
                    name: "Leonardo DiCaprio".into(),
                    role: Some("Cobb".into()),
                    order: Some(0),
                    ..Default::default()
                },
                NfoWriteActor {
                    name: "Michael Caine".into(),
                    role: Some("Miles".into()),
                    order: Some(1),
                    provider_ids: [("Tmdb".into(), "3895".into())].into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        let patched = resolve_nfo_write_xml(&movie_b, Some(movie_a)).unwrap();
        assert!(patched.contains(r#"<uniqueid type="custom">keep-custom-id</uniqueid>"#));
        assert!(
            patched.contains(r#"<actor custom="caine">"#)
                && patched.contains("<thumb>local-caine.jpg</thumb>"),
            "shared actor across Movie A and Movie B should keep custom XML extensions: {patched}"
        );
        assert!(!patched.contains("Christian Bale"), "{patched}");
        assert!(!patched.contains("Heath Ledger"), "{patched}");
        assert!(!patched.contains(">155<"), "{patched}");
        assert!(!patched.contains("tt0468569"), "{patched}");
        assert!(!patched.contains("81189"), "{patched}");

        let reparsed = crate::nfo::parse_str(&patched)?;
        assert_eq!(reparsed.title.as_deref(), Some("Inception"));
        assert_eq!(
            reparsed.provider_ids.get("Tmdb").map(String::as_str),
            Some("27205")
        );
        assert_eq!(
            reparsed.provider_ids.get("Imdb").map(String::as_str),
            Some("tt1375666")
        );
        assert!(!reparsed.provider_ids.contains_key("Tvdb"));
        assert!(!reparsed.provider_ids.contains_key("Bangumi"));

        let actor_names: Vec<&str> = reparsed.actors.iter().map(|a| a.name.as_str()).collect();
        assert_eq!(actor_names, vec!["Michael Caine", "Leonardo DiCaprio"]);
        assert_eq!(reparsed.actors[0].role.as_deref(), Some("Miles"));
        Ok(())
    }

    #[tokio::test]
    async fn write_nfo_preserves_existing_url_only_and_unpatchable_nfos() -> ScannerResult<()> {
        let dir = tempfile::tempdir()?;
        let data = NfoWriteData {
            item_type: "movie".into(),
            title: Some("The Matrix".into()),
            year: Some(1999),
            imdb_id: Some("tt0133093".into()),
            ..Default::default()
        };

        // 1. Existing URL-only IMDb NFO must remain untouched byte-for-byte.
        let url_nfo_path = dir.path().join("url_only.nfo");
        let url_only = "https://www.imdb.com/title/tt0133093/\n";
        tokio::fs::write(&url_nfo_path, url_only).await?;
        write_nfo(&url_nfo_path, &data).await?;
        assert_eq!(tokio::fs::read_to_string(&url_nfo_path).await?, url_only);

        // 2. Existing hybrid XML + trailing URL NFO must remain untouched.
        let hybrid_path = dir.path().join("hybrid.nfo");
        let hybrid =
            "<movie><title>Original</title></movie>\nhttps://www.imdb.com/title/tt0133093/\n";
        tokio::fs::write(&hybrid_path, hybrid).await?;
        write_nfo(&hybrid_path, &data).await?;
        assert_eq!(tokio::fs::read_to_string(&hybrid_path).await?, hybrid);

        // 3. Existing non-UTF-8 NFO must remain untouched without failing.
        let raw_path = dir.path().join("latin1.nfo");
        let non_utf8: &[u8] = b"\xff\xfehttps://www.imdb.com/title/tt0133093/\n";
        tokio::fs::write(&raw_path, non_utf8).await?;
        write_nfo(&raw_path, &data).await?;
        assert_eq!(tokio::fs::read(&raw_path).await?, non_utf8);

        // 4. Empty or whitespace-only existing NFO is populated with generated XML.
        let blank_path = dir.path().join("blank.nfo");
        tokio::fs::write(&blank_path, "\u{FEFF}   \n\t  ").await?;
        write_nfo(&blank_path, &data).await?;
        let generated = tokio::fs::read_to_string(&blank_path).await?;
        assert!(generated.contains("<title>The Matrix</title>"));
        assert!(generated.contains("<imdbid>tt0133093</imdbid>"));

        Ok(())
    }

    #[tokio::test]
    async fn write_nfo_preserves_multi_root_episodedetails_without_truncating() -> ScannerResult<()>
    {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("S01E01E02.nfo");
        let multi = "<episodedetails><title>Ep 1</title><episode>1</episode></episodedetails>\n\
                     <episodedetails><title>Ep 2</title><episode>2</episode></episodedetails>\n";
        tokio::fs::write(&path, multi).await?;

        let data = NfoWriteData {
            item_type: "episodedetails".into(),
            title: Some("Overwritten".into()),
            episode: Some(1),
            ..Default::default()
        };
        write_nfo(&path, &data).await?;
        assert_eq!(
            tokio::fs::read_to_string(&path).await?,
            multi,
            "multi-root episodedetails file on disk must never be truncated or overwritten"
        );
        Ok(())
    }

    #[test]
    fn patch_nfo_aligns_alias_priority_preserves_outline_and_dedups_writers() -> ScannerResult<()> {
        let existing = r#"<?xml version="1.0" encoding="UTF-8"?>
<movie>
  <title>Old</title>
  <outline>User custom short outline</outline>
  <certification>US:PG</certification>
  <releasedate>2019-05-01</releasedate>
  <writer>Old Writer</writer>
  <custom_keep attr="x">stay</custom_keep>
</movie>"#;
        let data = NfoWriteData {
            item_type: "movie".into(),
            title: Some("New".into()),
            plot: Some("Updated full plot".into()),
            mpaa: Some("PG-13".into()),
            premiered: Some("2020-06-15".into()),
            writers: vec!["Jonathan Nolan".into()],
            ..Default::default()
        };
        let patched = resolve_nfo_write_xml(&data, Some(existing)).unwrap();
        assert!(patched.contains("<outline>User custom short outline</outline>"));
        assert!(patched.contains(r#"<custom_keep attr="x">stay</custom_keep>"#));
        assert!(patched.contains("<credits>Jonathan Nolan</credits>"));
        assert!(!patched.contains("<writer>Old Writer</writer>"));

        let reparsed = crate::nfo::parse_str(&patched)?;
        assert_eq!(reparsed.plot.as_deref(), Some("Updated full plot"));
        assert_eq!(reparsed.mpaa.as_deref(), Some("PG-13"));
        assert_eq!(reparsed.premiered.as_deref(), Some("2020-06-15"));
        assert_eq!(reparsed.writers, vec!["Jonathan Nolan"]);
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_write_nfo_on_same_path_serializes_without_deadlock_or_corruption()
    -> ScannerResult<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("concurrent.nfo");
        tokio::fs::write(&path, "<movie><custom>preserve</custom></movie>").await?;

        let update_title = NfoWriteData {
            item_type: "movie".into(),
            title: Some("Serialized Title".into()),
            ..Default::default()
        };
        let update_tagline = NfoWriteData {
            item_type: "movie".into(),
            tagline: Some("Serialized Tagline".into()),
            ..Default::default()
        };
        let (r1, r2) = tokio::join!(
            write_nfo(&path, &update_title),
            write_nfo(&path, &update_tagline),
        );
        r1?;
        r2?;

        let final_xml = tokio::fs::read_to_string(&path).await?;
        assert!(final_xml.contains("<custom>preserve</custom>"));
        let parsed = crate::nfo::parse_str(&final_xml)?;
        assert_eq!(parsed.title.as_deref(), Some("Serialized Title"));
        assert_eq!(parsed.tagline.as_deref(), Some("Serialized Tagline"));
        Ok(())
    }

    #[tokio::test]
    async fn write_nfo_phase1_cancellation_and_noop_release_lock_without_writing()
    -> ScannerResult<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("phase1.nfo");
        let original = "<movie><title>Original</title></movie>";
        tokio::fs::write(&path, original).await?;
        let data = NfoWriteData {
            item_type: "movie".into(),
            title: Some("Updated".into()),
            ..Default::default()
        };

        // 1. Cancelling during Phase 1 (async read before disk write) releases the
        //    path lock immediately and leaves the file untouched with zero temp files.
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let path_for_cancel = path.clone();
        let data_for_cancel = data.clone();
        let task = tokio::spawn(async move {
            write_nfo_with_read(&path_for_cancel, &data_for_cancel, async move {
                let _ = entered_tx.send(());
                std::future::pending::<ScannerResult<String>>().await
            })
            .await
        });
        entered_rx.await.expect("entered phase-1 async read");
        task.abort();
        let _ = task.await;

        assert_eq!(tokio::fs::read_to_string(&path).await?, original);
        assert_eq!(std::fs::read_dir(dir.path())?.count(), 1);
        // Lock must have been released cleanly so a follow-up write succeeds immediately.
        write_nfo(&path, &data).await?;
        assert!(
            tokio::fs::read_to_string(&path)
                .await?
                .contains("<title>Updated</title>")
        );

        // 2. Unchanged content drops lock without spawning a write or registering self-write.
        let noop_path = dir.path().join("unchanged.nfo");
        let locked_xml = "<movie><lockdata>true</lockdata><title>Keep</title></movie>";
        tokio::fs::write(&noop_path, locked_xml).await?;
        write_nfo(&noop_path, &data).await?;
        assert!(!crate::has_recent_linlang_self_write_candidate(&noop_path));
        Ok(())
    }

    #[tokio::test]
    async fn write_nfo_phase1_timeout_fails_with_timed_out_and_releases_lock() -> ScannerResult<()>
    {
        let dir = tempfile::tempdir()?;
        let timeout_path = dir.path().join("timeout.nfo");
        let original = "<movie><title>Original</title></movie>";
        tokio::fs::write(&timeout_path, original).await?;
        let data = NfoWriteData {
            item_type: "movie".into(),
            title: Some("Updated".into()),
            ..Default::default()
        };

        let err = write_nfo_with_read(&timeout_path, &data, async {
            crate::scanner::traversal_io(
                std::time::Duration::from_millis(5),
                std::future::pending::<std::io::Result<String>>(),
            )
            .await
            .map_err(ScannerError::IoError)
        })
        .await
        .unwrap_err();

        assert!(
            matches!(&err, ScannerError::IoError(io) if io.kind() == std::io::ErrorKind::TimedOut),
            "expected TimedOut, got {err:?}"
        );
        assert_eq!(tokio::fs::read_to_string(&timeout_path).await?, original);
        // Lock must have been released cleanly after Phase 1 timeout.
        write_nfo(&timeout_path, &data).await?;
        assert!(
            tokio::fs::read_to_string(&timeout_path)
                .await?
                .contains("<title>Updated</title>")
        );
        Ok(())
    }
}
