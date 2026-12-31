//! Shared metadata field names, provider identities and lock equivalence.
//! Parsing, persistence and merge policy stay with their respective callers.

pub struct ProviderTag {
    pub key: &'static str,
    pub tag: &'static str,
    aliases: &'static [&'static str],
    unique_ids: &'static [&'static str],
}

impl ProviderTag {
    pub fn matches_tag(&self, tag: &str) -> bool {
        self.tag == tag || self.aliases.contains(&tag)
    }
}

pub const PROVIDERS: &[ProviderTag] = &[
    ProviderTag {
        key: "Tmdb",
        tag: "tmdbid",
        aliases: &["tmdb"],
        unique_ids: &["tmdb", "themoviedb"],
    },
    ProviderTag {
        key: "Imdb",
        tag: "imdbid",
        aliases: &["imdb"],
        unique_ids: &["imdb"],
    },
    ProviderTag {
        key: "Tvdb",
        tag: "tvdbid",
        aliases: &["tvdb"],
        unique_ids: &["tvdb", "thetvdb"],
    },
    ProviderTag {
        key: "Bangumi",
        tag: "bangumiid",
        aliases: &["bangumi", "bgmid", "bgm"],
        unique_ids: &["bangumi", "bgm", "bgm.tv"],
    },
];

pub fn managed_tags() -> impl Iterator<Item = &'static str> {
    PROVIDERS
        .iter()
        .flat_map(|p| std::iter::once(p.tag).chain(p.aliases.iter().copied()))
}

pub fn managed_provider(id: &str) -> Option<&'static ProviderTag> {
    PROVIDERS.iter().find(|p| {
        p.unique_ids
            .iter()
            .any(|name| id.eq_ignore_ascii_case(name))
    })
}

/// Compare XML tag names and the equivalent API lock names.
pub fn field_locked(fields: &[String], field: &str) -> bool {
    fn key(name: &str) -> &str {
        match name {
            "title" => "name",
            "sorttitle" | "forcedsortname" => "sortname",
            "taglines" => "tagline",
            "runtimeticks" => "runtime",
            "plot" | "outline" | "description" => "overview",
            "year" => "productionyear",
            "premiered" | "aired" | "releasedate" => "premieredate",
            "rating" => "communityrating",
            "mpaa" | "certification" | "contentrating" => "officialrating",
            "genre" => "genres",
            "studio" => "studios",
            "tag" => "tags",
            "country" => "productionlocations",
            "actor" | "director" | "credits" | "people" | "actors" | "writer" => "cast",
            "uniqueid" => "providerids",
            tag if managed_tags().any(|provider| provider == tag) => "providerids",
            "set" => "collection",
            "episode" => "indexnumber",
            _ => name,
        }
    }
    if fields.is_empty() {
        return false;
    }
    let lower = field.trim().to_ascii_lowercase();
    let wanted = key(&lower);
    fields
        .iter()
        .any(|f| key(&f.trim().to_ascii_lowercase()) == wanted)
}

/// Keep existing spellings and order. A source may add locks but never unlock a local field.
pub fn merged_lock_fields(existing: &[String], local: &[String]) -> Option<serde_json::Value> {
    if local.is_empty() {
        return None;
    }
    let mut fields = existing.to_vec();
    for field in local {
        if !field_locked(&fields, field) {
            fields.push(field.clone());
        }
    }
    Some(serde_json::json!(fields))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lock_aliases_work_in_both_directions() {
        for (api, alias) in [
            ("Name", "Title"),
            ("SortName", "SortTitle"),
            ("SortName", "ForcedSortName"),
            ("Tagline", "Taglines"),
            ("Runtime", "RunTimeTicks"),
            ("Overview", "Plot"),
            ("Overview", "outline"),
            ("Overview", "description"),
            ("ProductionYear", "Year"),
            ("PremiereDate", "Aired"),
            ("PremiereDate", "releasedate"),
            ("PremiereDate", "Premiered"),
            ("CommunityRating", "Rating"),
            ("OfficialRating", "MPAA"),
            ("OfficialRating", "certification"),
            ("OfficialRating", "contentrating"),
            ("Genres", "Genre"),
            ("Studios", "Studio"),
            ("Tags", "Tag"),
            ("ProductionLocations", "Country"),
            ("Cast", "Actor"),
            ("Cast", "Director"),
            ("Cast", "Credits"),
            ("Cast", "People"),
            ("Cast", "Actors"),
            ("Cast", "writer"),
            ("Collection", "Set"),
            ("IndexNumber", "Episode"),
        ] {
            assert!(
                field_locked(&[format!(" {api} ")], alias),
                "{api} -> {alias}"
            );
            assert!(
                field_locked(&[alias.to_ascii_uppercase()], api),
                "{alias} -> {api}"
            );
        }
        for tag in managed_tags().chain(["uniqueid"]) {
            assert!(field_locked(&["ProviderIds".into()], tag), "{tag}");
            assert!(field_locked(&[tag.into()], "ProviderIds"), "{tag}");
        }
    }

    #[test]
    fn unrelated_locks_and_unmanaged_provider_tags_stay_independent() {
        assert!(!field_locked(&[], "Name"));
        assert!(!field_locked(&["Title".into()], "SortName"));
        assert!(!field_locked(&["ProviderIds".into()], "doubanid"));
        assert!(!field_locked(&["custom".into()], "customid"));
        assert!(field_locked(&[" Custom ".into()], "CUSTOM"));
    }
}
