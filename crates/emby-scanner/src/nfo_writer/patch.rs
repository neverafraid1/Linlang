//! Use XML events to identify direct children. Copy untouched byte ranges
//! verbatim so vendor extensions do not go through a lossy serialization.
use std::collections::{BTreeMap, HashMap, VecDeque};

use quick_xml::{Reader, events::Event};

use crate::nfo::{NfoActor, parse_str};
use emby_core::metadata_fields::{PROVIDERS, field_locked, managed_provider, managed_tags};

struct Child<'a> {
    name: String,
    start: usize,
    xml: &'a str,
}

struct Document<'a> {
    xml: &'a str,
    children: Vec<Child<'a>>,
    close: usize,
    empty_root: Option<String>,
}

impl<'a> Document<'a> {
    fn parse(xml: &'a str) -> Option<Self> {
        let xml = xml.strip_prefix('\u{FEFF}').unwrap_or(xml);
        let mut reader = Reader::from_str(xml);
        reader.config_mut().check_comments = true;
        let mut children = Vec::new();
        let mut depth = 0usize;
        let mut start = 0;
        let mut close = None;
        let mut empty_root = None;
        loop {
            let before = usize::try_from(reader.buffer_position()).ok()?;
            let event = reader.read_event().ok()?;
            let after = usize::try_from(reader.buffer_position()).ok()?;
            match event {
                Event::Start(ref tag) | Event::Empty(ref tag) => {
                    if close.is_some() || tag.attributes().any(|attr| attr.is_err()) {
                        return None;
                    }
                    if depth == 1 {
                        start = before;
                    }
                    if matches!(event, Event::Start(_)) {
                        depth += 1;
                    } else if depth == 0 {
                        close = Some(after.checked_sub(2)?);
                        empty_root = Some(tag.name().as_ref().to_owned());
                    } else if depth == 1 {
                        children.push(child(xml, start, after, tag.name().as_ref())?);
                    }
                }
                Event::End(tag) => {
                    depth = depth.checked_sub(1)?;
                    if depth == 0 {
                        close = Some(before);
                    } else if depth == 1 {
                        children.push(child(xml, start, after, tag.name().as_ref())?);
                    }
                }
                Event::Text(text) if depth == 0 && !text.xml10_content().trim().is_empty() => {
                    return None;
                }
                Event::CData(_) | Event::GeneralRef(_) if depth == 0 => return None,
                Event::Eof => break,
                _ => {}
            }
        }
        Some(Self {
            xml,
            children,
            close: close?,
            empty_root,
        })
    }

    fn finish(&self, mut out: String, cursor: usize, additions: Vec<&str>) -> Option<String> {
        out.push_str(self.xml.get(cursor..self.close)?);
        if self.empty_root.is_some() {
            out.push('>');
        }
        for field in additions {
            out.push_str("\n  ");
            out.push_str(field);
        }
        if let Some(root) = &self.empty_root {
            out.push_str(&format!("</{root}>"));
            out.push_str(self.xml.get(self.close + 2..)?);
        } else {
            out.push_str(self.xml.get(self.close..)?);
        }
        Some(out)
    }
}

fn child<'a>(xml: &'a str, start: usize, end: usize, name: &str) -> Option<Child<'a>> {
    Some(Child {
        name: name.to_ascii_lowercase(),
        start,
        xml: xml.get(start..end)?,
    })
}

pub(super) fn apply(existing: &str, generated: &str) -> Option<String> {
    let stripped = existing.strip_prefix('\u{FEFF}').unwrap_or(existing);
    let original = Document::parse(stripped)?;
    let local = parse_str(stripped).ok()?;
    if local.lock_data {
        return Some(existing.to_owned());
    }
    let generated_meta = parse_str(generated).ok()?;
    let identity_changed =
        managed_provider_identity_changed(&local.provider_ids, &generated_meta.provider_ids);
    let mut actor_names = HashMap::<String, usize>::new();
    for actor in local.actors.iter().chain(&generated_meta.actors) {
        *actor_names
            .entry(actor.name.to_ascii_lowercase())
            .or_default() += 1;
    }
    // A namesake must not consume a later exact match under another spelling.
    for actor in &generated_meta.actors {
        if local
            .actors
            .iter()
            .any(|old| actor_ids_match(actor, old) == Some(true))
        {
            actor_names.remove(&actor.name.to_ascii_lowercase());
        }
    }
    patch(
        original,
        generated,
        &local.locked_fields,
        false,
        identity_changed,
        &actor_names,
    )
}

fn managed_provider_identity_changed(
    existing_ids: &HashMap<String, String>,
    generated_ids: &HashMap<String, String>,
) -> bool {
    let has_generated = PROVIDERS
        .iter()
        .any(|p| generated_ids.get(p.key).is_some_and(|v| !v.is_empty()));
    if !has_generated {
        return false;
    }
    PROVIDERS.iter().any(
        |p| match (existing_ids.get(p.key), generated_ids.get(p.key)) {
            (Some(old), Some(new)) => !old.eq_ignore_ascii_case(new),
            (Some(_), None) => true,
            _ => false,
        },
    )
}

fn is_managed_uniqueid_element(xml: &str) -> bool {
    let mut reader = Reader::from_str(xml);
    loop {
        match reader.read_event() {
            Ok(Event::Start(ref tag) | Event::Empty(ref tag)) => {
                return tag
                    .attributes()
                    .flatten()
                    .find(|attr| attr.key.as_ref().eq_ignore_ascii_case("type"))
                    .is_some_and(|attr| managed_provider(attr.value.trim()).is_some());
            }
            Ok(Event::Comment(_)) => continue,
            _ => return false,
        }
    }
}

fn field_locked_with_aliases(locks: &[String], name: &str) -> bool {
    if field_locked(locks, name) {
        return true;
    }
    match name {
        "plot" => field_locked(locks, "outline") || field_locked(locks, "description"),
        "premiered" => field_locked(locks, "aired") || field_locked(locks, "releasedate"),
        "mpaa" => field_locked(locks, "contentrating") || field_locked(locks, "certification"),
        "credits" => field_locked(locks, "writer"),
        _ => false,
    }
}

type GeneratedFields<'a> = (
    BTreeMap<String, VecDeque<&'a str>>,
    Vec<(NfoActor, &'a str)>,
);

fn collect_generated_fields<'a>(
    generated: &'a str,
    locks: &[String],
) -> Option<GeneratedFields<'a>> {
    let mut fields = BTreeMap::<String, VecDeque<&'a str>>::new();
    let mut actors = Vec::new();
    for item in Document::parse(generated)?.children {
        if field_locked_with_aliases(locks, &item.name) {
            continue;
        }
        if item.name == "actor" {
            if let Some(person) = read_actor(item.xml) {
                actors.push((person, item.xml));
            }
        } else {
            fields.entry(item.name).or_default().push_back(item.xml);
        }
    }
    Some((fields, actors))
}

fn replace_or_remove_from_queue(
    out: &mut String,
    fields: &mut BTreeMap<String, VecDeque<&str>>,
    key: &str,
    original_xml: &str,
    after: &str,
) -> bool {
    let Some(values) = fields.get_mut(key) else {
        return false;
    };
    match values.pop_front() {
        Some(replacement) => replace_field(out, original_xml, Some(replacement)),
        None => remove_element(out, original_xml, after),
    }
    true
}

fn patch(
    original: Document<'_>,
    generated: &str,
    locks: &[String],
    actor: bool,
    identity_changed: bool,
    actor_names: &HashMap<String, usize>,
) -> Option<String> {
    let (mut fields, mut actors) = collect_generated_fields(generated, locks)?;

    let replace_provider_ids = !actor
        && !field_locked(locks, "providerids")
        && managed_tags().any(|tag| fields.contains_key(tag));
    if replace_provider_ids {
        for tag in managed_tags() {
            fields.entry(tag.to_owned()).or_default();
        }
    }
    let replace_actors =
        !actor && !field_locked(locks, "actor") && (!actors.is_empty() || identity_changed);
    let replace_writers =
        !actor && !field_locked_with_aliases(locks, "credits") && fields.contains_key("credits");

    let mut out = String::with_capacity(original.xml.len());
    let mut cursor = 0;
    for item in &original.children {
        out.push_str(original.xml.get(cursor..item.start)?);
        cursor = item.start + item.xml.len();
        let after = original.xml.get(cursor..).unwrap_or_default();
        if item.name == "actor" && replace_actors {
            match patch_actor(item.xml, &mut actors, actor_names)? {
                Some(patched_actor) => out.push_str(&patched_actor),
                None => remove_element(&mut out, item.xml, after),
            }
        } else if item.name == "uniqueid"
            && replace_provider_ids
            && is_managed_uniqueid_element(item.xml)
        {
            remove_element(&mut out, item.xml, after);
        } else if item.name == "writer" && replace_writers {
            replace_or_remove_from_queue(&mut out, &mut fields, "credits", item.xml, after);
        } else if item.name == "set"
            || (actor && (item.name == "thumb" || PROVIDERS.iter().any(|p| p.tag == item.name)))
        {
            fields.remove(&item.name);
            out.push_str(item.xml);
        } else if !replace_or_remove_from_queue(&mut out, &mut fields, &item.name, item.xml, after)
        {
            out.push_str(item.xml);
        }
    }
    let additions = fields
        .into_values()
        .flatten()
        .chain(actors.into_iter().map(|(_, xml)| xml))
        .collect();
    original.finish(out, cursor, additions)
}

fn remove_element(out: &mut String, original: &str, after: &str) {
    if !original.contains("<!--") && (after.starts_with('\n') || after.starts_with("\r\n")) {
        let trimmed = out.trim_end_matches([' ', '\t']);
        if let Some(without_lf) = trimmed.strip_suffix("\r\n") {
            out.truncate(without_lf.len());
            return;
        }
        if let Some(without_lf) = trimmed.strip_suffix('\n') {
            out.truncate(without_lf.len());
            return;
        }
    }
    replace_field(out, original, None);
}

// Comments within a managed leaf can be interleaved with the old text.
fn replace_field(out: &mut String, original: &str, replacement: Option<&str>) {
    if original.contains("<!--") {
        let mut reader = Reader::from_str(original);
        while let Ok(event) = reader.read_event() {
            match event {
                Event::Comment(comment) => {
                    out.push_str("<!--");
                    out.push_str(&comment);
                    out.push_str("-->");
                }
                Event::Eof => break,
                _ => {}
            }
        }
    }
    if let Some(value) = replacement {
        out.push_str(value);
    }
}

fn read_actor(xml: &str) -> Option<NfoActor> {
    parse_str(&format!("<movie>{xml}</movie>"))
        .ok()?
        .actors
        .pop()
}

// None means there is no shared provider to compare.
fn actor_ids_match(actor: &NfoActor, other: &NfoActor) -> Option<bool> {
    let mut matched = None;
    for (key, id) in &actor.provider_ids {
        if let Some(other_id) = other.provider_ids.get(key) {
            if !id.eq_ignore_ascii_case(other_id) {
                return Some(false);
            }
            matched = Some(true);
        }
    }
    matched
}

fn actor_match(
    actor: &NfoActor,
    actors: &[(NfoActor, &str)],
    names: &HashMap<String, usize>,
) -> Option<usize> {
    // Only a name occurring once in each document can identify a pair.
    let unique = names.get(&actor.name.to_ascii_lowercase()) == Some(&2);
    let mut by_name = None;
    for (index, (other, _)) in actors.iter().enumerate() {
        match actor_ids_match(actor, other) {
            Some(true) => return Some(index),
            Some(false) => continue,
            None => {}
        }
        if unique && actor.name.eq_ignore_ascii_case(&other.name) {
            by_name = Some(index);
        }
    }
    by_name
}

fn patch_actor(
    existing: &str,
    actors: &mut Vec<(NfoActor, &str)>,
    names: &HashMap<String, usize>,
) -> Option<Option<String>> {
    let parsed = parse_str(&format!("<movie>{existing}</movie>")).ok()?;
    let Some(actor) = parsed.actors.into_iter().next() else {
        return Some(None);
    };
    let Some(index) = actor_match(&actor, actors, names) else {
        return Some(None);
    };
    let (_, updated) = actors.remove(index);
    patch(Document::parse(existing)?, updated, &[], true, false, names).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conflicting_actor_ids_never_inherit_the_previous_portrait() {
        let existing = "<movie><actor><name>Pat</name><tmdbid>1</tmdbid><imdbid>nm1</imdbid><thumb>old</thumb></actor></movie>";
        for alias in ["", "<imdbid>nm1</imdbid>"] {
            let generated = format!(
                "<movie><actor><name>Pat</name><tmdbid>2</tmdbid>{alias}<thumb>new</thumb></actor></movie>"
            );
            let xml = apply(existing, &generated).unwrap();
            let cast = parse_str(&xml).unwrap().actors;
            assert_eq!(cast.len(), 1);
            assert_eq!(cast[0].provider_ids["Tmdb"], "2");
            assert_eq!(cast[0].thumb.as_deref(), Some("new"));
        }
    }

    #[test]
    fn ambiguous_actor_names_do_not_steal_an_exact_match_or_drop_roles() {
        let existing = r#"<movie>
            <actor><name>Pat</name><thumb>unidentified</thumb></actor>
            <actor><name>Pat</name><tmdbid>2</tmdbid><thumb>second</thumb></actor>
        </movie>"#;
        let generated = r#"<movie>
            <actor><name>Pat</name><tmdbid>2</tmdbid><role>Host</role></actor>
            <actor><name>Pat</name><tmdbid>1</tmdbid><role>Guest</role></actor>
        </movie>"#;
        let xml = apply(existing, generated).unwrap();
        let cast = parse_str(&xml).unwrap().actors;
        assert_eq!(cast.len(), 2);
        assert_eq!(cast[0].provider_ids["Tmdb"], "2");
        assert_eq!(cast[0].role.as_deref(), Some("Host"));
        assert_eq!(cast[0].thumb.as_deref(), Some("second"));
        assert_eq!(cast[1].provider_ids["Tmdb"], "1");
        assert_eq!(cast[1].role.as_deref(), Some("Guest"));
        assert!(cast[1].thumb.is_none());
    }

    #[test]
    fn a_later_renamed_actor_keeps_their_own_portrait() {
        let existing = r#"<movie>
            <actor><name>Pat</name><thumb>other</thumb></actor>
            <actor><name>Patrick</name><tmdbid>2</tmdbid><thumb>correct</thumb></actor>
        </movie>"#;
        let generated = "<movie><actor><name>Pat</name><tmdbid>2</tmdbid></actor></movie>";
        let xml = apply(existing, generated).unwrap();
        let cast = parse_str(&xml).unwrap().actors;
        assert_eq!(cast.len(), 1);
        assert_eq!(cast[0].name, "Pat");
        assert_eq!(cast[0].thumb.as_deref(), Some("correct"));
    }

    #[test]
    fn nameless_actor_is_dropped_without_aborting_patch_or_clobbering_locks() {
        let existing = r#"<?xml version="1.0" encoding="UTF-8"?>
<movie>
  <title>Old Title</title>
  <plot>Keep Locked Plot</plot>
  <lockedfields>Overview</lockedfields>
  <custom_vendor>keep-me</custom_vendor>
  <actor/>
  <actor><name>   </name><role>Background Extra</role></actor>
  <actor custom="1"><name>Christian Bale</name><role>Old Role</role><thumb>local.jpg</thumb></actor>
</movie>"#;
        let generated = r#"<?xml version="1.0" encoding="UTF-8"?>
<movie>
  <title>The Dark Knight</title>
  <plot>Overwritten Plot Should Be Blocked</plot>
  <tmdbid>155</tmdbid>
  <actor>
    <name>Christian Bale</name>
    <role>Bruce Wayne</role>
  </actor>
</movie>"#;

        let patched = apply(existing, generated).expect("nameless <actor> must not abort patch");
        assert!(patched.contains("<lockedfields>Overview</lockedfields>"));
        assert!(patched.contains("<plot>Keep Locked Plot</plot>"));
        assert!(patched.contains("<custom_vendor>keep-me</custom_vendor>"));
        assert!(patched.contains(r#"<actor custom="1">"#));
        assert!(patched.contains("<thumb>local.jpg</thumb>"));
        assert!(!patched.contains("<actor/>"));
        assert!(!patched.contains("Background Extra"));

        let parsed = parse_str(&patched).unwrap();
        assert_eq!(parsed.title.as_deref(), Some("The Dark Knight"));
        assert_eq!(parsed.plot.as_deref(), Some("Keep Locked Plot"));
        assert_eq!(parsed.actors.len(), 1);
        assert_eq!(parsed.actors[0].name, "Christian Bale");
        assert_eq!(parsed.actors[0].role.as_deref(), Some("Bruce Wayne"));

        // Malformed actor XML still returns None.
        assert!(
            patch_actor(
                "<actor><name>Broken</actor>",
                &mut Vec::new(),
                &HashMap::new()
            )
            .is_none()
        );
    }

    #[test]
    fn reidentify_cleans_up_alias_provider_tags_and_respects_provider_locks() {
        let existing = r#"<?xml version="1.0" encoding="UTF-8"?>
<movie>
  <title>Old Match</title>
  <imdb>tt0468569</imdb>
  <tmdb>155</tmdb>
  <tvdb>81189</tvdb>
  <bangumi>10001</bangumi>
  <bgmid>10002</bgmid>
  <bgm>10003</bgm>
  <uniqueid type="imdb">tt0468569</uniqueid>
  <uniqueid type="custom">keep-custom</uniqueid>
</movie>"#;
        let generated = r#"<?xml version="1.0" encoding="UTF-8"?>
<movie>
  <title>Inception</title>
  <tmdbid>27205</tmdbid>
  <imdbid>tt1375666</imdbid>
</movie>"#;

        let patched = apply(existing, generated).expect("patch should succeed");
        for stale in [
            "<imdb>",
            "<tmdb>",
            "<tvdb>",
            "<bangumi>",
            "<bgmid>",
            "<bgm>",
            "tt0468569",
            "81189",
            "10001",
            "10002",
            "10003",
        ] {
            assert!(
                !patched.contains(stale),
                "stale alias tag {stale} remained in:\n{patched}"
            );
        }
        assert!(patched.contains(r#"<uniqueid type="custom">keep-custom</uniqueid>"#));
        let parsed = parse_str(&patched).unwrap();
        assert_eq!(
            parsed.provider_ids.get("Tmdb").map(String::as_str),
            Some("27205")
        );
        assert_eq!(
            parsed.provider_ids.get("Imdb").map(String::as_str),
            Some("tt1375666")
        );
        assert!(!parsed.provider_ids.contains_key("Tvdb"));
        assert!(!parsed.provider_ids.contains_key("Bangumi"));

        // When locked via ProviderIds or an alias tag name, existing alias IDs and uniqueid stay intact.
        for lock in ["ProviderIds", "imdb", "uniqueid"] {
            let locked_existing = format!(
                "<movie><lockedfields>{lock}</lockedfields><imdb>tt0468569</imdb><tmdb>155</tmdb><uniqueid type=\"imdb\">tt0468569</uniqueid></movie>"
            );
            let locked_patched = apply(&locked_existing, generated).unwrap();
            assert!(locked_patched.contains("<imdb>tt0468569</imdb>"));
            assert!(locked_patched.contains("<tmdb>155</tmdb>"));
            assert!(locked_patched.contains(r#"<uniqueid type="imdb">tt0468569</uniqueid>"#));
            assert!(!locked_patched.contains("27205"));
        }
    }

    #[test]
    fn patch_respects_alias_locks_and_replaces_writer_with_credits() {
        let existing = r#"<movie>
  <lockedfields>outline|certification|releasedate|writer</lockedfields>
  <outline>Locked Outline</outline>
  <certification>US:PG</certification>
  <releasedate>2019-01-01</releasedate>
  <writer>Locked Writer</writer>
</movie>"#;
        let generated = r#"<movie>
  <plot>New Plot</plot>
  <mpaa>R</mpaa>
  <premiered>2024-01-01</premiered>
  <credits>New Writer</credits>
</movie>"#;
        let locked = apply(existing, generated).expect("locked patch succeeds");
        assert!(!locked.contains("<plot>New Plot</plot>"));
        assert!(!locked.contains("<mpaa>R</mpaa>"));
        assert!(!locked.contains("<premiered>2024-01-01</premiered>"));
        assert!(!locked.contains("<credits>New Writer</credits>"));
        assert!(locked.contains("<writer>Locked Writer</writer>"));

        let unlocked_existing = r#"<movie>
  <writer>Writer A</writer>
  <writer>Writer B</writer>
  <credits>Writer C</credits>
</movie>"#;
        let unlocked_generated = "<movie><credits>Final Writer</credits></movie>";
        let patched = apply(unlocked_existing, unlocked_generated).expect("writer patch succeeds");
        let parsed = parse_str(&patched).unwrap();
        assert_eq!(parsed.writers, vec!["Final Writer"]);
        assert!(!patched.contains("<writer>"));
    }
}
