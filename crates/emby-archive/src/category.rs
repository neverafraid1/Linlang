//! First matching rule wins. A rule combines fields with AND, values with OR.

use crate::config::CategoryRule;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CategoryInput {
    pub genre_ids: Vec<i32>,
    pub original_language: Option<String>,
    pub origin_country: Vec<String>,
}

pub fn resolve_category(input: &CategoryInput, rules: &[CategoryRule]) -> Option<String> {
    rules
        .iter()
        .find(|rule| rule.fallback || matches_filters(input, rule))
        .map(|rule| rule.name.clone())
}

fn matches_filters(input: &CategoryInput, rule: &CategoryRule) -> bool {
    let genre =
        rule.genre_ids.is_empty() || rule.genre_ids.iter().any(|id| input.genre_ids.contains(id));
    let language = rule.original_language.is_empty()
        || input.original_language.as_ref().is_some_and(|lang| {
            rule.original_language
                .iter()
                .any(|item| lang.eq_ignore_ascii_case(item))
        });
    let country = rule.origin_country.is_empty()
        || input.origin_country.iter().any(|code| {
            rule.origin_country
                .iter()
                .any(|item| code.eq_ignore_ascii_case(item))
        });
    genre && language && country
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Categories;

    fn route(
        genres: &[i32],
        lang: &str,
        countries: &[&str],
        rules: &[CategoryRule],
    ) -> Option<String> {
        resolve_category(
            &CategoryInput {
                genre_ids: genres.to_vec(),
                original_language: Some(lang.into()),
                origin_country: countries.iter().map(|s| s.to_string()).collect(),
            },
            rules,
        )
    }

    #[test]
    fn movie_genres_take_priority_over_language() {
        let rules = Categories::default().movie;
        for (genres, name) in [
            (&[99, 16][..], "动画电影"),
            (&[10402, 99], "纪录片"),
            (&[10402], "演唱会"),
        ] {
            assert_eq!(route(genres, "zh", &[], &rules).as_deref(), Some(name));
        }
        for lang in ["zh", "CN", "bo", "za"] {
            assert_eq!(route(&[], lang, &[], &rules).as_deref(), Some("华语电影"));
        }
        assert_eq!(route(&[], "fr", &[], &rules).as_deref(), Some("外语电影"));
        assert_eq!(route(&[], "fr", &[], &rules[..4]), None);
    }

    #[test]
    fn tv_genres_precede_countries_and_filters_are_conjunctive() {
        let mut rules = Categories::default().tv;
        for (id, country, name) in [
            (10762, "CN", "儿童"),
            (16, "US", "动漫"),
            (99, "JP", "纪录片"),
            (10764, "GB", "综艺"),
            (10767, "CN", "综艺"),
            (18, "tw", "国产剧"),
            (18, "GB", "欧美剧"),
            (18, "KR", "亚洲剧"),
            (18, "ZZ", "未分类"),
        ] {
            assert_eq!(route(&[id], "", &[country], &rules).as_deref(), Some(name));
        }
        rules[1].origin_country = vec!["JP".into()];
        assert_eq!(route(&[16], "", &["CN"], &rules).as_deref(), Some("国产剧"));
        assert_eq!(
            route(&[16], "", &["CN", "JP"], &rules).as_deref(),
            Some("动漫")
        );
    }
}
