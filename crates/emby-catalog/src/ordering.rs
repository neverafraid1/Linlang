//! Mixed media and person ordering before field projection.
use crate::{
    presentation::emby_date, projection::ItemProjection, resource_ids::parse_media_id,
    user_data::ListUserData,
};
use emby_db::repo::{SortClause, SortKey, SortSpec, items::parental_rating_value};
use emby_dto::base_item::BaseItemDto;
use std::cmp::Ordering;

pub(crate) fn compare_optional<T: PartialOrd>(
    left: Option<T>,
    right: Option<T>,
    descending: bool,
) -> Ordering {
    match (left, right) {
        (Some(left), Some(right)) if descending => {
            right.partial_cmp(&left).unwrap_or(Ordering::Equal)
        }
        (Some(left), Some(right)) => left.partial_cmp(&right).unwrap_or(Ordering::Equal),
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => Ordering::Equal,
    }
}

/// Both the candidate page and the mixed merge break ties by the primary
/// direction, preserving the repository order when names also compare equal.
pub(crate) fn item_sort_clauses(
    sort_by: Option<&str>,
    sort_order: Option<&str>,
) -> Vec<SortClause> {
    let mut spec = SortSpec::parse(sort_by, sort_order);
    if !spec
        .clauses
        .iter()
        .any(|clause| clause.key == SortKey::SortName)
    {
        spec.clauses.push(SortClause {
            key: SortKey::SortName,
            direction: spec.primary_direction,
        });
    }
    spec.clauses
}

/// Sort keys for user state are captured before rendering the Emby UserData object.
#[derive(Default)]
struct PlaybackOrder {
    last_played: Option<String>,
    play_count: i32,
    played: bool,
    favorite: bool,
}

pub struct MixedItem {
    pub dto: BaseItemDto,
    projection: ItemProjection,
    user: PlaybackOrder,
}

impl MixedItem {
    pub(crate) fn person(dto: BaseItemDto, favorite: bool) -> Self {
        Self {
            dto,
            projection: ItemProjection::Person,
            user: PlaybackOrder {
                favorite,
                ..Default::default()
            },
        }
    }

    pub fn media(
        dto: BaseItemDto,
        projection: ItemProjection,
        data: Option<&ListUserData>,
    ) -> Self {
        let mut user = PlaybackOrder::default();
        if let Some(data) = data
            && let Some(id) = dto.id.as_deref().and_then(parse_media_id)
        {
            if let Some(row) = data.user_data.get(&id) {
                user = PlaybackOrder {
                    last_played: row.last_played_date.map(emby_date),
                    play_count: row.play_count,
                    played: row.played,
                    favorite: row.is_favorite,
                };
            }
            if let Some(count) = data.tv_counts.get(&id)
                && let Some(total) = crate::tv_metadata::episode_count(&dto, count)
            {
                user.played = crate::tv_metadata::all_episodes_played(
                    total,
                    count.unplayed_item_count as i32,
                );
            }
        }
        Self {
            dto,
            projection,
            user,
        }
    }

    fn compare(&self, other: &Self, clause: &SortClause) -> Ordering {
        let (left, right) = (&self.dto, &other.dto);
        let desc = clause.direction.is_descending();
        let (a, b) = (&self.user, &other.user);
        match clause.key {
            SortKey::Name => compare_names(left.name.as_deref(), right.name.as_deref(), desc),
            SortKey::SortName
            | SortKey::SeriesPresentation
            | SortKey::SeriesSortName
            | SortKey::Random => compare_names(
                left.sort_name.as_deref().or(left.name.as_deref()),
                right.sort_name.as_deref().or(right.name.as_deref()),
                desc,
            ),
            SortKey::DateCreated | SortKey::DateLastContentAdded => compare_optional(
                left.date_created.as_deref(),
                right.date_created.as_deref(),
                desc,
            ),
            SortKey::DateModified => compare_optional(
                left.date_modified.as_deref(),
                right.date_modified.as_deref(),
                desc,
            ),
            SortKey::PremiereDate => compare_optional(
                left.premiere_date.as_deref(),
                right.premiere_date.as_deref(),
                desc,
            ),
            SortKey::ProductionYear => {
                compare_optional(left.production_year, right.production_year, desc)
            }
            SortKey::CommunityRating => compare_optional(
                left.community_rating.filter(|v| v.is_finite()),
                right.community_rating.filter(|v| v.is_finite()),
                desc,
            ),
            SortKey::CriticRating => compare_optional(
                left.critic_rating.filter(|v| v.is_finite()),
                right.critic_rating.filter(|v| v.is_finite()),
                desc,
            ),
            SortKey::Runtime => compare_optional(left.run_time_ticks, right.run_time_ticks, desc),
            SortKey::OfficialRating => compare_optional(rating(left), rating(right), desc),
            SortKey::IsFolder => compare_optional(
                Some(left.is_folder.unwrap_or(false)),
                Some(right.is_folder.unwrap_or(false)),
                desc,
            ),
            SortKey::IndexNumber => compare_optional(left.index_number, right.index_number, desc),
            SortKey::ParentIndexNumber => {
                compare_optional(left.parent_index_number, right.parent_index_number, desc)
            }
            SortKey::DatePlayed => {
                compare_optional(a.last_played.as_deref(), b.last_played.as_deref(), desc)
            }
            SortKey::PlayCount => compare_optional(Some(a.play_count), Some(b.play_count), desc),
            SortKey::IsPlayed => compare_optional(Some(!a.played), Some(!b.played), desc),
            SortKey::IsFavoriteOrLiked => {
                compare_optional(Some(a.favorite), Some(b.favorite), desc)
            }
        }
    }
}

fn rating(item: &BaseItemDto) -> Option<i32> {
    item.official_rating
        .as_deref()
        .map(str::trim)
        .filter(|raw| !raw.is_empty())
        .map(|value| parental_rating_value(Some(value)))
}

fn compare_names(left: Option<&str>, right: Option<&str>, descending: bool) -> Ordering {
    fn folded(name: Option<&str>) -> impl Iterator<Item = u8> {
        name.unwrap_or_default()
            .bytes()
            .map(|b| b.to_ascii_lowercase())
    }
    let order = folded(left).cmp(folded(right));
    if descending { order.reverse() } else { order }
}

/// Stable index sorting keeps the large DTOs in place. Only selected entries
/// leave the candidate buffer, paired with the projection of their source.
pub fn sorted_page(
    items: impl IntoIterator<Item = MixedItem>,
    sort_by: Option<&str>,
    sort_order: Option<&str>,
    start: i64,
    limit: Option<i64>,
) -> impl Iterator<Item = (BaseItemDto, ItemProjection)> {
    let clauses = item_sort_clauses(sort_by, sort_order);
    let mut items: Vec<_> = items.into_iter().collect();
    let mut indices: Vec<_> = (0..items.len()).collect();
    indices.sort_by(|&left, &right| {
        clauses
            .iter()
            .map(|clause| items[left].compare(&items[right], clause))
            .find(|ord| *ord != Ordering::Equal)
            .unwrap_or(Ordering::Equal)
    });
    indices
        .into_iter()
        .skip(start.max(0) as usize)
        .take(limit.unwrap_or(i64::MAX).max(0) as usize)
        .map(move |i| (std::mem::take(&mut items[i].dto), items[i].projection))
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn optional_sort_keeps_missing_values_last_in_both_directions() {
        use std::cmp::Ordering;

        for descending in [false, true] {
            assert_eq!(
                compare_optional(Some("a"), None, descending),
                Ordering::Less
            );
            assert_eq!(
                compare_optional(None, Some(1), descending),
                Ordering::Greater
            );
            assert_eq!(
                compare_optional(Some(f64::NAN), Some(1.0), descending),
                Ordering::Equal
            );
        }
    }

    fn candidate(id: &str, name: &str, year: Option<i32>) -> MixedItem {
        MixedItem::media(
            BaseItemDto {
                name: Some(name.into()),
                id: Some(id.into()),
                production_year: year,
                ..Default::default()
            },
            ItemProjection::Browse,
            None,
        )
    }

    #[test]
    fn stable_ties_and_missing_years_survive_paging_in_both_directions() {
        for (direction, expected) in [
            ("Ascending", ["11", "12", "13", "14"]),
            ("Descending", ["13", "11", "12", "14"]),
        ] {
            let entries = [
                candidate("11", "abc", Some(2010)),
                candidate("12", "ABC", Some(2010)),
                candidate("14", "A", None),
                candidate("13", "Z", Some(2020)),
            ];
            let ids: Vec<_> =
                sorted_page(entries, Some("ProductionYear"), Some(direction), -1, None)
                    .filter_map(|(dto, _)| dto.id)
                    .collect();
            assert_eq!(ids, expected);
        }
    }

    #[test]
    fn mixed_sort_uses_typed_playback_keys_even_when_wire_fields_are_missing() {
        let user = emby_db::models::UserItemDataRow {
            user_id: uuid::Uuid::nil(),
            data_key: "movie".into(),
            playback_position_ticks: 0,
            play_count: 3,
            is_favorite: false,
            played: true,
            last_played_date: Some(chrono::DateTime::UNIX_EPOCH),
            rating: None,
            hide_from_resume: false,
        };
        let data = ListUserData {
            user_data: [(11, user)].into(),
            tv_counts: Default::default(),
        };
        for (key, direction, first) in [
            ("PlayCount", "Descending", "11"),
            ("IsFavoriteOrLiked", "Descending", "12"),
            ("IsPlayed", "Ascending", "11"),
            ("DatePlayed", "Descending", "11"),
        ] {
            let movie = MixedItem::media(
                candidate("11", "Z", None).dto,
                ItemProjection::Browse,
                Some(&data),
            );
            let person = MixedItem::person(candidate("12", "A", None).dto, true);
            let ids: Vec<_> = sorted_page([person, movie], Some(key), Some(direction), 0, Some(1))
                .filter_map(|(d, _)| d.id)
                .collect();
            assert_eq!(ids, [first], "{key}");
        }
    }
}
