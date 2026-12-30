//! Shared pagination and Emby `SortBy` / `SortOrder` parsing.
//!
//! Emby clients send comma-separated `SortBy` lists (for example
//! `CommunityRating,SortName` or `PremiereDate,ProductionYear,SortName`),
//! case-insensitive key names, and either a single `SortOrder` applied to all
//! keys or a comma-separated per-key `SortOrder` list (`Descending,Ascending`).
//! Parsing into a structured [`SortSpec`] once ensures `query_items`, fast-path
//! eligibility, and non-media list routes never drift apart.

/// Result of a paginated query.
#[derive(Debug, Clone)]
pub struct PagedResult<T> {
    pub items: Vec<T>,
    pub total_count: i64,
}

/// Convert SeaORM's unsigned count to the signed total exposed by repositories.
pub(crate) fn saturating_count(count: u64) -> i64 {
    i64::try_from(count).unwrap_or(i64::MAX)
}

/// Returns the exact total record count directly from the fetched page whenever
/// no additional rows can exist beyond what was already returned (unpaged
/// queries starting at 0, or partial pages strictly smaller than `LIMIT`).
pub fn derived_total_from_page(
    start_index: i64,
    effective_limit: Option<i64>,
    row_count: usize,
) -> Option<i64> {
    let count = i64::try_from(row_count).ok()?;
    if start_index == 0 {
        match effective_limit {
            None => Some(count),
            Some(limit) if count < limit => Some(count),
            Some(_) => None,
        }
    } else if count > 0
        && let Some(limit) = effective_limit
        && count < limit
    {
        start_index.checked_add(count)
    } else {
        None
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortDirection {
    Ascending,
    Descending,
}

impl SortDirection {
    pub fn parse(raw: &str) -> Self {
        if raw.trim().eq_ignore_ascii_case("Descending") {
            Self::Descending
        } else {
            Self::Ascending
        }
    }

    pub fn parse_first(sort_order: Option<&str>) -> Self {
        sort_order
            .and_then(|raw| raw.split(',').map(str::trim).find(|part| !part.is_empty()))
            .map(Self::parse)
            .unwrap_or(Self::Ascending)
    }

    pub(crate) fn sea_order(self) -> sea_orm::Order {
        match self {
            Self::Ascending => sea_orm::Order::Asc,
            Self::Descending => sea_orm::Order::Desc,
        }
    }

    pub fn is_descending(self) -> bool {
        matches!(self, Self::Descending)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortKey {
    SortName,
    Name,
    DateCreated,
    DateModified,
    DateLastContentAdded,
    PremiereDate,
    ProductionYear,
    CommunityRating,
    CriticRating,
    Runtime,
    OfficialRating,
    IsFolder,
    IndexNumber,
    ParentIndexNumber,
    SeriesPresentation,
    SeriesSortName,
    DatePlayed,
    PlayCount,
    IsPlayed,
    IsFavoriteOrLiked,
    Random,
}

impl SortKey {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "sortname" => Some(Self::SortName),
            "name" => Some(Self::Name),
            "datecreated" => Some(Self::DateCreated),
            "datemodified" => Some(Self::DateModified),
            "datelastcontentadded" | "datelastmediaadded" => Some(Self::DateLastContentAdded),
            "premieredate" => Some(Self::PremiereDate),
            "productionyear" => Some(Self::ProductionYear),
            "communityrating" => Some(Self::CommunityRating),
            "criticrating" => Some(Self::CriticRating),
            "runtime" => Some(Self::Runtime),
            "officialrating" => Some(Self::OfficialRating),
            "isfolder" => Some(Self::IsFolder),
            "indexnumber" => Some(Self::IndexNumber),
            "parentindexnumber" => Some(Self::ParentIndexNumber),
            "seriespresentation" => Some(Self::SeriesPresentation),
            "seriessortname" => Some(Self::SeriesSortName),
            "dateplayed" | "lastplayeddate" => Some(Self::DatePlayed),
            "playcount" => Some(Self::PlayCount),
            "isplayed" => Some(Self::IsPlayed),
            "isfavoriteorliked" | "isfavorite" => Some(Self::IsFavoriteOrLiked),
            "random" => Some(Self::Random),
            _ => None,
        }
    }

    pub fn is_entity_only(self) -> bool {
        !matches!(
            self,
            Self::DateModified
                | Self::Runtime
                | Self::DatePlayed
                | Self::PlayCount
                | Self::IsPlayed
                | Self::IsFavoriteOrLiked
        )
    }

    pub fn needs_user_data(self) -> bool {
        matches!(
            self,
            Self::DatePlayed | Self::PlayCount | Self::IsPlayed | Self::IsFavoriteOrLiked
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SortClause {
    pub key: SortKey,
    pub direction: SortDirection,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SortSpec {
    pub clauses: Vec<SortClause>,
    pub primary_direction: SortDirection,
}

impl SortSpec {
    /// Mixed Items pages compare names before falling back to each source's
    /// stable identity. Add this key before either source applies its LIMIT.
    pub fn with_name_tiebreaker(mut self) -> Self {
        if !self
            .clauses
            .iter()
            .any(|clause| clause.key == SortKey::SortName)
        {
            self.clauses.push(SortClause {
                key: SortKey::SortName,
                direction: self.primary_direction,
            });
        }
        self
    }

    pub fn parse(sort_by: Option<&str>, sort_order: Option<&str>) -> Self {
        let directions: Vec<SortDirection> = sort_order
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|part| !part.is_empty())
            .map(SortDirection::parse)
            .collect();
        let primary_direction = directions
            .first()
            .copied()
            .unwrap_or(SortDirection::Ascending);
        let fallback_direction = directions.last().copied().unwrap_or(primary_direction);

        let mut clauses = Vec::new();
        if let Some(raw_sort_by) = sort_by {
            for (index, token) in raw_sort_by
                .split(',')
                .map(str::trim)
                .filter(|part| !part.is_empty())
                .enumerate()
            {
                let Some(key) = SortKey::parse(token) else {
                    continue;
                };
                if clauses
                    .iter()
                    .any(|existing: &SortClause| existing.key == key)
                {
                    continue;
                }
                let direction = directions.get(index).copied().unwrap_or(fallback_direction);
                clauses.push(SortClause { key, direction });
            }
        }

        if clauses.is_empty() {
            clauses.push(SortClause {
                key: SortKey::SortName,
                direction: primary_direction,
            });
        } else if clauses.len() == 1 {
            // Preserve Emby's implicit hierarchy tie-breakers when a caller
            // requests a single episode/season ordering key.
            let dir = clauses[0].direction;
            match clauses[0].key {
                SortKey::ParentIndexNumber => {
                    clauses.push(SortClause {
                        key: SortKey::IndexNumber,
                        direction: dir,
                    });
                    clauses.push(SortClause {
                        key: SortKey::SortName,
                        direction: dir,
                    });
                }
                SortKey::IndexNumber => {
                    clauses.push(SortClause {
                        key: SortKey::SortName,
                        direction: dir,
                    });
                }
                _ => {}
            }
        }

        Self {
            clauses,
            primary_direction,
        }
    }

    pub fn primary_key(&self) -> SortKey {
        self.clauses
            .first()
            .map(|clause| clause.key)
            .unwrap_or(SortKey::SortName)
    }

    pub fn is_primary_date_created(&self) -> bool {
        self.primary_key() == SortKey::DateCreated
    }

    pub fn is_entity_only(&self) -> bool {
        self.clauses
            .iter()
            .all(|clause| clause.key.is_entity_only())
    }

    pub fn has_random(&self) -> bool {
        self.clauses
            .iter()
            .any(|clause| clause.key == SortKey::Random)
    }

    pub fn needs_user_data(&self) -> bool {
        self.clauses
            .iter()
            .any(|clause| clause.key.needs_user_data())
    }
}

#[cfg(test)]
mod tests {
    use super::{SortClause, SortDirection, SortKey, SortSpec};

    #[test]
    fn parses_multi_key_and_case_insensitive_sort_specs() {
        let spec = SortSpec::parse(Some("communityrating, sortname"), Some("descending"));
        assert_eq!(
            spec.clauses,
            vec![
                SortClause {
                    key: SortKey::CommunityRating,
                    direction: SortDirection::Descending,
                },
                SortClause {
                    key: SortKey::SortName,
                    direction: SortDirection::Descending,
                },
            ]
        );
        assert!(spec.is_entity_only());
        assert!(!spec.has_random());
        assert!(!spec.needs_user_data());
    }

    #[test]
    fn pairs_per_key_sort_orders_and_repeats_last_direction() {
        let spec = SortSpec::parse(
            Some("PremiereDate,ProductionYear,SortName"),
            Some("Descending,Ascending"),
        );
        assert_eq!(
            spec.clauses,
            vec![
                SortClause {
                    key: SortKey::PremiereDate,
                    direction: SortDirection::Descending,
                },
                SortClause {
                    key: SortKey::ProductionYear,
                    direction: SortDirection::Ascending,
                },
                SortClause {
                    key: SortKey::SortName,
                    direction: SortDirection::Ascending,
                },
            ]
        );
    }

    #[test]
    fn expands_single_hierarchy_keys_and_guards_fast_path_requirements() {
        let ep = SortSpec::parse(Some("ParentIndexNumber"), Some("Ascending"));
        assert_eq!(
            ep.clauses.iter().map(|c| c.key).collect::<Vec<_>>(),
            vec![
                SortKey::ParentIndexNumber,
                SortKey::IndexNumber,
                SortKey::SortName,
            ]
        );

        let rt = SortSpec::parse(Some("Runtime,SortName"), Some("Descending"));
        assert!(!rt.is_entity_only());
        assert!(!rt.needs_user_data());

        let dp = SortSpec::parse(Some("DatePlayed,SortName"), Some("Descending"));
        assert!(!dp.is_entity_only());
        assert!(dp.needs_user_data());

        let rnd = SortSpec::parse(Some("Random,SortName"), None);
        assert!(rnd.has_random());
        assert!(rnd.is_entity_only());

        let dlca = SortSpec::parse(Some("DateLastContentAdded,SortName"), Some("Descending"));
        assert!(dlca.is_entity_only());
    }
}
