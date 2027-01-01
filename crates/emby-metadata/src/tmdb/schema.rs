use super::{Deserialize, TmdbCastMember, TmdbCrewMember, TmdbResults};

#[derive(Deserialize)]
pub(super) struct TmdbWorkSearchItem {
    #[serde(flatten)]
    pub(super) item: super::TmdbSearchItem,
    #[serde(default)]
    pub(super) genre_ids: Vec<i32>,
    pub(super) original_language: Option<String>,
    #[serde(default)]
    pub(super) origin_country: Vec<String>,
    pub(super) vote_average: Option<f32>,
    pub(super) backdrop_path: Option<String>,
}

#[derive(Deserialize, Default)]
pub(super) struct TmdbDetail {
    pub(super) id: Option<i64>,
    pub(super) title: Option<String>,
    pub(super) name: Option<String>,
    pub(super) original_title: Option<String>,
    pub(super) original_name: Option<String>,
    pub(super) original_language: Option<String>,
    pub(super) origin_country: Option<Vec<String>>,
    pub(super) backdrop_path: Option<String>,
    pub(super) overview: Option<String>,
    pub(super) biography: Option<String>,
    pub(super) tagline: Option<String>,
    pub(super) profile_path: Option<String>,
    pub(super) imdb_id: Option<String>,
    pub(super) release_date: Option<String>,
    pub(super) first_air_date: Option<String>,
    pub(super) last_air_date: Option<String>,
    pub(super) birthday: Option<String>,
    pub(super) place_of_birth: Option<String>,
    pub(super) status: Option<String>,
    pub(super) runtime: Option<i32>,
    #[serde(default)]
    pub(super) episode_run_time: Vec<i32>,
    pub(super) vote_average: Option<f32>,
    #[serde(default)]
    pub(super) genres: Vec<TmdbGenre>,
    #[serde(default)]
    pub(super) production_companies: Vec<TmdbCompany>,
    #[serde(default)]
    pub(super) networks: Vec<TmdbCompany>,
    #[serde(default)]
    pub(super) production_countries: Vec<TmdbCountry>,
    pub(super) credits: Option<TmdbCredits>,
    pub(super) external_ids: Option<TmdbExternalIds>,
    pub(super) content_ratings: Option<TmdbResults<TmdbRating>>,
    pub(super) release_dates: Option<TmdbResults<TmdbReleaseCountry>>,
    pub(super) belongs_to_collection: Option<TmdbBelongsToCollection>,
}
#[derive(Deserialize)]
pub(super) struct TmdbBelongsToCollection {
    pub(super) id: i64,
    pub(super) name: Option<String>,
}
#[derive(Deserialize)]
pub(super) struct TmdbGenre {
    pub(super) id: i32,
    pub(super) name: String,
}
#[derive(Deserialize)]
pub(super) struct TmdbCompany {
    pub(super) name: String,
}
#[derive(Deserialize)]
pub(super) struct TmdbCountry {
    pub(super) iso_3166_1: Option<String>,
    #[serde(default)]
    pub(super) name: String,
}
#[derive(Deserialize, Default)]
pub(super) struct TmdbCredits {
    #[serde(default)]
    pub(super) cast: Vec<TmdbCastMember>,
    #[serde(default)]
    pub(super) crew: Vec<TmdbCrewMember>,
}
#[derive(Deserialize, Default)]
pub(super) struct TmdbExternalIds {
    pub(super) imdb_id: Option<String>,
    pub(super) tvdb_id: Option<i64>,
}
#[derive(Deserialize)]
pub(super) struct TmdbRating {
    pub(super) iso_3166_1: String,
    pub(super) rating: String,
}
#[derive(Deserialize)]
pub(super) struct TmdbReleaseCountry {
    pub(super) iso_3166_1: String,
    pub(super) release_dates: Vec<TmdbReleaseDate>,
}
#[derive(Deserialize)]
pub(super) struct TmdbReleaseDate {
    pub(super) certification: String,
}
