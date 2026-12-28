//! Emby rating order shared by metadata editors and localization.
use serde_json::{Value, json};
pub(crate) fn parental_rating_options() -> Value {
    json!([
        { "Name": "TV-Y", "Value": 1 },
        { "Name": "APPROVED", "Value": 1 },
        { "Name": "G", "Value": 1 },
        { "Name": "E", "Value": 1 },
        { "Name": "EC", "Value": 1 },
        { "Name": "TV-G", "Value": 1 },
        { "Name": "TV-Y7", "Value": 3 },
        { "Name": "TV-Y7-FV", "Value": 4 },
        { "Name": "PG", "Value": 5 },
        { "Name": "TV-PG", "Value": 5 },
        { "Name": "PG-13", "Value": 7 },
        { "Name": "T", "Value": 7 },
        { "Name": "TV-14", "Value": 8 },
        { "Name": "R", "Value": 9 },
        { "Name": "M", "Value": 9 },
        { "Name": "TV-MA", "Value": 9 },
        { "Name": "NC-17", "Value": 10 },
        { "Name": "AO", "Value": 15 },
        { "Name": "RP", "Value": 15 },
        { "Name": "UR", "Value": 15 },
        { "Name": "X", "Value": 15 },
        { "Name": "XXX", "Value": 15 },
    ])
}
