//! One display record per user and client. Emby Web also exposes its
//! CustomPrefs as the UserSettings dictionary, independent of the item ID.
use super::Accounts;
use crate::{AppError, AppResult};
use emby_db::{DbError, DbResult, repo::users};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use uuid::Uuid;

pub const MAX_DISPLAY_PREF_RECORDS: usize = 64;
pub const MAX_DISPLAY_PREF_KEYS_PER_RECORD: usize = 128;
pub const MAX_DISPLAY_PREF_KEY_BYTES: usize = 256;
pub const MAX_DISPLAY_PREF_VALUE_BYTES: usize = 4096;
pub const MAX_DISPLAY_PREF_SUBTREE_BYTES: usize = 64 * 1024;

#[derive(Default, Serialize, Deserialize)]
pub enum SortOrder {
    #[default]
    Ascending,
    Descending,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default, deny_unknown_fields)]
pub struct DisplayPreferences {
    pub custom_prefs: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sort_by: Option<String>,
    pub sort_order: SortOrder,
}

fn storage_id<'a>(id: &'a str, client: &str) -> &'a str {
    if client.eq_ignore_ascii_case("emby") {
        "__emby__"
    } else {
        id
    }
}

pub fn validate_display_key_lengths(id: &str, client: &str) -> AppResult<()> {
    validate_key_lengths_db(id, client).map_err(Into::into)
}

pub fn validate_display_preferences(prefs: &DisplayPreferences) -> AppResult<()> {
    validate_display_preferences_db(prefs).map_err(Into::into)
}

fn validate_key_lengths_db(id: &str, client: &str) -> DbResult<()> {
    let record = storage_id(id, client);
    if id.len() > MAX_DISPLAY_PREF_KEY_BYTES || record.len() > MAX_DISPLAY_PREF_KEY_BYTES {
        return Err(DbError::ValidationError(format!(
            "DisplayPreferences ID cannot exceed {MAX_DISPLAY_PREF_KEY_BYTES} bytes"
        )));
    }
    if client.len() > MAX_DISPLAY_PREF_KEY_BYTES {
        return Err(DbError::ValidationError(format!(
            "DisplayPreferences client cannot exceed {MAX_DISPLAY_PREF_KEY_BYTES} bytes"
        )));
    }
    Ok(())
}

fn validate_display_preferences_db(prefs: &DisplayPreferences) -> DbResult<()> {
    if prefs.custom_prefs.len() > MAX_DISPLAY_PREF_KEYS_PER_RECORD {
        return Err(DbError::ValidationError(format!(
            "CustomPrefs cannot exceed {MAX_DISPLAY_PREF_KEYS_PER_RECORD} keys"
        )));
    }
    if prefs
        .sort_by
        .as_ref()
        .is_some_and(|sort_by| sort_by.len() > MAX_DISPLAY_PREF_KEY_BYTES)
    {
        return Err(DbError::ValidationError(format!(
            "SortBy cannot exceed {MAX_DISPLAY_PREF_KEY_BYTES} bytes"
        )));
    }
    for (key, value) in &prefs.custom_prefs {
        if key.len() > MAX_DISPLAY_PREF_KEY_BYTES {
            return Err(DbError::ValidationError(format!(
                "CustomPrefs key cannot exceed {MAX_DISPLAY_PREF_KEY_BYTES} bytes"
            )));
        }
        if value.len() > MAX_DISPLAY_PREF_VALUE_BYTES {
            return Err(DbError::ValidationError(format!(
                "CustomPrefs value cannot exceed {MAX_DISPLAY_PREF_VALUE_BYTES} bytes"
            )));
        }
    }
    Ok(())
}

fn decode_stored_preferences(value: &Value) -> DbResult<DisplayPreferences> {
    if !value.is_object() {
        return Err(DbError::InternalError(
            "Invalid stored display preferences".into(),
        ));
    }
    let stored = DisplayPreferences::deserialize(value).map_err(|err| {
        DbError::InternalError(format!("Invalid stored display preferences: {err}"))
    })?;
    validate_display_preferences_db(&stored)?;
    Ok(stored)
}

fn validate_display_preferences_subtree(display_prefs: &Map<String, Value>) -> DbResult<()> {
    let mut total_client_records = 0usize;
    for (id, clients_val) in display_prefs {
        let clients = clients_val.as_object().ok_or_else(|| {
            DbError::InternalError("Invalid display preferences by client".into())
        })?;
        total_client_records = total_client_records.saturating_add(clients.len());
        validate_key_lengths_db(id, "")?;
        let mut names = std::collections::HashSet::new();
        for (client, stored) in clients {
            if !names.insert(client.to_ascii_lowercase()) {
                return Err(DbError::InternalError(
                    "Ambiguous display preference keys".into(),
                ));
            }
            validate_key_lengths_db(id, client)?;
            decode_stored_preferences(stored)?;
        }
    }
    if display_prefs.len() > MAX_DISPLAY_PREF_RECORDS
        || total_client_records > MAX_DISPLAY_PREF_RECORDS
    {
        return Err(DbError::ValidationError(format!(
            "DisplayPreferences cannot exceed {MAX_DISPLAY_PREF_RECORDS} records"
        )));
    }
    match crate::user_helpers::ensure_serialized_len_within(
        display_prefs,
        MAX_DISPLAY_PREF_SUBTREE_BYTES,
    ) {
        Ok(_) => Ok(()),
        Err(crate::user_helpers::SerializedLenError::LimitExceeded) => {
            Err(DbError::ValidationError(format!(
                "DisplayPreferences exceeds maximum size of {MAX_DISPLAY_PREF_SUBTREE_BYTES} bytes"
            )))
        }
        Err(crate::user_helpers::SerializedLenError::Serialize(err)) => Err(
            DbError::InternalError(format!("Failed to serialize DisplayPreferences: {err}")),
        ),
    }
}

// Resolve the stored spelling on reads and writes, including legacy keys.
// Never overwrite a malformed record or choose arbitrarily between duplicates.
fn lookup(clients: Option<&Value>, client: &str) -> DbResult<(String, DisplayPreferences)> {
    if let Some(clients) = clients {
        let clients = clients.as_object().ok_or_else(|| {
            DbError::InternalError("Invalid display preferences by client".into())
        })?;
        let mut matches = clients
            .iter()
            .filter(|(k, _)| k.eq_ignore_ascii_case(client));
        if let Some((key, value)) = matches.next() {
            if matches.next().is_some() {
                return Err(DbError::InternalError(
                    "Ambiguous display preference keys".into(),
                ));
            }
            let stored = decode_stored_preferences(value)?;
            return Ok((key.clone(), stored));
        }
    }
    Ok((client.to_ascii_lowercase(), DisplayPreferences::default()))
}

fn apply_display_preferences_edit(
    config: &mut Value,
    id: &str,
    client: &str,
    edit: impl FnOnce(&mut DisplayPreferences),
) -> DbResult<()> {
    validate_key_lengths_db(id, client)?;
    let config_obj = config
        .as_object()
        .ok_or_else(|| DbError::InternalError("Invalid user configuration JSON".into()))?;
    let existing_section = match config_obj.get("DisplayPreferences") {
        Some(Value::Object(section)) => Some(section),
        Some(_) => {
            return Err(DbError::InternalError(
                "Invalid DisplayPreferences configuration section".into(),
            ));
        }
        None => None,
    };
    let record = storage_id(id, client);
    if let Some(section) = existing_section {
        validate_display_preferences_subtree(section)?;
    }
    let existing_clients = existing_section.and_then(|prefs| prefs.get(record));
    let (key, mut prefs) = lookup(existing_clients, client)?;
    edit(&mut prefs);
    validate_display_preferences_db(&prefs)?;
    let encoded = serde_json::to_value(&prefs).map_err(|err| {
        DbError::InternalError(format!("Failed to serialize DisplayPreferences: {err}"))
    })?;
    let mut candidate = existing_section.cloned().unwrap_or_default();
    let clients = candidate
        .entry(record.to_owned())
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()
        .ok_or_else(|| DbError::InternalError("Invalid display preferences by client".into()))?;
    clients.insert(key, encoded);
    validate_display_preferences_subtree(&candidate)?;
    let mut next_config = config_obj.clone();
    next_config.insert("DisplayPreferences".into(), Value::Object(candidate));
    let next_value = Value::Object(next_config);
    crate::user_helpers::validate_total_configuration_bytes(&next_value)?;
    *config = next_value;
    Ok(())
}

impl Accounts {
    pub async fn display_preferences(
        &self,
        uid: Uuid,
        id: &str,
        client: Option<&str>,
    ) -> AppResult<DisplayPreferences> {
        let Some(client) = client else {
            return match users::exists(&self.db, uid).await? {
                true => Ok(DisplayPreferences::default()),
                false => Err(AppError::NotFound(format!("User {uid} not found"))),
            };
        };
        validate_key_lengths_db(id, client)?;
        let clients =
            users::configuration_entry(&self.db, uid, "DisplayPreferences", storage_id(id, client))
                .await?;
        Ok(lookup(clients.as_ref(), client)?.1)
    }

    pub async fn edit_display_preferences(
        &self,
        uid: Uuid,
        id: &str,
        client: &str,
        edit: impl FnOnce(&mut DisplayPreferences),
    ) -> AppResult<()> {
        validate_display_key_lengths(id, client)?;
        let updated = users::update_configuration_with(&self.db, uid, |config| {
            apply_display_preferences_edit(config, id, client, edit)
        })
        .await?;
        if !updated {
            return Err(AppError::NotFound(format!("User {uid} not found")));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn oversized_stored_value_blocks_reads_and_edits_before_the_closure_runs() {
        let clients = json!({"web": {"CustomPrefs": {"x": "x".repeat(4097)}}});
        assert!(lookup(Some(&clients), "web").is_err());
        let mut config = json!({"DisplayPreferences": {"home": clients}});
        let original = config.clone();
        for id in ["home", "sibling"] {
            assert!(
                apply_display_preferences_edit(&mut config, id, "web", |_| {
                    panic!("invalid persisted preferences reached the edit")
                })
                .is_err()
            );
            assert_eq!(config, original);
        }
    }

    #[test]
    fn display_clients_have_one_unambiguous_owner() -> DbResult<()> {
        let config =
            json!({"DisplayPreferences": {"__emby__": {"Emby": {"CustomPrefs":{"theme":"dark"}}}}});
        let (key, prefs) = lookup(
            config["DisplayPreferences"].get(storage_id("library", "EMBY")),
            "EMBY",
        )?;
        assert_eq!(key, "Emby");
        assert_eq!(prefs.custom_prefs["theme"], "dark");
        assert!(
            lookup(
                config["DisplayPreferences"].get(storage_id("library", "other")),
                "other"
            )?
            .1
            .custom_prefs
            .is_empty()
        );
        Ok(())
    }

    #[test]
    fn present_but_invalid_display_records_are_never_replaced() {
        for stored in [
            json!(false),
            json!({"emby":null}),
            json!({"emby":[]}),
            json!({"emby":{},"EMBY":{}}),
            json!({"emby":{"CustomPrefs":{"theme":false}}}),
            json!({"emby":{"SortOrder":"bad"}}),
            json!({"emby":{"unknown":123}}),
        ] {
            assert!(lookup(Some(&stored), "emby").is_err());
        }
    }

    #[test]
    fn malformed_containing_objects_fail_closed_without_mutating() {
        for bad in [
            json!(null),
            json!([]),
            json!("bad"),
            json!(42),
            json!({"DisplayPreferences": null}),
            json!({"DisplayPreferences": []}),
            json!({"DisplayPreferences": "bad"}),
            json!({"DisplayPreferences": 123}),
            json!({"DisplayPreferences": {"other": "corrupt"}}),
        ] {
            let mut doc = bad.clone();
            let err = apply_display_preferences_edit(&mut doc, "a", "infuse", |prefs| {
                prefs.custom_prefs.insert("theme".into(), "dark".into());
            })
            .expect_err("malformed container must fail closed");
            assert!(matches!(err, DbError::InternalError(_)), "{bad}: {err}");
            if bad.is_object()
                && bad
                    .get("DisplayPreferences")
                    .is_some_and(|v| !v.is_object())
            {
                assert_eq!(doc, bad, "malformed section must not be overwritten");
            }
        }
    }

    #[test]
    fn aggregate_limits_enforce_records_keys_lengths_and_subtree_size() {
        // Record count limit (64 records pass, 65th fails)
        let mut config = json!({});
        for i in 0..MAX_DISPLAY_PREF_RECORDS {
            apply_display_preferences_edit(&mut config, &format!("rec-{i}"), "infuse", |prefs| {
                prefs.custom_prefs.insert("k".into(), "v".into());
            })
            .expect("within record limit");
        }
        let over_records =
            apply_display_preferences_edit(&mut config, "rec-over", "infuse", |prefs| {
                prefs.custom_prefs.insert("k".into(), "v".into());
            });
        assert!(matches!(over_records, Err(DbError::ValidationError(_))));

        // Updating an existing record at the limit still succeeds.
        apply_display_preferences_edit(&mut config, "rec-0", "infuse", |prefs| {
            prefs.custom_prefs.insert("k".into(), "v2".into());
        })
        .expect("updating existing record at cap must succeed");

        // Per-record key limit (128 passes, 129th fails)
        let mut key_cfg = json!({});
        let over_keys = apply_display_preferences_edit(&mut key_cfg, "a", "emby", |prefs| {
            for i in 0..=MAX_DISPLAY_PREF_KEYS_PER_RECORD {
                prefs.custom_prefs.insert(format!("k{i}"), "v".into());
            }
        });
        assert!(matches!(over_keys, Err(DbError::ValidationError(_))));

        // Key / value byte length limits
        let mut len_cfg = json!({});
        let long_key = "k".repeat(MAX_DISPLAY_PREF_KEY_BYTES + 1);
        let err_key = apply_display_preferences_edit(&mut len_cfg, "a", "emby", |prefs| {
            prefs.custom_prefs.insert(long_key, "v".into());
        });
        assert!(matches!(err_key, Err(DbError::ValidationError(_))));

        let long_val = "v".repeat(MAX_DISPLAY_PREF_VALUE_BYTES + 1);
        let err_val = apply_display_preferences_edit(&mut len_cfg, "a", "emby", |prefs| {
            prefs.custom_prefs.insert("k".into(), long_val);
        });
        assert!(matches!(err_val, Err(DbError::ValidationError(_))));

        let long_client = "c".repeat(MAX_DISPLAY_PREF_KEY_BYTES + 1);
        let err_client = apply_display_preferences_edit(&mut len_cfg, "a", &long_client, |_| {});
        assert!(matches!(err_client, Err(DbError::ValidationError(_))));

        // Aggregate subtree serialized bytes limit (64 KiB) across merged records
        let mut size_cfg = json!({});
        let chunk = "x".repeat(MAX_DISPLAY_PREF_VALUE_BYTES);
        let mut hit_size_limit = false;
        for i in 0..20 {
            match apply_display_preferences_edit(&mut size_cfg, "usersettings", "emby", |prefs| {
                prefs.custom_prefs.insert(format!("k{i}"), chunk.clone());
            }) {
                Ok(()) => {}
                Err(DbError::ValidationError(_)) => {
                    hit_size_limit = true;
                    break;
                }
                Err(other) => panic!("unexpected error: {other}"),
            }
        }
        assert!(hit_size_limit, "merged subtree size must cap at 64 KiB");
    }
}
