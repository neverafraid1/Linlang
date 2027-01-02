//! User-related DTOs for Emby API compatibility.

use serde::{Deserialize, Serialize};

/// Request body for authenticating by username.
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub struct AuthenticateUserByName {
    #[serde(alias = "username")]
    pub username: Option<String>,
    #[serde(alias = "pw")]
    pub pw: Option<String>,
    #[serde(alias = "password")]
    pub password: Option<String>,
}

impl std::fmt::Debug for AuthenticateUserByName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthenticateUserByName")
            .field("username", &self.username)
            .field("pw", &self.pw.as_ref().map(|_| "[REDACTED]"))
            .field("password", &self.password.as_ref().map(|_| "[REDACTED]"))
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn authenticate_user_by_name_debug_redacts_passwords() {
        let req = AuthenticateUserByName {
            username: Some("ada".into()),
            pw: Some("secret-pw-1".into()),
            password: Some("secret-password-2".into()),
        };
        for rendered in [format!("{req:?}"), format!("{req:#?}")] {
            assert!(rendered.contains("ada"), "{rendered}");
            assert!(rendered.contains("[REDACTED]"), "{rendered}");
            assert!(!rendered.contains("secret-pw-1"), "{rendered}");
            assert!(!rendered.contains("secret-password-2"), "{rendered}");
        }
    }
}
