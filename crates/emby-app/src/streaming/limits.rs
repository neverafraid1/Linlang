//! One place per authenticated login, shared by ranges, playlists and segments.
//! Admission precedes external work. Only successful delivery starts the idle TTL.
use crate::{AppError, AppResult, authentication::AuthenticatedUser};
use dashmap::DashMap;
use emby_catalog::access::MediaPermissions;
use emby_playback::PLAYBACK_ACTIVE_RUNTIME_TTL;
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::sync::{Arc, Weak};
use tokio::time::Instant;
use uuid::Uuid;

#[derive(Clone, Default)]
pub(crate) struct StreamSlots(Arc<DashMap<Uuid, Vec<Slot>>>);

#[derive(Clone, Copy, PartialEq, Eq)]
enum SlotMode {
    /// Enforces `SimultaneousStreamLimit > 0` with an idle TTL across range/HLS requests.
    QuotaPlayback,
    /// Revocation-only tracking for `SimultaneousStreamLimit == 0` playback and `/Download`.
    /// Alive strictly while at least one transfer holds a `StreamPermit`.
    RevocationOnly,
}

struct Slot {
    session: Arc<str>,
    device_id: String,
    token_hash: Option<[u8; 32]>,
    item: i64,
    play_id: Option<String>,
    last: Option<Instant>,
    mode: SlotMode,
}

impl Slot {
    fn live(&self, now: Instant) -> bool {
        // Pending work and open response bodies own a Weak reference too,
        // including long progressive transfers and downloads without heartbeats.
        // Unlimited / download-only slots never linger past transfer completion.
        Arc::weak_count(&self.session) > 0
            || (self.mode == SlotMode::QuotaPlayback
                && self
                    .last
                    .is_some_and(|t| now.duration_since(t) < PLAYBACK_ACTIVE_RUNTIME_TTL))
    }
}

struct ClaimSlot<'a> {
    user: Uuid,
    session: &'a str,
    device_id: &'a str,
    token_hash: Option<[u8; 32]>,
    item: i64,
    play_id: Option<&'a str>,
    limit: u32,
}

/// Cancelling a request simply drops its reference. There is no issued slot
/// to renew on a failed first request, nor can it undo a concurrent success.
pub struct StreamPermit {
    slots: StreamSlots,
    user: Uuid,
    session: Option<Weak<str>>,
    started: bool,
    item: i64,
    play_id: Option<String>,
}

impl StreamPermit {
    /// Publish on the first byte or redirect. A Stop or revocation drops the
    /// sole strong owner so a slow resolver or body cannot continue a retired transfer.
    pub fn deliver(&mut self) -> bool {
        let Some(weak) = self.session.as_ref() else {
            return false;
        };
        if self.started {
            return weak.strong_count() > 0;
        }
        let Some(mut slots) = self.slots.0.get_mut(&self.user) else {
            return false;
        };
        let Some(owner) = weak.upgrade() else {
            return false;
        };
        let Some(slot) = slots.iter_mut().find(|s| Arc::ptr_eq(&s.session, &owner)) else {
            return false;
        };
        if slot.item != self.item || self.play_id.is_some() {
            slot.play_id = self.play_id.take();
        }
        slot.item = self.item;
        slot.last = Some(Instant::now());
        self.started = true;
        true
    }
}

impl Drop for StreamPermit {
    fn drop(&mut self) {
        let Some(weak) = self.session.take() else {
            return;
        };
        let Some(owner) = weak.upgrade() else {
            return;
        };
        drop(weak);
        if Arc::weak_count(&owner) > 0 {
            return;
        }
        drop(owner);
        let now = Instant::now();
        self.slots.0.remove_if_mut(&self.user, |_, slots| {
            slots.retain(|slot| slot.live(now));
            slots.is_empty()
        });
    }
}

impl StreamSlots {
    pub(crate) fn reserve(
        &self,
        auth: &AuthenticatedUser,
        limit: u32,
        item: i64,
        play_id: Option<&str>,
    ) -> AppResult<Option<StreamPermit>> {
        if limit == 0 && auth.session_id.is_empty() {
            return Ok(None);
        }
        let token_hash =
            (!auth.token.is_empty()).then(|| Sha256::digest(auth.token.as_bytes()).into());
        self.claim(ClaimSlot {
            user: auth.user_id,
            session: &auth.session_id,
            device_id: &auth.device_id,
            token_hash,
            item,
            play_id,
            limit,
        })
        .map(Some)
    }

    fn claim(&self, req: ClaimSlot<'_>) -> AppResult<StreamPermit> {
        let now = Instant::now();
        let play_id = req.play_id.map(str::trim).filter(|s| !s.is_empty());
        let mode = if req.limit > 0 {
            SlotMode::QuotaPlayback
        } else {
            SlotMode::RevocationOnly
        };
        let mut slots = self.0.entry(req.user).or_default();
        slots.retain(|s| s.live(now));
        let existing = match mode {
            SlotMode::QuotaPlayback => slots
                .iter()
                .find(|s| s.mode == SlotMode::QuotaPlayback && &*s.session == req.session),
            SlotMode::RevocationOnly => slots.iter().find(|s| {
                s.mode == SlotMode::RevocationOnly
                    && &*s.session == req.session
                    && s.device_id == req.device_id
                    && s.token_hash == req.token_hash
            }),
        };
        let session = if let Some(slot) = existing {
            Arc::downgrade(&slot.session)
        } else {
            if mode == SlotMode::QuotaPlayback {
                let quota_count = slots
                    .iter()
                    .filter(|s| s.mode == SlotMode::QuotaPlayback)
                    .count();
                if quota_count >= req.limit as usize {
                    return Err(AppError::Forbidden("已达到当前用户的并发播放上限".into()));
                }
            }
            let session: Arc<str> = req.session.into();
            slots.push(Slot {
                session: session.clone(),
                device_id: req.device_id.to_owned(),
                token_hash: req.token_hash,
                item: req.item,
                play_id: play_id.map(str::to_owned),
                last: None,
                mode,
            });
            Arc::downgrade(&session)
        };
        Ok(StreamPermit {
            slots: self.clone(),
            started: false,
            user: req.user,
            session: Some(session),
            item: req.item,
            play_id: play_id.map(str::to_owned),
        })
    }

    /// Only accepted reports may renew or release an already issued stream.
    pub(crate) fn report(
        &self,
        user: Uuid,
        session: &str,
        items: Option<(i64, i64)>,
        play_id: Option<&str>,
        stopped: bool,
    ) {
        let now = Instant::now();
        let logout = items.is_none() && play_id.is_none();
        self.0.remove_if_mut(&user, |_, slots| {
            slots.retain_mut(|slot| {
                if !slot.live(now) {
                    return false;
                }
                if !logout && slot.mode != SlotMode::QuotaPlayback {
                    return true;
                }
                let target = match (items, play_id) {
                    (Some((item, version)), _) => {
                        (item == slot.item || version == slot.item)
                            && slot
                                .play_id
                                .as_deref()
                                .zip(play_id)
                                .is_none_or(|(a, b)| a == b)
                    }
                    (None, Some(id)) => slot.play_id.as_deref() == Some(id),
                    (None, None) => true, // logout
                };
                if &*slot.session != session || !target {
                    return true;
                }
                if stopped {
                    return false;
                }
                if slot.last.is_some() {
                    slot.last = Some(now);
                }
                true
            });
            slots.is_empty()
        });
    }

    pub(crate) fn evict_session(&self, user_id: Uuid, session_id: &str) {
        if session_id.is_empty() {
            return;
        }
        self.0.remove_if_mut(&user_id, |_, slots| {
            slots.retain(|slot| &*slot.session != session_id);
            slots.is_empty()
        });
    }

    pub(crate) fn evict_session_id(&self, session_id: &str) {
        if session_id.is_empty() {
            return;
        }
        self.0.retain(|_, slots| {
            slots.retain(|slot| &*slot.session != session_id);
            !slots.is_empty()
        });
    }

    pub(crate) fn evict_session_ids(&self, session_ids: &HashSet<&str>) {
        if session_ids.is_empty() {
            return;
        }
        self.0.retain(|_, slots| {
            slots.retain(|slot| !session_ids.contains(&*slot.session));
            !slots.is_empty()
        });
    }

    pub(crate) fn evict_user(&self, user_id: Uuid) {
        self.0.remove(&user_id);
    }

    pub(crate) fn evict_user_except(&self, user_id: Uuid, keep_session_id: Option<&str>) {
        self.0.remove_if_mut(&user_id, |_, slots| {
            slots.retain(|slot| keep_session_id == Some(&*slot.session));
            slots.is_empty()
        });
    }

    pub(crate) fn evict_device(&self, device_id: &str) {
        if device_id.is_empty() {
            return;
        }
        self.0.retain(|_, slots| {
            slots.retain(|slot| slot.device_id != device_id);
            !slots.is_empty()
        });
    }

    /// Evict every active slot matching `token_hash` and return their unique session IDs
    /// so callers can also cancel orphaned transcodes when the session cache has expired.
    pub(crate) fn evict_token_hash(&self, token_hash: &[u8; 32]) -> Vec<String> {
        let mut evicted_sessions = Vec::new();
        self.0.retain(|_, slots| {
            slots.retain(|slot| {
                if slot.token_hash.as_ref() == Some(token_hash) {
                    let sid = slot.session.as_ref();
                    if !sid.is_empty() && !evicted_sessions.iter().any(|existing| existing == sid) {
                        evicted_sessions.push(sid.to_owned());
                    }
                    return false;
                }
                true
            });
            !slots.is_empty()
        });
        evicted_sessions
    }

    pub(crate) fn clear(&self) {
        self.0.clear();
    }
}

impl crate::delivery::Delivery {
    pub fn reserve_stream(
        &self,
        auth: &AuthenticatedUser,
        permissions: &MediaPermissions,
        item: i64,
        play_id: Option<&str>,
    ) -> AppResult<Option<StreamPermit>> {
        self.accounts.session_cache.streams.reserve(
            auth,
            permissions.stream_limit()?,
            item,
            play_id,
        )
    }

    /// Reserve a revocation-only transfer permit for `/Items/{Id}/Download`.
    /// Does not consume `SimultaneousStreamLimit` playback quota, but aborts
    /// in-flight downloads immediately when the session, device, key, or user is revoked.
    pub fn reserve_download_transfer(
        &self,
        auth: &AuthenticatedUser,
        item: i64,
    ) -> AppResult<Option<StreamPermit>> {
        self.accounts
            .session_cache
            .streams
            .reserve(auth, 0, item, None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_auth(
        user_id: Uuid,
        session_id: &str,
        device_id: &str,
        token: &str,
    ) -> AuthenticatedUser {
        AuthenticatedUser {
            user_id,
            user_name: None,
            is_admin: false,
            is_api_key: false,
            device_id: device_id.into(),
            client_name: None,
            token: token.into(),
            session_id: session_id.into(),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn stream_limit_counts_logins_and_reclaims_idle_delivery() {
        let slots = StreamSlots::default();
        let user = Uuid::new_v4();
        let claim = |device| {
            slots.claim(ClaimSlot {
                user,
                session: device,
                device_id: device,
                token_hash: None,
                item: 10,
                play_id: Some("one"),
                limit: 1,
            })
        };
        let failed = claim("phone").unwrap();
        assert!(claim("tv").is_err());
        drop(failed);
        let mut active = claim("tv").unwrap();
        assert!(active.deliver());
        tokio::time::advance(PLAYBACK_ACTIVE_RUNTIME_TTL).await;
        assert!(
            claim("phone").is_err(),
            "a long open response owns its slot"
        );
        drop(active);
        assert!(claim("phone").unwrap().deliver());
        tokio::time::advance(PLAYBACK_ACTIVE_RUNTIME_TTL / 2).await;
        slots.report(user, "phone", None, Some("one"), false);
        tokio::time::advance(PLAYBACK_ACTIVE_RUNTIME_TTL / 2).await;
        assert!(claim("tv").is_err(), "a matching heartbeat renews the slot");
        tokio::time::advance(PLAYBACK_ACTIVE_RUNTIME_TTL / 2).await;
        slots.report(user, "phone", None, Some("one"), false);
        assert!(
            claim("tv").is_ok(),
            "a late ping cannot revive expired playback"
        );
    }

    #[test]
    fn stream_limit_is_atomic_and_stale_stops_cannot_release_a_replacement() {
        let slots = StreamSlots::default();
        let user = Uuid::new_v4();
        let barrier = std::sync::Barrier::new(2);
        let attempt = |id| {
            barrier.wait();
            slots.claim(ClaimSlot {
                user,
                session: id,
                device_id: id,
                token_hash: None,
                item: 10,
                play_id: Some("first"),
                limit: 1,
            })
        };
        let (a, b) = std::thread::scope(|scope| {
            let peer = scope.spawn(|| attempt("phone"));
            (attempt("tv"), peer.join().unwrap())
        });
        assert_ne!(a.is_ok(), b.is_ok());
        let session = if a.is_ok() { "tv" } else { "phone" };
        let mut body = a.or(b).unwrap();
        assert!(body.deliver());
        let request = |play| {
            slots
                .claim(ClaimSlot {
                    user,
                    session,
                    device_id: session,
                    token_hash: None,
                    item: 10,
                    play_id: Some(play),
                    limit: 1,
                })
                .unwrap()
        };
        let mut old = request("first");
        slots.report(user, session, Some((10, 11)), Some("first"), true);
        assert!(request("next").deliver());
        assert!(!old.deliver(), "pending redirect was retired");
        assert!(!body.deliver(), "old transfer must stop sending bytes");
        slots.report(user, session, Some((10, 11)), Some("first"), true);
        assert!(
            slots
                .claim(ClaimSlot {
                    user,
                    session: "other",
                    device_id: "other",
                    token_hash: None,
                    item: 10,
                    play_id: None,
                    limit: 1,
                })
                .is_err()
        );
        slots.report(user, session, Some((9, 10)), Some("next"), true);
        assert!(
            slots
                .claim(ClaimSlot {
                    user,
                    session: "other",
                    device_id: "other",
                    token_hash: None,
                    item: 10,
                    play_id: None,
                    limit: 1,
                })
                .is_ok()
        );
    }

    #[test]
    fn unlimited_and_download_permits_abort_on_revocation_without_lingering_or_consuming_quota() {
        let slots = StreamSlots::default();
        let user_a = Uuid::new_v4();
        let user_b = Uuid::new_v4();
        let auth_a1 = test_auth(user_a, "sess-a1", "dev-tv", "tok-a1");
        let auth_a2 = test_auth(user_a, "sess-a2", "dev-phone", "tok-a2");
        let auth_b = test_auth(user_b, "sess-b", "dev-ipad", "tok-b");

        // Unlimited (`limit == 0`) still issues a revocation permit and cleans up immediately on drop.
        let mut transient = slots.reserve(&auth_a1, 0, 10, None).unwrap().unwrap();
        assert!(transient.deliver());
        assert!(slots.0.contains_key(&user_a));
        drop(transient);
        assert!(
            !slots.0.contains_key(&user_a),
            "unlimited slot must not linger for idle TTL after transfer ends"
        );

        // A download (`limit == 0`) must not consume `SimultaneousStreamLimit = 1` quota,
        // and stopping playback on the same session must not kill the download.
        let mut download = slots.reserve(&auth_a1, 0, 200, None).unwrap().unwrap();
        let mut playback = slots
            .reserve(&auth_a1, 1, 100, Some("ps-1"))
            .unwrap()
            .unwrap();
        assert!(download.deliver());
        assert!(playback.deliver());
        assert!(slots.reserve(&auth_a2, 1, 100, None).is_err());
        slots.report(user_a, "sess-a1", Some((100, 100)), Some("ps-1"), true);
        assert!(!playback.deliver(), "playback stop retires playback permit");
        assert!(
            download.deliver(),
            "playback stop must not sever a concurrent download permit"
        );

        // Device eviction aborts only matching device transfers across limit == 0 and limit > 0.
        let mut phone_unlimited = slots.reserve(&auth_a2, 0, 101, None).unwrap().unwrap();
        let mut ipad_unlimited = slots.reserve(&auth_b, 0, 102, None).unwrap().unwrap();
        assert!(phone_unlimited.deliver());
        assert!(ipad_unlimited.deliver());

        slots.evict_device("dev-tv");
        assert!(!download.deliver(), "device revocation must abort download");
        assert!(phone_unlimited.deliver());
        assert!(ipad_unlimited.deliver());

        // `evict_user_except` spares only the kept session.
        let mut tv_again = slots.reserve(&auth_a1, 0, 103, None).unwrap().unwrap();
        assert!(tv_again.deliver());
        slots.evict_user_except(user_a, Some("sess-a2"));
        assert!(!tv_again.deliver());
        assert!(phone_unlimited.deliver());
        assert!(ipad_unlimited.deliver());

        // Token-hash eviction aborts transfers even without knowing session_id and returns the session ID.
        let hash: [u8; 32] = Sha256::digest(b"tok-a2").into();
        let evicted = slots.evict_token_hash(&hash);
        assert_eq!(evicted, vec!["sess-a2"]);
        assert!(!phone_unlimited.deliver());
        assert!(ipad_unlimited.deliver());

        // `evict_session` and `evict_user` clear remaining entries cleanly.
        slots.evict_session(user_b, "sess-b");
        assert!(!ipad_unlimited.deliver());
    }
}
