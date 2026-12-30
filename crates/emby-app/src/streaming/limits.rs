//! One place per authenticated login, shared by ranges, playlists and segments.
//! Admission precedes external work. Only successful delivery starts the idle TTL.
use crate::{AppError, AppResult, authentication::AuthenticatedUser};
use dashmap::DashMap;
use emby_catalog::access::MediaPermissions;
use emby_playback::PLAYBACK_ACTIVE_RUNTIME_TTL;
use std::sync::{Arc, Weak};
use tokio::time::Instant;
use uuid::Uuid;

#[derive(Clone, Default)]
pub(crate) struct StreamSlots(Arc<DashMap<Uuid, Vec<Slot>>>);

struct Slot {
    session: Arc<str>,
    item: i64,
    play_id: Option<String>,
    last: Option<Instant>,
}

impl Slot {
    fn live(&self, now: Instant) -> bool {
        // Pending work and open response bodies own a reference too, including
        // long progressive transfers from clients that never send heartbeats.
        Arc::weak_count(&self.session) > 0
            || self
                .last
                .is_some_and(|t| now.duration_since(t) < PLAYBACK_ACTIVE_RUNTIME_TTL)
    }
}

/// Cancelling a request simply drops its reference. There is no issued slot
/// to renew on a failed first request, nor can it undo a concurrent success.
pub struct StreamPermit {
    slots: StreamSlots,
    user: Uuid,
    session: Weak<str>,
    started: bool,
    item: i64,
    play_id: Option<String>,
}

impl StreamPermit {
    /// Publish on the first byte or redirect. A Stop drops the sole strong
    /// owner so that a slow resolver or body cannot resume a retired stream.
    pub fn deliver(&mut self) -> bool {
        if self.started {
            return self.session.strong_count() > 0;
        }
        let Some(mut slots) = self.slots.0.get_mut(&self.user) else {
            return false;
        };
        let Some(owner) = self.session.upgrade() else {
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

impl StreamSlots {
    pub(super) fn reserve(
        &self,
        auth: &AuthenticatedUser,
        limit: u32,
        item: i64,
        play_id: Option<&str>,
    ) -> AppResult<Option<StreamPermit>> {
        if limit == 0 {
            return Ok(None);
        }
        self.claim(auth.user_id, &auth.session_id, item, play_id, limit)
            .map(Some)
    }

    fn claim(
        &self,
        user: Uuid,
        session: &str,
        item: i64,
        play_id: Option<&str>,
        limit: u32,
    ) -> AppResult<StreamPermit> {
        let now = Instant::now();
        let play_id = play_id.map(str::trim).filter(|s| !s.is_empty());
        let mut slots = self.0.entry(user).or_default();
        slots.retain(|s| s.live(now));
        let session = if let Some(slot) = slots.iter().find(|s| &*s.session == session) {
            Arc::downgrade(&slot.session)
        } else {
            if slots.len() >= limit as usize {
                return Err(AppError::Forbidden("已达到当前用户的并发播放上限".into()));
            }
            let session: Arc<str> = session.into();
            slots.push(Slot {
                session: session.clone(),
                item,
                play_id: play_id.map(str::to_owned),
                last: None,
            });
            Arc::downgrade(&session)
        };
        Ok(StreamPermit {
            slots: self.clone(),
            started: false,
            user,
            session,
            item,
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
        self.0.remove_if_mut(&user, |_, slots| {
            slots.retain_mut(|slot| {
                if !slot.live(now) {
                    return false;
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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn stream_limit_counts_logins_and_reclaims_idle_delivery() {
        let slots = StreamSlots::default();
        let user = Uuid::new_v4();
        let claim = |device| slots.claim(user, device, 10, Some("one"), 1);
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
            slots.claim(user, id, 10, Some("first"), 1)
        };
        let (a, b) = std::thread::scope(|scope| {
            let peer = scope.spawn(|| attempt("phone"));
            (attempt("tv"), peer.join().unwrap())
        });
        assert_ne!(a.is_ok(), b.is_ok());
        let session = if a.is_ok() { "tv" } else { "phone" };
        let mut body = a.or(b).unwrap();
        assert!(body.deliver());
        let request = |play| slots.claim(user, session, 10, Some(play), 1).unwrap();
        let mut old = request("first");
        slots.report(user, session, Some((10, 11)), Some("first"), true);
        assert!(request("next").deliver());
        assert!(!old.deliver(), "pending redirect was retired");
        assert!(!body.deliver(), "old transfer must stop sending bytes");
        slots.report(user, session, Some((10, 11)), Some("first"), true);
        assert!(slots.claim(user, "other", 10, None, 1).is_err());
        slots.report(user, session, Some((9, 10)), Some("next"), true);
        assert!(slots.claim(user, "other", 10, None, 1).is_ok());
    }
}
