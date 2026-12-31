use crate::authentication::AccessPrincipal;
use emby_core::config::MAX_IMAGE_RENDER_CONCURRENCY;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{Arc, Mutex as StdMutex},
};
use tokio::sync::oneshot;
use uuid::Uuid;

pub(super) const DEFAULT_MAX_WAITERS_PER_BUCKET: usize = 64;
pub(super) const DEFAULT_MAX_TOTAL_WAITERS: usize = 256;

/// Explicit scheduler bucket isolating anonymous artwork traffic, authenticated
/// users, and internal upload/portrait validation so unauthenticated callers
/// can never share a LIFO queue with internal validation or admin API keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RenderBucket {
    InternalValidation,
    Anonymous,
    Authenticated(Uuid),
}

impl From<AccessPrincipal> for RenderBucket {
    fn from(principal: AccessPrincipal) -> Self {
        match principal {
            AccessPrincipal::User(user_id) => Self::Authenticated(user_id),
            AccessPrincipal::UnboundAdminApiKey => Self::Authenticated(Uuid::nil()),
            AccessPrincipal::AnonymousImage => Self::Anonymous,
        }
    }
}

/// A small, bounded set of image decode lanes with newest-first dispatch per
/// bucket and round-robin fairness between buckets. This keeps a fast scroll
/// responsive without permitting one client or anonymous traffic to starve
/// everyone else's artwork requests or allowing unbounded waiters in memory.
pub(super) struct ImageRenderScheduler {
    pub(super) queue: StdMutex<ImageRenderQueue>,
}

pub(super) struct ImageRenderQueue {
    pub(super) active: usize,
    max_concurrent: usize,
    max_waiters_per_bucket: usize,
    max_total_waiters: usize,
    pub(super) total_waiters: usize,
    pub(super) pending: HashMap<RenderBucket, VecDeque<oneshot::Sender<ImageRenderPermit>>>,
    ring: VecDeque<RenderBucket>,
    in_ring: HashSet<RenderBucket>,
}

impl ImageRenderQueue {
    pub(super) fn new(
        max_concurrent: usize,
        max_waiters_per_bucket: usize,
        max_total_waiters: usize,
    ) -> Self {
        Self {
            active: 0,
            max_concurrent: max_concurrent.clamp(1, MAX_IMAGE_RENDER_CONCURRENCY),
            max_waiters_per_bucket,
            max_total_waiters,
            total_waiters: 0,
            pending: HashMap::new(),
            ring: VecDeque::new(),
            in_ring: HashSet::new(),
        }
    }
}

pub struct ImageRenderPermit {
    scheduler: Arc<ImageRenderScheduler>,
    armed: bool,
}

impl Drop for ImageRenderPermit {
    fn drop(&mut self) {
        if self.armed {
            self.scheduler.release();
        }
    }
}

struct PendingWaiterGuard<'a> {
    scheduler: &'a Arc<ImageRenderScheduler>,
    bucket: RenderBucket,
    receiver: Option<oneshot::Receiver<ImageRenderPermit>>,
}

impl Drop for PendingWaiterGuard<'_> {
    fn drop(&mut self) {
        let Some(mut receiver) = self.receiver.take() else {
            return;
        };
        receiver.close();
        let granted_permit = receiver.try_recv().ok();
        self.scheduler
            .cleanup_cancelled_waiter(self.bucket, granted_permit.is_none());
        // Drop any already-granted permit strictly after releasing `queue` so
        // its `Drop` -> `release()` never re-enters the lock.
        drop(granted_permit);
    }
}

impl ImageRenderScheduler {
    pub(super) fn new(max_concurrent: usize) -> Self {
        Self::with_caps(
            max_concurrent,
            DEFAULT_MAX_WAITERS_PER_BUCKET,
            DEFAULT_MAX_TOTAL_WAITERS,
        )
    }

    pub(super) fn with_caps(
        max_concurrent: usize,
        max_waiters_per_bucket: usize,
        max_total_waiters: usize,
    ) -> Self {
        Self {
            queue: StdMutex::new(ImageRenderQueue::new(
                max_concurrent,
                max_waiters_per_bucket,
                max_total_waiters,
            )),
        }
    }

    pub(super) fn set_max_concurrent(self: &Arc<Self>, limit: usize) {
        let clamped = limit.clamp(1, MAX_IMAGE_RENDER_CONCURRENCY);
        let mut to_grant = Vec::new();
        {
            let mut queue = self
                .queue
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            queue.max_concurrent = clamped;
            while queue.active < queue.max_concurrent {
                let Some(sender) = Self::pop_next_waiter(&mut queue) else {
                    break;
                };
                queue.active += 1;
                to_grant.push(sender);
            }
        }
        for sender in to_grant {
            let permit = ImageRenderPermit {
                scheduler: Arc::clone(self),
                armed: true,
            };
            if let Err(mut returned_permit) = sender.send(permit) {
                returned_permit.armed = false;
                self.release();
            }
        }
    }

    fn enqueue_waiter(
        queue: &mut ImageRenderQueue,
        bucket: RenderBucket,
    ) -> crate::AppResult<oneshot::Receiver<ImageRenderPermit>> {
        let bucket_len = queue.pending.get(&bucket).map_or(0, VecDeque::len);
        if bucket_len >= queue.max_waiters_per_bucket
            || queue.total_waiters >= queue.max_total_waiters
        {
            return Err(crate::AppError::ServiceUnavailable(
                "Image render queue is saturated".into(),
            ));
        }
        let (sender, receiver) = oneshot::channel();
        queue.pending.entry(bucket).or_default().push_back(sender);
        queue.total_waiters += 1;
        if queue.in_ring.insert(bucket) {
            queue.ring.push_back(bucket);
        }
        Ok(receiver)
    }

    fn pop_next_waiter(queue: &mut ImageRenderQueue) -> Option<oneshot::Sender<ImageRenderPermit>> {
        while let Some(bucket) = queue.ring.pop_front() {
            queue.in_ring.remove(&bucket);
            let Some(pending) = queue.pending.get_mut(&bucket) else {
                continue;
            };
            // Latest request wins for this bucket; buckets take turns through
            // the outer round-robin ring.
            let mut chosen = None;
            while let Some(sender) = pending.pop_back() {
                queue.total_waiters = queue.total_waiters.saturating_sub(1);
                if !sender.is_closed() {
                    chosen = Some(sender);
                    break;
                }
            }
            if pending.is_empty() {
                queue.pending.remove(&bucket);
            } else if queue.in_ring.insert(bucket) {
                queue.ring.push_back(bucket);
            }
            if chosen.is_some() {
                return chosen;
            }
        }
        None
    }

    fn cleanup_cancelled_waiter(&self, bucket: RenderBucket, needs_middle_scan: bool) {
        let mut queue = self
            .queue
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let (removed, empty) = {
            let Some(pending) = queue.pending.get_mut(&bucket) else {
                return;
            };
            let mut removed = 0usize;
            while pending.back().is_some_and(oneshot::Sender::is_closed) {
                pending.pop_back();
                removed += 1;
            }
            while pending.front().is_some_and(oneshot::Sender::is_closed) {
                pending.pop_front();
                removed += 1;
            }
            if needs_middle_scan && removed == 0 {
                let before = pending.len();
                pending.retain(|sender| !sender.is_closed());
                removed += before - pending.len();
            }
            (removed, pending.is_empty())
        };
        queue.total_waiters = queue.total_waiters.saturating_sub(removed);
        if empty {
            queue.pending.remove(&bucket);
            if queue.in_ring.remove(&bucket) {
                queue.ring.retain(|existing| *existing != bucket);
            }
        }
    }

    pub(super) async fn acquire(
        self: &Arc<Self>,
        bucket: RenderBucket,
    ) -> crate::AppResult<ImageRenderPermit> {
        let receiver = {
            let mut queue = self
                .queue
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if queue.active < queue.max_concurrent {
                queue.active += 1;
                None
            } else {
                Some(Self::enqueue_waiter(&mut queue, bucket)?)
            }
        };
        if let Some(receiver) = receiver {
            // Ownership of the active slot is transferred inside the oneshot
            // channel as an armed `ImageRenderPermit`. If this future is
            // cancelled after `send` and before `acquire` polls again,
            // `PendingWaiterGuard` closes the receiver, drains any already-sent
            // permit outside the mutex, and frees the waiter cap slot immediately.
            let mut guard = PendingWaiterGuard {
                scheduler: self,
                bucket,
                receiver: Some(receiver),
            };
            let Some(rx) = guard.receiver.as_mut() else {
                return Err(crate::AppError::InternalError(
                    "Image render waiter missing receiver".into(),
                ));
            };
            let result = rx.await;
            guard.receiver = None;
            return result.map_err(|_| {
                crate::AppError::InternalError("Image render scheduler stopped unexpectedly".into())
            });
        }
        Ok(ImageRenderPermit {
            scheduler: Arc::clone(self),
            armed: true,
        })
    }

    fn release(self: &Arc<Self>) {
        loop {
            let next = {
                let mut queue = self
                    .queue
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                // If `max_concurrent` was shrunk live below `active`, release
                // this lane without handing it to a waiter until active count
                // drops back under the new limit.
                if queue.active > queue.max_concurrent {
                    queue.active = queue.active.saturating_sub(1);
                    return;
                }
                match Self::pop_next_waiter(&mut queue) {
                    Some(sender) => sender,
                    None => {
                        queue.active = queue.active.saturating_sub(1);
                        return;
                    }
                }
            };

            let permit = ImageRenderPermit {
                scheduler: Arc::clone(self),
                armed: true,
            };
            match next.send(permit) {
                Ok(()) => return,
                Err(mut returned_permit) => {
                    // The waiter disconnected in the narrow window after
                    // `is_closed()`. Disarm before dropping so `Arc` refcount
                    // is released cleanly without recursive `release()`, then
                    // continue trying the next queued waiter.
                    returned_permit.armed = false;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::AppError;
    use futures_util::poll;

    type Result = std::result::Result<(), Box<dyn std::error::Error>>;

    #[tokio::test]
    async fn image_render_scheduler_prefers_latest_request_without_starving_other_users() -> Result
    {
        let scheduler = Arc::new(ImageRenderScheduler::new(1));
        let a = RenderBucket::Authenticated(Uuid::new_v4());
        let b = RenderBucket::Authenticated(Uuid::new_v4());
        let first = scheduler.acquire(a).await?;
        let mut oldest = Box::pin(scheduler.acquire(a));
        let mut other = Box::pin(scheduler.acquire(b));
        let mut latest = Box::pin(scheduler.acquire(a));
        assert!(poll!(&mut oldest).is_pending());
        assert!(poll!(&mut other).is_pending());
        assert!(poll!(&mut latest).is_pending());
        drop(first);
        for mut waiter in [latest, other, oldest] {
            let std::task::Poll::Ready(permit) = poll!(&mut waiter) else {
                panic!("wrong waiter order")
            };
            drop(permit?);
        }
        Ok(())
    }

    #[tokio::test]
    async fn image_render_scheduler_never_discards_a_queued_request() -> Result {
        let scheduler = Arc::new(ImageRenderScheduler::new(1));
        let user = RenderBucket::Authenticated(Uuid::new_v4());
        let active = scheduler.acquire(user).await?;
        let mut waiters = Vec::new();
        for _ in 0..17 {
            let mut waiter = Box::pin(scheduler.acquire(user));
            assert!(poll!(&mut waiter).is_pending());
            waiters.push(waiter);
        }
        drop(active);
        for mut waiter in waiters.into_iter().rev() {
            let std::task::Poll::Ready(permit) = poll!(&mut waiter) else {
                panic!("missing queued waiter")
            };
            drop(permit?);
        }
        Ok(())
    }

    #[tokio::test]
    async fn image_render_scheduler_allows_its_bounded_parallelism() -> Result {
        let scheduler = Arc::new(ImageRenderScheduler::new(2));
        let first = scheduler
            .acquire(RenderBucket::Authenticated(Uuid::new_v4()))
            .await?;
        let _second = scheduler
            .acquire(RenderBucket::Authenticated(Uuid::new_v4()))
            .await?;
        let mut third = Box::pin(scheduler.acquire(RenderBucket::Authenticated(Uuid::new_v4())));
        assert!(poll!(&mut third).is_pending());
        drop(first);
        assert!(matches!(poll!(&mut third), std::task::Poll::Ready(Ok(_))));
        Ok(())
    }

    #[tokio::test]
    async fn image_render_scheduler_set_max_concurrent_wakes_waiters_live() -> Result {
        let scheduler = Arc::new(ImageRenderScheduler::new(1));
        let _first = scheduler
            .acquire(RenderBucket::Authenticated(Uuid::new_v4()))
            .await?;
        let mut second = Box::pin(scheduler.acquire(RenderBucket::Authenticated(Uuid::new_v4())));
        assert!(poll!(&mut second).is_pending());
        scheduler.set_max_concurrent(3);
        assert!(matches!(poll!(&mut second), std::task::Poll::Ready(Ok(_))));
        Ok(())
    }

    #[tokio::test]
    async fn image_render_scheduler_recovers_slot_when_granted_waiter_is_cancelled_before_polling()
    -> Result {
        let scheduler = Arc::new(ImageRenderScheduler::new(1));
        let id = RenderBucket::Authenticated(Uuid::new_v4());
        let first = scheduler.acquire(id).await?;
        let mut doomed = Box::pin(scheduler.acquire(id));
        assert!(poll!(&mut doomed).is_pending());
        for _ in 0..100 {
            let mut cancelled = Box::pin(scheduler.acquire(id));
            assert!(poll!(&mut cancelled).is_pending());
        }
        drop(first);
        drop(doomed);
        let mut next = Box::pin(scheduler.acquire(id));
        assert!(matches!(poll!(&mut next), std::task::Poll::Ready(Ok(_))));
        let queue = emby_core::concurrency::lock_unpoisoned(&scheduler.queue);
        assert_eq!(queue.active, 0);
        assert_eq!(queue.total_waiters, 0);
        assert!(queue.pending.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn render_buckets_isolate_anonymous_internal_validation_and_authenticated_users() -> Result
    {
        assert_eq!(
            RenderBucket::from(AccessPrincipal::AnonymousImage),
            RenderBucket::Anonymous
        );
        assert_eq!(
            RenderBucket::from(AccessPrincipal::UnboundAdminApiKey),
            RenderBucket::Authenticated(Uuid::nil())
        );
        assert_ne!(RenderBucket::Anonymous, RenderBucket::InternalValidation);
        assert_ne!(
            RenderBucket::Anonymous,
            RenderBucket::Authenticated(Uuid::nil())
        );
        assert_ne!(
            RenderBucket::InternalValidation,
            RenderBucket::Authenticated(Uuid::nil())
        );

        let scheduler = Arc::new(ImageRenderScheduler::with_caps(1, 2, 10));
        let active = scheduler.acquire(RenderBucket::InternalValidation).await?;
        let mut anon_1 = Box::pin(scheduler.acquire(RenderBucket::Anonymous));
        let mut anon_2 = Box::pin(scheduler.acquire(RenderBucket::Anonymous));
        let mut validation = Box::pin(scheduler.acquire(RenderBucket::InternalValidation));
        let mut admin_key = Box::pin(scheduler.acquire(RenderBucket::Authenticated(Uuid::nil())));
        assert!(poll!(&mut anon_1).is_pending());
        assert!(poll!(&mut anon_2).is_pending());
        assert!(poll!(&mut validation).is_pending());
        assert!(poll!(&mut admin_key).is_pending());

        // Anonymous bucket is capped at 2, while other buckets remain unaffected.
        let mut anon_overflow = Box::pin(scheduler.acquire(RenderBucket::Anonymous));
        assert!(matches!(
            poll!(&mut anon_overflow),
            std::task::Poll::Ready(Err(AppError::ServiceUnavailable(_)))
        ));

        // Round-robin grants Anonymous (LIFO: anon_2), then InternalValidation,
        // then Authenticated(nil), then remaining Anonymous (anon_1).
        drop(active);
        for mut waiter in [anon_2, validation, admin_key, anon_1] {
            let std::task::Poll::Ready(permit) = poll!(&mut waiter) else {
                panic!("expected round-robin bucket isolation order");
            };
            drop(permit?);
        }
        Ok(())
    }

    #[tokio::test]
    async fn scheduler_enforces_per_bucket_and_global_waiter_caps_and_reclaims_on_cancel() -> Result
    {
        let scheduler = Arc::new(ImageRenderScheduler::with_caps(1, 3, 4));
        let a = RenderBucket::Authenticated(Uuid::new_v4());
        let b = RenderBucket::Authenticated(Uuid::new_v4());
        let c = RenderBucket::Anonymous;
        let active = scheduler.acquire(a).await?;

        let mut a1 = Box::pin(scheduler.acquire(a));
        let mut a2 = Box::pin(scheduler.acquire(a));
        let mut a3 = Box::pin(scheduler.acquire(a));
        assert!(poll!(&mut a1).is_pending());
        assert!(poll!(&mut a2).is_pending());
        assert!(poll!(&mut a3).is_pending());

        // Per-bucket cap hit on `a`.
        let mut a4 = Box::pin(scheduler.acquire(a));
        assert!(matches!(
            poll!(&mut a4),
            std::task::Poll::Ready(Err(AppError::ServiceUnavailable(_)))
        ));

        // Bucket `b` can still use the remaining global slot (total = 4).
        let mut b1 = Box::pin(scheduler.acquire(b));
        assert!(poll!(&mut b1).is_pending());

        // Global cap hit on bucket `c`.
        let mut c1 = Box::pin(scheduler.acquire(c));
        assert!(matches!(
            poll!(&mut c1),
            std::task::Poll::Ready(Err(AppError::ServiceUnavailable(_)))
        ));

        // Cancelling the true middle waiter `a2` frees both per-bucket and global capacity.
        drop(a2);
        let mut c2 = Box::pin(scheduler.acquire(c));
        assert!(poll!(&mut c2).is_pending());

        drop(active);
        for mut waiter in [a3, b1, c2, a1] {
            let std::task::Poll::Ready(permit) = poll!(&mut waiter) else {
                panic!("expected remaining waiters to acquire permit");
            };
            drop(permit?);
        }
        let queue = emby_core::concurrency::lock_unpoisoned(&scheduler.queue);
        assert_eq!(queue.active, 0);
        assert_eq!(queue.total_waiters, 0);
        assert!(queue.pending.is_empty());
        assert!(queue.in_ring.is_empty());
        assert!(queue.ring.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn cancelling_last_waiter_removes_bucket_from_ring_and_preserves_fairness() -> Result {
        let scheduler = Arc::new(ImageRenderScheduler::with_caps(1, 4, 16));
        let a = RenderBucket::Authenticated(Uuid::new_v4());
        let b = RenderBucket::Authenticated(Uuid::new_v4());
        let c = RenderBucket::Authenticated(Uuid::new_v4());
        let active = scheduler.acquire(a).await?;

        let mut a1 = Box::pin(scheduler.acquire(a));
        assert!(poll!(&mut a1).is_pending());
        drop(a1);

        {
            let queue = emby_core::concurrency::lock_unpoisoned(&scheduler.queue);
            assert!(queue.pending.is_empty());
            assert!(queue.in_ring.is_empty());
            assert!(queue.ring.is_empty());
        }

        let mut b1 = Box::pin(scheduler.acquire(b));
        let mut c1 = Box::pin(scheduler.acquire(c));
        let mut a2 = Box::pin(scheduler.acquire(a));
        assert!(poll!(&mut b1).is_pending());
        assert!(poll!(&mut c1).is_pending());
        assert!(poll!(&mut a2).is_pending());

        // `b` and `c` must be granted before re-enqueued `a`.
        drop(active);
        for mut waiter in [b1, c1, a2] {
            let std::task::Poll::Ready(permit) = poll!(&mut waiter) else {
                panic!("expected FIFO round-robin order [b, c, a]");
            };
            drop(permit?);
        }
        Ok(())
    }
}
