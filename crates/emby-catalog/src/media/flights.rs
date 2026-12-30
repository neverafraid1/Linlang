//! Share the result of an in-flight read, even if it exceeds the cache budget.
//! A watch channel is created only if another reader actually joins the load.
use emby_core::concurrency::lock_unpoisoned;
use std::{
    collections::{HashMap, hash_map::Entry},
    sync::Mutex,
};
use tokio::sync::watch;

type Publisher<T> = watch::Sender<Option<T>>;

pub(super) struct Flights<T>(Mutex<HashMap<String, Option<Publisher<T>>>>);

impl<T> Default for Flights<T> {
    fn default() -> Self {
        Self(Mutex::default())
    }
}

pub(super) enum Claim<'a, T> {
    Load(Loader<'a, T>),
    Wait(Waiter<T>),
}

pub(super) struct Waiter<T>(watch::Receiver<Option<T>>);

impl<T: Clone> Waiter<T> {
    // A closed, never-published channel means the owner was cancelled.
    pub(super) async fn result(mut self) -> Option<T> {
        self.0.changed().await.ok()?;
        self.0.borrow_and_update().clone()
    }
}

pub(super) struct Loader<'a, T> {
    registry: &'a Flights<T>,
    key: String,
    published: bool,
}

impl<T> Flights<T> {
    pub(super) fn claim(&self, key: String) -> Claim<'_, T> {
        match lock_unpoisoned(&self.0).entry(key.clone()) {
            Entry::Vacant(entry) => {
                entry.insert(None);
                Claim::Load(Loader {
                    registry: self,
                    key,
                    published: false,
                })
            }
            Entry::Occupied(mut entry) => {
                let sender = entry
                    .get_mut()
                    .get_or_insert_with(|| watch::channel(None).0);
                Claim::Wait(Waiter(sender.subscribe()))
            }
        }
    }
}

impl<T> Loader<'_, T> {
    pub(super) fn publish(mut self, result: T) {
        self.published = true;
        let sender = lock_unpoisoned(&self.registry.0).remove(&self.key);
        if let Some(Some(sender)) = sender {
            let _ = sender.send(Some(result));
        }
    }
}

impl<T> Drop for Loader<'_, T> {
    fn drop(&mut self) {
        if !self.published {
            let sender = lock_unpoisoned(&self.registry.0).remove(&self.key);
            drop(sender);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancelled_owner_releases_waiters_and_different_keys_are_independent() {
        let flights = Flights::<i64>::default();
        let Claim::Load(first) = flights.claim("a".into()) else {
            panic!()
        };
        let Claim::Wait(wait) = flights.claim("a".into()) else {
            panic!()
        };
        let Claim::Load(other) = flights.claim("b".into()) else {
            panic!()
        };
        let Claim::Wait(second) = flights.claim("b".into()) else {
            panic!()
        };
        other.publish(7);
        assert_eq!(second.result().await, Some(7));
        drop(first);
        assert!(wait.result().await.is_none());
        assert!(matches!(flights.claim("a".into()), Claim::Load(_)));
    }

    #[tokio::test]
    async fn cancelled_waiters_leave_no_registration_on_a_slow_read() {
        let flights = Flights::<i64>::default();
        let Claim::Load(owner) = flights.claim("a".into()) else {
            panic!()
        };
        let Claim::Wait(remaining) = flights.claim("a".into()) else {
            panic!()
        };
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        for _ in 0..1000 {
            let Claim::Wait(wait) = flights.claim("a".into()) else {
                panic!()
            };
            let mut pending = std::pin::pin!(wait.result());
            assert!(pending.as_mut().poll(&mut cx).is_pending());
        }
        let receivers = lock_unpoisoned(&flights.0)["a"]
            .as_ref()
            .map(Publisher::receiver_count);
        assert_eq!(receivers, Some(1));
        owner.publish(8);
        assert_eq!(remaining.result().await, Some(8));
    }
}
