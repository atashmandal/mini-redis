//! Lets clients wait until a list has items.

use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicUsize, Ordering},
    },
};

use bytes::Bytes;
use tokio::sync::Notify;

/// Knows which lists are being waited on.
///
/// A client registers first and looks at the list second. An item added before
/// the look is found by it, and one added after it causes a wake-up.
///
/// Adding items wakes one client. Whoever takes an item and leaves others behind
/// wakes the next, so no item is left while a client waits for it.
#[derive(Debug, Default)]
pub(crate) struct Waiters {
    /// How many clients are waiting, so that adding items is cheap when none are.
    count: AtomicUsize,
    lists: Mutex<HashMap<Bytes, List>>,
}

#[derive(Debug, Default)]
struct List {
    clients: usize,
    added: Arc<Notify>,
}

impl Waiters {
    pub(crate) fn register(&self, key: &Bytes) -> Waiting<'_> {
        let key = Bytes::copy_from_slice(key);
        self.count.fetch_add(1, Ordering::Relaxed);
        let mut lists = self.lists();
        let list = lists.entry(key.clone()).or_default();
        list.clients += 1;
        Waiting {
            added: Arc::clone(&list.added),
            waiters: self,
            key,
        }
    }

    /// Wakes one client waiting for `key`. Call this after adding items.
    pub(crate) fn wake(&self, key: &Bytes) {
        // Relaxed is enough: a client that found the list empty held the shard lock
        // before the item was added, and it had already registered by then.
        if self.count.load(Ordering::Relaxed) > 0 {
            if let Some(list) = self.lists().get(key) {
                list.added.notify_one();
            }
        }
    }

    fn lists(&self) -> MutexGuard<'_, HashMap<Bytes, List>> {
        self.lists
            .lock()
            .expect("no thread panicked while changing the waiting clients")
    }
}

/// A client waiting for a list. Dropping it stops the wait.
#[derive(Debug)]
pub struct Waiting<'store> {
    waiters: &'store Waiters,
    key: Bytes,
    added: Arc<Notify>,
}

impl Waiting<'_> {
    /// Waits until the list may have items. Another client may still take them first.
    ///
    /// If the returned future is dropped early, the wake-up goes to another client.
    pub async fn items_added(&self) {
        self.added.notified().await;
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.waiters.count.fetch_sub(1, Ordering::Relaxed);
        let mut lists = self.waiters.lists();
        if let Some(list) = lists.get_mut(&self.key) {
            list.clients -= 1;
            if list.clients == 0 {
                lists.remove(&self.key);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nothing_is_left_behind_when_clients_stop_waiting() {
        let waiters = Waiters::default();
        let key = Bytes::from_static(b"k");
        let first = waiters.register(&key);
        let second = waiters.register(&key);
        drop(first);
        assert_eq!(waiters.lists().len(), 1);
        drop(second);
        assert!(waiters.lists().is_empty());
        assert_eq!(waiters.count.load(Ordering::Relaxed), 0);
    }
}
