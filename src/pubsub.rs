//! Passes published messages to the clients subscribed to a channel.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex, MutexGuard},
};

use bytes::Bytes;
use tokio::sync::mpsc::{self, Receiver, Sender};

/// Messages that may wait for a slow subscriber before it is dropped.
const BACKLOG: usize = 1024;

/// A message published to a channel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    /// The channel it was published to.
    pub channel: Bytes,
    /// The content.
    pub payload: Bytes,
}

/// Knows which clients are subscribed to which channels.
#[derive(Debug, Default)]
pub struct Hub(Mutex<State>);

#[derive(Debug, Default)]
struct State {
    next_id: u64,
    clients: HashMap<u64, Sender<Message>>,
    channels: HashMap<Bytes, HashSet<u64>>,
}

impl State {
    fn leave(&mut self, id: u64, channel: &Bytes) {
        if let Some(members) = self.channels.get_mut(channel) {
            members.remove(&id);
            if members.is_empty() {
                self.channels.remove(channel);
            }
        }
    }
}

impl Hub {
    /// Sends a message to every subscriber of a channel, and returns how many there were.
    ///
    /// Never waits. A subscriber too slow to keep up is dropped, so that it cannot
    /// slow down the publisher or use up the server's memory.
    pub fn publish(&self, channel: &Bytes, payload: &Bytes) -> usize {
        let mut state = self.state();
        let Some(members) = state.channels.get(channel) else {
            return 0;
        };
        let message = Message {
            channel: channel.clone(),
            payload: payload.clone(),
        };
        let mut too_slow = Vec::new();
        let mut sent = 0;
        for id in members {
            match state.clients.get(id).map(|c| c.try_send(message.clone())) {
                Some(Ok(())) => sent += 1,
                _ => too_slow.push(*id),
            }
        }
        for id in too_slow {
            // Dropping the sender ends the subscriber's stream, which closes the client.
            state.clients.remove(&id);
            state.leave(id, channel);
        }
        sent
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.0
            .lock()
            .expect("no thread panicked while changing subscriptions")
    }
}

/// One client's subscriptions. Dropping it cancels them all.
#[derive(Debug)]
pub struct Subscriber {
    hub: Arc<Hub>,
    id: u64,
    channels: HashSet<Bytes>,
    messages: Receiver<Message>,
}

impl Subscriber {
    /// Registers a client that is not subscribed to anything yet.
    #[must_use]
    pub fn new(hub: Arc<Hub>) -> Self {
        let (sender, messages) = mpsc::channel(BACKLOG);
        let id = {
            let mut state = hub.state();
            state.next_id += 1;
            let id = state.next_id;
            state.clients.insert(id, sender);
            id
        };
        Self {
            hub,
            id,
            channels: HashSet::new(),
            messages,
        }
    }

    /// Joins a channel. Joining twice has no effect.
    pub fn subscribe(&mut self, channel: &Bytes) {
        let channel = Bytes::copy_from_slice(channel);
        if self.channels.insert(channel.clone()) {
            let mut state = self.hub.state();
            state.channels.entry(channel).or_default().insert(self.id);
        }
    }

    /// Leaves a channel. Leaving one that was not joined has no effect.
    pub fn unsubscribe(&mut self, channel: &Bytes) {
        if self.channels.remove(channel) {
            self.hub.state().leave(self.id, channel);
        }
    }

    /// Returns the channels this client has joined, in no fixed order.
    pub fn channels(&self) -> impl ExactSizeIterator<Item = &Bytes> {
        self.channels.iter()
    }

    /// Waits for the next message. `None` means the client was too slow and was dropped.
    ///
    /// No message is lost if the returned future is dropped early.
    pub async fn next(&mut self) -> Option<Message> {
        self.messages.recv().await
    }
}

impl Drop for Subscriber {
    fn drop(&mut self) {
        let mut state = self.hub.state();
        state.clients.remove(&self.id);
        for channel in &self.channels {
            state.leave(self.id, channel);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn slow_subscriber_is_dropped_without_affecting_others() {
        let hub = Arc::new(Hub::default());
        let (news, text) = (Bytes::from_static(b"news"), Bytes::from_static(b"x"));
        let mut slow = Subscriber::new(Arc::clone(&hub));
        let mut fast = Subscriber::new(Arc::clone(&hub));
        slow.subscribe(&news);
        fast.subscribe(&news);

        for _ in 0..BACKLOG {
            assert_eq!(hub.publish(&news, &text), 2);
            fast.next().await.unwrap();
        }
        assert_eq!(hub.publish(&news, &text), 1, "the slow one is dropped");
        assert!(fast.next().await.is_some());

        for _ in 0..BACKLOG {
            assert!(slow.next().await.is_some());
        }
        assert_eq!(slow.next().await, None, "then its stream ends");
    }

    #[test]
    fn dropped_subscriber_leaves_nothing_behind() {
        let hub = Arc::new(Hub::default());
        let mut client = Subscriber::new(Arc::clone(&hub));
        client.subscribe(&Bytes::from_static(b"a"));
        drop(client);
        let state = hub.state();
        assert!(state.clients.is_empty() && state.channels.is_empty());
    }
}
