//! The data: string and list values, with optional expiry.
//!
//! Keys are split across shards, each behind its own lock, so clients using
//! different keys rarely wait for each other. Every change is added to the log
//! while the key's shard is still locked. That makes the order of a key's
//! changes in the log match the order they happened in memory.

use std::{
    collections::{BTreeSet, HashMap, VecDeque},
    error::Error,
    fmt,
    hash::{BuildHasher, RandomState},
    io,
    path::Path,
    sync::{Mutex, MutexGuard},
    time::{SystemTime, UNIX_EPOCH},
};

use bytes::Bytes;

use crate::{
    aof::{self, Log},
    command::Command,
    resp::Reply,
};

/// How many expired keys to remove before letting other clients use the shard.
const PURGE_BATCH: usize = 256;

/// A point in time, in milliseconds since 1970.
pub type Millis = u64;

/// When a key should expire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Expiry {
    /// This many milliseconds from now. Zero or less means immediately.
    In(i64),
    /// At this time, in milliseconds since 1970.
    At(i64),
}

/// When a `SET` should take effect.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Condition {
    /// Only if the key does not exist.
    Missing,
    /// Only if the key exists.
    Exists,
}

/// An end of a list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum End {
    /// The head, used by `LPUSH` and `LPOP`.
    Left,
    /// The tail, used by `RPUSH` and `RPOP`.
    Right,
}

/// How long a key has left.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeToLive {
    /// The key does not exist.
    Missing,
    /// The key never expires.
    Forever,
    /// The key expires in this many milliseconds.
    Remaining(Millis),
}

/// An operation that does not fit the value stored at the key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreError {
    /// A list command was used on a string, or the reverse.
    WrongType,
    /// The value is not a whole number.
    NotInteger,
    /// The result does not fit in 64 bits.
    Overflow,
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::WrongType => "Operation against a key holding the wrong kind of value",
            Self::NotInteger => "value is not an integer or out of range",
            Self::Overflow => "increment or decrement would overflow",
        })
    }
}

impl Error for StoreError {}

/// Whether the log can be rewritten now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogState {
    /// The store keeps no log.
    Disabled,
    /// A rewrite is already running.
    Rewriting,
    /// A rewrite can start.
    Ready,
}

#[derive(Debug, Clone)]
enum Value {
    Text(Bytes),
    List(VecDeque<Bytes>),
}

#[derive(Debug, Clone)]
struct Entry {
    value: Value,
    deadline: Option<Millis>,
}

/// One slice of the keys.
///
/// `deadlines` holds exactly the keys that have a deadline, soonest first, so
/// finding expired keys does not need a scan. Only the methods here change it.
#[derive(Debug, Default)]
struct Shard {
    entries: HashMap<Bytes, Entry>,
    deadlines: BTreeSet<(Millis, Bytes)>,
}

impl Shard {
    fn insert(&mut self, key: Bytes, value: Value, deadline: Option<Millis>) {
        self.remove(&key);
        if let Some(at) = deadline {
            self.deadlines.insert((at, key.clone()));
        }
        self.entries.insert(key, Entry { value, deadline });
    }

    fn remove(&mut self, key: &Bytes) -> bool {
        let Some(entry) = self.entries.remove(key) else {
            return false;
        };
        if let Some(at) = entry.deadline {
            self.deadlines.remove(&(at, key.clone()));
        }
        true
    }

    /// Returns `false` if the key does not exist.
    fn set_deadline(&mut self, key: &Bytes, deadline: Option<Millis>) -> bool {
        let Some(entry) = self.entries.remove(key) else {
            return false;
        };
        if let Some(at) = entry.deadline {
            self.deadlines.remove(&(at, key.clone()));
        }
        // Copied, because `key` may share a client's whole request buffer.
        self.insert(Bytes::copy_from_slice(key), entry.value, deadline);
        true
    }

    fn list(&self, key: &Bytes) -> Result<Option<&VecDeque<Bytes>>, StoreError> {
        match self.entries.get(key).map(|entry| &entry.value) {
            None => Ok(None),
            Some(Value::List(list)) => Ok(Some(list)),
            Some(Value::Text(_)) => Err(StoreError::WrongType),
        }
    }

    fn list_mut(&mut self, key: &Bytes) -> Result<Option<&mut VecDeque<Bytes>>, StoreError> {
        match self.entries.get_mut(key).map(|entry| &mut entry.value) {
            None => Ok(None),
            Some(Value::List(list)) => Ok(Some(list)),
            Some(Value::Text(_)) => Err(StoreError::WrongType),
        }
    }
}

/// A thread-safe key-value store.
pub struct Store {
    shards: Box<[Mutex<Shard>]>,
    hasher: RandomState,
    clock: Box<dyn Fn() -> Millis + Send + Sync>,
    log: Option<Log>,
}

impl fmt::Debug for Store {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Store")
            .field("shards", &self.shards.len())
            .finish_non_exhaustive()
    }
}

impl Store {
    /// Creates an empty store that is lost when the process ends.
    ///
    /// # Panics
    ///
    /// Panics if `shards` is zero.
    #[must_use]
    pub fn in_memory(shards: usize) -> Self {
        Self::with_clock(shards, system_time)
    }

    fn with_clock(shards: usize, clock: impl Fn() -> Millis + Send + Sync + 'static) -> Self {
        assert!(shards > 0, "a store needs at least one shard");
        Self {
            shards: (0..shards).map(|_| Mutex::default()).collect(),
            hasher: RandomState::new(),
            clock: Box::new(clock),
            log: None,
        }
    }

    /// Loads a store from its log, creating the log if needed, and keeps it up to date.
    ///
    /// # Errors
    ///
    /// Returns an error if the log cannot be read or written, or is damaged
    /// anywhere other than in an unfinished last entry.
    ///
    /// # Panics
    ///
    /// Panics if `shards` is zero.
    pub fn open(path: &Path, shards: usize) -> io::Result<Self> {
        // Nothing may expire during the replay: a key that is past its deadline now
        // may have been made permanent by a later entry. The log says when keys died.
        let mut store = Self::with_clock(shards, || 0);
        aof::replay(path, |args| match Command::from_args(args) {
            Ok(Command::Data(command)) => match command.execute(&store) {
                Reply::Error(error) => Err(error),
                _ => Ok(()),
            },
            Ok(_) => Err("not a data command".to_owned()),
            Err(error) => Err(error.to_string()),
        })?;
        store.clock = Box::new(system_time);
        store.log = Some(Log::open(path)?);
        Ok(store)
    }

    /// Returns the text at `key`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::WrongType`] if the key holds a list.
    pub fn get(&self, key: &Bytes) -> Result<Option<Bytes>, StoreError> {
        match self.shard(key).entries.get(key).map(|entry| &entry.value) {
            None => Ok(None),
            Some(Value::Text(text)) => Ok(Some(text.clone())),
            Some(Value::List(_)) => Err(StoreError::WrongType),
        }
    }

    /// Stores text at `key`, replacing any value and expiry.
    ///
    /// Returns `false` if the condition was not met.
    pub fn set(
        &self,
        key: &Bytes,
        text: &Bytes,
        expiry: Option<Expiry>,
        condition: Option<Condition>,
    ) -> bool {
        let deadline = expiry.map(|expiry| self.deadline(expiry));
        let mut shard = self.shard(key);
        let exists = shard.entries.contains_key(key);
        match condition {
            Some(Condition::Missing) if exists => return false,
            Some(Condition::Exists) if !exists => return false,
            _ => {}
        }
        self.put_text(&mut shard, key, text, deadline);
        true
    }

    /// Deletes a key. Returns `false` if it did not exist.
    pub fn delete(&self, key: &Bytes) -> bool {
        let mut shard = self.shard(key);
        let existed = shard.remove(key);
        if existed {
            self.record(&[b"DEL", key]);
        }
        existed
    }

    /// Returns whether a key exists.
    pub fn exists(&self, key: &Bytes) -> bool {
        self.shard(key).entries.contains_key(key)
    }

    /// Adds to the number at `key`, treating a missing key as zero and keeping its expiry.
    ///
    /// # Errors
    ///
    /// Returns an error if the value is not a whole number or the result does not fit.
    pub fn increment(&self, key: &Bytes, by: i64) -> Result<i64, StoreError> {
        let mut shard = self.shard(key);
        let (old, deadline) = match shard.entries.get(key) {
            None => (0, None),
            Some(entry) => match &entry.value {
                Value::Text(text) => (
                    parse_integer(text).ok_or(StoreError::NotInteger)?,
                    entry.deadline,
                ),
                Value::List(_) => return Err(StoreError::WrongType),
            },
        };
        let new = old.checked_add(by).ok_or(StoreError::Overflow)?;
        self.put_text(&mut shard, key, new.to_string().as_bytes(), deadline);
        Ok(new)
    }

    /// Sets when a key expires. Returns `false` if the key does not exist.
    pub fn expire(&self, key: &Bytes, expiry: Expiry) -> bool {
        let deadline = self.deadline(expiry);
        let mut shard = self.shard(key);
        if deadline <= (self.clock)() {
            let existed = shard.remove(key);
            if existed {
                self.record(&[b"DEL", key]);
            }
            return existed;
        }
        let existed = shard.set_deadline(key, Some(deadline));
        if existed {
            self.record(&[b"PEXPIREAT", key, deadline.to_string().as_bytes()]);
        }
        existed
    }

    /// Stops a key from expiring. Returns `false` if it had no expiry.
    pub fn persist(&self, key: &Bytes) -> bool {
        let mut shard = self.shard(key);
        if shard.entries.get(key).is_none_or(|e| e.deadline.is_none()) {
            return false;
        }
        shard.set_deadline(key, None);
        self.record(&[b"PERSIST", key]);
        true
    }

    /// Returns how long a key has left.
    pub fn time_to_live(&self, key: &Bytes) -> TimeToLive {
        match self.shard(key).entries.get(key).map(|e| e.deadline) {
            None => TimeToLive::Missing,
            Some(None) => TimeToLive::Forever,
            Some(Some(at)) => TimeToLive::Remaining(at.saturating_sub((self.clock)())),
        }
    }

    /// Adds items one by one to an end of a list, creating it if needed.
    ///
    /// Returns the new length.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::WrongType`] if the key holds text.
    pub fn push(&self, key: &Bytes, end: End, items: &[Bytes]) -> Result<usize, StoreError> {
        let mut shard = self.shard(key);
        if shard.list(key)?.is_none() {
            let empty = Value::List(VecDeque::new());
            shard.insert(Bytes::copy_from_slice(key), empty, None);
        }
        let list = shard.list_mut(key)?.expect("the list was just created");
        for item in items {
            let item = Bytes::copy_from_slice(item);
            match end {
                End::Left => list.push_front(item),
                End::Right => list.push_back(item),
            }
        }
        let len = list.len();

        let name: &[u8] = match end {
            End::Left => b"LPUSH",
            End::Right => b"RPUSH",
        };
        let mut entry = vec![name, key];
        entry.extend(items.iter().map(|item| &item[..]));
        self.record(&entry);
        Ok(len)
    }

    /// Removes an item from an end of a list. An emptied list is deleted.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::WrongType`] if the key holds text.
    pub fn pop(&self, key: &Bytes, end: End) -> Result<Option<Bytes>, StoreError> {
        let mut shard = self.shard(key);
        let Some(list) = shard.list_mut(key)? else {
            return Ok(None);
        };
        let (item, name) = match end {
            End::Left => (list.pop_front(), b"LPOP"),
            End::Right => (list.pop_back(), b"RPOP"),
        };
        if list.is_empty() {
            shard.remove(key);
        }
        self.record(&[name, key]);
        Ok(item)
    }

    /// Returns the items from `start` to `stop`, both included. Negative counts from the end.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::WrongType`] if the key holds text.
    pub fn range(&self, key: &Bytes, start: i64, stop: i64) -> Result<Vec<Bytes>, StoreError> {
        let shard = self.shard(key);
        let Some(list) = shard.list(key)? else {
            return Ok(Vec::new());
        };
        let len = i64::try_from(list.len()).unwrap_or(i64::MAX);
        let from_end = |i: i64| if i < 0 { i.saturating_add(len) } else { i };
        let start = usize::try_from(from_end(start)).unwrap_or(0);
        let Ok(stop) = usize::try_from(from_end(stop).min(len - 1)) else {
            return Ok(Vec::new());
        };
        if start > stop {
            return Ok(Vec::new());
        }
        Ok(list.range(start..=stop).cloned().collect())
    }

    /// Returns the length of a list, or zero if there is none.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::WrongType`] if the key holds text.
    pub fn list_len(&self, key: &Bytes) -> Result<usize, StoreError> {
        Ok(self.shard(key).list(key)?.map_or(0, VecDeque::len))
    }

    /// Returns the name Redis gives the type of value at `key`.
    pub fn type_name(&self, key: &Bytes) -> &'static str {
        match self.shard(key).entries.get(key).map(|entry| &entry.value) {
            None => "none",
            Some(Value::Text(_)) => "string",
            Some(Value::List(_)) => "list",
        }
    }

    /// Returns the number of keys, including any that expired but are not yet removed.
    pub fn len(&self) -> usize {
        self.shards.iter().map(|s| lock(s).entries.len()).sum()
    }

    /// Returns whether there are no keys.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Removes every expired key. Returns how many there were.
    pub fn purge_expired(&self) -> usize {
        let now = (self.clock)();
        let mut purged = 0;
        for shard in &self.shards {
            // Unlock between batches so that clients are not held up for long.
            loop {
                let removed = self.purge_batch(&mut lock(shard), now);
                purged += removed;
                if removed < PURGE_BATCH {
                    break;
                }
            }
        }
        purged
    }

    fn purge_batch(&self, shard: &mut Shard, now: Millis) -> usize {
        for removed in 0..PURGE_BATCH {
            let key = match shard.deadlines.first() {
                Some((at, key)) if *at <= now => key.clone(),
                _ => return removed,
            };
            shard.remove(&key);
            self.record(&[b"DEL", &key]);
        }
        PURGE_BATCH
    }

    /// Returns whether changes can be saved. Always true for an in-memory store.
    pub fn is_writable(&self) -> bool {
        self.log.as_ref().is_none_or(|log| !log.has_failed())
    }

    /// Waits until every change made so far is safely on disk.
    pub fn flush_log(&self) {
        if let Some(log) = &self.log {
            log.flush();
        }
    }

    /// Returns whether the log can be rewritten now.
    pub fn log_state(&self) -> LogState {
        match &self.log {
            None => LogState::Disabled,
            Some(log) if log.is_rewriting() => LogState::Rewriting,
            Some(_) => LogState::Ready,
        }
    }

    /// Returns whether the log has grown enough to be worth rewriting.
    pub fn log_is_bloated(&self) -> bool {
        self.log.as_ref().is_some_and(Log::is_bloated)
    }

    /// Replaces the log with the shortest one that produces the current data.
    ///
    /// Clients pause while the data is copied, but not while it is written.
    /// This blocks, so call it from a thread that may block. It does nothing if
    /// there is no log or a rewrite is already running.
    ///
    /// # Errors
    ///
    /// Returns an error if the new log cannot be written. The old one stays in use.
    pub fn rewrite_log(&self) -> io::Result<()> {
        let Some(log) = &self.log else {
            return Ok(());
        };
        let Some(rewrite) = log.start_rewrite() else {
            return Ok(());
        };

        // Hold every lock at once, so that each change is either in this copy or
        // in the log after the marker, never both and never neither. Values are
        // reference counted, so copying does not duplicate the text.
        let mut entries = Vec::new();
        {
            let guards: Vec<_> = self.shards.iter().map(lock).collect();
            for shard in &guards {
                entries.extend(shard.entries.iter().map(|(k, e)| (k.clone(), e.clone())));
            }
            rewrite.mark_snapshot();
        }

        rewrite.finish(|write| {
            for (key, entry) in &entries {
                match &entry.value {
                    Value::Text(text) => write(&[b"SET", key, text])?,
                    Value::List(list) => {
                        for item in list {
                            write(&[b"RPUSH", key, item])?;
                        }
                    }
                }
                if let Some(at) = entry.deadline {
                    write(&[b"PEXPIREAT", key, at.to_string().as_bytes()])?;
                }
            }
            Ok(())
        })
    }

    /// Locks the shard that owns `key`, first removing the key if it has expired.
    fn shard(&self, key: &Bytes) -> MutexGuard<'_, Shard> {
        let count = self.shards.len() as u64;
        let index = usize::try_from(self.hasher.hash_one(key) % count)
            .expect("the index is smaller than the shard count");
        let mut shard = lock(&self.shards[index]);
        let deadline = shard.entries.get(key).and_then(|entry| entry.deadline);
        if deadline.is_some_and(|at| at <= (self.clock)()) {
            shard.remove(key);
            self.record(&[b"DEL", key]);
        }
        shard
    }

    fn put_text(&self, shard: &mut Shard, key: &[u8], text: &[u8], deadline: Option<Millis>) {
        // Parsed arguments share the client's whole request buffer. Copying keeps a
        // tiny value from holding a large buffer in memory.
        let value = Value::Text(Bytes::copy_from_slice(text));
        shard.insert(Bytes::copy_from_slice(key), value, deadline);
        match deadline {
            None => self.record(&[b"SET", key, text]),
            Some(at) => self.record(&[b"SET", key, text, b"PXAT", at.to_string().as_bytes()]),
        }
    }

    /// Adds a change to the log. Call this while the key's shard is locked.
    fn record(&self, args: &[&[u8]]) {
        if let Some(log) = &self.log {
            log.append(args);
        }
    }

    /// Deadlines are at least 1, because the clock reads 0 during a replay.
    fn deadline(&self, expiry: Expiry) -> Millis {
        match expiry {
            Expiry::In(ms) => (self.clock)().saturating_add_signed(ms).max(1),
            Expiry::At(ms) => u64::try_from(ms).unwrap_or(0).max(1),
        }
    }
}

/// A poisoned lock means a bug left the data half changed, so stop rather than serve it.
fn lock(shard: &Mutex<Shard>) -> MutexGuard<'_, Shard> {
    shard
        .lock()
        .expect("no thread panicked while changing data")
}

fn system_time() -> Millis {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    Millis::try_from(elapsed.as_millis()).unwrap_or(Millis::MAX)
}

/// Parses a number the strict way Redis does: no `+`, spaces or leading zeros.
pub(crate) fn parse_integer(text: &[u8]) -> Option<i64> {
    let text = std::str::from_utf8(text).ok()?;
    let number: i64 = text.parse().ok()?;
    (number.to_string() == text).then_some(number)
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    };

    use super::*;

    fn b(text: &'static str) -> Bytes {
        Bytes::from_static(text.as_bytes())
    }

    /// A store whose time only moves when the test says so.
    fn store_at(start: Millis) -> (Store, Arc<AtomicU64>) {
        let time = Arc::new(AtomicU64::new(start));
        let clock = Arc::clone(&time);
        let store = Store::with_clock(4, move || clock.load(Ordering::Relaxed));
        (store, time)
    }

    #[test]
    fn key_expires_exactly_at_its_deadline() {
        let (store, time) = store_at(1_000);
        store.set(&b("k"), &b("v"), Some(Expiry::In(500)), None);
        time.store(1_499, Ordering::Relaxed);
        assert_eq!(store.time_to_live(&b("k")), TimeToLive::Remaining(1));
        time.store(1_500, Ordering::Relaxed);
        assert_eq!(store.get(&b("k")), Ok(None));
    }

    #[test]
    fn purge_removes_only_expired_keys_even_in_many_batches() {
        let (store, time) = store_at(1_000);
        for i in 0..2_000 {
            store.set(
                &Bytes::from(format!("dies{i}")),
                &b("v"),
                Some(Expiry::In(10)),
                None,
            );
        }
        store.set(&b("later"), &b("v"), Some(Expiry::In(5_000)), None);
        store.set(&b("never"), &b("v"), None, None);
        assert_eq!(store.purge_expired(), 0);
        time.store(1_010, Ordering::Relaxed);
        assert_eq!(store.purge_expired(), 2_000);
        assert_eq!(store.len(), 2);
    }

    #[test]
    fn purge_ignores_a_deadline_that_was_replaced() {
        let (store, time) = store_at(1_000);
        for key in ["overwritten", "persisted", "extended", "recreated"] {
            store.set(&b(key), &b("v"), Some(Expiry::In(10)), None);
        }
        store.set(&b("overwritten"), &b("v"), None, None);
        store.persist(&b("persisted"));
        store.expire(&b("extended"), Expiry::In(5_000));
        store.delete(&b("recreated"));
        store.push(&b("recreated"), End::Left, &[b("x")]).unwrap();
        time.store(1_010, Ordering::Relaxed);
        assert_eq!(store.purge_expired(), 0);
        assert_eq!(store.len(), 4);
    }

    #[test]
    fn stored_values_do_not_hold_the_request_buffer() {
        let (store, _) = store_at(1);
        let request = Bytes::from(vec![b'x'; 1_000]);
        store.set(&request.slice(0..1), &request.slice(1..2), None, None);
        store.expire(&request.slice(0..1), Expiry::In(1_000));
        store
            .push(&request.slice(0..2), End::Left, &[request.slice(0..1)])
            .unwrap();
        assert!(
            request.is_unique(),
            "the store kept a reference to the request"
        );
    }
}
