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
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};

use bytes::Bytes;

use crate::{
    aof::{self, Log},
    command::Command,
    resp::Reply,
    waiters::{Waiters, Waiting},
};

/// How many expired keys to remove before letting other clients use the shard.
const PURGE_BATCH: usize = 256;

/// How many random keys to compare when choosing one to evict. Same as Redis.
const EVICTION_SAMPLES: u64 = 5;

/// Estimated memory for a key besides its text and value: its places in the maps
/// and what the allocator adds.
const KEY_OVERHEAD: usize = 300;
/// Estimated memory for an expiry, which is also kept in sorted order.
const DEADLINE_OVERHEAD: usize = 80;
/// Estimated memory for a list item besides its text.
const ITEM_OVERHEAD: usize = 64;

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

impl End {
    fn name(self) -> &'static [u8] {
        match self {
            Self::Left => b"LEFT",
            Self::Right => b"RIGHT",
        }
    }
}

/// A move of one item between two lists, which may be the same list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListMove {
    /// The list to take from.
    pub source: Bytes,
    /// The list to add to, created if needed.
    pub destination: Bytes,
    /// The end to take from.
    pub from: End,
    /// The end to add to.
    pub to: End,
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

/// What to do when the memory limit is reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Eviction {
    /// Refuse to store more.
    Never,
    /// Remove keys that have not been used recently.
    LeastRecentlyUsed,
}

/// How much memory the data may use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryLimit {
    /// The limit in bytes.
    pub bytes: usize,
    /// What to do when it is reached.
    pub eviction: Eviction,
}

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
    /// Estimated memory used, in bytes.
    size: usize,
    /// The shard's `uses` when this key was last used. Lower means longer ago.
    last_used: u64,
    /// Where this key is in the shard's `keys`.
    slot: usize,
}

/// One slice of the keys.
///
/// - `deadlines` holds exactly the keys that have a deadline, soonest first, so
///   finding expired keys does not need a scan.
/// - `keys` holds every key once, in no fixed order, because a `HashMap` cannot
///   pick a random key quickly.
///
/// Only the methods here change these.
#[derive(Debug)]
struct Shard {
    entries: HashMap<Bytes, Entry>,
    deadlines: BTreeSet<(Millis, Bytes)>,
    keys: Vec<Bytes>,
    /// Counts uses of any key in this shard.
    uses: u64,
    /// Estimated memory used by all shards together.
    memory: Arc<AtomicUsize>,
}

impl Shard {
    fn new(memory: Arc<AtomicUsize>) -> Self {
        Self {
            entries: HashMap::new(),
            deadlines: BTreeSet::new(),
            keys: Vec::new(),
            uses: 0,
            memory,
        }
    }

    /// Stores a text or an empty list, replacing any value.
    fn insert(&mut self, key: Bytes, value: Value, deadline: Option<Millis>) {
        self.remove(&key);
        let text = match &value {
            Value::Text(text) => text.len(),
            Value::List(_) => 0,
        };
        let size = KEY_OVERHEAD + key.len() + text;
        self.memory.fetch_add(size, Ordering::Relaxed);
        self.uses += 1;
        let entry = Entry {
            value,
            deadline: None,
            size,
            last_used: self.uses,
            slot: self.keys.len(),
        };
        self.keys.push(key.clone());
        self.entries.insert(key.clone(), entry);
        if deadline.is_some() {
            self.set_deadline(&key, deadline);
        }
    }

    fn remove(&mut self, key: &Bytes) -> bool {
        let Some(entry) = self.entries.remove(key) else {
            return false;
        };
        if let Some(at) = entry.deadline {
            self.deadlines.remove(&(at, key.clone()));
        }
        self.keys.swap_remove(entry.slot);
        // The last key was moved into the gap.
        if let Some(moved) = self.keys.get(entry.slot) {
            if let Some(moved) = self.entries.get_mut(moved) {
                moved.slot = entry.slot;
            }
        }
        self.memory.fetch_sub(entry.size, Ordering::Relaxed);
        true
    }

    /// Returns `false` if the key does not exist.
    fn set_deadline(&mut self, key: &Bytes, deadline: Option<Millis>) -> bool {
        let Some(entry) = self.entries.get_mut(key) else {
            return false;
        };
        // The stored copy, because `key` may share a client's whole request buffer.
        let key = &self.keys[entry.slot];
        if let Some(at) = entry.deadline {
            self.deadlines.remove(&(at, key.clone()));
            entry.size -= DEADLINE_OVERHEAD;
            self.memory.fetch_sub(DEADLINE_OVERHEAD, Ordering::Relaxed);
        }
        if let Some(at) = deadline {
            self.deadlines.insert((at, key.clone()));
            entry.size += DEADLINE_OVERHEAD;
            self.memory.fetch_add(DEADLINE_OVERHEAD, Ordering::Relaxed);
        }
        entry.deadline = deadline;
        true
    }

    /// Adds items one by one to an end of a list, creating it if needed.
    ///
    /// Returns the new length.
    fn push(&mut self, key: &Bytes, end: End, items: &[Bytes]) -> Result<usize, StoreError> {
        if self.list(key)?.is_none() {
            let empty = Value::List(VecDeque::new());
            self.insert(Bytes::copy_from_slice(key), empty, None);
        }
        let list = self.list_mut(key)?.expect("the list was just created");
        for item in items {
            let item = Bytes::copy_from_slice(item);
            match end {
                End::Left => list.push_front(item),
                End::Right => list.push_back(item),
            }
        }
        let len = list.len();
        self.list_grew(key, items.len(), items.iter().map(Bytes::len).sum());
        Ok(len)
    }

    /// Removes an item from an end of a list, and the list too if that empties it.
    fn pop(&mut self, key: &Bytes, end: End) -> Result<Option<Bytes>, StoreError> {
        let Some(list) = self.list_mut(key)? else {
            return Ok(None);
        };
        let item = match end {
            End::Left => list.pop_front(),
            End::Right => list.pop_back(),
        };
        let empty = list.is_empty();
        self.list_shrank(key, 1, item.as_ref().map_or(0, Bytes::len));
        if empty {
            self.remove(key);
        }
        Ok(item)
    }

    /// Records that a list gained items holding `text` bytes in total.
    fn list_grew(&mut self, key: &Bytes, items: usize, text: usize) {
        if let Some(entry) = self.entries.get_mut(key) {
            let added = items * ITEM_OVERHEAD + text;
            entry.size += added;
            self.memory.fetch_add(added, Ordering::Relaxed);
        }
    }

    /// Records that a list lost items holding `text` bytes in total.
    fn list_shrank(&mut self, key: &Bytes, items: usize, text: usize) {
        if let Some(entry) = self.entries.get_mut(key) {
            let removed = items * ITEM_OVERHEAD + text;
            entry.size -= removed;
            self.memory.fetch_sub(removed, Ordering::Relaxed);
        }
    }

    /// Returns the least recently used of a few keys, chosen by `random`.
    fn eviction_candidate(&self, random: impl Fn(u64) -> u64) -> Option<Bytes> {
        let count = self.keys.len() as u64;
        (0..EVICTION_SAMPLES)
            .filter_map(|i| {
                let index = usize::try_from(random(i).checked_rem(count)?).ok()?;
                let key = self.keys.get(index)?;
                Some((self.entries.get(key)?.last_used, key))
            })
            .min_by_key(|(last_used, _)| *last_used)
            .map(|(_, key)| key.clone())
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

/// The locked shards of two keys, which may be the same shard.
struct Pair<'store> {
    lower: MutexGuard<'store, Shard>,
    /// `None` if both keys are in the same shard.
    higher: Option<MutexGuard<'store, Shard>>,
    lower_index: usize,
}

impl Pair<'_> {
    fn shard(&mut self, index: usize) -> &mut Shard {
        match &mut self.higher {
            Some(higher) if index != self.lower_index => higher,
            _ => &mut self.lower,
        }
    }
}

/// A thread-safe key-value store.
pub struct Store {
    shards: Box<[Mutex<Shard>]>,
    hasher: RandomState,
    clock: Box<dyn Fn() -> Millis + Send + Sync>,
    log: Option<Log>,
    memory: Arc<AtomicUsize>,
    limit: Option<MemoryLimit>,
    /// Keys evicted so far. Also makes each choice of random keys different.
    evictions: AtomicU64,
    waiters: Waiters,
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
        let memory = Arc::new(AtomicUsize::new(0));
        Self {
            shards: (0..shards)
                .map(|_| Mutex::new(Shard::new(Arc::clone(&memory))))
                .collect(),
            hasher: RandomState::new(),
            clock: Box::new(clock),
            log: None,
            memory,
            limit: None,
            evictions: AtomicU64::new(0),
            waiters: Waiters::default(),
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

    /// Limits how much memory the data may use. Without this there is no limit.
    ///
    /// The limit takes effect at the next [`Store::make_room`]. The size is an
    /// estimate, and leaves out network buffers and the copy made by
    /// [`Store::rewrite_log`].
    pub fn limit_memory(&mut self, limit: MemoryLimit) {
        self.limit = Some(limit);
    }

    /// Returns the estimated memory used by the data, in bytes.
    pub fn memory_used(&self) -> usize {
        self.memory.load(Ordering::Relaxed)
    }

    /// Gets back under the memory limit, evicting keys if that is allowed.
    ///
    /// Call this before storing more. Returns `false` if there is no room. Like
    /// Redis, it does not know the size of what comes next, so that one change
    /// may go over the limit.
    pub fn make_room(&self) -> bool {
        let Some(limit) = self.limit else {
            return true;
        };
        while self.memory_used() > limit.bytes {
            if limit.eviction == Eviction::Never || !self.evict_one() {
                return false;
            }
        }
        true
    }

    /// Evicts a key from the fuller of two random shards. Returns `false` if all are empty.
    ///
    /// With a single random shard, nothing would keep the shards the same size. Some would
    /// slowly drain, and keys in them would be evicted although they are used often.
    fn evict_one(&self) -> bool {
        let turn = self.evictions.fetch_add(1, Ordering::Relaxed);
        // Hashing with a secret seed gives numbers that are random enough here.
        let random = |i: u64| self.hasher.hash_one((turn, i));
        let count = self.shards.len();
        // The first random numbers are for choosing the key.
        let random_shard =
            |i| usize::try_from(random(EVICTION_SAMPLES + i) % count as u64).unwrap_or(0);
        let size = |index: usize| lock(&self.shards[index]).keys.len();
        let (one, other) = (random_shard(0), random_shard(1));
        let first = if size(one) >= size(other) { one } else { other };
        for offset in 0..count {
            let mut shard = lock(&self.shards[(first + offset) % count]);
            if let Some(key) = shard.eviction_candidate(random) {
                shard.remove(&key);
                self.record(&[b"DEL", &key]);
                return true;
            }
        }
        false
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
        let len = shard.push(key, end, items)?;
        let name: &[u8] = match end {
            End::Left => b"LPUSH",
            End::Right => b"RPUSH",
        };
        let mut entry = vec![name, key];
        entry.extend(items.iter().map(|item| &item[..]));
        self.record(&entry);
        drop(shard);
        self.waiters.wake(key);
        Ok(len)
    }

    /// Removes an item from an end of a list. An emptied list is deleted.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::WrongType`] if the key holds text.
    pub fn pop(&self, key: &Bytes, end: End) -> Result<Option<Bytes>, StoreError> {
        let mut shard = self.shard(key);
        let item = shard.pop(key, end)?;
        if item.is_some() {
            let name = match end {
                End::Left => b"LPOP",
                End::Right => b"RPOP",
            };
            self.record(&[name, key]);
        }
        Ok(item)
    }

    /// Moves an item from one list to another. Returns the item, or `None` if there is none.
    ///
    /// No other client can see the item in both lists or in neither, and a crash
    /// cannot separate the two halves, because the log holds the move as one entry.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::WrongType`] if either key holds text. Nothing changes then.
    pub fn list_move(&self, action: &ListMove) -> Result<Option<Bytes>, StoreError> {
        let (source, destination) = (&action.source, &action.destination);
        let from = self.shard_index(source);
        let to = self.shard_index(destination);
        // Always lock the lower shard first, as `rewrite_log` does. Otherwise two
        // clients could each hold the shard that the other one needs.
        let mut pair = Pair {
            lower: lock(&self.shards[from.min(to)]),
            higher: (from != to).then(|| lock(&self.shards[from.max(to)])),
            lower_index: from.min(to),
        };
        self.use_key(pair.shard(from), source);
        self.use_key(pair.shard(to), destination);

        if pair.shard(from).list(source)?.is_none() {
            return Ok(None);
        }
        let result = if source == destination {
            rotate(pair.shard(from), action)
        } else if let Err(error) = pair.shard(to).list(destination) {
            Err(error)
        } else {
            let item = pair.shard(from).pop(source, action.from)?;
            if let Some(item) = &item {
                pair.shard(to)
                    .push(destination, action.to, std::slice::from_ref(item))?;
            }
            Ok(item)
        };
        if let Ok(Some(_)) = result {
            let ends = (action.from.name(), action.to.name());
            self.record(&[b"LMOVE", source, destination, ends.0, ends.1]);
        }
        let items_left = pair.shard(from).entries.contains_key(source);
        drop(pair);

        // Even after an error: this client may have used up the wake-up for an item.
        if items_left {
            self.waiters.wake(source);
        }
        if result.is_ok() && source != destination {
            self.waiters.wake(destination);
        }
        result
    }

    /// Registers a client that will wait for a list to have items.
    ///
    /// Register before checking the list, or an item added in between is missed.
    #[must_use]
    pub fn wait_for_items(&self, key: &Bytes) -> Waiting<'_> {
        self.waiters.register(key)
    }

    /// Removes items equal to `item` from a list, and returns how many were removed.
    ///
    /// Removes at most `limit` of them, starting at the left, or at the right if
    /// it is negative. Zero removes them all.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::WrongType`] if the key holds text.
    pub fn list_remove(&self, key: &Bytes, limit: i64, item: &Bytes) -> Result<usize, StoreError> {
        let mut shard = self.shard(key);
        let Some(list) = shard.list_mut(key)? else {
            return Ok(0);
        };
        let max = match usize::try_from(limit.unsigned_abs()) {
            Ok(0) | Err(_) => usize::MAX,
            Ok(max) => max,
        };
        let mut removed = 0;
        let mut keep = |other: &Bytes| {
            let remove = removed < max && other == item;
            removed += usize::from(remove);
            !remove
        };
        if limit < 0 {
            let kept: VecDeque<_> = list.drain(..).rev().filter(&mut keep).collect();
            list.extend(kept.into_iter().rev());
        } else {
            list.retain(&mut keep);
        }
        let empty = list.is_empty();
        if removed > 0 {
            shard.list_shrank(key, removed, removed * item.len());
            if empty {
                shard.remove(key);
            }
            self.record(&[b"LREM", key, limit.to_string().as_bytes(), item]);
        }
        Ok(removed)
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

    /// Locks the shard that owns `key`, and prepares the key with [`Store::use_key`].
    fn shard(&self, key: &Bytes) -> MutexGuard<'_, Shard> {
        let mut shard = lock(&self.shards[self.shard_index(key)]);
        self.use_key(&mut shard, key);
        shard
    }

    fn shard_index(&self, key: &Bytes) -> usize {
        let count = self.shards.len() as u64;
        usize::try_from(self.hasher.hash_one(key) % count)
            .expect("the index is smaller than the shard count")
    }

    /// Counts a use of the key, or removes the key if it has expired.
    fn use_key(&self, shard: &mut Shard, key: &Bytes) {
        shard.uses += 1;
        let now_used = shard.uses;
        let deadline = shard.entries.get_mut(key).and_then(|entry| {
            entry.last_used = now_used;
            entry.deadline
        });
        if deadline.is_some_and(|at| at <= (self.clock)()) {
            shard.remove(key);
            self.record(&[b"DEL", key]);
        }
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

/// Moves an item within one list. Unlike a pop and a push, this keeps the expiry
/// of a list that has only one item.
fn rotate(shard: &mut Shard, action: &ListMove) -> Result<Option<Bytes>, StoreError> {
    let Some(list) = shard.list_mut(&action.source)? else {
        return Ok(None);
    };
    let item = match action.from {
        End::Left => list.pop_front(),
        End::Right => list.pop_back(),
    };
    if let Some(item) = item.clone() {
        match action.to {
            End::Left => list.push_front(item),
            End::Right => list.push_back(item),
        }
    }
    Ok(item)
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

    /// Checks that everything a shard keeps about its keys agrees with the keys.
    fn assert_consistent(store: &Store) {
        let mut total = 0;
        for shard in &store.shards {
            let shard = lock(shard);
            assert_eq!(shard.keys.len(), shard.entries.len());
            let mut with_deadline = 0;
            for (key, entry) in &shard.entries {
                assert_eq!(shard.keys[entry.slot], key);
                if let Some(at) = entry.deadline {
                    with_deadline += 1;
                    assert!(shard.deadlines.contains(&(at, key.clone())));
                }
                let value = match &entry.value {
                    Value::Text(text) => text.len(),
                    Value::List(list) => list.iter().map(|i| i.len() + ITEM_OVERHEAD).sum(),
                };
                let expiry = entry.deadline.map_or(0, |_| DEADLINE_OVERHEAD);
                assert_eq!(
                    entry.size,
                    KEY_OVERHEAD + key.len() + value + expiry,
                    "{key:?}"
                );
                total += entry.size;
            }
            assert_eq!(shard.deadlines.len(), with_deadline);
        }
        assert_eq!(store.memory_used(), total);
    }

    #[test]
    fn bookkeeping_stays_correct_through_every_kind_of_change() {
        let (mut store, time) = store_at(1_000);
        let mut random = 1_u64;
        for step in 0..20_000_u64 {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            let key = Bytes::from(format!("k{}", random % 60));
            let text = Bytes::from("x".repeat(usize::try_from(random >> 60).unwrap()));
            let soon = Expiry::In(i64::try_from(random >> 56).unwrap());
            // Errors for the wrong type are expected, and must change nothing.
            match (random >> 20) % 15 {
                0 => drop(store.set(&key, &text, None, None)),
                1 => drop(store.set(&key, &text, Some(soon), None)),
                2 => drop(store.delete(&key)),
                3 => drop(store.increment(&key, 7)),
                4 => drop(store.expire(&key, soon)),
                5 => drop(store.persist(&key)),
                6 | 7 => drop(store.push(&key, End::Left, &[text.clone(), text])),
                8 | 9 => drop(store.pop(&key, End::Right)),
                10 => drop(store.evict_one()),
                11 | 12 => drop(store.list_move(&ListMove {
                    source: key,
                    destination: Bytes::from(format!("k{}", (random >> 32) % 60)),
                    from: End::Left,
                    to: End::Right,
                })),
                13 => {
                    let _ =
                        store.list_remove(&key, 1 - i64::try_from(random >> 62).unwrap(), &text);
                }
                _ => drop(store.purge_expired()),
            }
            time.fetch_add(1, Ordering::Relaxed);
            if step % 100 == 0 {
                assert_consistent(&store);
            }
        }
        assert_consistent(&store);
        assert!(!store.is_empty());
        store.limit_memory(MemoryLimit {
            bytes: 0,
            eviction: Eviction::LeastRecentlyUsed,
        });
        assert!(store.make_room());
        assert_eq!((store.len(), store.memory_used()), (0, 0));
        assert_consistent(&store);
    }

    fn list_move(source: &'static str, destination: &'static str, from: End, to: End) -> ListMove {
        ListMove {
            source: b(source),
            destination: b(destination),
            from,
            to,
        }
    }

    #[test]
    fn moving_within_a_list_rotates_it_and_keeps_its_expiry() {
        let (store, _) = store_at(1);
        store.push(&b("l"), End::Right, &[b("1")]).unwrap();
        store.expire(&b("l"), Expiry::In(500));
        let rotate = list_move("l", "l", End::Left, End::Right);
        assert_eq!(store.list_move(&rotate), Ok(Some(b("1"))));
        assert_eq!(store.time_to_live(&b("l")), TimeToLive::Remaining(500));
        store.push(&b("l"), End::Right, &[b("2"), b("3")]).unwrap();
        assert_eq!(store.list_move(&rotate), Ok(Some(b("1"))));
        assert_eq!(
            store.range(&b("l"), 0, -1),
            Ok(vec![b("2"), b("3"), b("1")])
        );
        assert_consistent(&store);
    }

    #[test]
    fn opposite_moves_do_not_deadlock_or_lose_items() {
        let store = Store::in_memory(16);
        let keys = ["a", "b", "c", "d"];
        for key in keys {
            store
                .push(&b(key), End::Left, &[b("1"), b("2"), b("3")])
                .unwrap();
        }
        std::thread::scope(|scope| {
            for (i, source) in keys.into_iter().enumerate() {
                let store = &store;
                scope.spawn(move || {
                    for round in 0..20_000 {
                        let destination = keys[(i + round) % keys.len()];
                        let action = list_move(source, destination, End::Left, End::Right);
                        store.list_move(&action).unwrap();
                    }
                });
            }
        });
        let mut items: Vec<_> = keys
            .iter()
            .flat_map(|key| store.range(&b(key), 0, -1).unwrap())
            .collect();
        items.sort();
        assert_eq!(
            items,
            ["1", "1", "1", "1", "2", "2", "2", "2", "3", "3", "3", "3"].map(b)
        );
        assert_consistent(&store);
    }

    #[test]
    fn eviction_keeps_recently_used_keys_and_the_limit() {
        let (mut store, _) = store_at(1);
        let limit = 400 * (KEY_OVERHEAD + 10);
        store.limit_memory(MemoryLimit {
            bytes: limit,
            eviction: Eviction::LeastRecentlyUsed,
        });
        let popular: Vec<_> = (0..20).map(|i| Bytes::from(format!("hot{i}"))).collect();
        for key in &popular {
            store.set(key, &b("v"), None, None);
        }
        for i in 0..5_000 {
            assert!(store.make_room());
            assert!(store.memory_used() <= limit);
            store.set(&Bytes::from(format!("cold{i}")), &b("v"), None, None);
            assert!(store.get(&popular[i % popular.len()]).is_ok());
        }
        let kept = popular.iter().filter(|key| store.exists(key)).count();
        // Choosing from a random sample may rarely evict a popular key.
        assert!(kept >= 18, "only {kept} of 20 popular keys were kept");
        assert!(
            store.len() > 300,
            "evicted far more than needed: {}",
            store.len()
        );
    }

    #[test]
    fn eviction_does_not_drain_some_shards() {
        let mut store = Store::in_memory(16);
        store.limit_memory(MemoryLimit {
            bytes: 1_600 * (KEY_OVERHEAD + 10),
            eviction: Eviction::LeastRecentlyUsed,
        });
        for i in 0..100_000 {
            assert!(store.make_room());
            store.set(&Bytes::from(format!("k{i}")), &b("v"), None, None);
        }
        let sizes: Vec<_> = store.shards.iter().map(|s| lock(s).keys.len()).collect();
        let average = store.len() / sizes.len();
        // A key in a small shard has few others to be compared with, so it is evicted too soon.
        assert!(
            sizes.iter().all(|&size| size > average / 2),
            "an average of {average}, but {sizes:?}"
        );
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
