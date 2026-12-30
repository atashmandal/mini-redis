//! The append-only log, which makes data survive a crash.
//!
//! Each change is written as a normal request, so loading the data means running
//! the log again. One thread owns the file and receives changes over a channel:
//! clients never wait for the disk unless the channel is full.
//!
//! The thread hands changes to the operating system as soon as it gets them, and
//! asks for them to be forced onto the disk once a second. A client gets its reply
//! without waiting for either. So if this process is killed, the changes still in
//! the channel are lost, normally a few milliseconds' worth. If the power fails,
//! about the last second is lost.

use std::{
    ffi::OsString,
    fs::{self, File, OpenOptions},
    io::{self, BufWriter, Read, Write},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc::{self, Receiver, RecvTimeoutError, SyncSender},
    },
    thread,
    time::{Duration, Instant},
};

use bytes::{Bytes, BytesMut};

use crate::resp;

/// The most time between forcing writes onto the disk.
const SYNC_EVERY: Duration = Duration::from_secs(1);
/// Changes that may wait for the disk before clients have to wait too.
const QUEUE: usize = 16 * 1024;
/// The most bytes to collect into one write.
const BATCH: usize = 256 * 1024;
/// Logs smaller than this are never rewritten automatically. Same as Redis.
const MIN_REWRITE_SIZE: u64 = 64 * 1024 * 1024;

/// Runs every entry in the log at `path`. A missing log counts as empty.
///
/// A crash can leave the last entry unfinished, in which case it is cut off.
///
/// # Errors
///
/// Returns an error if the file cannot be read, holds an entry that is not valid,
/// or `run` rejects an entry.
pub(crate) fn replay(
    path: &Path,
    mut run: impl FnMut(&[Bytes]) -> Result<(), String>,
) -> io::Result<()> {
    let mut file = match File::open(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        file => file?,
    };
    let mut buf = BytesMut::new();
    let mut chunk = vec![0; 64 * 1024];
    let mut good = 0;
    loop {
        let read = file.read(&mut chunk)?;
        if read == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..read]);
        loop {
            let before = buf.len();
            let result = match resp::parse_request(&mut buf) {
                Ok(None) => break,
                Ok(Some(args)) => run(&args),
                Err(error) => Err(error.to_string()),
            };
            if let Err(error) = result {
                let message = format!("{} is damaged at byte {good}: {error}", path.display());
                return Err(io::Error::new(io::ErrorKind::InvalidData, message));
            }
            good += (before - buf.len()) as u64;
        }
    }
    if !buf.is_empty() {
        eprintln!(
            "dropping an unfinished entry of {} bytes from the log",
            buf.len()
        );
        let file = OpenOptions::new().write(true).open(path)?;
        file.set_len(good)?;
        file.sync_all()?;
    }
    Ok(())
}

enum Message {
    Append(BytesMut),
    /// Every entry from here on is missing from the snapshot being written.
    Snapshot,
    /// The snapshot is written, or could not be. The result is sent back.
    Replace(io::Result<File>, SyncSender<io::Result<()>>),
    /// Force everything onto the disk, then answer.
    Flush(SyncSender<()>),
}

/// What the writer thread shares with the clients.
#[derive(Debug, Default)]
struct Status {
    failed: AtomicBool,
    rewriting: AtomicBool,
    size: AtomicU64,
    size_after_rewrite: AtomicU64,
}

/// A handle to the thread that writes the log.
#[derive(Debug)]
pub(crate) struct Log {
    queue: SyncSender<Message>,
    status: Arc<Status>,
    path: PathBuf,
}

impl Log {
    /// Opens the log for adding entries, creating it if needed.
    pub(crate) fn open(path: &Path) -> io::Result<Self> {
        Self::start(open_to_append(path)?, path)
    }

    fn start(file: File, path: &Path) -> io::Result<Self> {
        let size = file.metadata()?.len();
        let status = Arc::new(Status::default());
        status.size.store(size, Ordering::Relaxed);
        status.size_after_rewrite.store(size, Ordering::Relaxed);

        let (queue, messages) = mpsc::sync_channel(QUEUE);
        let writer = Writer {
            file,
            path: path.to_owned(),
            status: Arc::clone(&status),
            since_snapshot: None,
            synced_at: Instant::now(),
            unsynced: false,
        };
        thread::Builder::new()
            .name("log-writer".to_owned())
            .spawn(move || writer.run(&messages))?;
        Ok(Self {
            queue,
            status,
            path: path.to_owned(),
        })
    }

    pub(crate) fn append(&self, args: &[&[u8]]) {
        self.send(Message::Append(resp::encode_request(args)));
    }

    pub(crate) fn flush(&self) {
        let (done, wait) = mpsc::sync_channel(1);
        self.send(Message::Flush(done));
        // An error means the writer stopped, which `send` has already recorded.
        let _ = wait.recv();
    }

    /// Returns whether a write failed. Nothing is saved after that.
    pub(crate) fn has_failed(&self) -> bool {
        self.status.failed.load(Ordering::Relaxed)
    }

    pub(crate) fn is_rewriting(&self) -> bool {
        self.status.rewriting.load(Ordering::Relaxed)
    }

    /// Returns whether the log is large and has doubled since it was last rewritten.
    pub(crate) fn is_bloated(&self) -> bool {
        let size = self.status.size.load(Ordering::Relaxed);
        let base = self.status.size_after_rewrite.load(Ordering::Relaxed);
        size >= MIN_REWRITE_SIZE && size / 2 >= base
    }

    /// Returns `None` if a rewrite is already running.
    pub(crate) fn start_rewrite(&self) -> Option<Rewrite<'_>> {
        let running = self.status.rewriting.swap(true, Ordering::AcqRel);
        (!running).then_some(Rewrite(self))
    }

    fn send(&self, message: Message) {
        if self.queue.send(message).is_err() {
            self.status.failed.store(true, Ordering::Relaxed);
        }
    }
}

/// A running rewrite. Dropping it allows the next one to start.
#[derive(Debug)]
pub(crate) struct Rewrite<'log>(&'log Log);

impl Rewrite<'_> {
    /// Marks the moment of the snapshot. No change may happen during this call.
    pub(crate) fn mark_snapshot(&self) {
        self.0.send(Message::Snapshot);
    }

    /// Writes the snapshot to a new file, then swaps it in for the old log.
    pub(crate) fn finish(
        self,
        write_entries: impl FnOnce(&mut dyn FnMut(&[&[u8]]) -> io::Result<()>) -> io::Result<()>,
    ) -> io::Result<()> {
        let file = write_snapshot(&rewrite_path(&self.0.path), write_entries);
        let (done, wait) = mpsc::sync_channel(1);
        self.0.send(Message::Replace(file, done));
        wait.recv()
            .unwrap_or_else(|_| Err(io::Error::other("the log writer stopped")))
    }
}

impl Drop for Rewrite<'_> {
    fn drop(&mut self) {
        self.0.status.rewriting.store(false, Ordering::Release);
    }
}

fn write_snapshot(
    path: &Path,
    write_entries: impl FnOnce(&mut dyn FnMut(&[&[u8]]) -> io::Result<()>) -> io::Result<()>,
) -> io::Result<File> {
    let mut out = BufWriter::new(File::create(path)?);
    write_entries(&mut |args| out.write_all(&resp::encode_request(args)))?;
    let file = out.into_inner().map_err(io::IntoInnerError::into_error)?;
    // Slow for a large snapshot, so do it here and not on the writer thread.
    file.sync_all()?;
    Ok(file)
}

/// Owns the file. Runs on its own thread until every [`Log`] is dropped.
struct Writer {
    file: File,
    path: PathBuf,
    status: Arc<Status>,
    /// During a rewrite, the entries added since the snapshot was taken.
    since_snapshot: Option<Vec<u8>>,
    synced_at: Instant,
    unsynced: bool,
}

impl Writer {
    fn run(mut self, messages: &Receiver<Message>) {
        let mut batch = Vec::new();
        loop {
            let message = if self.unsynced {
                let wait = SYNC_EVERY.saturating_sub(self.synced_at.elapsed());
                messages.recv_timeout(wait)
            } else {
                messages.recv().map_err(|_| RecvTimeoutError::Disconnected)
            };
            match message {
                Ok(first) => {
                    // Take whatever else is waiting, so many small changes become one write.
                    let mut next = Some(first);
                    while let Some(message) = next {
                        if let Message::Append(entry) = message {
                            batch.extend_from_slice(&entry);
                        } else {
                            self.write(&mut batch);
                            self.handle(message);
                        }
                        next = if batch.len() < BATCH {
                            messages.try_recv().ok()
                        } else {
                            None
                        };
                    }
                    self.write(&mut batch);
                }
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => {
                    self.sync();
                    return;
                }
            }
            if self.unsynced && self.synced_at.elapsed() >= SYNC_EVERY {
                self.sync();
            }
        }
    }

    fn handle(&mut self, message: Message) {
        match message {
            Message::Append(_) => unreachable!("entries are added to the batch"),
            Message::Snapshot => self.since_snapshot = Some(Vec::new()),
            Message::Replace(snapshot, done) => {
                let result = self.replace(snapshot);
                // The other side may have stopped waiting, which is fine.
                let _ = done.send(result);
            }
            Message::Flush(done) => {
                self.sync();
                let _ = done.send(());
            }
        }
    }

    fn write(&mut self, batch: &mut Vec<u8>) {
        if batch.is_empty() {
            return;
        }
        if !self.status.failed.load(Ordering::Relaxed) {
            if !self.unsynced {
                self.synced_at = Instant::now();
                self.unsynced = true;
            }
            match self.file.write_all(batch) {
                Ok(()) => {
                    let len = batch.len() as u64;
                    self.status.size.fetch_add(len, Ordering::Relaxed);
                }
                Err(error) => self.fail(&error),
            }
            if let Some(tail) = &mut self.since_snapshot {
                tail.extend_from_slice(batch);
            }
        }
        batch.clear();
    }

    fn sync(&mut self) {
        if self.unsynced {
            if let Err(error) = self.file.sync_data() {
                self.fail(&error);
            }
        }
        self.unsynced = false;
        self.synced_at = Instant::now();
    }

    /// Swaps in the rewritten log. The old one stays complete until the very end,
    /// so any failure before that loses nothing.
    fn replace(&mut self, snapshot: io::Result<File>) -> io::Result<()> {
        let tail = self.since_snapshot.take().unwrap_or_default();
        let new_path = rewrite_path(&self.path);
        if self.status.failed.load(Ordering::Relaxed) {
            return Err(io::Error::other("the log has failed"));
        }
        let swapped = snapshot.and_then(|mut new| {
            new.write_all(&tail)?;
            new.sync_all()?;
            fs::rename(&new_path, &self.path)?;
            Ok(new)
        });
        match swapped {
            Ok(new) => {
                let size = new.metadata()?.len();
                self.file = new;
                self.unsynced = false;
                self.status.size.store(size, Ordering::Relaxed);
                self.status
                    .size_after_rewrite
                    .store(size, Ordering::Relaxed);
                sync_folder(&self.path)
            }
            Err(error) => {
                // Only tidying up: the next rewrite overwrites this file anyway.
                let _ = fs::remove_file(&new_path);
                Err(error)
            }
        }
    }

    /// Stops writing for good. A half-written entry may be at the end of the file,
    /// and anything added after it would make the log unreadable.
    fn fail(&mut self, error: &io::Error) {
        eprintln!("cannot write the log, so changes are now refused: {error}");
        self.status.failed.store(true, Ordering::Relaxed);
    }
}

fn open_to_append(path: &Path) -> io::Result<File> {
    OpenOptions::new().create(true).append(true).open(path)
}

fn rewrite_path(path: &Path) -> PathBuf {
    let mut name = OsString::from(path);
    name.push(".rewrite");
    PathBuf::from(name)
}

/// On Unix a rename is only durable once the folder is synced too.
#[cfg(unix)]
fn sync_folder(path: &Path) -> io::Result<()> {
    match path.parent() {
        Some(folder) if !folder.as_os_str().is_empty() => File::open(folder)?.sync_all(),
        _ => File::open(".")?.sync_all(),
    }
}

#[cfg(not(unix))]
#[expect(clippy::unnecessary_wraps, reason = "matches the Unix version")]
fn sync_folder(_path: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_write_is_reported_and_stops_the_log() {
        let path = std::env::temp_dir().join(format!("mini-redis-readonly-{}", std::process::id()));
        fs::write(&path, b"").unwrap();
        // Writing through a read-only handle fails, like a full disk would.
        let log = Log::start(File::open(&path).unwrap(), &path).unwrap();
        assert!(!log.has_failed());
        log.append(&[b"SET", b"k", b"v"]);
        log.flush();
        assert!(log.has_failed());
        fs::remove_file(&path).unwrap();
    }

    #[test]
    fn only_one_rewrite_runs_at_a_time() {
        let path = std::env::temp_dir().join(format!("mini-redis-single-{}", std::process::id()));
        let log = Log::open(&path).unwrap();
        let first = log.start_rewrite();
        assert!(first.is_some());
        assert!(log.start_rewrite().is_none());
        drop(first);
        assert!(log.start_rewrite().is_some());
        drop(log);
        // The writer thread may still hold the file for a moment, so ignore a failure.
        let _ = fs::remove_file(&path);
    }
}
