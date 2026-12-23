//! Durable storage and startup for the BFT engine on native targets.

use crate::runtime::TokioRuntime;
use async_trait::async_trait;
use mistlib_consensus_core::bft::{
    BftConfig, BftNode, BftNodeOptions, BftTransport, CommandValidator, DurableStore, Genesis,
    StoreWrite,
};
use mistlib_consensus_core::{RaftError, Result};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

const MAGIC: &[u8; 8] = b"MBFTLOG1";
/// Length, checksum of the length, checksum of the body.
const HEADER: usize = 4 + 8 + 32;
/// Outdated bytes tolerated before the log is rewritten.
const MAX_GARBAGE: u64 = 8 * 1024 * 1024;

/// A [`DurableStore`] in a directory of its own.
///
/// All writes go to one append-only log that is synced before a commit
/// returns. Each record carries checksums chained to the record before, so an
/// unfinished last write is recognized and dropped, while any other damage is
/// an error. The directory is locked against a second process.
///
/// The directory contains the signing key. Do not copy it, and do not restore
/// it from a backup: a validator that forgets its votes can break agreement.
pub struct FileStore(Arc<Mutex<Log>>);

struct Log {
    dir: PathBuf,
    file: File,
    end: u64,
    chain: [u8; 32],
    index: HashMap<String, Entry>,
    /// Bytes of the values the index points to.
    live: u64,
    /// Set by the first failed write. What reached the disk is then unknown.
    failed: bool,
    _lock: File,
}

struct Entry {
    offset: u64,
    len: usize,
    digest: [u8; 32],
}

fn storage(err: impl std::fmt::Display) -> RaftError {
    RaftError::Storage(err.to_string())
}

fn sha(parts: &[&[u8]]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    parts.iter().for_each(|part| hasher.update(part));
    hasher.finalize().into()
}

fn damaged(what: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("the voting log is damaged ({what}); refusing to use it"),
    )
}

fn sync_dir(dir: &Path) -> io::Result<()> {
    // Windows cannot sync a directory and does not need it for a rename.
    if cfg!(unix) {
        File::open(dir)?.sync_all()?;
    }
    Ok(())
}

fn create_private(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.open(path)
}

/// Encodes one record and returns it with the new chain value.
fn encode(chain: &[u8; 32], writes: &[StoreWrite]) -> io::Result<(Vec<u8>, [u8; 32])> {
    let size = |len: usize| {
        u32::try_from(len)
            .map(u32::to_le_bytes)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "value too large"))
    };
    let mut body = Vec::new();
    for write in writes {
        body.extend(size(write.key.len())?);
        body.extend(write.key.as_bytes());
        body.extend(size(write.value.len())?);
        body.extend(&write.value);
    }
    let len = size(body.len())?;
    let digest = sha(&[chain, &len, &body]);
    let mut record = Vec::with_capacity(HEADER + body.len());
    record.extend(len);
    record.extend(&sha(&[chain, &len])[..8]);
    record.extend(digest);
    record.extend(body);
    Ok((record, digest))
}

/// Splits a verified body into keys and value ranges.
fn entries(body: &[u8]) -> Option<Vec<(String, std::ops::Range<usize>)>> {
    let mut at = 0;
    let mut field = || {
        let len = u32::from_le_bytes(body.get(at..at + 4)?.try_into().ok()?) as usize;
        let range = at + 4..at + 4 + len;
        at = range.end;
        body.get(range.clone()).map(|_| (range, at))
    };
    let mut found = Vec::new();
    let mut end = 0;
    while end < body.len() {
        let (key, _) = field()?;
        let (value, next) = field()?;
        found.push((String::from_utf8(body[key].to_vec()).ok()?, value));
        end = next;
    }
    Some(found)
}

impl Log {
    fn open(dir: &Path) -> io::Result<Self> {
        fs::create_dir_all(dir)?;
        let lock = File::create(dir.join("lock"))?;
        lock.try_lock().map_err(|_| {
            io::Error::new(
                io::ErrorKind::WouldBlock,
                "the store is in use by another process",
            )
        })?;
        let path = dir.join("log");
        if !path.exists() {
            let temporary = dir.join("log.new");
            let mut file = create_private(&temporary)?;
            file.write_all(MAGIC)?;
            file.sync_all()?;
            fs::rename(&temporary, &path)?;
            sync_dir(dir)?;
        }
        let file = OpenOptions::new().read(true).write(true).open(&path)?;
        let mut log = Self {
            dir: dir.to_path_buf(),
            file,
            end: 0,
            chain: [0; 32],
            index: HashMap::new(),
            live: 0,
            failed: false,
            _lock: lock,
        };
        log.replay()?;
        Ok(log)
    }

    fn replay(&mut self) -> io::Result<()> {
        let size = self.file.metadata()?.len();
        let mut reader = BufReader::new(self.file.try_clone()?);
        reader.seek(SeekFrom::Start(0))?;
        let mut magic = [0; 8];
        reader
            .read_exact(&mut magic)
            .map_err(|_| damaged("no header"))?;
        if &magic != MAGIC {
            return Err(damaged("unknown format"));
        }
        self.end = MAGIC.len() as u64;
        while size - self.end >= HEADER as u64 {
            let mut header = [0; HEADER];
            reader.read_exact(&mut header)?;
            let (len, rest) = header.split_at(4);
            let (check, digest) = rest.split_at(8);
            if check != &sha(&[&self.chain, len])[..8] {
                break;
            }
            let body_len = u32::from_le_bytes(len.try_into().unwrap());
            let start = self.end + HEADER as u64;
            if size - start < u64::from(body_len) {
                break;
            }
            let mut body = vec![0; body_len as usize];
            reader.read_exact(&mut body)?;
            if digest != sha(&[&self.chain, len, &body]) {
                break;
            }
            self.chain.copy_from_slice(digest);
            for (key, range) in entries(&body).ok_or_else(|| damaged("bad record"))? {
                self.insert(key, start + range.start as u64, &body[range]);
            }
            self.end = start + u64::from(body_len);
        }
        self.drop_unfinished_write(size)
    }

    /// Cuts off a last write that never finished, and only that. A crash
    /// leaves a record that is too short, or space that was never filled.
    /// Such a write was not acknowledged, so nothing depends on it.
    fn drop_unfinished_write(&mut self, size: u64) -> io::Result<()> {
        if size == self.end {
            return Ok(());
        }
        let mut rest = Vec::new();
        self.file.seek(SeekFrom::Start(self.end))?;
        self.file.read_to_end(&mut rest)?;
        let short = match rest.get(..HEADER) {
            None => true,
            Some(header) => {
                header[4..12] == sha(&[&self.chain, &header[..4]])[..8]
                    && ((rest.len() - HEADER) as u64)
                        < u64::from(u32::from_le_bytes(header[..4].try_into().unwrap()))
            }
        };
        if !short && rest.iter().any(|byte| *byte != 0) {
            return Err(damaged("checksum mismatch"));
        }
        self.file.set_len(self.end)?;
        self.file.sync_all()
    }

    fn insert(&mut self, key: String, offset: u64, value: &[u8]) {
        self.live += value.len() as u64;
        let entry = Entry {
            offset,
            len: value.len(),
            digest: sha(&[value]),
        };
        if let Some(old) = self.index.insert(key, entry) {
            self.live -= old.len as u64;
        }
    }

    fn get(&mut self, key: &str) -> io::Result<Option<Vec<u8>>> {
        let Some(entry) = self.index.get(key) else {
            return Ok(None);
        };
        let mut value = vec![0; entry.len];
        self.file.seek(SeekFrom::Start(entry.offset))?;
        self.file.read_exact(&mut value)?;
        if sha(&[&value]) != entry.digest {
            return Err(damaged(key));
        }
        Ok(Some(value))
    }

    fn append(&mut self, writes: &[StoreWrite]) -> io::Result<()> {
        let (record, chain) = encode(&self.chain, writes)?;
        self.file.seek(SeekFrom::Start(self.end))?;
        self.file.write_all(&record)?;
        self.file.sync_all()?;
        let start = self.end + HEADER as u64;
        for (key, range) in entries(&record[HEADER..]).ok_or_else(|| damaged("bad record"))? {
            self.insert(key, start + range.start as u64, &record[HEADER..][range]);
        }
        self.end += record.len() as u64;
        self.chain = chain;
        Ok(())
    }

    fn commit(&mut self, writes: &[StoreWrite]) -> io::Result<()> {
        if self.failed {
            return Err(io::Error::other(
                "an earlier write failed, so the store must be opened again",
            ));
        }
        self.failed = true;
        self.append(writes)?;
        if self.end > MAX_GARBAGE && self.end - self.live > MAX_GARBAGE.max(self.live) {
            self.compact()?;
        }
        self.failed = false;
        Ok(())
    }

    /// Rewrites the log with only the latest value of each key.
    fn compact(&mut self) -> io::Result<()> {
        let temporary = self.dir.join("log.new");
        let mut file = create_private(&temporary)?;
        file.write_all(MAGIC)?;
        let mut compacted = HashMap::new();
        let (mut end, mut chain) = (MAGIC.len() as u64, [0; 32]);
        let mut keys: Vec<_> = self.index.keys().cloned().collect();
        keys.sort_unstable();
        for key in keys {
            let value = self.get(&key)?.ok_or_else(|| damaged(&key))?;
            let entry = Entry {
                offset: end + (HEADER + 4 + key.len() + 4) as u64,
                len: value.len(),
                digest: sha(&[&value]),
            };
            let write = StoreWrite {
                key: key.clone(),
                value,
            };
            let (record, next) = encode(&chain, &[write])?;
            file.write_all(&record)?;
            end += record.len() as u64;
            chain = next;
            compacted.insert(key, entry);
        }
        file.sync_all()?;
        fs::rename(&temporary, self.dir.join("log"))?;
        sync_dir(&self.dir)?;
        (self.file, self.end, self.chain, self.index) = (file, end, chain, compacted);
        Ok(())
    }
}

impl FileStore {
    /// Opens or creates the store in `dir`.
    pub fn open(dir: impl AsRef<Path>) -> Result<Self> {
        Log::open(dir.as_ref())
            .map(|log| Self(Arc::new(Mutex::new(log))))
            .map_err(storage)
    }

    async fn run<T: Send + 'static>(
        &self,
        work: impl FnOnce(&mut Log) -> io::Result<T> + Send + 'static,
    ) -> Result<T> {
        let log = self.0.clone();
        tokio::task::spawn_blocking(move || {
            let mut log = log
                .lock()
                .map_err(|_| io::Error::other("the store panicked earlier"))?;
            work(&mut log)
        })
        .await
        .map_err(storage)?
        .map_err(storage)
    }
}

#[async_trait]
impl DurableStore for FileStore {
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let key = key.to_owned();
        self.run(move |log| log.get(&key)).await
    }

    async fn commit(&self, writes: Vec<StoreWrite>) -> Result<()> {
        self.run(move |log| log.commit(&writes)).await
    }
}

/// Starts a [`BftNode`] on the current Tokio runtime.
///
/// Open the store and call
/// [`open_identity`](mistlib_consensus_core::bft::open_identity) first to
/// learn this node's validator ID, which the [`Genesis`] needs.
pub async fn spawn_native_bft(
    genesis: Genesis,
    config: BftConfig,
    validator: Arc<dyn CommandValidator>,
    transport: Arc<dyn BftTransport>,
    store: Arc<FileStore>,
) -> Result<Arc<BftNode>> {
    BftNode::start(BftNodeOptions {
        genesis,
        config,
        validator,
        runtime: Arc::new(TokioRuntime::current()),
        transport,
        store,
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("mistlib-bft-{}-{name}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    fn write(key: &str, value: &[u8]) -> StoreWrite {
        StoreWrite {
            key: key.into(),
            value: value.into(),
        }
    }

    fn reopen(dir: &Path) -> io::Result<Log> {
        Log::open(dir)
    }

    /// Three commits; the last one touches two keys.
    fn filled(name: &str) -> (PathBuf, Vec<u8>, u64) {
        let dir = dir(name);
        let mut log = Log::open(&dir).unwrap();
        log.commit(&[write("a", b"1")]).unwrap();
        log.commit(&[write("b", b"2")]).unwrap();
        let before_last = log.end;
        log.commit(&[write("a", b"3"), write("b", b"4")]).unwrap();
        drop(log);
        let bytes = fs::read(dir.join("log")).unwrap();
        (dir, bytes, before_last)
    }

    #[test]
    fn a_write_cut_short_anywhere_is_undone_as_a_whole() {
        let (dir, bytes, before_last) = filled("cut");
        for len in before_last as usize..=bytes.len() {
            for zeros in [0, 100] {
                let mut torn = bytes[..len].to_vec();
                // Only space after a missing header can be all zeros.
                if len == before_last as usize {
                    torn.extend(vec![0; zeros]);
                }
                fs::write(dir.join("log"), torn).unwrap();
                let mut log = reopen(&dir).unwrap();
                let expected: [&[u8]; 2] = if len == bytes.len() {
                    [b"3", b"4"]
                } else {
                    [b"1", b"2"]
                };
                assert_eq!(log.get("a").unwrap().unwrap(), expected[0]);
                assert_eq!(log.get("b").unwrap().unwrap(), expected[1]);
                log.commit(&[write("c", b"5")]).unwrap();
            }
        }
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn any_changed_byte_is_an_error_and_never_an_older_value() {
        let (dir, bytes, _) = filled("flip");
        for i in 0..bytes.len() {
            let mut changed = bytes.clone();
            changed[i] ^= 0x40;
            fs::write(dir.join("log"), changed).unwrap();
            assert!(reopen(&dir).is_err(), "byte {i} was not noticed");
        }
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn only_one_owner_at_a_time() {
        let dir = dir("lock");
        let first = Log::open(&dir).unwrap();
        assert!(Log::open(&dir).is_err());
        drop(first);
        assert!(Log::open(&dir).is_ok());
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn rewriting_the_log_keeps_the_latest_values() {
        let dir = dir("compact");
        let mut log = Log::open(&dir).unwrap();
        log.commit(&[write("kept", b"value")]).unwrap();
        for i in 0..20u8 {
            log.commit(&[write("big", &vec![i; 1024 * 1024])]).unwrap();
        }
        assert!(log.end < 2 * MAX_GARBAGE, "log grew to {}", log.end);
        for mut log in [log].into_iter().chain([()].map(|()| reopen_after(&dir))) {
            assert_eq!(log.get("kept").unwrap().unwrap(), b"value");
            assert_eq!(log.get("big").unwrap().unwrap(), vec![19; 1024 * 1024]);
        }
        fs::remove_dir_all(dir).unwrap();
    }

    fn reopen_after(dir: &Path) -> Log {
        // The first log still holds the lock, so look at a copy.
        let copy = dir.join("copy");
        fs::create_dir_all(&copy).unwrap();
        fs::copy(dir.join("log"), copy.join("log")).unwrap();
        Log::open(&copy).unwrap()
    }

    #[test]
    fn a_failed_write_blocks_all_later_ones() {
        let dir = dir("failed");
        let mut log = Log::open(&dir).unwrap();
        log.commit(&[write("a", b"1")]).unwrap();
        // A read-only handle makes the next write fail.
        log.file = File::open(dir.join("log")).unwrap();
        assert!(log.commit(&[write("a", b"2")]).is_err());
        log.file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(dir.join("log"))
            .unwrap();
        assert!(log.commit(&[write("a", b"3")]).is_err());
        drop(log);
        assert_eq!(reopen(&dir).unwrap().get("a").unwrap().unwrap(), b"1");
        fs::remove_dir_all(dir).unwrap();
    }
}
