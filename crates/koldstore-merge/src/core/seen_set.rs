//! The set of primary keys a newest-first merge scan has already resolved.
//!
//! Keys are held as 128-bit fingerprints (two independently keyed SipHash values of the key), so a
//! key costs about [`MEM_BYTES_PER_KEY`] bytes however wide it is. Two different keys share a
//! fingerprint with probability about n²/2¹²⁹ (below 10⁻²² for 100 million keys); the hash keys are
//! random per scan, so no input can be built to collide.
//!
//! Without a [`SeenSpill`] the set stays in memory. With one, the in-memory part is kept under its
//! budget: when it fills, its fingerprints are sorted and written to a run in a temporary file, and
//! runs of similar size are merged (so there are O(log n) of them). Each run keeps a Bloom filter
//! (10 bits per key, about 1% false positives) and the first fingerprint of each 4 KiB block in
//! memory, so a lookup of a key that is not in a run reads nothing, and one that may be reads one
//! block. Files are unlinked as soon as they are created: their space is freed when the scan (or at
//! the latest the process) closes them, and a crash leaves nothing behind.

use std::collections::hash_map::RandomState;
use std::collections::HashSet;
use std::fs::{File, OpenOptions};
use std::hash::{BuildHasher, BuildHasherDefault, Hash, Hasher};
use std::io::{self, BufWriter, Write};
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// Approximate memory per fingerprint in the in-memory set (16-byte value, control byte, load
/// factor).
pub const MEM_BYTES_PER_KEY: usize = 20;
/// The in-memory part never spills below this many keys, whatever the budget.
const MIN_MEM_KEYS: usize = 1024;
const KEY_BYTES: usize = 16;
const KEYS_PER_BLOCK: usize = 256;
const BLOCK_BYTES: usize = KEY_BYTES * KEYS_PER_BLOCK;
const BLOOM_BITS_PER_KEY: usize = 10;
const BLOOM_HASHES: u64 = 7;

static SPILL_FILE_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Called with a spill file's name and size when the set closes it (the file was unlinked at
/// creation, so this is when its space is freed).
pub type SpillFileClosed = Arc<dyn Fn(&str, u64) + Send + Sync>;

/// Where and when the seen-key set spills to disk.
#[derive(Clone)]
pub struct SeenSpill {
    /// Directory for the temporary files (created when missing).
    pub dir: PathBuf,
    /// File name prefix; a counter is appended.
    pub file_prefix: String,
    /// Memory budget of the in-memory part, in bytes.
    pub memory_bytes: usize,
    /// Fail once the live runs would hold more than this many bytes (`None` = no limit).
    pub max_disk_bytes: Option<u64>,
    /// The setting that sets `max_disk_bytes`, named in the error when it is reached.
    pub limit_setting: String,
    /// Reports each closed file (temporary-file statistics and logging).
    pub on_file_closed: Option<SpillFileClosed>,
}

impl std::fmt::Debug for SeenSpill {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SeenSpill")
            .field("dir", &self.dir)
            .field("file_prefix", &self.file_prefix)
            .field("memory_bytes", &self.memory_bytes)
            .field("max_disk_bytes", &self.max_disk_bytes)
            .field("limit_setting", &self.limit_setting)
            .field("on_file_closed", &self.on_file_closed.is_some())
            .finish()
    }
}

/// Hasher for fingerprints, which are already uniformly random.
#[derive(Default, Clone, Copy)]
struct FoldHasher(u64);

impl Hasher for FoldHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for chunk in bytes.chunks(8) {
            let mut word = [0u8; 8];
            word[..chunk.len()].copy_from_slice(chunk);
            self.0 = self.0.rotate_left(29) ^ u64::from_le_bytes(word);
        }
    }

    fn write_u128(&mut self, value: u128) {
        self.0 = (value as u64) ^ ((value >> 64) as u64);
    }
}

type FingerprintSet = HashSet<u128, BuildHasherDefault<FoldHasher>>;

/// Bloom filter over fingerprints (double hashing on the two halves).
#[derive(Debug)]
struct Bloom {
    words: Vec<u64>,
}

impl Bloom {
    fn with_keys(keys: usize) -> Self {
        let bits = (keys * BLOOM_BITS_PER_KEY).max(64);
        Self {
            words: vec![0; bits.div_ceil(64)],
        }
    }

    fn positions(&self, fingerprint: u128) -> impl Iterator<Item = usize> {
        let bits = (self.words.len() * 64) as u64;
        let h1 = fingerprint as u64;
        let h2 = ((fingerprint >> 64) as u64) | 1;
        (0..BLOOM_HASHES).map(move |i| (h1.wrapping_add(i.wrapping_mul(h2)) % bits) as usize)
    }

    fn insert(&mut self, fingerprint: u128) {
        let positions = self.positions(fingerprint).collect::<Vec<_>>();
        for position in positions {
            self.words[position / 64] |= 1 << (position % 64);
        }
    }

    fn may_contain(&self, fingerprint: u128) -> bool {
        self.positions(fingerprint)
            .all(|position| self.words[position / 64] & (1 << (position % 64)) != 0)
    }
}

/// One sorted run of fingerprints in an (already unlinked) temporary file.
struct Run {
    file: File,
    /// Path the file had before it was unlinked.
    path: String,
    on_closed: Option<SpillFileClosed>,
    keys: usize,
    /// First fingerprint of each block.
    fences: Vec<u128>,
    bloom: Bloom,
}

impl std::fmt::Debug for Run {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Run").field("path", &self.path).field("keys", &self.keys).finish()
    }
}

impl Drop for Run {
    fn drop(&mut self) {
        if let Some(on_closed) = &self.on_closed {
            on_closed(&self.path, self.bytes());
        }
    }
}

impl Run {
    fn bytes(&self) -> u64 {
        (self.keys * KEY_BYTES) as u64
    }

    fn contains(&self, fingerprint: u128) -> io::Result<bool> {
        if !self.bloom.may_contain(fingerprint) {
            return Ok(false);
        }
        let block = self.fences.partition_point(|fence| *fence <= fingerprint);
        if block == 0 {
            return Ok(false);
        }
        let block = block - 1;
        let keys = KEYS_PER_BLOCK.min(self.keys - block * KEYS_PER_BLOCK);
        let mut buffer = [0u8; BLOCK_BYTES];
        let buffer = &mut buffer[..keys * KEY_BYTES];
        self.file
            .read_exact_at(buffer, (block * BLOCK_BYTES) as u64)?;
        let (mut low, mut high) = (0usize, keys);
        while low < high {
            let middle = (low + high) / 2;
            let value = key_at(buffer, middle);
            match value.cmp(&fingerprint) {
                std::cmp::Ordering::Equal => return Ok(true),
                std::cmp::Ordering::Less => low = middle + 1,
                std::cmp::Ordering::Greater => high = middle,
            }
        }
        Ok(false)
    }

    /// Sequential reader over the run's fingerprints.
    fn reader(&self) -> RunReader<'_> {
        RunReader {
            run: self,
            buffer: Vec::new(),
            position: 0,
            next_key: 0,
        }
    }
}

fn key_at(buffer: &[u8], index: usize) -> u128 {
    let mut bytes = [0u8; KEY_BYTES];
    bytes.copy_from_slice(&buffer[index * KEY_BYTES..(index + 1) * KEY_BYTES]);
    u128::from_le_bytes(bytes)
}

struct RunReader<'a> {
    run: &'a Run,
    buffer: Vec<u8>,
    position: usize,
    next_key: usize,
}

impl RunReader<'_> {
    fn next(&mut self) -> io::Result<Option<u128>> {
        if self.position * KEY_BYTES >= self.buffer.len() {
            if self.next_key >= self.run.keys {
                return Ok(None);
            }
            // 64 blocks (256 KiB) per read.
            let keys = (KEYS_PER_BLOCK * 64).min(self.run.keys - self.next_key);
            self.buffer.resize(keys * KEY_BYTES, 0);
            self.run
                .file
                .read_exact_at(&mut self.buffer, (self.next_key * KEY_BYTES) as u64)?;
            self.next_key += keys;
            self.position = 0;
        }
        let value = key_at(&self.buffer, self.position);
        self.position += 1;
        Ok(Some(value))
    }
}

/// Writes ascending fingerprints into a new run.
struct RunWriter {
    file: File,
    path: String,
    on_closed: Option<SpillFileClosed>,
    writer: BufWriter<File>,
    keys: usize,
    fences: Vec<u128>,
    bloom: Bloom,
}

impl RunWriter {
    fn create(spill: &SeenSpill, expected_keys: usize) -> io::Result<Self> {
        std::fs::create_dir_all(&spill.dir)?;
        let name = format!(
            "{}.{}",
            spill.file_prefix,
            SPILL_FILE_COUNTER.fetch_add(1, Ordering::Relaxed)
        );
        let path = spill.dir.join(name);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)?;
        // Unlinked at once: the space is freed when the last handle closes.
        std::fs::remove_file(&path)?;
        let writer = BufWriter::with_capacity(64 * BLOCK_BYTES, file.try_clone()?);
        Ok(Self {
            file,
            path: path.to_string_lossy().into_owned(),
            on_closed: spill.on_file_closed.clone(),
            writer,
            keys: 0,
            fences: Vec::with_capacity(expected_keys.div_ceil(KEYS_PER_BLOCK)),
            bloom: Bloom::with_keys(expected_keys),
        })
    }

    fn push(&mut self, fingerprint: u128) -> io::Result<()> {
        if self.keys % KEYS_PER_BLOCK == 0 {
            self.fences.push(fingerprint);
        }
        self.bloom.insert(fingerprint);
        self.writer.write_all(&fingerprint.to_le_bytes())?;
        self.keys += 1;
        Ok(())
    }

    fn finish(mut self) -> io::Result<Run> {
        self.writer.flush()?;
        drop(self.writer);
        Ok(Run {
            file: self.file,
            path: self.path,
            on_closed: self.on_closed,
            keys: self.keys,
            fences: self.fences,
            bloom: self.bloom,
        })
    }
}

/// Fingerprint set of the keys a scan has resolved, spilling to disk past its memory budget.
#[derive(Debug)]
pub struct SeenSet {
    hashers: (RandomState, RandomState),
    memory: FingerprintSet,
    runs: Vec<Run>,
    spill: Option<SeenSpill>,
    memory_limit_keys: usize,
    /// State restored by [`Self::reset`]: the in-memory part and the number of runs it had.
    baseline: (FingerprintSet, usize),
}

impl Default for SeenSet {
    fn default() -> Self {
        Self {
            hashers: (RandomState::new(), RandomState::new()),
            memory: FingerprintSet::default(),
            runs: Vec::new(),
            spill: None,
            memory_limit_keys: usize::MAX,
            baseline: (FingerprintSet::default(), 0),
        }
    }
}

impl SeenSet {
    /// Lets the set spill to disk past `spill.memory_bytes` (`None`: memory only).
    pub fn set_spill(&mut self, spill: Option<SeenSpill>) {
        self.memory_limit_keys = spill.as_ref().map_or(usize::MAX, |spill| {
            (spill.memory_bytes / MEM_BYTES_PER_KEY).max(MIN_MEM_KEYS)
        });
        self.spill = spill;
    }

    /// The fingerprint of `key`.
    pub fn fingerprint<K: Hash + ?Sized>(&self, key: &K) -> u128 {
        let high = self.hashers.0.hash_one(key);
        let low = self.hashers.1.hash_one(key);
        (u128::from(high) << 64) | u128::from(low)
    }

    /// Whether `fingerprint` is in the set.
    pub fn contains(&self, fingerprint: u128) -> io::Result<bool> {
        if self.memory.contains(&fingerprint) {
            return Ok(true);
        }
        for run in self.runs.iter().rev() {
            if run.contains(fingerprint)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Adds a fingerprint the set does not hold yet ([`Self::contains`] was false).
    pub fn insert_new(&mut self, fingerprint: u128) -> io::Result<()> {
        self.memory.insert(fingerprint);
        if self.memory.len() >= self.memory_limit_keys {
            self.spill_memory()?;
        }
        Ok(())
    }

    /// Number of distinct keys held.
    #[must_use]
    pub fn len(&self) -> usize {
        self.memory.len() + self.runs.iter().map(|run| run.keys).sum::<usize>()
    }

    /// Whether the set is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Number of keys held on disk.
    #[must_use]
    pub fn spilled_len(&self) -> usize {
        self.runs.iter().map(|run| run.keys).sum()
    }

    /// Makes the current contents the state [`Self::reset`] restores.
    pub fn checkpoint(&mut self) -> io::Result<()> {
        // A large in-memory part goes to disk rather than being copied.
        if self.spill.is_some() && self.memory.len() >= self.memory_limit_keys / 2 {
            self.spill_memory()?;
        }
        self.baseline = (self.memory.clone(), self.runs.len());
        Ok(())
    }

    /// Restores the contents saved by the last [`Self::checkpoint`].
    pub fn reset(&mut self) {
        self.runs.truncate(self.baseline.1);
        self.memory.clone_from(&self.baseline.0);
    }

    fn spill_memory(&mut self) -> io::Result<()> {
        let Some(spill) = self.spill.clone() else {
            return Ok(());
        };
        if self.memory.is_empty() {
            return Ok(());
        }
        let mut sorted = self.memory.drain().collect::<Vec<_>>();
        sorted.sort_unstable();
        self.check_disk_limit(&spill, (sorted.len() * KEY_BYTES) as u64)?;
        let mut writer = RunWriter::create(&spill, sorted.len())?;
        for fingerprint in sorted {
            writer.push(fingerprint)?;
        }
        self.runs.push(writer.finish()?);
        self.merge_similar_runs(&spill)
    }

    /// Merges the newest runs while the newest is at least as large as the one before it, so run
    /// sizes fall geometrically. Runs saved by a checkpoint are never merged.
    fn merge_similar_runs(&mut self, spill: &SeenSpill) -> io::Result<()> {
        while self.runs.len() >= self.baseline.1 + 2 {
            let last = self.runs.len() - 1;
            if self.runs[last].keys < self.runs[last - 1].keys {
                break;
            }
            // Peak disk use while merging is both inputs plus the output.
            let output_bytes = self.runs[last].bytes() + self.runs[last - 1].bytes();
            self.check_disk_limit(spill, output_bytes)?;
            let newer = self.runs.pop().expect("two runs");
            let older = self.runs.pop().expect("two runs");
            let mut writer = RunWriter::create(spill, newer.keys + older.keys)?;
            let (mut a, mut b) = (older.reader(), newer.reader());
            let (mut x, mut y) = (a.next()?, b.next()?);
            loop {
                match (x, y) {
                    (Some(left), Some(right)) => {
                        if left <= right {
                            writer.push(left)?;
                            x = a.next()?;
                            if left == right {
                                y = b.next()?;
                            }
                        } else {
                            writer.push(right)?;
                            y = b.next()?;
                        }
                    }
                    (Some(left), None) => {
                        writer.push(left)?;
                        x = a.next()?;
                    }
                    (None, Some(right)) => {
                        writer.push(right)?;
                        y = b.next()?;
                    }
                    (None, None) => break,
                }
            }
            self.runs.push(writer.finish()?);
        }
        Ok(())
    }

    fn check_disk_limit(&self, spill: &SeenSpill, additional: u64) -> io::Result<()> {
        let Some(limit) = spill.max_disk_bytes else {
            return Ok(());
        };
        let live = self.runs.iter().map(Run::bytes).sum::<u64>();
        if live + additional > limit {
            return Err(io::Error::other(format!(
                "seen-key spill files would exceed {} ({} kB)",
                spill.limit_setting,
                limit / 1024
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spill(memory_keys: usize, dir: &std::path::Path) -> SeenSpill {
        SeenSpill {
            dir: dir.to_path_buf(),
            file_prefix: "seen-test".to_string(),
            memory_bytes: memory_keys * MEM_BYTES_PER_KEY,
            max_disk_bytes: None,
            limit_setting: "test_limit".to_string(),
            on_file_closed: None,
        }
    }

    fn scratch_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("koldstore-seen-{name}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn spilled_set_answers_like_a_memory_set() {
        let dir = scratch_dir("answers");
        let mut set = SeenSet::default();
        set.set_spill(Some(spill(1024, &dir)));
        let mut reference = HashSet::new();
        // Keys 0..20000 step 3 are inserted; every key 0..20000 is probed along the way.
        for key in 0..20_000u64 {
            let fingerprint = set.fingerprint(&key);
            assert_eq!(set.contains(fingerprint).unwrap(), reference.contains(&key), "{key}");
            if key % 3 == 0 {
                set.insert_new(fingerprint).unwrap();
                reference.insert(key);
            }
        }
        for key in 0..20_000u64 {
            assert_eq!(
                set.contains(set.fingerprint(&key)).unwrap(),
                key % 3 == 0,
                "{key}"
            );
        }
        assert_eq!(set.len(), reference.len());
        assert!(set.spilled_len() > 0);
        // Similar-size merging keeps the run count logarithmic.
        assert!(set.runs.len() <= 4, "{} runs", set.runs.len());
        // Files are unlinked at creation.
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
        std::fs::remove_dir(&dir).unwrap();
    }

    #[test]
    fn reset_restores_the_checkpoint_across_spills() {
        let dir = scratch_dir("reset");
        let mut set = SeenSet::default();
        set.set_spill(Some(spill(1024, &dir)));
        for key in 0..3000u64 {
            let fingerprint = set.fingerprint(&key);
            set.insert_new(fingerprint).unwrap();
        }
        set.checkpoint().unwrap();
        for key in 3000..9000u64 {
            let fingerprint = set.fingerprint(&key);
            set.insert_new(fingerprint).unwrap();
        }
        assert_eq!(set.len(), 9000);
        set.reset();
        assert_eq!(set.len(), 3000);
        for key in [0u64, 1500, 2999] {
            assert!(set.contains(set.fingerprint(&key)).unwrap());
        }
        for key in [3000u64, 5000, 8999] {
            assert!(!set.contains(set.fingerprint(&key)).unwrap());
        }
        std::fs::remove_dir(&dir).unwrap();
    }

    #[test]
    fn disk_limit_fails_instead_of_growing() {
        let dir = scratch_dir("limit");
        let mut set = SeenSet::default();
        let mut config = spill(1024, &dir);
        config.max_disk_bytes = Some(40_000);
        set.set_spill(Some(config));
        let mut failed = None;
        for key in 0..10_000u64 {
            let fingerprint = set.fingerprint(&key);
            if let Err(error) = set.insert_new(fingerprint) {
                failed = Some(error.to_string());
                break;
            }
        }
        assert!(failed.unwrap().contains("test_limit (39 kB)"));
        std::fs::remove_dir(&dir).unwrap();
    }

    #[test]
    fn every_closed_file_is_reported_once_with_its_size() {
        use std::sync::Mutex;
        let dir = scratch_dir("reported");
        let closed = Arc::new(Mutex::new(Vec::<(String, u64)>::new()));
        let mut config = spill(1024, &dir);
        let sink = Arc::clone(&closed);
        config.on_file_closed = Some(Arc::new(move |path: &str, bytes: u64| {
            sink.lock().unwrap().push((path.to_string(), bytes));
        }));
        let mut set = SeenSet::default();
        set.set_spill(Some(config));
        for key in 0..20_000u64 {
            let fingerprint = set.fingerprint(&key);
            set.insert_new(fingerprint).unwrap();
        }
        let live_bytes = set.runs.iter().map(Run::bytes).sum::<u64>();
        let live_paths = set.runs.iter().map(|run| run.path.clone()).collect::<Vec<_>>();
        // Runs merged away so far were reported when they closed; the live ones were not yet.
        let merged = closed.lock().unwrap().clone();
        assert!(!merged.is_empty());
        assert!(merged.iter().all(|(path, bytes)| *bytes > 0
            && path.contains("seen-test")
            && !live_paths.contains(path)));
        drop(set);
        let all = closed.lock().unwrap().clone();
        assert_eq!(all.len(), merged.len() + live_paths.len());
        let reported_live = all[merged.len()..].iter().map(|(_, bytes)| bytes).sum::<u64>();
        assert_eq!(reported_live, live_bytes);
        let mut paths = all.iter().map(|(path, _)| path.clone()).collect::<Vec<_>>();
        paths.sort();
        paths.dedup();
        assert_eq!(paths.len(), all.len(), "a file was reported twice");
        std::fs::remove_dir(&dir).unwrap();
    }

    #[test]
    fn memory_only_set_never_touches_disk() {
        let mut set = SeenSet::default();
        for key in 0..50_000u64 {
            let fingerprint = set.fingerprint(&key);
            set.insert_new(fingerprint).unwrap();
        }
        assert_eq!(set.len(), 50_000);
        assert_eq!(set.spilled_len(), 0);
    }
}
