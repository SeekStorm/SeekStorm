//! Per-shard operation log and generation manifest.
//!
//! SeekStorm stores HMAC and signature bytes opaquely. The algorithms live in
//! `seekstorm_swarm`, which installs [`OplogHooks`]. With no swarm configuration
//! the log is not created.

use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use serde::{Deserialize, Serialize};

use crate::index::{Document, Shard, Synonym, ValueType};

/// Where an opened index sits in the swarm.
///
/// [`IndexRole::Standalone`] is the default of `open_index` and `create_index`:
/// no oplog is created and single-process behavior is unchanged.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum IndexRole {
    /// Single-process index. No oplog and no network.
    #[default]
    Standalone,
    /// Appends the per-shard oplog and publishes generations.
    Active,
    /// Replays the oplog. Rejects index, delete, update, synonyms, and clear.
    Backup,
}

/// HMAC over the epoch key and the canonical record bytes.
pub type OplogMac = Arc<dyn Fn(&[u8], &[u8]) -> Vec<u8> + Send + Sync>;
/// Returns true when the MAC matches the canonical bytes under the epoch key.
pub type OplogVerifyMac = Arc<dyn Fn(&[u8], &[u8], &[u8]) -> bool + Send + Sync>;
/// Dual signature (ML-DSA-65, Ed25519) over the commit payload.
pub type OplogSignCommit = Arc<dyn Fn(&[u8]) -> (Vec<u8>, Vec<u8>) + Send + Sync>;
/// Both signatures must cover the commit payload. A single signature is a failure.
pub type OplogVerifyCommit = Arc<dyn Fn(&[u8], &[u8], &[u8]) -> bool + Send + Sync>;
/// Generation content id.
pub type OplogHashGeneration = Arc<dyn Fn(&[u8]) -> [u8; 32] + Send + Sync>;

/// Opaque crypto callbacks. SeekStorm does not implement the algorithms.
#[derive(Clone, Default)]
pub struct OplogHooks {
    /// Epoch key carried in the writer's pq1 certificate. Empty when swarm is off.
    pub epoch_key: Vec<u8>,
    /// HMAC-SHA384 (or the suite's MAC) over the canonical record bytes.
    pub mac: Option<OplogMac>,
    /// Returns true when `mac` is valid for the canonical bytes under the epoch key.
    pub verify_mac: Option<OplogVerifyMac>,
    /// Dual signature (ML-DSA-65, Ed25519) over the commit payload.
    pub sign_commit: Option<OplogSignCommit>,
    /// Both signatures must cover `payload`. A single signature is a failure.
    pub verify_commit: Option<OplogVerifyCommit>,
    /// Generation content id. Defaults to [`content_id`] when unset.
    pub hash_generation: Option<OplogHashGeneration>,
}

const BLOOM_BYTES: usize = 4096;
const LENGTH_FILES: &[&str] = &[
    "index.bin",
    "docstore.bin",
    "delete.bin",
    "vector.bin",
    "facet.bin",
];

/// Runtime replication state shared by the index and its shards.
pub struct Replication {
    enabled: AtomicBool,
    applying: AtomicBool,
    index_role: Mutex<IndexRole>,
    shard_roles: Mutex<Vec<IndexRole>>,
    hooks: Mutex<OplogHooks>,
    doc_epoch: AtomicU64,
    next_seq: AtomicU64,
    last_commit_seq: Mutex<Vec<u64>>,
    range_lo: Mutex<Vec<u64>>,
    fencing: Mutex<Vec<u64>>,
    /// Per-shard write right. Role never implies this. A backup starts with none.
    write_rights: Mutex<Vec<bool>>,
    truncating: Mutex<Vec<bool>>,
    blooms: Mutex<Vec<Vec<u8>>>,
    pending_deletes: Mutex<Vec<u64>>,
    index_path: Mutex<PathBuf>,
}

impl Replication {
    /// Disabled replication. `open_index` and `create_index` start here.
    pub fn disabled() -> Arc<Self> {
        Arc::new(Self::new(IndexRole::Standalone, 0, PathBuf::new()))
    }

    fn new(role: IndexRole, shard_count: usize, index_path: PathBuf) -> Self {
        let enabled = role != IndexRole::Standalone;
        let epoch = if enabled { 1 } else { 0 };
        let replication = Self {
            enabled: AtomicBool::new(enabled),
            applying: AtomicBool::new(false),
            index_role: Mutex::new(role),
            shard_roles: Mutex::new(vec![IndexRole::Standalone; shard_count]),
            hooks: Mutex::new(OplogHooks::default()),
            doc_epoch: AtomicU64::new(epoch),
            next_seq: AtomicU64::new(0),
            last_commit_seq: Mutex::new(vec![0; shard_count]),
            range_lo: Mutex::new(vec![1; shard_count]),
            fencing: Mutex::new(vec![0; shard_count]),
            write_rights: Mutex::new(vec![false; shard_count]),
            truncating: Mutex::new(vec![false; shard_count]),
            blooms: Mutex::new(vec![vec![0; BLOOM_BYTES]; shard_count]),
            pending_deletes: Mutex::new(Vec::new()),
            index_path: Mutex::new(index_path),
        };
        if role == IndexRole::Active {
            // Active is refused by set_shard_role. Opening as active is the
            // only assignment besides promote.
            for slot in replication.shard_roles.lock().unwrap().iter_mut() {
                *slot = IndexRole::Active;
            }
        } else {
            for shard_id in 0..shard_count {
                replication.set_shard_role(shard_id, role);
            }
        }
        replication
    }

    /// Enable replication for an index that already has `shard_count` shards.
    pub fn open(role: IndexRole, shard_count: usize, index_path: PathBuf) -> Arc<Self> {
        Arc::new(Self::new(role, shard_count, index_path))
    }

    /// Swarm (or an explicit active/backup role) is on.
    pub fn enabled(&self) -> bool {
        self.enabled.load(Ordering::Acquire)
    }

    /// True while the backup is applying the log, so internal writes are allowed.
    pub fn applying(&self) -> bool {
        self.applying.load(Ordering::Acquire)
    }

    pub(crate) fn set_applying(&self, on: bool) {
        self.applying.store(on, Ordering::Release);
    }

    /// Index-wide role. Synonyms and clear follow this, not a single shard promotion.
    ///
    /// Standalone does not take the role mutex.
    pub fn index_role(&self) -> IndexRole {
        if !self.enabled() {
            return IndexRole::Standalone;
        }
        note_repl_lock();
        *self.index_role.lock().unwrap()
    }

    /// Role of one shard. Promotion changes only this entry.
    ///
    /// Standalone does not take the role mutex.
    pub fn shard_role(&self, shard_id: usize) -> IndexRole {
        if !self.enabled() {
            return IndexRole::Standalone;
        }
        note_repl_lock();
        self.shard_roles
            .lock()
            .unwrap()
            .get(shard_id)
            .copied()
            .unwrap_or(IndexRole::Standalone)
    }

    /// Set a shard role other than active.
    ///
    /// Active is reached only by [`Replication::promote`]. A backup cannot
    /// flip itself through this setter.
    pub(crate) fn set_shard_role(&self, shard_id: usize, role: IndexRole) {
        if role == IndexRole::Active {
            return;
        }
        let mut roles = self.shard_roles.lock().unwrap();
        if shard_id < roles.len() {
            roles[shard_id] = role;
        }
    }

    /// Record that this process holds the write right for one shard.
    ///
    /// The right is not implied by [`IndexRole::Active`] or [`IndexRole::Backup`].
    /// An unknown shard is ignored, so a grant cannot widen the shard list.
    pub fn grant_write(&self, shard_id: usize) {
        let mut rights = self.write_rights.lock().unwrap();
        if shard_id < rights.len() {
            rights[shard_id] = true;
        }
    }

    /// Promote one shard to active by taking the next fencing token.
    ///
    /// The caller must already hold that shard's write right, the local oplog
    /// must have reached the published generation, and `fencing` must be
    /// `current + 1`. Any other case leaves the role and the token unchanged.
    /// Other shards are not modified. The index-wide role is not modified, so
    /// a backup still rejects index, delete, update, synonyms, and clear.
    pub fn promote(&self, shard_id: usize, fencing: u64) -> Result<u64, String> {
        if !self.enabled() || shard_id >= self.shard_count() {
            return Err("promotion rejected".into());
        }
        let allowed = self
            .write_rights
            .lock()
            .unwrap()
            .get(shard_id)
            .copied()
            .unwrap_or(false);
        if !allowed {
            return Err("promotion rejected".into());
        }
        let index_path = self.index_path();
        let shard_dir = index_path.join("shards").join(shard_id.to_string());
        let boot = load_bootstrap(&shard_dir)?;
        let local = shard_high_water(&index_path, shard_id)?;
        if local < boot.seq {
            return Err("promotion rejected".into());
        }
        let mut roles = self.shard_roles.lock().unwrap();
        let mut tokens = self.fencing.lock().unwrap();
        let current = tokens.get(shard_id).copied().unwrap_or(0);
        let Some(next) = current.checked_add(1) else {
            return Err("promotion rejected".into());
        };
        if fencing != next {
            return Err("promotion rejected".into());
        }
        let (Some(role), Some(slot)) = (roles.get_mut(shard_id), tokens.get_mut(shard_id)) else {
            return Err("promotion rejected".into());
        };
        *role = IndexRole::Active;
        *slot = next;
        Ok(next)
    }

    /// Standalone always accepts writes. A backup shard does not.
    pub fn writes_allowed(&self, shard_id: usize) -> bool {
        if !self.enabled() {
            return true;
        }
        self.shard_role(shard_id) != IndexRole::Backup
    }

    /// Synonyms and clear are rejected for an index opened as backup.
    pub fn index_writes_allowed(&self) -> bool {
        if !self.enabled() {
            return true;
        }
        self.index_role() != IndexRole::Backup
    }

    /// Active shards append records. Backup shards only apply them.
    pub fn logs_shard(&self, shard_id: usize) -> bool {
        self.enabled() && self.shard_role(shard_id) == IndexRole::Active
    }

    /// Index-level records (synonyms, clear) are appended by an active index.
    pub fn logs_index(&self) -> bool {
        self.enabled() && self.index_role() == IndexRole::Active
    }

    /// Document-id epoch. Old oplog docids carry the previous epoch.
    pub fn doc_epoch(&self) -> u64 {
        self.doc_epoch.load(Ordering::Acquire)
    }

    pub(crate) fn set_epoch(&self, epoch: u64) {
        self.doc_epoch.store(epoch, Ordering::Release);
    }

    /// Next epoch after clear. Old oplog docids carry the previous epoch.
    pub fn bump_epoch(&self) -> u64 {
        self.doc_epoch.fetch_add(1, Ordering::AcqRel) + 1
    }

    /// Replace the MAC, commit-signature, and generation-hash hooks.
    pub fn set_hooks(&self, hooks: OplogHooks) {
        *self.hooks.lock().unwrap() = hooks;
    }

    /// Index directory used for shard logs and generations.
    pub fn index_path(&self) -> PathBuf {
        note_repl_lock();
        self.index_path.lock().unwrap().clone()
    }

    /// Number of shards this replication state tracks.
    pub fn shard_count(&self) -> usize {
        self.shard_roles.lock().unwrap().len()
    }

    pub(crate) fn mark_truncating(&self, shard_id: usize, on: bool) {
        let mut flags = self.truncating.lock().unwrap();
        if shard_id < flags.len() {
            flags[shard_id] = on;
        }
    }

    /// True while a commit is still truncating this shard's files.
    pub fn is_truncating(&self, shard_id: usize) -> bool {
        self.truncating
            .lock()
            .unwrap()
            .get(shard_id)
            .copied()
            .unwrap_or(false)
    }

    /// Record one term in the shard bloom. Prefer [`Replication::note_terms`] on the index path.
    pub fn note_term(&self, shard_id: usize, term: &str) {
        self.note_terms(shard_id, std::iter::once(term));
    }

    /// Record every term from one document under a single bloom lock.
    ///
    /// Standalone returns before taking the lock.
    pub fn note_terms<'a>(&self, shard_id: usize, terms: impl IntoIterator<Item = &'a str>) {
        if !self.enabled() {
            return;
        }
        note_repl_lock();
        let mut blooms = self.blooms.lock().unwrap();
        if let Some(bloom) = blooms.get_mut(shard_id) {
            for term in terms {
                bloom_insert(bloom, term);
            }
        }
    }

    /// OR published bloom bytes into the shard bloom. Replay then adds the tail.
    pub(crate) fn absorb_bloom(&self, shard_id: usize, bytes: &[u8]) {
        if !self.enabled() || bytes.is_empty() {
            return;
        }
        note_repl_lock();
        let mut blooms = self.blooms.lock().unwrap();
        let Some(bloom) = blooms.get_mut(shard_id) else {
            return;
        };
        for (slot, byte) in bloom.iter_mut().zip(bytes) {
            *slot |= *byte;
        }
    }

    /// Copy of the shard bloom, or an empty bloom when the shard is unknown.
    pub fn bloom(&self, shard_id: usize) -> Vec<u8> {
        self.blooms
            .lock()
            .unwrap()
            .get(shard_id)
            .cloned()
            .unwrap_or_else(|| vec![0; BLOOM_BYTES])
    }

    pub(crate) fn fencing(&self, shard_id: usize) -> u64 {
        self.fencing
            .lock()
            .unwrap()
            .get(shard_id)
            .copied()
            .unwrap_or(0)
    }

    pub(crate) fn set_fencing(&self, shard_id: usize, token: u64) {
        let mut fencing = self.fencing.lock().unwrap();
        if shard_id < fencing.len() {
            fencing[shard_id] = token;
        }
    }

    pub(crate) fn last_commit_seq(&self, shard_id: usize) -> u64 {
        self.last_commit_seq
            .lock()
            .unwrap()
            .get(shard_id)
            .copied()
            .unwrap_or(0)
    }

    fn alloc_seq(&self) -> u64 {
        self.next_seq.fetch_add(1, Ordering::SeqCst) + 1
    }

    pub(crate) fn high_water(&self) -> u64 {
        self.next_seq.load(Ordering::SeqCst)
    }

    pub(crate) fn push_pending_delete(&self, docid: u64) {
        self.pending_deletes.lock().unwrap().push(docid);
    }

    pub(crate) fn take_pending_deletes(&self, allocated: u64) -> Vec<u64> {
        let mut pending = self.pending_deletes.lock().unwrap();
        let (ready, later): (Vec<u64>, Vec<u64>) =
            pending.drain(..).partition(|docid| *docid < allocated);
        *pending = later;
        ready
    }

    /// Drop deletes that belonged to an epoch `clear` just invalidated.
    pub(crate) fn clear_pending_deletes(&self) {
        self.pending_deletes.lock().unwrap().clear();
    }

    /// Forget term blooms. The next generation starts empty after clear.
    pub(crate) fn clear_blooms(&self) {
        for bloom in self.blooms.lock().unwrap().iter_mut() {
            bloom.fill(0);
        }
    }
}

/// Clears the truncating flag when the commit that truncates files returns.
pub struct TruncateGuard {
    replication: Arc<Replication>,
    shard_id: usize,
}

impl TruncateGuard {
    /// Mark `shard_id` as truncating until this guard is dropped.
    pub fn arm(replication: Arc<Replication>, shard_id: usize) -> Self {
        replication.mark_truncating(shard_id, true);
        Self {
            replication,
            shard_id,
        }
    }
}

impl Drop for TruncateGuard {
    fn drop(&mut self) {
        self.replication.mark_truncating(self.shard_id, false);
    }
}

/// File bytes carried by an Index record. Empty when the document has no file.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct LoggedFile {
    /// Original file name.
    pub name: String,
    /// Base64-encoded bytes.
    pub bytes_b64: String,
}

/// One record in a shard oplog.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind")]
pub enum ShardRecord {
    /// A document indexed at a prescribed docid.
    Index {
        /// Global sequence.
        seq: u64,
        /// Prescribed document id.
        docid: u64,
        /// Clear epoch. Docids from an older epoch do not resolve.
        epoch: u64,
        /// Stored document.
        document: Document,
        /// Attached file, if any.
        #[serde(default)]
        file: Option<LoggedFile>,
        /// Opaque HMAC-SHA384 under the epoch key. Empty when swarm is off.
        #[serde(default)]
        hmac: String,
    },
    /// Delete of docids the active already resolved. The query string is not stored.
    Delete {
        /// Global sequence.
        seq: u64,
        /// Resolved document ids.
        docids: Vec<u64>,
        /// Opaque HMAC.
        #[serde(default)]
        hmac: String,
    },
    /// Manual or automatic commit. Signatures cover the generation hash and seq range.
    Commit {
        /// Global sequence.
        seq: u64,
        /// Fencing token of the active writer.
        fencing_token: u64,
        /// First seq covered by this commit.
        seq_lo: u64,
        /// Last seq covered by this commit (inclusive).
        seq_hi: u64,
        /// Hex generation hash the signatures must cover.
        generation_hash: String,
        /// True when the 64k boundary inside `index_document_shard_2` produced this commit.
        #[serde(default)]
        auto: bool,
        /// Docid whose indexing crossed the 64k boundary, when `auto` is set.
        #[serde(default)]
        trigger_docid: Option<u64>,
        /// Opaque HMAC.
        #[serde(default)]
        hmac: String,
        /// Opaque ML-DSA-65 signature. Not interpreted in this crate.
        #[serde(default)]
        sig_mldsa: String,
        /// Opaque Ed25519 signature. Not interpreted in this crate.
        #[serde(default)]
        sig_ed25519: String,
    },
}

impl ShardRecord {
    /// Global sequence of this record.
    pub fn seq(&self) -> u64 {
        match self {
            ShardRecord::Index { seq, .. }
            | ShardRecord::Delete { seq, .. }
            | ShardRecord::Commit { seq, .. } => *seq,
        }
    }

    fn clear_auth(&mut self) {
        match self {
            ShardRecord::Index { hmac, .. } | ShardRecord::Delete { hmac, .. } => hmac.clear(),
            ShardRecord::Commit {
                hmac,
                sig_mldsa,
                sig_ed25519,
                ..
            } => {
                hmac.clear();
                sig_mldsa.clear();
                sig_ed25519.clear();
            }
        }
    }
}

/// Index-level records. They do not belong to one shard.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind")]
pub enum IndexRecord {
    /// Synonym table replacement.
    Synonyms {
        /// Global sequence.
        seq: u64,
        /// Synonym table.
        synonyms: Vec<Synonym>,
        /// Opaque HMAC.
        #[serde(default)]
        hmac: String,
    },
    /// Clear invalidates every docid issued in the previous epoch.
    Clear {
        /// Global sequence.
        seq: u64,
        /// Epoch in force after the clear.
        epoch_after: u64,
        /// Opaque HMAC.
        #[serde(default)]
        hmac: String,
    },
}

impl IndexRecord {
    /// Global sequence of this record.
    pub fn seq(&self) -> u64 {
        match self {
            IndexRecord::Synonyms { seq, .. } | IndexRecord::Clear { seq, .. } => *seq,
        }
    }

    fn clear_auth(&mut self) {
        match self {
            IndexRecord::Synonyms { hmac, .. } | IndexRecord::Clear { hmac, .. } => hmac.clear(),
        }
    }
}

/// Length of one shard file, recorded in the generation manifest.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct FileLength {
    /// File name inside the shard directory.
    pub name: String,
    /// Length in bytes.
    pub len: u64,
}

/// Numeric facet bounds published with a generation.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct FacetBound {
    /// Facet field name.
    pub field: String,
    /// Minimum value.
    pub min: f64,
    /// Maximum value.
    pub max: f64,
}

/// Medoid distance bound used to skip a shard that cannot enter the top-k.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct MedoidBound {
    /// Lower distance (closer).
    pub lower: f32,
    /// Upper distance.
    pub upper: f32,
}

/// Generation manifest published after files are no longer being truncated.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Generation {
    /// Seq of the commit that published this generation.
    pub seq: u64,
    /// Documents committed in this shard.
    pub committed_docs: u64,
    /// Lengths of the shard files. A mismatch means the copy raced a truncate.
    pub lengths: Vec<FileLength>,
    /// Base64 term bloom of committed terms.
    pub bloom: String,
    /// Numeric facet min/max.
    pub facet_bounds: Vec<FacetBound>,
    /// Medoid bound, when the shard has vectors.
    pub medoid_bound: Option<MedoidBound>,
    /// Fencing token at publish time.
    pub fencing_token: u64,
    /// Hex content id of the manifest. Commit signatures cover this value.
    pub hash: String,
    /// False while a commit may still be truncating files. Such a manifest is rejected.
    pub stable: bool,
}

/// Merged replay item.
#[derive(Clone, Debug)]
pub enum Replay {
    /// A shard-local record.
    Shard(usize, ShardRecord),
    /// An index-level record.
    Index(IndexRecord),
}

impl Replay {
    fn seq(&self) -> u64 {
        match self {
            Replay::Shard(_, record) => record.seq(),
            Replay::Index(record) => record.seq(),
        }
    }
}

/// Bytes a Commit signature must cover: the generation hash and the seq range.
pub fn commit_signed_bytes(generation_hash: &[u8], seq_lo: u64, seq_hi: u64) -> Vec<u8> {
    let mut payload = Vec::with_capacity(10 + generation_hash.len() + 16);
    payload.extend_from_slice(b"pq1-commit");
    payload.extend_from_slice(generation_hash);
    payload.extend_from_slice(&seq_lo.to_le_bytes());
    payload.extend_from_slice(&seq_hi.to_le_bytes());
    payload
}

/// Non-cryptographic content id used when no swarm hash hook is installed.
///
/// This is not a security hash. Swarm code that needs SHAKE256 installs [`OplogHooks::hash_generation`].
pub fn content_id(bytes: &[u8]) -> [u8; 32] {
    let mut out = [0u8; 32];
    let mut h: u64 = 0xcbf29ce484222325;
    for (i, byte) in bytes.iter().enumerate() {
        h ^= u64::from(*byte);
        h = h.wrapping_mul(0x100000001b3);
        out[i % 32] ^= h as u8;
        out[(i * 3 + 7) % 32] ^= (h >> 8) as u8;
        out[(i * 5 + 13) % 32] ^= (h >> 17) as u8;
    }
    let len = bytes.len() as u64;
    for (i, byte) in len.to_le_bytes().iter().enumerate() {
        out[i] ^= byte;
        out[31 - i] ^= byte.rotate_left(1);
    }
    out
}

/// Insert `term` into a bloom filter.
pub fn bloom_insert(bloom: &mut [u8], term: &str) {
    if bloom.is_empty() {
        return;
    }
    let (h1, h2) = bloom_hashes(term);
    let bits = bloom.len() * 8;
    for i in 0..4u64 {
        let bit = h1.wrapping_add(i.wrapping_mul(h2)) % bits as u64;
        bloom[(bit / 8) as usize] |= 1 << (bit % 8);
    }
}

/// True when every hash of `term` is set. False means the term is absent.
pub fn bloom_contains(bloom: &[u8], term: &str) -> bool {
    if bloom.is_empty() {
        return false;
    }
    let (h1, h2) = bloom_hashes(term);
    let bits = bloom.len() * 8;
    for i in 0..4u64 {
        let bit = h1.wrapping_add(i.wrapping_mul(h2)) % bits as u64;
        if bloom[(bit / 8) as usize] & (1 << (bit % 8)) == 0 {
            return false;
        }
    }
    true
}

fn bloom_hashes(term: &str) -> (u64, u64) {
    let bytes = term.as_bytes();
    let mut h1: u64 = 0xcbf29ce484222325;
    let mut h2: u64 = 0x84222325cbf29ce4;
    for byte in bytes {
        h1 ^= u64::from(*byte);
        h1 = h1.wrapping_mul(0x100000001b3);
        h2 ^= u64::from(byte.wrapping_add(1));
        h2 = h2.wrapping_mul(0x100000001b3);
    }
    if h2 == 0 {
        h2 = 0x9e3779b97f4a7c15;
    }
    (h1, h2)
}

/// Shard oplog path: `{index}/shards/{id}/oplog.jsonl`.
pub fn shard_log_path(index_path: &Path, shard_id: usize) -> PathBuf {
    index_path
        .join("shards")
        .join(shard_id.to_string())
        .join("oplog.jsonl")
}

/// Index oplog path for synonyms and clear: `{index}/oplog.jsonl`.
pub fn index_log_path(index_path: &Path) -> PathBuf {
    index_path.join("oplog.jsonl")
}

/// Generation manifest path inside a shard directory.
pub fn generation_path(shard_dir: &Path) -> PathBuf {
    shard_dir.join("generation.json")
}

/// Create empty oplog files for an active index. Standalone open never calls this.
pub fn ensure_logs(index_path: &Path, shard_count: usize) -> Result<(), String> {
    touch(index_log_path(index_path))?;
    for shard_id in 0..shard_count {
        touch(shard_log_path(index_path, shard_id))?;
    }
    Ok(())
}

fn touch(path: PathBuf) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|err| err.to_string())?;
    }
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|err| err.to_string())?;
    Ok(())
}

/// True when a standalone index has no oplog files.
pub fn oplog_exists(index_path: &Path, shard_count: usize) -> bool {
    if index_log_path(index_path).exists() {
        return true;
    }
    (0..shard_count).any(|shard_id| shard_log_path(index_path, shard_id).exists())
}

/// Read one shard log. Missing file is an empty log.
pub fn read_shard_log(index_path: &Path, shard_id: usize) -> Result<Vec<ShardRecord>, String> {
    read_jsonl(shard_log_path(index_path, shard_id))
}

/// Read the index-level log. Missing file is an empty log.
pub fn read_index_log(index_path: &Path) -> Result<Vec<IndexRecord>, String> {
    read_jsonl(index_log_path(index_path))
}

fn read_jsonl<T: for<'de> Deserialize<'de>>(path: PathBuf) -> Result<Vec<T>, String> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    let file = File::open(path).map_err(|err| err.to_string())?;
    let reader = BufReader::new(file);
    let mut records = Vec::new();
    for line in reader.lines() {
        let line = line.map_err(|err| err.to_string())?;
        if line.trim().is_empty() {
            continue;
        }
        records.push(serde_json::from_str(&line).map_err(|err| err.to_string())?);
    }
    Ok(records)
}

/// Merge shard logs and the index log in seq order.
///
/// Delete records are kept even when their docid is not allocated yet. Allocation
/// is checked at apply time, not at read time. The same payload appended twice
/// collapses to one record. Two different records that share a sequence are
/// rejected: replay does not pick one of them.
pub fn read_replay(index_path: &Path, shard_count: usize) -> Result<Vec<Replay>, String> {
    let mut replay = Vec::new();
    for record in read_index_log(index_path)? {
        replay.push(Replay::Index(record));
    }
    for shard_id in 0..shard_count {
        for record in read_shard_log(index_path, shard_id)? {
            replay.push(Replay::Shard(shard_id, record));
        }
    }
    replay.sort_by_key(Replay::seq);
    let mut kept: Vec<Replay> = Vec::with_capacity(replay.len());
    for item in replay {
        if let Some(previous) = kept.last()
            && previous.seq() == item.seq()
        {
            if !same_replay_payload(previous, &item)? {
                return Err(format!(
                    "replay rejected: sequence {} has two different records",
                    item.seq()
                ));
            }
            continue;
        }
        kept.push(item);
    }
    Ok(kept)
}

/// True when both items are the same kind, the same shard, and the same bytes.
fn same_replay_payload(left: &Replay, right: &Replay) -> Result<bool, String> {
    match (left, right) {
        (Replay::Shard(left_shard, left_record), Replay::Shard(right_shard, right_record)) => {
            if left_shard != right_shard {
                return Ok(false);
            }
            let left_bytes = serde_json::to_vec(left_record).map_err(|err| err.to_string())?;
            let right_bytes = serde_json::to_vec(right_record).map_err(|err| err.to_string())?;
            Ok(left_bytes == right_bytes)
        }
        (Replay::Index(left_record), Replay::Index(right_record)) => {
            let left_bytes = serde_json::to_vec(left_record).map_err(|err| err.to_string())?;
            let right_bytes = serde_json::to_vec(right_record).map_err(|err| err.to_string())?;
            Ok(left_bytes == right_bytes)
        }
        _ => Ok(false),
    }
}

/// Restore seq, fencing, and clear epoch from existing logs. Does not create files.
pub fn restore_state(replication: &Replication) -> Result<(), String> {
    let index_path = replication.index_path();
    let shard_count = replication.shard_count();
    let mut max_seq = 0u64;
    let mut epoch = replication.doc_epoch();
    for record in read_index_log(&index_path)? {
        max_seq = max_seq.max(record.seq());
        if let IndexRecord::Clear { epoch_after, .. } = record {
            epoch = epoch.max(epoch_after);
        }
    }
    for shard_id in 0..shard_count {
        let mut last_commit = 0u64;
        let mut fencing = 0u64;
        for record in read_shard_log(&index_path, shard_id)? {
            max_seq = max_seq.max(record.seq());
            if let ShardRecord::Commit {
                seq, fencing_token, ..
            } = record
            {
                last_commit = seq;
                fencing = fencing.max(fencing_token);
            }
        }
        replication.last_commit_seq.lock().unwrap()[shard_id] = last_commit;
        replication.range_lo.lock().unwrap()[shard_id] = last_commit.saturating_add(1).max(1);
        replication.set_fencing(shard_id, fencing);
    }
    // A concurrent append may already be past the log. Do not rewind it.
    if max_seq > replication.high_water() {
        replication.next_seq.store(max_seq, Ordering::SeqCst);
    }
    replication.set_epoch(epoch);
    Ok(())
}

fn canonical_shard(record: &ShardRecord) -> Result<Vec<u8>, String> {
    let mut copy = record.clone();
    copy.clear_auth();
    serde_json::to_vec(&copy).map_err(|err| err.to_string())
}

fn canonical_index(record: &IndexRecord) -> Result<Vec<u8>, String> {
    let mut copy = record.clone();
    copy.clear_auth();
    serde_json::to_vec(&copy).map_err(|err| err.to_string())
}

/// MAC the canonical bytes. A missing hook, an empty epoch key, or an empty
/// MAC is a failure. Replication never acks a record that has no HMAC.
fn apply_mac(hooks: &OplogHooks, canonical: &[u8]) -> Result<String, String> {
    let Some(mac) = &hooks.mac else {
        return Err("hmac rejected".into());
    };
    if hooks.epoch_key.is_empty() {
        return Err("hmac rejected".into());
    }
    let raw = mac(&hooks.epoch_key, canonical);
    if raw.is_empty() {
        return Err("hmac rejected".into());
    }
    Ok(B64.encode(raw))
}

fn verify_mac(hooks: &OplogHooks, canonical: &[u8], hmac_b64: &str) -> Result<(), String> {
    if hmac_b64.is_empty() {
        return Err("hmac rejected".into());
    }
    let Some(verify) = &hooks.verify_mac else {
        return Err("hmac rejected".into());
    };
    if hooks.epoch_key.is_empty() {
        return Err("hmac rejected".into());
    }
    let Ok(bytes) = B64.decode(hmac_b64) else {
        return Err("hmac rejected".into());
    };
    if bytes.is_empty() || !verify(&hooks.epoch_key, canonical, &bytes) {
        Err("hmac rejected".into())
    } else {
        Ok(())
    }
}

static OPLOG_BYTES: AtomicU64 = AtomicU64::new(0);
static OPLOG_FSYNCS: AtomicU64 = AtomicU64::new(0);
static REPL_LOCKS: AtomicU64 = AtomicU64::new(0);

fn note_repl_lock() {
    REPL_LOCKS.fetch_add(1, Ordering::Relaxed);
}

/// One batched oplog append. `fsyncs` is one per shard file, not one per record.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AppendReport {
    /// Bytes written, including the trailing newlines.
    pub bytes: u64,
    /// `fsync` calls performed before the append returned.
    pub fsyncs: u64,
    /// Records in the batch.
    pub records: u64,
    /// Sequence numbers assigned to those records, in batch order.
    pub seqs: Vec<u64>,
}

/// Cumulative oplog I/O since [`reset_oplog_io`]. Standalone indexing leaves this at zero.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OplogIo {
    /// Bytes appended to oplog files.
    pub bytes: u64,
    /// Oplog `fsync` calls. Generation publish is not included.
    pub fsyncs: u64,
    /// Replication mutex acquisitions. An atomic role check does not count.
    pub replication_locks: u64,
}

/// Zero the counters used by the oplog performance test.
pub fn reset_oplog_io() {
    OPLOG_BYTES.store(0, Ordering::Relaxed);
    OPLOG_FSYNCS.store(0, Ordering::Relaxed);
    REPL_LOCKS.store(0, Ordering::Relaxed);
}

/// Bytes, fsyncs, and replication mutex acquisitions since the last reset.
pub fn oplog_io() -> OplogIo {
    OplogIo {
        bytes: OPLOG_BYTES.load(Ordering::Relaxed),
        fsyncs: OPLOG_FSYNCS.load(Ordering::Relaxed),
        replication_locks: REPL_LOCKS.load(Ordering::Relaxed),
    }
}

/// One document in an [`append_index_batch`]. The document is borrowed, not cloned.
pub struct PendingIndex<'a> {
    /// Prescribed document id.
    pub docid: u64,
    /// Clear epoch stored on the record.
    pub epoch: u64,
    /// Document body. Not cloned.
    pub document: &'a Document,
    /// Attached file, if any.
    pub file: Option<&'a LoggedFile>,
}

#[derive(Serialize)]
#[serde(tag = "kind")]
enum CanonicalShard<'a> {
    Index {
        seq: u64,
        docid: u64,
        epoch: u64,
        document: &'a Document,
        file: Option<&'a LoggedFile>,
        hmac: &'a str,
    },
    Delete {
        seq: u64,
        docids: &'a [u64],
        hmac: &'a str,
    },
}

fn append_buf(path: &Path, bytes: &[u8]) -> Result<(), String> {
    if bytes.is_empty() {
        return Ok(());
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|err| err.to_string())?;
    }
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|err| err.to_string())?;
    file.write_all(bytes).map_err(|err| err.to_string())?;
    file.sync_all().map_err(|err| err.to_string())?;
    OPLOG_BYTES.fetch_add(bytes.len() as u64, Ordering::Relaxed);
    OPLOG_FSYNCS.fetch_add(1, Ordering::Relaxed);
    Ok(())
}

fn append_value(path: &Path, value: &impl Serialize) -> Result<(), String> {
    let mut line = serde_json::to_vec(value).map_err(|err| err.to_string())?;
    line.push(b'\n');
    append_buf(path, &line)
}

/// Insert the HMAC into a canonical line whose last field is `"hmac":""`.
///
/// An empty HMAC is rejected. The line is left unchanged and is not appended.
fn seal_hmac(line: &mut Vec<u8>, hmac: &str) -> Result<(), String> {
    if hmac.is_empty() {
        return Err("hmac rejected".into());
    }
    const TAIL: &[u8] = b"\"hmac\":\"\"}";
    if !line.ends_with(TAIL) {
        return Err("oplog hmac field is not at the end of the record".into());
    }
    line.truncate(line.len() - 2);
    line.extend_from_slice(hmac.as_bytes());
    line.extend_from_slice(b"\"}");
    Ok(())
}

fn hooks_of(replication: &Replication) -> OplogHooks {
    note_repl_lock();
    replication.hooks.lock().unwrap().clone()
}

/// Append Index records for one shard.
///
/// HMAC is computed for every record. The lines are written and fsynced once.
/// Index records are not ML-DSA signed; that signature belongs on Commit only.
pub fn append_index_batch(
    replication: &Replication,
    shard_id: usize,
    docs: &[PendingIndex<'_>],
) -> Result<AppendReport, String> {
    if docs.is_empty() {
        return Ok(AppendReport::default());
    }
    let path = shard_log_path(&replication.index_path(), shard_id);
    let hooks = hooks_of(replication);
    let mut buf = Vec::new();
    let mut seqs = Vec::with_capacity(docs.len());
    for doc in docs {
        let seq = replication.alloc_seq();
        seqs.push(seq);
        let mut line = serde_json::to_vec(&CanonicalShard::Index {
            seq,
            docid: doc.docid,
            epoch: doc.epoch,
            document: doc.document,
            file: doc.file,
            hmac: "",
        })
        .map_err(|err| err.to_string())?;
        let hmac = apply_mac(&hooks, &line)?;
        seal_hmac(&mut line, &hmac)?;
        buf.extend_from_slice(&line);
        buf.push(b'\n');
    }
    let bytes = buf.len() as u64;
    let records = seqs.len() as u64;
    append_buf(&path, &buf)?;
    Ok(AppendReport {
        bytes,
        fsyncs: 1,
        records,
        seqs,
    })
}

/// Append an Index record and fsync it.
///
/// The document is serialized in place. ML-DSA is not applied to Index records.
pub fn append_index(
    replication: &Replication,
    shard_id: usize,
    docid: u64,
    epoch: u64,
    document: &Document,
    file: Option<LoggedFile>,
) -> Result<u64, String> {
    let report = append_index_batch(
        replication,
        shard_id,
        &[PendingIndex {
            docid,
            epoch,
            document,
            file: file.as_ref(),
        }],
    )?;
    report
        .seqs
        .first()
        .copied()
        .ok_or_else(|| "empty oplog append".to_string())
}

/// Append one Delete record per shard. `docids` are already resolved; the query is not written.
///
/// HMAC state is taken once. Each shard file is written and fsynced once.
pub fn append_deletes(
    replication: &Replication,
    shard_count: usize,
    docids: &[u64],
) -> Result<(), String> {
    let mut by_shard: Vec<Vec<u64>> = vec![Vec::new(); shard_count];
    for docid in docids {
        let shard_id = (*docid as usize) % shard_count.max(1);
        if shard_id < by_shard.len() {
            by_shard[shard_id].push(*docid);
        }
    }
    let mut sealed = Vec::new();
    let mut hooks = None;
    let mut index_path = None;
    for (shard_id, ids) in by_shard.iter().enumerate() {
        if ids.is_empty() || !replication.logs_shard(shard_id) {
            continue;
        }
        let hooks = hooks.get_or_insert_with(|| hooks_of(replication));
        let index_path = index_path.get_or_insert_with(|| replication.index_path());
        let seq = replication.alloc_seq();
        let mut line = serde_json::to_vec(&CanonicalShard::Delete {
            seq,
            docids: ids,
            hmac: "",
        })
        .map_err(|err| err.to_string())?;
        let hmac = apply_mac(hooks, &line)?;
        seal_hmac(&mut line, &hmac)?;
        line.push(b'\n');
        sealed.push((shard_log_path(index_path, shard_id), line));
    }
    for (path, line) in sealed {
        append_buf(&path, &line)?;
    }
    Ok(())
}

/// Append a synonyms record on the index log.
pub fn append_synonyms(replication: &Replication, synonyms: &[Synonym]) -> Result<(), String> {
    let seq = replication.alloc_seq();
    let mut record = IndexRecord::Synonyms {
        seq,
        synonyms: synonyms.to_vec(),
        hmac: String::new(),
    };
    let hooks = replication.hooks.lock().unwrap().clone();
    let canonical = canonical_index(&record)?;
    let hmac = apply_mac(&hooks, &canonical)?;
    if let IndexRecord::Synonyms { hmac: slot, .. } = &mut record {
        *slot = hmac;
    }
    append_value(&index_log_path(&replication.index_path()), &record)
}

/// Append a clear record on the index log.
pub fn append_clear(replication: &Replication, epoch_after: u64) -> Result<(), String> {
    let seq = replication.alloc_seq();
    let mut record = IndexRecord::Clear {
        seq,
        epoch_after,
        hmac: String::new(),
    };
    let hooks = replication.hooks.lock().unwrap().clone();
    let canonical = canonical_index(&record)?;
    let hmac = apply_mac(&hooks, &canonical)?;
    if let IndexRecord::Clear { hmac: slot, .. } = &mut record {
        *slot = hmac;
    }
    append_value(&index_log_path(&replication.index_path()), &record)
}

/// Verify opaque auth on a shard record when a verify hook is installed.
pub fn verify_shard_record(replication: &Replication, record: &ShardRecord) -> Result<(), String> {
    let hooks = replication.hooks.lock().unwrap().clone();
    let canonical = canonical_shard(record)?;
    let hmac = match record {
        ShardRecord::Index { hmac, .. } | ShardRecord::Delete { hmac, .. } => hmac,
        ShardRecord::Commit { hmac, .. } => hmac,
    };
    verify_mac(&hooks, canonical.as_slice(), hmac)?;
    if let ShardRecord::Commit {
        generation_hash,
        seq_lo,
        seq_hi,
        sig_mldsa,
        sig_ed25519,
        ..
    } = record
        && let Some(verify) = &hooks.verify_commit
    {
        let hash = hex_decode(generation_hash)?;
        let payload = commit_signed_bytes(&hash, *seq_lo, *seq_hi);
        let mldsa = B64
            .decode(sig_mldsa)
            .map_err(|_| "commit signature rejected".to_string())?;
        let ed25519 = B64
            .decode(sig_ed25519)
            .map_err(|_| "commit signature rejected".to_string())?;
        if mldsa.is_empty() || ed25519.is_empty() || !verify(&payload, &mldsa, &ed25519) {
            return Err("commit signature rejected".into());
        }
    }
    Ok(())
}

/// Verify opaque auth on an index-level record when a verify hook is installed.
pub fn verify_index_record(replication: &Replication, record: &IndexRecord) -> Result<(), String> {
    let hooks = replication.hooks.lock().unwrap().clone();
    let canonical = canonical_index(record)?;
    let hmac = match record {
        IndexRecord::Synonyms { hmac, .. } | IndexRecord::Clear { hmac, .. } => hmac,
    };
    verify_mac(&hooks, &canonical, hmac)
}

fn hex_decode(hex_str: &str) -> Result<Vec<u8>, String> {
    if !hex_str.len().is_multiple_of(2) {
        return Err("generation hash rejected".into());
    }
    (0..hex_str.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex_str[i..i + 2], 16).map_err(|err| err.to_string()))
        .collect()
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

/// Log a commit and publish the generation only after the shard files are stable.
pub(crate) fn log_commit(
    shard: &Shard,
    auto: bool,
    trigger_docid: Option<u64>,
) -> Result<Generation, String> {
    let replication = &shard.replication;
    let shard_id = shard.index_config.id as usize;
    if replication.is_truncating(shard_id) {
        return Err("refusing to publish generation while commit is still truncating files".into());
    }
    let seq = replication.alloc_seq();
    let seq_lo = replication.range_lo.lock().unwrap()[shard_id];
    let generation = build_generation(shard, seq)?;
    let hash_bytes = hex_decode(&generation.hash)?;
    let payload = commit_signed_bytes(&hash_bytes, seq_lo, seq);
    let hooks = replication.hooks.lock().unwrap().clone();
    let (sig_mldsa, sig_ed25519) = if let Some(sign) = &hooks.sign_commit {
        let (mldsa, ed) = sign(&payload);
        (B64.encode(mldsa), B64.encode(ed))
    } else {
        (String::new(), String::new())
    };
    let mut record = ShardRecord::Commit {
        seq,
        fencing_token: replication.fencing(shard_id),
        seq_lo,
        seq_hi: seq,
        generation_hash: generation.hash.clone(),
        auto,
        trigger_docid,
        hmac: String::new(),
        sig_mldsa,
        sig_ed25519,
    };
    let canonical = canonical_shard(&record)?;
    let hmac = apply_mac(&hooks, &canonical)?;
    if let ShardRecord::Commit { hmac: slot, .. } = &mut record {
        *slot = hmac;
    }
    append_value(
        &shard_log_path(&replication.index_path(), shard_id),
        &record,
    )?;
    replication.last_commit_seq.lock().unwrap()[shard_id] = seq;
    replication.range_lo.lock().unwrap()[shard_id] = seq.saturating_add(1);
    write_generation(&PathBuf::from(&shard.index_path_string), &generation)?;
    Ok(generation)
}

/// Publish a generation without appending a commit. Used after a backup has applied a commit.
pub(crate) fn publish_generation_only(shard: &Shard, seq: u64) -> Result<Generation, String> {
    if shard
        .replication
        .is_truncating(shard.index_config.id as usize)
    {
        return Err("refusing to publish generation while commit is still truncating files".into());
    }
    let mut generation = build_generation(shard, seq)?;
    generation.seq = seq;
    let hash = hash_generation(&shard.replication, &generation_hash_input(&generation)?);
    generation.hash = hex_encode(&hash);
    write_generation(&PathBuf::from(&shard.index_path_string), &generation)?;
    Ok(generation)
}

fn build_generation(shard: &Shard, seq: u64) -> Result<Generation, String> {
    let shard_id = shard.index_config.id as usize;
    let dir = PathBuf::from(&shard.index_path_string);
    let mut generation = Generation {
        seq,
        committed_docs: shard.committed_doc_count as u64,
        lengths: measure_lengths(&dir)?,
        bloom: B64.encode(shard.replication.bloom(shard_id)),
        facet_bounds: facet_bounds(shard),
        medoid_bound: medoid_bound(shard),
        fencing_token: shard.replication.fencing(shard_id),
        hash: String::new(),
        stable: true,
    };
    let hash = hash_generation(&shard.replication, &generation_hash_input(&generation)?);
    generation.hash = hex_encode(&hash);
    Ok(generation)
}

fn generation_hash_input(generation: &Generation) -> Result<Vec<u8>, String> {
    let mut hashed = generation.clone();
    hashed.hash.clear();
    serde_json::to_vec(&hashed).map_err(|err| err.to_string())
}

fn hash_generation(replication: &Replication, bytes: &[u8]) -> [u8; 32] {
    let hooks = replication.hooks.lock().unwrap();
    if let Some(hash) = &hooks.hash_generation {
        hash(bytes)
    } else {
        content_id(bytes)
    }
}

fn facet_bounds(shard: &Shard) -> Vec<FacetBound> {
    let mut bounds = Vec::new();
    for facet in &shard.facets {
        if let (Some(min), Some(max)) = (value_as_f64(&facet.min), value_as_f64(&facet.max)) {
            bounds.push(FacetBound {
                field: facet.name.clone(),
                min,
                max,
            });
        }
    }
    bounds
}

fn value_as_f64(value: &ValueType) -> Option<f64> {
    Some(match value {
        ValueType::U8(v) => f64::from(*v),
        ValueType::U16(v) => f64::from(*v),
        ValueType::U32(v) => f64::from(*v),
        ValueType::U64(v) => *v as f64,
        ValueType::I8(v) => f64::from(*v),
        ValueType::I16(v) => f64::from(*v),
        ValueType::I32(v) => f64::from(*v),
        ValueType::I64(v) => *v as f64,
        ValueType::Timestamp(v) => *v as f64,
        ValueType::F32(v) => f64::from(*v),
        ValueType::F64(v) => *v,
        _ => return None,
    })
}

fn medoid_bound(shard: &Shard) -> Option<MedoidBound> {
    if !shard.is_vector_indexing {
        return None;
    }
    if shard.min_vector_value > shard.max_vector_value {
        return None;
    }
    Some(MedoidBound {
        lower: shard.min_vector_value,
        upper: shard.max_vector_value,
    })
}

/// Lengths of the shard files that a generation pins.
pub fn measure_lengths(shard_dir: &Path) -> Result<Vec<FileLength>, String> {
    let mut lengths = Vec::new();
    for name in LENGTH_FILES {
        let path = shard_dir.join(name);
        let len = if path.exists() {
            fs::metadata(&path).map_err(|err| err.to_string())?.len()
        } else {
            0
        };
        lengths.push(FileLength {
            name: (*name).to_string(),
            len,
        });
    }
    Ok(lengths)
}

fn write_generation(shard_dir: &Path, generation: &Generation) -> Result<(), String> {
    if !generation.stable {
        return Err("refusing to publish an unstable generation".into());
    }
    let target = generation_path(shard_dir);
    let tmp = shard_dir.join("generation.json.tmp");
    {
        let mut file = File::create(&tmp).map_err(|err| err.to_string())?;
        let bytes = serde_json::to_vec_pretty(generation).map_err(|err| err.to_string())?;
        file.write_all(&bytes).map_err(|err| err.to_string())?;
        file.sync_all().map_err(|err| err.to_string())?;
    }
    fs::rename(&tmp, &target).map_err(|err| err.to_string())?;
    Ok(())
}

/// Read the generation manifest. Missing file is an error.
pub fn read_generation(shard_dir: &Path) -> Result<Generation, String> {
    let path = generation_path(shard_dir);
    let file = File::open(path).map_err(|err| err.to_string())?;
    serde_json::from_reader(BufReader::new(file)).map_err(|err| err.to_string())
}

/// Accept a generation only when it was published after truncate finished and the file lengths still match.
pub fn accept_generation(shard_dir: &Path, generation: &Generation) -> Result<(), String> {
    if !generation.stable {
        return Err(
            "generation rejected: manifest was copied while commit was still truncating files"
                .into(),
        );
    }
    let actual = measure_lengths(shard_dir)?;
    if actual != generation.lengths {
        return Err(
            "generation rejected: file lengths do not match; manifest was copied while commit was still truncating files"
                .into(),
        );
    }
    if generation.hash.is_empty() {
        return Err("generation hash rejected".into());
    }
    Ok(())
}

/// Seq to replay after, or 0 when the shard has no acceptable generation.
///
/// An unacceptable generation (copied mid-truncate) is an error, not a full replay.
pub fn bootstrap_seq(shard_dir: &Path) -> Result<u64, String> {
    Ok(load_bootstrap(shard_dir)?.seq)
}

/// Where a shard may resume. `committed_docs` are already in the shard files.
///
/// An index record whose seq is below the generation can still be missing from
/// those files: the 64k commit runs before the document that crossed the
/// boundary is added. That document is replayed when its local id is not less
/// than `committed_docs`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShardBootstrap {
    /// Seq of the accepted generation, or 0 when the shard has no generation.
    pub seq: u64,
    /// Documents already stored in the shard files.
    pub committed_docs: u64,
}

/// OR the published generation bloom into the live shard bloom.
///
/// A missing manifest is not an error: replay builds the bloom from the log.
pub(crate) fn absorb_generation_bloom(
    replication: &Replication,
    shard_id: usize,
    shard_dir: &Path,
) {
    let Ok(generation) = read_generation(shard_dir) else {
        return;
    };
    let Ok(bytes) = B64.decode(generation.bloom.as_bytes()) else {
        return;
    };
    replication.absorb_bloom(shard_id, &bytes);
}

/// Last generation whose file lengths still match, or an empty bootstrap.
///
/// A manifest copied while commit is still truncating files is an error.
pub fn load_bootstrap(shard_dir: &Path) -> Result<ShardBootstrap, String> {
    if !generation_path(shard_dir).exists() {
        return Ok(ShardBootstrap {
            seq: 0,
            committed_docs: 0,
        });
    }
    let generation = read_generation(shard_dir)?;
    accept_generation(shard_dir, &generation)?;
    Ok(ShardBootstrap {
        seq: generation.seq,
        committed_docs: generation.committed_docs,
    })
}

/// Latest seq on a shard log, or 0.
pub fn shard_high_water(index_path: &Path, shard_id: usize) -> Result<u64, String> {
    Ok(read_shard_log(index_path, shard_id)?
        .into_iter()
        .map(|record| record.seq())
        .max()
        .unwrap_or(0))
}

/// How a query can skip a shard from its generation manifest.
#[derive(Clone, Debug)]
pub enum ManifestQuery {
    /// Every term must be present.
    And {
        /// Query terms.
        terms: Vec<String>,
    },
    /// Phrase requires every term, same as AND for the bloom.
    Phrase {
        /// Query terms.
        terms: Vec<String>,
    },
    /// At least one term must be present.
    Or {
        /// Query terms.
        terms: Vec<String>,
    },
    /// Numeric range against facet min/max.
    Range {
        /// Facet field.
        field: String,
        /// Inclusive lower bound.
        low: f64,
        /// Inclusive upper bound.
        high: f64,
    },
    /// Vector query. Skip when the medoid cannot enter the current top-k.
    Vector {
        /// Distance from the query to this shard's medoid.
        medoid_distance: f32,
        /// Worst distance still inside the top-k. Larger is worse.
        worst_topk: f32,
    },
    /// Count still visits shards the manifest did not exclude.
    Count,
    /// Empty query visits every shard the manifest did not exclude.
    Empty,
    /// Non-selective sort visits every shard the manifest did not exclude.
    NonSelectiveSort,
}

/// True when the manifest proves the shard cannot contribute.
///
/// `include_uncommitted` never skips the active shard. Count, an empty query, and a
/// non-selective sort are not skipped by the rising threshold; they are skipped only
/// when the manifest itself excludes the shard (which these shapes do not).
pub fn manifest_skips(
    generation: &Generation,
    query: &ManifestQuery,
    include_uncommitted: bool,
    shard_is_active: bool,
) -> bool {
    if include_uncommitted && shard_is_active {
        return false;
    }
    let bloom = B64
        .decode(generation.bloom.as_bytes())
        .unwrap_or_else(|_| vec![0; BLOOM_BYTES]);
    match query {
        ManifestQuery::And { terms } | ManifestQuery::Phrase { terms } => {
            terms.iter().any(|term| !bloom_contains(&bloom, term))
        }
        ManifestQuery::Or { terms } => {
            !terms.is_empty() && terms.iter().all(|term| !bloom_contains(&bloom, term))
        }
        ManifestQuery::Range { field, low, high } => generation
            .facet_bounds
            .iter()
            .find(|bound| bound.field == *field)
            .is_some_and(|bound| bound.max < *low || bound.min > *high),
        ManifestQuery::Vector {
            medoid_distance,
            worst_topk,
        } => *medoid_distance > *worst_topk,
        ManifestQuery::Count | ManifestQuery::Empty | ManifestQuery::NonSelectiveSort => false,
    }
}

/// Drop hits that cannot beat `threshold` and report that the shard closed.
pub fn close_below_threshold<T, F: Fn(&T) -> f32>(
    hits: Vec<T>,
    threshold: f32,
    score: F,
) -> (Vec<T>, bool) {
    let mut kept = Vec::new();
    for hit in hits {
        if score(&hit) < threshold {
            return (kept, true);
        }
        kept.push(hit);
    }
    (kept, false)
}

/// Choose the local backup when it has reached the committed generation.
pub fn prefer_local_backup(local_seq: u64, generation_seq: u64, include_uncommitted: bool) -> bool {
    !include_uncommitted && local_seq >= generation_seq
}

/// Global id is `local * shard_number + shard_id`.
pub fn remap_doc_id(local: u64, shard_number: u64, shard_id: u64) -> u64 {
    local.saturating_mul(shard_number).saturating_add(shard_id)
}
