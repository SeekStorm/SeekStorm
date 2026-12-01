//! Certificates, shard pointers, and oplog records shared by both stores.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Failure returned by the joint backend.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// The certificate does not grant this call.
    PermissionDenied,
    /// Compare-and-swap lost. The caller is no longer the writer.
    CasConflict,
    /// A pointer named an object key that is not in the bucket.
    MissingObject {
        /// Missing object key.
        key: String,
    },
    /// The object length did not match the pointer or the bytes just written.
    LengthMismatch {
        /// Object key.
        key: String,
        /// Length the publisher expected.
        expected: u64,
        /// Length stored in the bucket.
        actual: u64,
    },
    /// This process is not the writer admitted by the fencing token.
    NotActive,
    /// Placement for the shard is closed, so new documents are rejected.
    PlacementClosed,
    /// `N` is already fixed. Changing it would renumber documents.
    NFixed {
        /// Shard count already stored.
        current: u32,
        /// Shard count the caller tried to set.
        requested: u32,
    },
    /// Shard id is outside the fixed shard count.
    ShardOutOfRange {
        /// Requested shard.
        shard: u32,
        /// Fixed shard count.
        n: u32,
    },
    /// Secret generation has not set `N`, the bucket, and the prefix yet.
    NotConfigured,
    /// The virtual shard has no key-value prefix yet.
    NotOpen,
    /// An immutable object key was written twice.
    Immutable {
        /// Object key.
        key: String,
    },
    /// The object or shard record does not exist.
    NotFound {
        /// Missing key.
        key: String,
    },
    /// Local cache bytes could not be decoded.
    Corrupt {
        /// Decode or filesystem detail.
        detail: String,
    },
    /// A search or hydrate read was attempted after object reads were poisoned.
    Poisoned,
    /// Round-robin placement carried a document id. Only the writer assigns ids.
    DocidAssignedByPlacement,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::PermissionDenied => write!(f, "certificate does not allow this storage call"),
            Self::CasConflict => write!(f, "compare-and-swap lost the fencing token"),
            Self::MissingObject { key } => write!(f, "pointer names missing object {key}"),
            Self::LengthMismatch {
                key,
                expected,
                actual,
            } => write!(f, "object {key} length {actual} != {expected}"),
            Self::NotActive => write!(f, "process is not the admitted writer"),
            Self::PlacementClosed => write!(f, "placement is closed for new documents"),
            Self::NFixed { current, requested } => {
                write!(f, "shard count is fixed at {current}, refused {requested}")
            }
            Self::ShardOutOfRange { shard, n } => {
                write!(f, "shard {shard} is outside fixed N={n}")
            }
            Self::NotConfigured => write!(f, "swarm settings are not set"),
            Self::NotOpen => write!(f, "virtual shard is not open"),
            Self::Immutable { key } => write!(f, "object {key} is immutable"),
            Self::NotFound { key } => write!(f, "missing {key}"),
            Self::Corrupt { detail } => write!(f, "corrupt cache: {detail}"),
            Self::Poisoned => write!(f, "object store read is closed"),
            Self::DocidAssignedByPlacement => {
                write!(f, "round-robin placement must not assign a docid")
            }
        }
    }
}

impl std::error::Error for Error {}

/// Right carried by a node certificate.
///
/// Listen reads objects and the log. Write publishes one shard. Round-robin
/// places documents and does not write objects or assign document ids. Secret
/// generation is the only right that sets `N`, the bucket, and the prefix.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Right {
    /// GET objects and read `log/{seq}`. Cannot promote.
    Listen,
    /// PUT generation objects and compare-and-swap the pointer for one shard.
    Write {
        /// Shard this certificate may publish.
        shard: u32,
    },
    /// Choose a shard for a new document. Does not write objects or assign ids.
    RoundRobin,
    /// Set `N`, the bucket, and the prefix.
    SecretGeneration,
}

/// Certificate presented with every storage call.
///
/// Cryptography lives in the swarm crate. This backend only enforces the
/// rights named on the certificate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cert {
    /// Node that presents the certificate.
    pub node_id: String,
    /// Rights granted to that node.
    pub rights: Vec<Right>,
}

impl Cert {
    /// Certificate that may GET objects and read the log, and may not promote.
    pub fn listen(node_id: impl Into<String>) -> Self {
        Self {
            node_id: node_id.into(),
            rights: vec![Right::Listen],
        }
    }

    /// Certificate that may PUT and compare-and-swap one shard.
    pub fn write(node_id: impl Into<String>, shard: u32) -> Self {
        Self {
            node_id: node_id.into(),
            rights: vec![Right::Write { shard }],
        }
    }

    /// Certificate that may place a document and may not write objects.
    pub fn round_robin(node_id: impl Into<String>) -> Self {
        Self {
            node_id: node_id.into(),
            rights: vec![Right::RoundRobin],
        }
    }

    /// Certificate that may set `N`, the bucket, and the prefix.
    pub fn secret(node_id: impl Into<String>) -> Self {
        Self {
            node_id: node_id.into(),
            rights: vec![Right::SecretGeneration],
        }
    }

    /// Write right for `shard`.
    pub fn allows_write(&self, shard: u32) -> bool {
        self.rights
            .iter()
            .any(|right| matches!(right, Right::Write { shard: s } if *s == shard))
    }

    /// Listen right, or write right for `shard` (a writer hydrates its shard).
    pub fn allows_get(&self, shard: u32) -> bool {
        self.rights.iter().any(|right| match right {
            Right::Listen => true,
            Right::Write { shard: s } => *s == shard,
            _ => false,
        })
    }

    /// Round-robin placement right.
    pub fn allows_round_robin(&self) -> bool {
        self.rights
            .iter()
            .any(|right| matches!(right, Right::RoundRobin))
    }

    /// Secret-generation right.
    pub fn allows_secret(&self) -> bool {
        self.rights
            .iter()
            .any(|right| matches!(right, Right::SecretGeneration))
    }
}

/// Constitution of one swarm. `n` does not change after it is set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settings {
    /// Fixed shard count. Document ids are `local * n + shard_id`.
    pub n: u32,
    /// Bucket that holds committed level objects.
    pub bucket: String,
    /// Object key prefix. This is the swarm id shared with the key-value keys.
    pub prefix: String,
}

/// One immutable level object named by a shard pointer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectRef {
    /// Full object key `{prefix}/{index}/{shard}/{level}/{hash}`.
    pub key: String,
    /// Byte length read back from the bucket before the pointer moved.
    pub len: u64,
    /// Content hash of the object. The same hash is stored on [`Record::Commit`].
    pub hash: [u8; 32],
    /// Level number inside the shard. Levels are not rewritten.
    pub level: u32,
}

/// Key-value pointer for one shard.
///
/// Every [`ObjectRef::key`] names an object that already exists. `seq` is the
/// last record included in those objects. The tail is `log/{seq}` for seq
/// greater than this.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardPointer {
    /// Objects that form the committed levels, oldest first.
    pub objects: Vec<ObjectRef>,
    /// Highest oplog seq included in [`Self::objects`].
    pub seq: u64,
    /// Fencing token of the writer that published this pointer.
    pub fencing_token: u64,
    /// Term bloom for committed documents. A coordinator can skip a cold shard.
    pub bloom: Vec<u8>,
    /// Minimum facet value in the committed levels.
    pub facet_min: i64,
    /// Maximum facet value in the committed levels.
    pub facet_max: i64,
    /// Radius of committed vectors around the shard medoid.
    ///
    /// Every committed vector lies within this distance of the medoid. A
    /// coordinator uses it, with [`ShardSummary::skip_medoid`], to skip a cold
    /// shard whose closest possible hit is already outside the top-k.
    pub medoid_bound: u64,
    /// Content hash of the level just published. Matches [`Record::Commit`].
    pub hash: [u8; 32],
}

impl ShardPointer {
    pub(crate) fn empty() -> Self {
        Self {
            objects: Vec::new(),
            seq: 0,
            fencing_token: 0,
            bloom: vec![0; BLOOM_BYTES],
            facet_min: i64::MAX,
            facet_max: i64::MIN,
            medoid_bound: 0,
            hash: [0; 32],
        }
    }

    /// Bloom, facet bounds, and medoid radius copied out of this pointer.
    ///
    /// The copy does not include level bytes. A coordinator can skip the shard
    /// from this summary without opening a process or reading an object.
    pub fn summary(&self) -> ShardSummary {
        ShardSummary {
            bloom: self.bloom.clone(),
            facet_min: self.facet_min,
            facet_max: self.facet_max,
            medoid_bound: self.medoid_bound,
            seq: self.seq,
        }
    }
}

/// Cold-shard summary stored inside the key-value pointer.
///
/// Reading a [`ShardSummary`] does not start a process and does not fetch
/// level objects. The coordinator skips the shard when a term, a facet range,
/// or a medoid ball cannot contribute.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardSummary {
    /// Term bloom of committed documents.
    pub bloom: Vec<u8>,
    /// Minimum committed facet, or [`i64::MAX`] when nothing is committed.
    pub facet_min: i64,
    /// Maximum committed facet, or [`i64::MIN`] when nothing is committed.
    pub facet_max: i64,
    /// Radius around the medoid. See [`ShardPointer::medoid_bound`].
    pub medoid_bound: u64,
    /// Highest seq included in the committed objects.
    pub seq: u64,
}

impl ShardSummary {
    /// `true` when an AND query can be skipped because one term is absent.
    pub fn skip_conjunction(&self, terms: &[&str]) -> bool {
        terms.iter().any(|term| !bloom_contains(&self.bloom, term))
    }

    /// `true` when an OR query can be skipped because every term is absent.
    pub fn skip_disjunction(&self, terms: &[&str]) -> bool {
        !terms.is_empty() && terms.iter().all(|term| !bloom_contains(&self.bloom, term))
    }

    /// `true` when `[lo, hi]` does not overlap the committed facet range.
    pub fn skip_facet(&self, lo: i64, hi: i64) -> bool {
        if self.facet_min > self.facet_max {
            return true;
        }
        hi < self.facet_min || lo > self.facet_max
    }

    /// `true` when the closest vector on this shard is farther than `top_k_distance`.
    ///
    /// `distance_to_medoid` is the distance from the query to this shard's
    /// medoid. The best hit is at least that distance minus [`Self::medoid_bound`].
    /// An empty generation (`seq == 0` and a zero radius) has no vectors.
    pub fn skip_medoid(&self, distance_to_medoid: u64, top_k_distance: u64) -> bool {
        if self.seq == 0 && self.medoid_bound == 0 {
            return true;
        }
        distance_to_medoid.saturating_sub(self.medoid_bound) > top_k_distance
    }
}

pub(crate) const BLOOM_BYTES: usize = 32;

/// Document stored in a committed level or in the tail.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredDoc {
    /// Oplog seq of the index record that introduced the document.
    pub seq: u64,
    /// `local * N + shard_id`. Stable for the life of the index.
    pub docid: u64,
    /// Document body searched from the local cache.
    pub body: String,
    /// Facet value carried into the pointer min/max.
    pub facet: i64,
}

/// Immutable bytes of one committed level.
///
/// `index_bin`, `docstore`, `facet`, and `vectors` travel as one object.
/// Search decodes `docstore` from a memory map of the local copy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LevelObject {
    /// Posting stand-in: little-endian document ids committed in this level.
    pub index_bin: Vec<u8>,
    /// Documents committed in this level.
    pub docstore: Vec<StoredDoc>,
    /// Little-endian facet values for `docstore`.
    pub facet: Vec<u8>,
    /// One little-endian vector row per document.
    pub vectors: Vec<u8>,
}

impl LevelObject {
    pub(crate) fn from_docs(docs: &[StoredDoc]) -> Self {
        let mut index_bin = Vec::with_capacity(docs.len() * 8);
        let mut facet = Vec::with_capacity(docs.len() * 8);
        let mut vectors = Vec::with_capacity(docs.len() * 4);
        for doc in docs {
            index_bin.extend_from_slice(&doc.docid.to_le_bytes());
            facet.extend_from_slice(&doc.facet.to_le_bytes());
            vectors.extend_from_slice(&1u32.to_le_bytes());
        }
        Self {
            index_bin,
            docstore: docs.to_vec(),
            facet,
            vectors,
        }
    }

    /// Encode the level for the object store and the local cache.
    pub fn to_bytes(&self) -> Result<Vec<u8>, Error> {
        serde_json::to_vec(self).map_err(|err| Error::Corrupt {
            detail: err.to_string(),
        })
    }

    /// Decode a level from a cache map or an object body.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, Error> {
        serde_json::from_slice(bytes).map_err(|err| Error::Corrupt {
            detail: err.to_string(),
        })
    }
}

/// One oplog record stored at `log/{seq}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Record {
    /// A document assigned by the writer.
    Index {
        /// Sequence number.
        seq: u64,
        /// Document body and id.
        doc: StoredDoc,
    },
    /// Documents already resolved by the writer.
    Delete {
        /// Sequence number.
        seq: u64,
        /// Document ids to drop.
        docids: Vec<u64>,
    },
    /// Generation boundary. `hash` is the object content hash.
    Commit {
        /// Sequence number. The pointer's seq equals this after publish.
        seq: u64,
        /// Fencing token of the writer that published the generation.
        fencing_token: u64,
        /// Content hash of the level object.
        hash: [u8; 32],
    },
}

impl Record {
    /// Sequence number of this record.
    pub fn seq(&self) -> u64 {
        match self {
            Self::Index { seq, .. } | Self::Delete { seq, .. } | Self::Commit { seq, .. } => *seq,
        }
    }
}

/// Role of one process on one shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    /// Not attached to a shard.
    Idle,
    /// Holds the fencing token and may append.
    Active,
    /// Lost compare-and-swap, or hydrated without taking the token.
    Backup,
    /// Reads objects and the log. Cannot promote.
    Listen,
}

/// Operation recorded by the fakes, in call order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreOp {
    /// Object write.
    Put {
        /// Object key.
        key: String,
    },
    /// Length read-back. This is not a search read.
    ReadLength {
        /// Object key.
        key: String,
    },
    /// Pointer compare-and-swap.
    PointerCas,
    /// Object body read. Search must not emit this.
    Get {
        /// Object key.
        key: String,
    },
}

/// A document placed by round-robin. `docid` stays empty.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Placement {
    /// Index that will own the document.
    pub index: String,
    /// Shard the placer chose.
    pub shard: u32,
    /// Document body. The writer assigns the id when it accepts this.
    pub body: String,
    /// Always `None` from [`crate::Backend::place`].
    pub docid: Option<u64>,
}

/// Process announcement. The key-value store does not keep this; the swarm does.
///
/// A shard with a pointer and no announcement is cold: its objects stay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Announcement {
    /// Announcing node.
    pub node_id: String,
    /// Index name.
    pub index: String,
    /// Shard id.
    pub shard: u32,
    /// Role the process is serving as.
    pub role: Role,
    /// Seq the process has reached.
    pub seq: u64,
}

/// Global document id. `N` is the fixed shard count.
pub fn doc_id(local: u64, n: u32, shard: u32) -> u64 {
    local * u64::from(n) + u64::from(shard)
}

/// Object key `{prefix}/{index}/{shard}/{level}/{hash}`.
pub fn object_key(prefix: &str, index: &str, shard: u32, level: u32, hash: &[u8; 32]) -> String {
    format!("{prefix}/{index}/{shard}/{level}/{}", hex_encode(hash))
}

/// SHA-256 of an object body. The commit record stores the same digest.
pub fn content_hash(bytes: &[u8]) -> [u8; 32] {
    let digest = Sha256::digest(bytes);
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    out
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

pub(crate) fn bloom_contains(bloom: &[u8], term: &str) -> bool {
    if bloom.is_empty() {
        return false;
    }
    let bits = bloom.len() * 8;
    let bit = (fnv64(term.as_bytes()) % bits as u64) as usize;
    bloom[bit / 8] & (1 << (bit % 8)) != 0
}

pub(crate) fn bloom_or(prev: &[u8], docs: &[StoredDoc]) -> Vec<u8> {
    let mut bloom = [0u8; BLOOM_BYTES];
    for (i, byte) in prev.iter().take(BLOOM_BYTES).enumerate() {
        bloom[i] = *byte;
    }
    for doc in docs {
        for term in doc.body.split_whitespace() {
            let bit = (fnv64(term.as_bytes()) % (BLOOM_BYTES as u64 * 8)) as usize;
            bloom[bit / 8] |= 1 << (bit % 8);
        }
    }
    bloom.to_vec()
}

fn fnv64(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf29ce484222325u64;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

/// Apply committed levels for `pointer_seq`, then log records strictly after it.
///
/// Records with `seq <= pointer_seq` are already in the objects. Applying them
/// again would double-count documents.
pub fn replay(levels: &[LevelObject], pointer_seq: u64, log: &[Record]) -> Vec<StoredDoc> {
    let mut docs: Vec<StoredDoc> = levels
        .iter()
        .flat_map(|level| level.docstore.clone())
        .collect();
    for record in log {
        if record.seq() <= pointer_seq {
            continue;
        }
        match record {
            Record::Index { doc, .. } => docs.push(doc.clone()),
            Record::Delete { docids, .. } => docs.retain(|doc| !docids.contains(&doc.docid)),
            Record::Commit { .. } => {}
        }
    }
    docs.sort_by_key(|doc| (doc.seq, doc.docid));
    docs
}
