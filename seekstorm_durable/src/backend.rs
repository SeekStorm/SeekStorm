//! In-memory object bucket and key-value store, operated as one backend.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::model::{
    Announcement, Cert, Error, ObjectRef, Placement, Record, Settings, ShardPointer, ShardSummary,
    StoreOp, StoredDoc, bloom_or,
};

struct FakeS3 {
    objects: Mutex<HashMap<String, Vec<u8>>>,
    gets: AtomicU64,
    poisoned: AtomicBool,
}

impl FakeS3 {
    fn new() -> Self {
        Self {
            objects: Mutex::new(HashMap::new()),
            gets: AtomicU64::new(0),
            poisoned: AtomicBool::new(false),
        }
    }

    fn put(&self, key: &str, bytes: Vec<u8>) -> Result<(), Error> {
        let mut objects = self.objects.lock().expect("object store lock");
        if objects.contains_key(key) {
            return Err(Error::Immutable {
                key: key.to_owned(),
            });
        }
        objects.insert(key.to_owned(), bytes);
        Ok(())
    }

    fn len_quiet(&self, key: &str) -> Result<u64, Error> {
        let objects = self.objects.lock().expect("object store lock");
        objects
            .get(key)
            .map(|bytes| bytes.len() as u64)
            .ok_or_else(|| Error::NotFound {
                key: key.to_owned(),
            })
    }

    fn get(&self, key: &str) -> Result<Vec<u8>, Error> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        if self.poisoned.load(Ordering::SeqCst) {
            return Err(Error::Poisoned);
        }
        self.objects
            .lock()
            .expect("object store lock")
            .get(key)
            .cloned()
            .ok_or_else(|| Error::NotFound {
                key: key.to_owned(),
            })
    }

    fn inspect(&self, key: &str) -> Result<Vec<u8>, Error> {
        self.objects
            .lock()
            .expect("object store lock")
            .get(key)
            .cloned()
            .ok_or_else(|| Error::NotFound {
                key: key.to_owned(),
            })
    }

    /// One metadata round trip: every named object must exist at the published length.
    fn validate(&self, objects: &[ObjectRef]) -> Result<(), Error> {
        let stored = self.objects.lock().expect("object store lock");
        for object in objects {
            match stored.get(&object.key) {
                Some(bytes) if bytes.len() as u64 == object.len => {}
                Some(bytes) => {
                    return Err(Error::LengthMismatch {
                        key: object.key.clone(),
                        expected: object.len,
                        actual: bytes.len() as u64,
                    });
                }
                None => {
                    return Err(Error::MissingObject {
                        key: object.key.clone(),
                    });
                }
            }
        }
        Ok(())
    }

    fn keys(&self) -> Vec<String> {
        let mut keys: Vec<String> = self
            .objects
            .lock()
            .expect("object store lock")
            .keys()
            .cloned()
            .collect();
        keys.sort();
        keys
    }
}

type ShardKey = (String, u32);

struct Inner {
    settings: Option<Settings>,
    pointers: HashMap<ShardKey, ShardPointer>,
    tokens: HashMap<ShardKey, u64>,
    holders: HashMap<ShardKey, String>,
    logs: HashMap<ShardKey, BTreeMap<u64, Record>>,
    prefixes: HashSet<ShardKey>,
    next_seq: HashMap<ShardKey, u64>,
    next_local: HashMap<ShardKey, u64>,
    placement: HashMap<ShardKey, bool>,
    announcements: Vec<Announcement>,
    ops: Vec<StoreOp>,
    kv_reads: u64,
    pointer_cas: u64,
    tail_bytes: u64,
}

impl Inner {
    fn new() -> Self {
        Self {
            settings: None,
            pointers: HashMap::new(),
            tokens: HashMap::new(),
            holders: HashMap::new(),
            logs: HashMap::new(),
            prefixes: HashSet::new(),
            next_seq: HashMap::new(),
            next_local: HashMap::new(),
            placement: HashMap::new(),
            announcements: Vec::new(),
            ops: Vec::new(),
            kv_reads: 0,
            pointer_cas: 0,
            tail_bytes: 0,
        }
    }
}

fn shard_key(index: &str, shard: u32) -> ShardKey {
    (index.to_owned(), shard)
}

/// In-memory S3 bucket and key-value store used as a single generation backend.
///
/// Both stores are process-local fakes. `Clone` shares them.
#[derive(Clone)]
pub struct Backend {
    inner: Arc<Mutex<Inner>>,
    s3: Arc<FakeS3>,
}

impl Backend {
    /// Empty bucket and empty key-value store.
    pub fn in_memory() -> Self {
        Self {
            inner: Arc::new(Mutex::new(Inner::new())),
            s3: Arc::new(FakeS3::new()),
        }
    }

    /// Set `N`, the bucket, and the prefix. Only secret generation may call this.
    ///
    /// A second call may rotate the bucket and the prefix. `N` stays at the
    /// first value so existing document ids keep their shard.
    pub fn configure(&self, cert: &Cert, settings: Settings) -> Result<(), Error> {
        if !cert.allows_secret() {
            return Err(Error::PermissionDenied);
        }
        if settings.n == 0 {
            return Err(Error::NFixed {
                current: 0,
                requested: 0,
            });
        }
        let mut inner = self.lock();
        if let Some(current) = &inner.settings
            && current.n != settings.n
        {
            return Err(Error::NFixed {
                current: current.n,
                requested: settings.n,
            });
        }
        inner.settings = Some(settings);
        Ok(())
    }

    /// Settings written by secret generation.
    pub fn settings(&self) -> Result<Settings, Error> {
        self.lock().settings.clone().ok_or(Error::NotConfigured)
    }

    /// Open a virtual shard inside the fixed `N`.
    ///
    /// Creates the log prefix and fencing token 0. No object is written.
    pub fn open_virtual_shard(&self, cert: &Cert, index: &str, shard: u32) -> Result<(), Error> {
        let mut inner = self.lock();
        let n = inner.settings.as_ref().ok_or(Error::NotConfigured)?.n;
        if shard >= n {
            return Err(Error::ShardOutOfRange { shard, n });
        }
        if !cert.allows_write(shard) && !cert.allows_secret() {
            return Err(Error::PermissionDenied);
        }
        let key = shard_key(index, shard);
        if inner.prefixes.contains(&key) {
            return Ok(());
        }
        inner.prefixes.insert(key.clone());
        inner.tokens.insert(key.clone(), 0);
        inner.pointers.insert(key.clone(), ShardPointer::empty());
        inner.logs.insert(key.clone(), BTreeMap::new());
        inner.next_seq.insert(key.clone(), 0);
        inner.next_local.insert(key.clone(), 0);
        inner.placement.insert(key, true);
        Ok(())
    }

    /// Stop sending new documents to a shard. Objects and the pointer stay.
    pub fn close_placement(&self, cert: &Cert, index: &str, shard: u32) -> Result<(), Error> {
        if !cert.allows_write(shard) && !cert.allows_secret() && !cert.allows_round_robin() {
            return Err(Error::PermissionDenied);
        }
        let mut inner = self.lock();
        let key = shard_key(index, shard);
        if !inner.prefixes.contains(&key) {
            return Err(Error::NotOpen);
        }
        inner.placement.insert(key, false);
        Ok(())
    }

    /// Whether round-robin may still place documents on this shard.
    pub fn placement_open(&self, index: &str, shard: u32) -> bool {
        self.lock()
            .placement
            .get(&shard_key(index, shard))
            .copied()
            .unwrap_or(false)
    }

    /// Current shard pointer. Empty objects mean no generation has been published.
    pub fn pointer(&self, index: &str, shard: u32) -> Result<ShardPointer, Error> {
        let mut inner = self.lock();
        inner.kv_reads += 1;
        inner
            .pointers
            .get(&shard_key(index, shard))
            .cloned()
            .ok_or(Error::NotOpen)
    }

    /// Bloom, facet bounds, and medoid radius from the pointer.
    ///
    /// One key-value read. Does not open a process and does not GET objects,
    /// so a coordinator can skip a cold shard before starting one.
    pub fn summary(&self, index: &str, shard: u32) -> Result<ShardSummary, Error> {
        Ok(self.pointer(index, shard)?.summary())
    }

    /// Fencing token stored beside the pointer.
    pub fn fencing_token(&self, index: &str, shard: u32) -> Result<u64, Error> {
        let mut inner = self.lock();
        inner.kv_reads += 1;
        inner
            .tokens
            .get(&shard_key(index, shard))
            .copied()
            .ok_or(Error::NotOpen)
    }

    /// Whether opening the shard created `log/{index}/{shard}/`.
    pub fn log_prefix_exists(&self, index: &str, shard: u32) -> bool {
        self.lock().prefixes.contains(&shard_key(index, shard))
    }

    /// A shard is cold when its pointer remains and no process is announced.
    pub fn is_cold(&self, index: &str, shard: u32) -> bool {
        let inner = self.lock();
        let opened = inner.prefixes.contains(&shard_key(index, shard));
        let announced = inner
            .announcements
            .iter()
            .any(|ann| ann.index == index && ann.shard == shard);
        opened && !announced
    }

    /// Object keys currently in the bucket, including orphans.
    pub fn object_keys(&self) -> Vec<String> {
        self.s3.keys()
    }

    /// How many times object bodies were read. Search must not move this.
    pub fn get_count(&self) -> u64 {
        self.s3.gets.load(Ordering::SeqCst)
    }

    /// Key-value reads of the pointer, the fencing token, or the log.
    ///
    /// Search does not move this while the local cache hash matches the pointer.
    pub fn kv_read_count(&self) -> u64 {
        self.lock().kv_reads
    }

    /// Pointer compare-and-swap attempts. Each call is one attempt and does not retry.
    pub fn pointer_cas_count(&self) -> u64 {
        self.lock().pointer_cas
    }

    /// Bytes appended to the oplog tail. Level objects are not included.
    pub fn tail_bytes(&self) -> u64 {
        self.lock().tail_bytes
    }

    /// Further object-body reads fail. Publish length checks still work.
    pub fn poison_gets(&self) {
        self.s3.poisoned.store(true, Ordering::SeqCst);
    }

    /// Operations since the last [`Self::clear_ops`], in call order.
    pub fn ops(&self) -> Vec<StoreOp> {
        self.lock().ops.clone()
    }

    /// Drop the recorded operation list.
    pub fn clear_ops(&self) {
        self.lock().ops.clear();
    }

    /// PUT an immutable object. Listen certificates are rejected before the write.
    pub fn put_object(
        &self,
        cert: &Cert,
        shard: u32,
        key: &str,
        bytes: Vec<u8>,
    ) -> Result<(), Error> {
        if !cert.allows_write(shard) {
            return Err(Error::PermissionDenied);
        }
        self.s3.put(key, bytes)?;
        self.lock().ops.push(StoreOp::Put {
            key: key.to_owned(),
        });
        Ok(())
    }

    /// GET an object body. This is the read search must not perform.
    pub fn get_object(&self, cert: &Cert, shard: u32, key: &str) -> Result<Vec<u8>, Error> {
        if !cert.allows_get(shard) {
            return Err(Error::PermissionDenied);
        }
        let bytes = self.s3.get(key)?;
        self.lock().ops.push(StoreOp::Get {
            key: key.to_owned(),
        });
        Ok(bytes)
    }

    /// Read back the stored length. Does not count as a search read.
    pub fn read_length(&self, cert: &Cert, shard: u32, key: &str) -> Result<u64, Error> {
        if !cert.allows_get(shard) {
            return Err(Error::PermissionDenied);
        }
        let len = self.s3.len_quiet(key)?;
        self.lock().ops.push(StoreOp::ReadLength {
            key: key.to_owned(),
        });
        Ok(len)
    }

    /// Copy object bytes without counting a search read. Not used by search.
    pub fn inspect_object(&self, cert: &Cert, shard: u32, key: &str) -> Result<Vec<u8>, Error> {
        if !cert.allows_get(shard) {
            return Err(Error::PermissionDenied);
        }
        self.s3.inspect(key)
    }

    /// Compare-and-swap the pointer in one attempt.
    ///
    /// The swap is refused when any named object is missing or has a different
    /// length, and the previous pointer is left in place. On conflict the
    /// current holder, if it is `cert`, loses the token. A lost attempt returns
    /// immediately; callers must not spin, and search never calls this.
    pub fn cas_pointer(
        &self,
        cert: &Cert,
        index: &str,
        shard: u32,
        expected: &ShardPointer,
        new_pointer: ShardPointer,
    ) -> Result<ShardPointer, Error> {
        if !cert.allows_write(shard) {
            return Err(Error::PermissionDenied);
        }
        let key = shard_key(index, shard);
        let mut inner = self.lock();
        if !inner.prefixes.contains(&key) {
            return Err(Error::NotOpen);
        }
        let current = inner.pointers.get(&key).cloned().ok_or(Error::NotOpen)?;
        inner.pointer_cas += 1;
        if current != *expected {
            if inner.holders.get(&key) == Some(&cert.node_id) {
                inner.holders.remove(&key);
            }
            inner.ops.push(StoreOp::PointerCas);
            return Err(Error::CasConflict);
        }
        self.s3.validate(&new_pointer.objects)?;
        inner.ops.push(StoreOp::PointerCas);
        inner.tokens.insert(key.clone(), new_pointer.fencing_token);
        inner.holders.insert(key.clone(), cert.node_id.clone());
        let seq = new_pointer.seq;
        let fencing_token = new_pointer.fencing_token;
        let hash = new_pointer.hash;
        inner.pointers.insert(key.clone(), new_pointer.clone());
        let next = inner.next_seq.entry(key.clone()).or_insert(0);
        if *next < seq {
            *next = seq;
        }
        let record = Record::Commit {
            seq,
            fencing_token,
            hash,
        };
        if let Ok(bytes) = serde_json::to_vec(&record) {
            inner.tail_bytes += bytes.len() as u64;
        }
        inner.logs.entry(key).or_default().insert(seq, record);
        Ok(new_pointer)
    }

    /// Admit one writer by compare-and-swap of the fencing token.
    ///
    /// Both callers must present the same observed token. The second call loses.
    pub(crate) fn cas_fence(
        &self,
        cert: &Cert,
        index: &str,
        shard: u32,
        expected: u64,
    ) -> Result<u64, Error> {
        if !cert.allows_write(shard) {
            return Err(Error::PermissionDenied);
        }
        let mut inner = self.lock();
        let key = shard_key(index, shard);
        if !inner.prefixes.contains(&key) {
            return Err(Error::NotOpen);
        }
        let token = inner.tokens.get(&key).copied().unwrap_or(0);
        if token != expected {
            return Err(Error::CasConflict);
        }
        let next = expected + 1;
        inner.tokens.insert(key.clone(), next);
        inner.holders.insert(key.clone(), cert.node_id.clone());
        if let Some(pointer) = inner.pointers.get_mut(&key) {
            pointer.fencing_token = next;
        }
        Ok(next)
    }

    pub(crate) fn append_index(
        &self,
        cert: &Cert,
        index: &str,
        shard: u32,
        presented: u64,
        body: &str,
    ) -> Result<StoredDoc, Error> {
        if !cert.allows_write(shard) {
            return Err(Error::PermissionDenied);
        }
        let mut inner = self.lock();
        let key = shard_key(index, shard);
        if inner.holders.get(&key) != Some(&cert.node_id)
            || inner.tokens.get(&key).copied() != Some(presented)
        {
            return Err(Error::NotActive);
        }
        if !inner.placement.get(&key).copied().unwrap_or(false) {
            return Err(Error::PlacementClosed);
        }
        let n = inner.settings.as_ref().ok_or(Error::NotConfigured)?.n;
        let docid = {
            let local = inner.next_local.entry(key.clone()).or_insert(0);
            let docid = *local * u64::from(n) + u64::from(shard);
            *local += 1;
            docid
        };
        let seq = {
            let slot = inner.next_seq.entry(key.clone()).or_insert(0);
            *slot += 1;
            *slot
        };
        let facet = i64::try_from(seq).unwrap_or(i64::MAX);
        let doc = StoredDoc {
            seq,
            docid,
            body: body.to_owned(),
            facet,
        };
        let record = Record::Index {
            seq,
            doc: doc.clone(),
        };
        if let Ok(bytes) = serde_json::to_vec(&record) {
            inner.tail_bytes += bytes.len() as u64;
        }
        inner.logs.entry(key).or_default().insert(seq, record);
        Ok(doc)
    }

    pub(crate) fn peek_next_seq(&self, index: &str, shard: u32) -> Result<u64, Error> {
        self.lock()
            .next_seq
            .get(&shard_key(index, shard))
            .copied()
            .ok_or(Error::NotOpen)
    }

    /// Full oplog, including records already covered by the pointer.
    pub fn read_log(&self, cert: &Cert, index: &str, shard: u32) -> Result<Vec<Record>, Error> {
        if !cert.allows_get(shard) {
            return Err(Error::PermissionDenied);
        }
        let mut inner = self.lock();
        inner.kv_reads += 1;
        let key = shard_key(index, shard);
        if !inner.prefixes.contains(&key) {
            return Err(Error::NotOpen);
        }
        Ok(inner
            .logs
            .get(&key)
            .map(|log| log.values().cloned().collect())
            .unwrap_or_default())
    }

    pub(crate) fn read_log_after(
        &self,
        cert: &Cert,
        index: &str,
        shard: u32,
        seq: u64,
    ) -> Result<Vec<Record>, Error> {
        if !cert.allows_get(shard) {
            return Err(Error::PermissionDenied);
        }
        let mut inner = self.lock();
        inner.kv_reads += 1;
        let key = shard_key(index, shard);
        if !inner.prefixes.contains(&key) {
            return Err(Error::NotOpen);
        }
        let Some(start) = seq.checked_add(1) else {
            return Ok(Vec::new());
        };
        Ok(inner
            .logs
            .get(&key)
            .map(|log| {
                log.range(start..)
                    .map(|(_, record)| record.clone())
                    .collect()
            })
            .unwrap_or_default())
    }

    /// Place a document. Does not assign a docid and does not write an object.
    pub fn place(
        &self,
        cert: &Cert,
        index: &str,
        shard: u32,
        body: &str,
    ) -> Result<Placement, Error> {
        if !cert.allows_round_robin() {
            return Err(Error::PermissionDenied);
        }
        if !self.placement_open(index, shard) {
            return Err(Error::PlacementClosed);
        }
        Ok(Placement {
            index: index.to_owned(),
            shard,
            body: body.to_owned(),
            docid: None,
        })
    }

    pub(crate) fn announce(&self, announcement: Announcement) {
        let mut inner = self.lock();
        inner.announcements.retain(|existing| {
            !(existing.node_id == announcement.node_id
                && existing.index == announcement.index
                && existing.shard == announcement.shard)
        });
        inner.announcements.push(announcement);
    }

    pub(crate) fn unannounce(&self, node_id: &str) {
        self.lock()
            .announcements
            .retain(|announcement| announcement.node_id != node_id);
    }

    /// Build the pointer fields that describe `docs` on top of `expected`.
    pub(crate) fn generation_pointer(
        expected: &ShardPointer,
        docs: &[StoredDoc],
        object: ObjectRef,
        seq: u64,
        fencing_token: u64,
    ) -> ShardPointer {
        let mut objects = expected.objects.clone();
        objects.push(object);
        let facet_min = docs
            .iter()
            .map(|doc| doc.facet)
            .fold(expected.facet_min, i64::min);
        let facet_max = docs
            .iter()
            .map(|doc| doc.facet)
            .fold(expected.facet_max, i64::max);
        let radius = docs
            .iter()
            .map(|doc| doc.facet.unsigned_abs())
            .max()
            .unwrap_or(0);
        ShardPointer {
            objects,
            seq,
            fencing_token,
            bloom: bloom_or(&expected.bloom, docs),
            facet_min,
            facet_max,
            medoid_bound: expected.medoid_bound.max(radius),
            hash: [0; 32],
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().expect("key-value lock")
    }
}
