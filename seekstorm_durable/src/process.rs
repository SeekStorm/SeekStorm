//! Local cache, memory map, and the publish/hydrate paths.

use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use memmap2::Mmap;

use crate::Backend;
use crate::model::{
    Announcement, Cert, Error, LevelObject, ObjectRef, Placement, Record, Role, ShardPointer,
    StoredDoc, content_hash, object_key,
};

static CACHE_SEQ: AtomicU64 = AtomicU64::new(1);

/// One step of `pointer → objects → tail`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HydrationStep {
    /// The shard pointer was read from the key-value store.
    Pointer,
    /// One object named by that pointer was copied into the local cache.
    Object {
        /// Object key.
        key: String,
    },
    /// The tail after `after_seq` was read. Older records stay in the objects.
    Tail {
        /// Pointer seq. Tail records are strictly greater.
        after_seq: u64,
    },
}

/// Result of a generation publish that won compare-and-swap.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Published {
    /// Pointer now stored in the key-value store.
    pub pointer: ShardPointer,
    /// Key of the object just written.
    pub object_key: String,
    /// Object bytes, also written to the local cache by [`Process::commit`].
    pub bytes: Vec<u8>,
}

struct Mapped {
    hash: [u8; 32],
    mmap: Mmap,
    _file: File,
}

/// One process attached to the joint backend.
///
/// The active publishes generations. A later process hydrates the pointer,
/// the named objects, and the tail into `cache_dir`. Search reads that cache.
pub struct Process {
    backend: Backend,
    cert: Cert,
    role: Role,
    held: Option<u64>,
    index: Option<String>,
    shard: Option<u32>,
    cache_dir: PathBuf,
    mapped: Vec<Mapped>,
    /// Hashes of the pointer this process last committed or hydrated.
    ///
    /// Search compares the memory map against these hashes and does not read
    /// the key-value store to do it.
    pinned_hashes: Vec<[u8; 32]>,
    pointer_seq: u64,
    pending: Vec<Record>,
    trace: Vec<HydrationStep>,
    stopped: bool,
}

impl Process {
    /// Start a process with its own empty cache directory.
    pub fn open(backend: Backend, cert: Cert) -> Result<Self, Error> {
        let n = CACHE_SEQ.fetch_add(1, Ordering::Relaxed);
        let cache_dir =
            std::env::temp_dir().join(format!("seekstorm-durable-{}-{n}", std::process::id()));
        fs::create_dir_all(&cache_dir).map_err(io_error)?;
        Ok(Self {
            backend,
            cert,
            role: Role::Idle,
            held: None,
            index: None,
            shard: None,
            cache_dir,
            mapped: Vec::new(),
            pinned_hashes: Vec::new(),
            pointer_seq: 0,
            pending: Vec::new(),
            trace: Vec::new(),
            stopped: false,
        })
    }

    /// Role after the latest fence or publish attempt.
    pub fn role(&self) -> Role {
        self.role
    }

    /// Local directory that holds memory-mapped copies of committed objects.
    pub fn cache_dir(&self) -> &Path {
        &self.cache_dir
    }

    /// Hydration order observed by the last [`Self::hydrate`].
    pub fn trace(&self) -> &[HydrationStep] {
        &self.trace
    }

    /// Try to become the writer. `expected_token` is the token this process observed.
    ///
    /// The loser becomes [`Role::Backup`] and later appends are rejected.
    pub fn acquire(&mut self, index: &str, shard: u32, expected_token: u64) -> Result<u64, Error> {
        if !self.cert.allows_write(shard) {
            return Err(Error::PermissionDenied);
        }
        match self
            .backend
            .cas_fence(&self.cert, index, shard, expected_token)
        {
            Ok(token) => {
                let pointer = self.backend.pointer(index, shard)?;
                self.role = Role::Active;
                self.held = Some(token);
                self.index = Some(index.to_owned());
                self.shard = Some(shard);
                self.pointer_seq = pointer.seq;
                self.backend.announce(Announcement {
                    node_id: self.cert.node_id.clone(),
                    index: index.to_owned(),
                    shard,
                    role: Role::Active,
                    seq: pointer.seq,
                });
                Ok(token)
            }
            Err(Error::CasConflict) => {
                self.role = Role::Backup;
                self.held = None;
                Err(Error::CasConflict)
            }
            Err(err) => Err(err),
        }
    }

    /// Append one document. The writer assigns `docid = local * N + shard`.
    pub fn index_document(&mut self, body: &str) -> Result<StoredDoc, Error> {
        if self.role != Role::Active {
            return Err(Error::NotActive);
        }
        let index = self.index.clone().ok_or(Error::NotOpen)?;
        let shard = self.shard.ok_or(Error::NotOpen)?;
        let token = self.held.ok_or(Error::NotActive)?;
        let doc = match self
            .backend
            .append_index(&self.cert, &index, shard, token, body)
        {
            Ok(doc) => doc,
            Err(Error::NotActive) => {
                self.role = Role::Backup;
                self.held = None;
                return Err(Error::NotActive);
            }
            Err(err) => return Err(err),
        };
        self.pending.push(Record::Index {
            seq: doc.seq,
            doc: doc.clone(),
        });
        Ok(doc)
    }

    /// Accept a round-robin placement. The placement's docid must be empty.
    pub fn accept(&mut self, placement: Placement) -> Result<StoredDoc, Error> {
        if placement.docid.is_some() {
            return Err(Error::DocidAssignedByPlacement);
        }
        if self.role != Role::Active
            || self.shard != Some(placement.shard)
            || self.index.as_deref() != Some(placement.index.as_str())
        {
            return Err(Error::NotActive);
        }
        self.index_document(&placement.body)
    }

    /// Publish the current tail as one immutable level.
    ///
    /// The object is written and its length is read back before the pointer
    /// compare-and-swap. On conflict this process becomes a backup.
    pub fn publish_generation(
        &mut self,
        index: &str,
        shard: u32,
        expected: &ShardPointer,
        docs: &[StoredDoc],
    ) -> Result<Published, Error> {
        if self.role == Role::Backup || self.role == Role::Listen {
            return Err(Error::NotActive);
        }
        if !self.cert.allows_write(shard) {
            return Err(Error::PermissionDenied);
        }
        self.index = Some(index.to_owned());
        self.shard = Some(shard);
        let settings = self.backend.settings()?;
        let level_no = u32::try_from(expected.objects.len()).unwrap_or(u32::MAX);
        let bytes = LevelObject::from_docs(docs).to_bytes()?;
        let hash = content_hash(&bytes);
        let key = object_key(&settings.prefix, index, shard, level_no, &hash);
        self.backend
            .put_object(&self.cert, shard, &key, bytes.clone())?;
        let len = self.backend.read_length(&self.cert, shard, &key)?;
        if len != bytes.len() as u64 {
            return Err(Error::LengthMismatch {
                key,
                expected: bytes.len() as u64,
                actual: len,
            });
        }
        let next_seq = self.backend.peek_next_seq(index, shard)?;
        let max_doc = docs.iter().map(|doc| doc.seq).max().unwrap_or(0);
        let commit_seq = max_doc.max(next_seq) + 1;
        let fencing_token = if self.held == Some(expected.fencing_token) {
            expected.fencing_token
        } else {
            expected.fencing_token.saturating_add(1)
        };
        let mut pointer = Backend::generation_pointer(
            expected,
            docs,
            ObjectRef {
                key: key.clone(),
                len,
                hash,
                level: level_no,
            },
            commit_seq,
            fencing_token,
        );
        pointer.hash = hash;
        match self
            .backend
            .cas_pointer(&self.cert, index, shard, expected, pointer)
        {
            Ok(pointer) => {
                self.role = Role::Active;
                self.held = Some(pointer.fencing_token);
                self.pointer_seq = pointer.seq;
                self.backend.announce(Announcement {
                    node_id: self.cert.node_id.clone(),
                    index: index.to_owned(),
                    shard,
                    role: Role::Active,
                    seq: pointer.seq,
                });
                Ok(Published {
                    pointer,
                    object_key: key,
                    bytes,
                })
            }
            Err(Error::CasConflict) => {
                self.role = Role::Backup;
                self.held = None;
                Err(Error::CasConflict)
            }
            Err(err) => Err(err),
        }
    }

    /// Publish the in-memory tail and map every level the pointer names.
    pub fn commit(&mut self) -> Result<ShardPointer, Error> {
        let index = self.index.clone().ok_or(Error::NotOpen)?;
        let shard = self.shard.ok_or(Error::NotOpen)?;
        let expected = self.backend.pointer(&index, shard)?;
        let mut docs: Vec<StoredDoc> = self
            .pending
            .iter()
            .filter_map(|record| match record {
                Record::Index { doc, .. } => Some(doc.clone()),
                _ => None,
            })
            .collect();
        // The new pointer covers every seq up to next_seq. A record that is
        // already in the log but missing from this process's pending would
        // then be neither in the object nor in the tail.
        for record in self
            .backend
            .read_log_after(&self.cert, &index, shard, expected.seq)?
        {
            let Record::Index { doc, .. } = record else {
                continue;
            };
            if doc.seq > expected.seq && !docs.iter().any(|have| have.seq == doc.seq) {
                docs.push(doc);
            }
        }
        let published = self.publish_generation(&index, shard, &expected, &docs)?;
        // Search zips one local map per pointer hash. A successor has not
        // hydrated the earlier levels, so those objects have to be mapped
        // before the pin list is published.
        self.map_pointer_levels(
            shard,
            &published.pointer.objects,
            &published.object_key,
            &published.bytes,
        )?;
        self.pending.clear();
        self.pointer_seq = published.pointer.seq;
        Ok(published.pointer)
    }

    /// Map `objects` in pointer order. `fresh_key` is the object just written.
    ///
    /// Hash-matching maps are kept. Every other level is read and checked
    /// against the pointer before it is mapped. On failure the previous maps
    /// stay in place.
    fn map_pointer_levels(
        &mut self,
        shard: u32,
        objects: &[ObjectRef],
        fresh_key: &str,
        fresh_bytes: &[u8],
    ) -> Result<(), Error> {
        let mut reuse_of: Vec<Option<usize>> = vec![None; objects.len()];
        let mut incoming: Vec<Option<Mapped>> = Vec::new();
        incoming.resize_with(objects.len(), || None);
        let mut used = vec![false; self.mapped.len()];
        for (index, object) in objects.iter().enumerate() {
            if object.key == fresh_key {
                if fresh_bytes.len() as u64 != object.len
                    || content_hash(fresh_bytes) != object.hash
                {
                    return Err(Error::Corrupt {
                        detail: "published object hash does not match the pointer".into(),
                    });
                }
                incoming[index] = Some(map_level(
                    &self.cache_dir,
                    &object.key,
                    object.hash,
                    fresh_bytes,
                )?);
                continue;
            }
            if let Some(pos) = self.mapped.iter().enumerate().find_map(|(pos, level)| {
                if used[pos] {
                    return None;
                }
                if level.hash == object.hash && content_hash(&level.mmap) == object.hash {
                    Some(pos)
                } else {
                    None
                }
            }) {
                used[pos] = true;
                reuse_of[index] = Some(pos);
                continue;
            }
            let bytes = self.backend.get_object(&self.cert, shard, &object.key)?;
            if bytes.len() as u64 != object.len {
                return Err(Error::LengthMismatch {
                    key: object.key.clone(),
                    expected: object.len,
                    actual: bytes.len() as u64,
                });
            }
            if content_hash(&bytes) != object.hash {
                return Err(Error::Corrupt {
                    detail: format!("object {} hash does not match the pointer", object.key),
                });
            }
            incoming[index] = Some(map_level(
                &self.cache_dir,
                &object.key,
                object.hash,
                &bytes,
            )?);
        }

        let mut pooled: Vec<Option<Mapped>> = std::mem::take(&mut self.mapped)
            .into_iter()
            .map(Some)
            .collect();
        let mut installed = Vec::with_capacity(objects.len());
        for index in 0..objects.len() {
            let level = if let Some(pos) = reuse_of[index] {
                pooled[pos].take()
            } else {
                incoming[index].take()
            };
            let Some(level) = level else {
                self.mapped = pooled.into_iter().flatten().chain(installed).collect();
                return Err(Error::Corrupt {
                    detail: "cache hash does not match pointer".into(),
                });
            };
            installed.push(level);
        }
        self.mapped = installed;
        self.pinned_hashes = objects.iter().map(|object| object.hash).collect();
        Ok(())
    }

    /// Load the pointer, then only levels whose hash is not already mapped, then the tail.
    ///
    /// A warm cache reuses the memory map. One changed level is one object GET.
    pub fn hydrate(&mut self, index: &str, shard: u32) -> Result<(), Error> {
        if !self.cert.allows_get(shard) {
            return Err(Error::PermissionDenied);
        }
        self.trace.clear();
        let pointer = self.backend.pointer(index, shard)?;
        self.trace.push(HydrationStep::Pointer);
        let mut kept = std::mem::take(&mut self.mapped);
        let mut next = Vec::with_capacity(pointer.objects.len());
        for object in &pointer.objects {
            if let Some(pos) = kept.iter().position(|level| {
                level.hash == object.hash && content_hash(&level.mmap) == object.hash
            }) {
                next.push(kept.swap_remove(pos));
                continue;
            }
            let bytes = match self.backend.get_object(&self.cert, shard, &object.key) {
                Ok(bytes) => bytes,
                Err(err) => {
                    self.restore_cache(kept, next);
                    return Err(err);
                }
            };
            if bytes.len() as u64 != object.len {
                self.restore_cache(kept, next);
                return Err(Error::LengthMismatch {
                    key: object.key.clone(),
                    expected: object.len,
                    actual: bytes.len() as u64,
                });
            }
            if content_hash(&bytes) != object.hash {
                self.restore_cache(kept, next);
                return Err(Error::Corrupt {
                    detail: format!("object {} hash does not match the pointer", object.key),
                });
            }
            match map_level(&self.cache_dir, &object.key, object.hash, &bytes) {
                Ok(level) => next.push(level),
                Err(err) => {
                    self.restore_cache(kept, next);
                    return Err(err);
                }
            }
            self.trace.push(HydrationStep::Object {
                key: object.key.clone(),
            });
        }
        let tail = match self
            .backend
            .read_log_after(&self.cert, index, shard, pointer.seq)
        {
            Ok(tail) => tail,
            Err(err) => {
                self.restore_cache(kept, next);
                return Err(err);
            }
        };
        drop(kept);
        self.mapped = next;
        self.pinned_hashes = pointer.objects.iter().map(|object| object.hash).collect();
        self.trace.push(HydrationStep::Tail {
            after_seq: pointer.seq,
        });
        self.pending = tail
            .into_iter()
            .filter(|record| record.seq() > pointer.seq)
            .collect();
        self.pointer_seq = pointer.seq;
        self.index = Some(index.to_owned());
        self.shard = Some(shard);
        self.role = if self.cert.allows_write(shard) {
            Role::Backup
        } else {
            Role::Listen
        };
        self.held = None;
        self.backend.announce(Announcement {
            node_id: self.cert.node_id.clone(),
            index: index.to_owned(),
            shard,
            role: self.role,
            seq: pointer.seq,
        });
        Ok(())
    }

    /// Serve committed documents from the local memory map.
    ///
    /// A level is searched only when its mapped bytes hash to the pointer hash
    /// captured for that level. A mismatch returns an error and does not GET or
    /// read the key-value store. Listen and backup return records with
    /// `seq <= pointer.seq` only. The uncommitted tail is included only while
    /// this process holds the active write role.
    pub fn search(&self, term: &str) -> Result<Vec<StoredDoc>, Error> {
        if self.mapped.len() != self.pinned_hashes.len() {
            return Err(Error::Corrupt {
                detail: "cache hash does not match pointer".into(),
            });
        }
        let mut docs = Vec::new();
        for (level, pinned) in self.mapped.iter().zip(&self.pinned_hashes) {
            if level.hash != *pinned || content_hash(&level.mmap) != *pinned {
                return Err(Error::Corrupt {
                    detail: "cache hash does not match pointer".into(),
                });
            }
            let level = LevelObject::from_bytes(&level.mmap)?;
            docs.extend(
                level
                    .docstore
                    .into_iter()
                    .filter(|doc| doc.seq <= self.pointer_seq),
            );
        }
        if self.role == Role::Active {
            for record in &self.pending {
                if record.seq() <= self.pointer_seq {
                    continue;
                }
                match record {
                    Record::Index { doc, .. } => docs.push(doc.clone()),
                    Record::Delete { docids, .. } => {
                        docs.retain(|doc| !docids.contains(&doc.docid))
                    }
                    Record::Commit { .. } => {}
                }
            }
        }
        docs.sort_by_key(|doc| (doc.seq, doc.docid));
        if !term.is_empty() {
            docs.retain(|doc| {
                doc.body.split_whitespace().any(|word| word == term) || doc.body.contains(term)
            });
        }
        Ok(docs)
    }

    fn restore_cache(&mut self, kept: Vec<Mapped>, next: Vec<Mapped>) {
        self.mapped = kept;
        self.mapped.extend(next);
    }

    /// Drop the local cache and the announcement. Objects and the pointer stay.
    pub fn stop(&mut self) {
        self.mapped.clear();
        self.pinned_hashes.clear();
        if !self.stopped {
            self.backend.unannounce(&self.cert.node_id);
            self.stopped = true;
        }
        let _ = fs::remove_dir_all(&self.cache_dir);
    }
}

fn map_level(cache_dir: &Path, key: &str, hash: [u8; 32], bytes: &[u8]) -> Result<Mapped, Error> {
    let path = cache_dir.join(key);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(io_error)?;
    }
    fs::write(&path, bytes).map_err(io_error)?;
    let file = File::open(&path).map_err(io_error)?;
    // Safety: the file is read-only after this write, and this process does
    // not mutate the mapping. A later level uses a different object key.
    let mmap = unsafe { Mmap::map(&file).map_err(io_error)? };
    Ok(Mapped {
        hash,
        mmap,
        _file: file,
    })
}

impl Drop for Process {
    fn drop(&mut self) {
        self.stop();
    }
}

fn io_error(err: std::io::Error) -> Error {
    Error::Corrupt {
        detail: err.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use crate::{Backend, Cert, Error, Process, Record, Role, Settings};

    #[test]
    fn active_pending_delete_is_absent_from_search() {
        let backend = Backend::in_memory();
        let secret = Cert::secret("secret");
        backend
            .configure(
                &secret,
                Settings {
                    n: 1,
                    bucket: "bucket".to_owned(),
                    prefix: "swarm".to_owned(),
                },
            )
            .unwrap();
        backend.open_virtual_shard(&secret, "docs", 0).unwrap();
        let mut writer = Process::open(backend, Cert::write("writer", 0)).unwrap();
        writer.acquire("docs", 0, 0).unwrap();
        let kept = writer.index_document("kept").unwrap();
        let dropped = writer.index_document("dropped").unwrap();
        let pointer = writer.commit().unwrap();
        assert_eq!(writer.role(), Role::Active);

        writer.pending.push(Record::Delete {
            seq: pointer.seq + 1,
            docids: vec![dropped.docid],
        });
        let served = writer.search("").unwrap();
        assert_eq!(served.iter().filter(|doc| doc.body == "kept").count(), 1);
        assert!(served.iter().all(|doc| doc.docid != dropped.docid));
        assert_eq!(writer.search("kept").unwrap().len(), 1);
        assert_eq!(writer.search("dropped").unwrap().len(), 0);
        assert_eq!(writer.search("kept").unwrap()[0].docid, kept.docid);
    }

    #[test]
    fn mismatched_cache_hash_is_not_searched() {
        let backend = Backend::in_memory();
        let secret = Cert::secret("secret");
        backend
            .configure(
                &secret,
                Settings {
                    n: 1,
                    bucket: "bucket".to_owned(),
                    prefix: "swarm".to_owned(),
                },
            )
            .unwrap();
        backend.open_virtual_shard(&secret, "docs", 0).unwrap();
        let mut writer = Process::open(backend.clone(), Cert::write("writer", 0)).unwrap();
        writer.acquire("docs", 0, 0).unwrap();
        writer.index_document("kept").unwrap();
        writer.commit().unwrap();

        let gets = backend.get_count();
        let kv = backend.kv_read_count();
        let found = writer.search("kept").unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].body, "kept");
        assert_eq!(backend.get_count(), gets);
        assert_eq!(backend.kv_read_count(), kv);

        let pointer_hash = writer.pinned_hashes[0];
        writer.mapped[0].hash = [0xab; 32];
        assert_ne!(writer.mapped[0].hash, pointer_hash);
        match writer.search("kept") {
            Err(Error::Corrupt { detail }) => {
                assert!(
                    detail.contains("pointer"),
                    "mismatched cache was searched: {detail}"
                );
            }
            other => panic!("mismatched cache was searched: {other:?}"),
        }
        assert_eq!(backend.get_count(), gets);
        assert_eq!(backend.kv_read_count(), kv);
    }
}
